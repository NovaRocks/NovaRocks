// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

//! Check the resource projection used by the type sender.

use super::*;
use novarocks_scalar_types::{CompileCheckpoints, CompilePhase, PureCompileControl};
use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
};

fn limits() -> PackageTypeProjectionLimits {
    PackageTypeProjectionLimits {
        max_definitions: 100_000,
        max_expanded_nodes: 1_000_000,
        max_string_bytes: usize::MAX,
        max_allocation_requests: usize::MAX,
        max_allocation_request_bytes: usize::MAX,
        max_coexisting_source_and_request_bytes: usize::MAX,
        max_work: usize::MAX,
    }
}
fn empty() -> Model {
    Model::new(65_536, 0, 0, 0, 0, limits()).unwrap()
}
fn facts(model: &Model) -> PackageTypeProjectionFacts {
    model.facts(limits()).unwrap()
}
fn tree_bytes() -> usize {
    size_of::<(u32, ())>()
}
#[test]
fn initial_id_sets_and_strict_validator_nodes_have_independent_request_layouts() {
    let model = Model::new(4096, 2, 3, 2, 4, limits()).unwrap();
    let actual = facts(&model);
    assert_eq!(actual.definition_count, 0);
    assert_eq!(actual.expanded_node_count, 0);
    // Root counts alone admit only the two ID sets and the diagnostic;
    // no strict validator stack is charged before its actual type.
    assert_eq!(actual.allocation_requests_upper_bound, 2 + 7 + 1);
    assert_eq!(
        actual.allocation_request_bytes_upper_bound,
        9 * tree_bytes() + 128
    );
    assert_eq!(
        actual.coexisting_source_and_request_bytes_upper_bound,
        4096 + actual.allocation_request_bytes_upper_bound
    );
    // Writer-only roots request no strict Value-validator heap stack.
    let writer = facts(&Model::new(4096, 0, 0, 2, 7, limits()).unwrap());
    assert_eq!(writer.allocation_requests_upper_bound, 7 + 1);
    assert_eq!(
        writer.allocation_request_bytes_upper_bound,
        7 * tree_bytes() + 128
    );
    let mut strict = Model::new(4096, 2, 3, 2, 4, limits()).unwrap();
    strict.strict_nodes(5).unwrap();
    let nodes = facts(&strict);
    assert_eq!(
        nodes.allocation_requests_upper_bound,
        actual.allocation_requests_upper_bound
    );
    assert_eq!(
        nodes.allocation_request_bytes_upper_bound,
        actual.allocation_request_bytes_upper_bound
    );
    assert!(nodes.cumulative_work_upper_bound > actual.cumulative_work_upper_bound);
}

#[test]
fn wide_validation_only_accounts_actual_occurrence_and_field_work() {
    let mut low = Model::new(1024, 1, 0, 0, 0, limits()).unwrap();
    let mut high = Model::new(4096, 1, 0, 0, 0, limits()).unwrap();
    let base = facts(&low);
    low.strict_nodes(4161).unwrap();
    high.strict_nodes(4161).unwrap();
    let field = Field::new("source", DataType::Int64, false)
        .with_metadata(HashMap::from([("external".into(), "attribute".into())]));
    low.strict_field(&field).unwrap();
    high.strict_field(&field).unwrap();
    let (low, high) = (facts(&low), facts(&high));
    assert_eq!(
        low.allocation_requests_upper_bound,
        base.allocation_requests_upper_bound
    );
    assert_eq!(
        low.allocation_request_bytes_upper_bound,
        base.allocation_request_bytes_upper_bound
    );
    assert!(low.cumulative_work_upper_bound > base.cumulative_work_upper_bound);
    assert_eq!(
        low.cumulative_work_upper_bound,
        high.cumulative_work_upper_bound
    );
}

#[test]
fn actual_carrier_field_metadata_and_three_dto_vecs_have_independent_golden() {
    let mut model = empty();
    let base = facts(&model);
    let fields = vec![
        Arc::new(Field::new("a", DataType::Int32, false)),
        Arc::new(Field::new("b", DataType::Int64, true)),
    ];
    model.carrier(&DataType::Struct(fields.into())).unwrap();
    let union = arrow::datatypes::UnionFields::try_new(
        [0, 7],
        [
            Field::new("a", DataType::Int32, false),
            Field::new("b", DataType::Int64, true),
        ],
    )
    .unwrap();
    model
        .carrier(&DataType::Union(union, arrow::datatypes::UnionMode::Dense))
        .unwrap();
    model
        .carrier(&DataType::Timestamp(
            arrow::datatypes::TimeUnit::Nanosecond,
            Some(Arc::from("中国/é")),
        ))
        .unwrap();
    let field = Field::new("名\0", DataType::Int64, true).with_metadata(HashMap::from([
        ("é".into(), "中国\0".into()),
        ("z".into(), "".into()),
    ]));
    model.field(&field).unwrap();
    for (key, value) in field.metadata() {
        model.string(key.len()).unwrap();
        model.string(value.len()).unwrap();
    }
    model.definition(6).unwrap();
    model.expansion(9).unwrap();
    model.output(3, 2, 1).unwrap();
    let actual = facts(&model);
    let strings = "中国/é".len() + "名\0".len() + "é".len() + "中国\0".len() + 1;
    let payload = 2 * std::mem::size_of::<u32>()
        + 2 * std::mem::size_of::<wire::UnionField>()
        + 2 * std::mem::size_of::<plan::ArrowFieldMetadataEntry>()
        + strings
        + 3 * std::mem::size_of::<wire::CarrierTypeDefinition>()
        + 2 * std::mem::size_of::<wire::FieldDefinition>()
        + std::mem::size_of::<wire::ValueTypeDefinition>();
    assert_eq!(actual.definition_count, 6);
    assert_eq!(actual.expanded_node_count, 9);
    assert_eq!(actual.string_bytes, strings);
    assert_eq!(
        actual.allocation_requests_upper_bound - base.allocation_requests_upper_bound,
        11
    );
    assert_eq!(
        actual.allocation_request_bytes_upper_bound - base.allocation_request_bytes_upper_bound,
        payload
    );
    assert_eq!(
        actual.coexisting_source_and_request_bytes_upper_bound,
        65_536 + actual.allocation_request_bytes_upper_bound
    );
}
#[test]
fn empty_payloads_have_no_nonzero_request_and_counts_never_reset_early_work() {
    let mut model = empty();
    let baseline = facts(&model);
    model
        .carrier(&DataType::Struct(Vec::<Arc<Field>>::new().into()))
        .unwrap();
    model
        .field(&Field::new("", DataType::Int32, false))
        .unwrap();
    model.string(0).unwrap();
    model.output(0, 0, 0).unwrap();
    let actual = facts(&model);
    assert_eq!(
        actual.allocation_requests_upper_bound,
        baseline.allocation_requests_upper_bound
    );
    assert_eq!(
        actual.allocation_request_bytes_upper_bound,
        baseline.allocation_request_bytes_upper_bound
    );
    assert_eq!(actual.string_bytes, 0);
    assert!(actual.cumulative_work_upper_bound >= baseline.cumulative_work_upper_bound);
    model.definition(2).unwrap();
    model.expansion(3).unwrap();
    assert!(facts(&model).cumulative_work_upper_bound > actual.cumulative_work_upper_bound);
}
#[test]
fn all_seven_known_axes_refuse_before_caller_admission_callback_and_replay_exactly() {
    let mut model = Model::new(128, 0, 0, 0, 1, limits()).unwrap();
    model.definition(2).unwrap();
    model.expansion(3).unwrap();
    model.string(7).unwrap();
    model.output(1, 1, 0).unwrap();
    let expected = facts(&model);
    let exact = PackageTypeProjectionLimits {
        max_definitions: expected.definition_count,
        max_expanded_nodes: expected.expanded_node_count,
        max_string_bytes: expected.string_bytes,
        max_allocation_requests: expected.allocation_requests_upper_bound,
        max_allocation_request_bytes: expected.allocation_request_bytes_upper_bound,
        max_coexisting_source_and_request_bytes: expected
            .coexisting_source_and_request_bytes_upper_bound,
        max_work: expected.cumulative_work_upper_bound,
    };
    let mut calls = 0;
    model
        .gate(exact, &mut |f| {
            calls += 1;
            assert_eq!(*f, expected);
            Ok(())
        })
        .unwrap();
    assert_eq!(calls, 1);
    for axis in 0..7 {
        let mut under = exact;
        match axis {
            0 => under.max_definitions -= 1,
            1 => under.max_expanded_nodes -= 1,
            2 => under.max_string_bytes -= 1,
            3 => under.max_allocation_requests -= 1,
            4 => under.max_allocation_request_bytes -= 1,
            5 => under.max_coexisting_source_and_request_bytes -= 1,
            _ => under.max_work -= 1,
        }
        assert!(matches!(
            model.gate(under, &mut |_| {
                calls += 1;
                Ok(())
            }),
            Err(E::Control(CompileControlError::ResourceExhausted))
        ));
    }
    assert_eq!(calls, 1);
}
struct Late {
    cause: CompileControlError,
    trace: Mutex<Vec<u32>>,
}
impl PureCompileControl for Late {
    fn checkpoint(&self, _: CompilePhase, units: u32) -> Result<(), CompileControlError> {
        let mut trace = self.trace.lock().unwrap();
        trace.push(units);
        if trace.len() == 2 {
            Err(self.cause.clone())
        } else {
            Ok(())
        }
    }
}
#[test]
fn known_numeric_refusal_wins_real_pending255_before_every_late_primary_control() {
    for cause in [
        CompileControlError::Cancelled,
        CompileControlError::DeadlineExceeded,
        CompileControlError::ResourceExhausted,
    ] {
        let control = Late {
            cause,
            trace: Mutex::new(Vec::new()),
        };
        let mut work = CompileCheckpoints::try_new(&control, CompilePhase::Encode).unwrap();
        // Real caller work, before this pure numerical component. This
        // seam is not a complete source encoder/path assertion.
        let mut destination = [0u8; 255];
        for (i, byte) in destination.iter_mut().enumerate() {
            *byte = i as u8;
            work.step().unwrap();
        }
        assert_eq!(destination[254], 254);
        // One diagnostic text payload. Exercise both limits independently.
        let mut bound = limits();
        bound.max_allocation_requests = 1;
        bound.max_allocation_request_bytes = 128;
        Model::new(0, 0, 0, 0, 0, bound).unwrap();
        for (requests, bytes) in [(0, 128), (1, 127)] {
            bound.max_allocation_requests = requests;
            bound.max_allocation_request_bytes = bytes;
            assert!(matches!(
                Model::new(0, 0, 0, 0, 0, bound),
                Err(E::Control(CompileControlError::ResourceExhausted))
            ));
        }
        assert_eq!(*control.trace.lock().unwrap(), vec![0]);
    }
}
#[test]
fn metadata_work_is_independent_of_retained_source_size() {
    let field = Field::new("", DataType::Int32, false).with_metadata(HashMap::from([
        ("same-prefix-a".into(), "".into()),
        ("same-prefix-b".into(), "".into()),
        ("same-prefix-c".into(), "".into()),
    ]));
    let mut low = Model::new(1024, 0, 0, 0, 0, limits()).unwrap();
    let mut high = Model::new(4096, 0, 0, 0, 0, limits()).unwrap();
    low.field(&field).unwrap();
    high.field(&field).unwrap();
    assert_eq!(
        facts(&high).cumulative_work_upper_bound,
        facts(&low).cumulative_work_upper_bound,
    );
    assert_eq!(
        facts(&high).allocation_request_bytes_upper_bound,
        facts(&low).allocation_request_bytes_upper_bound
    );
    assert_eq!(facts(&high).string_bytes, 0);
}
#[test]
fn checked_products_and_known_root_counts_fail_as_numeric_controls() {
    let mut small = limits();
    small.max_definitions = 1;
    assert!(matches!(
        Model::new(0, 1, 0, 0, 1, small),
        Err(E::Control(CompileControlError::ResourceExhausted))
    ));
    assert!(matches!(
        Model::new(0, usize::MAX, 1, 0, 0, limits()),
        Err(E::Control(CompileControlError::ResourceExhausted))
    ));
    let mut model = empty();
    assert!(matches!(
        model.string(usize::MAX),
        Err(E::Control(CompileControlError::ResourceExhausted))
    ));
}
#[test]
fn borrowed_root_tuple_floor_preserves_owned_request_and_work_model() {
    let values = [
        (
            0,
            novarocks_scalar_types::FunctionValueType::new(DataType::Int32, false),
        ),
        (
            u32::MAX,
            novarocks_scalar_types::FunctionValueType::new(DataType::Int64, true),
        ),
    ];
    let field = Arc::new(Field::new("f", DataType::Int32, false));
    let fields = [(0, field.clone()), (u32::MAX, field)];
    let borrowed_values = [(0, &values[0].1), (u32::MAX, &values[1].1)];
    let borrowed_fields = [(0, &fields[0].1), (u32::MAX, &fields[1].1)];
    let value_sources = ValueRootSources::Borrowed(&borrowed_values);
    let field_sources = FieldRootSources::Borrowed(&borrowed_fields);
    // This is only the necessary root-slice payload floor. It does not
    // certify the complete invoice of the original reachable objects.
    let floor = (2 * std::mem::size_of::<(u32, &novarocks_scalar_types::FunctionValueType)>())
        .max(2 * std::mem::size_of::<(u32, &Arc<Field>)>());
    assert!(Model::new_sources(floor, value_sources, field_sources, 0, 0, limits()).is_ok());
    assert!(matches!(
        Model::new_sources(floor - 1, value_sources, field_sources, 0, 0, limits()),
        Err(E::Control(CompileControlError::ResourceExhausted))
    ));
    let source = 65_536;
    let original = facts(&Model::new(source, 2, 2, 0, 0, limits()).unwrap());
    let owned = Model::new_sources(
        source,
        ValueRootSources::Owned(&values),
        FieldRootSources::Owned(&fields),
        0,
        0,
        limits(),
    )
    .unwrap();
    let borrowed =
        Model::new_sources(source, value_sources, field_sources, 0, 0, limits()).unwrap();
    assert_eq!(facts(&owned), original);
    assert_eq!(facts(&borrowed), original);
}
#[test]
fn necessary_source_floors_use_shared_root_max_and_real_occupied_field_handles() {
    let root_floor = std::mem::size_of::<(u32, novarocks_scalar_types::FunctionValueType)>()
        .max(2 * std::mem::size_of::<(u32, Arc<Field>)>())
        .max(std::mem::size_of::<super::super::WriterTypeSource<'_>>())
        .max(3 * std::mem::size_of::<u32>());
    assert!(Model::new(root_floor, 1, 2, 1, 3, limits()).is_ok());
    assert!(matches!(
        Model::new(root_floor - 1, 1, 2, 1, 3, limits()),
        Err(E::Control(CompileControlError::ResourceExhausted))
    ));
    let field = Field::new("名", DataType::Int32, false)
        .with_metadata(HashMap::from([("k".into(), "v".into())]));
    let occupied_floor =
        std::mem::size_of::<Field>() + "名".len() + std::mem::size_of::<(String, String)>();
    let mut exact = Model::new(occupied_floor, 0, 0, 0, 0, limits()).unwrap();
    exact.field(&field).unwrap();
    let mut under = Model::new(occupied_floor - 1, 0, 0, 0, 0, limits()).unwrap();
    let before = facts(&under);
    assert!(matches!(
        under.field(&field),
        Err(E::Control(CompileControlError::ResourceExhausted))
    ));
    assert_eq!(facts(&under), before);
    assert!(matches!(
        under.string(occupied_floor),
        Err(E::Control(CompileControlError::ResourceExhausted))
    ));
    assert!(matches!(
        under.carrier(&DataType::Timestamp(
            arrow::datatypes::TimeUnit::Second,
            Some(Arc::from("x".repeat(occupied_floor)))
        )),
        Err(E::Control(CompileControlError::ResourceExhausted))
    ));
}
#[test]
fn metadata_free_wide_execution_actual_encoder_does_not_multiply_whole_source_work() {
    use super::super::{TypeCodecError, encode_borrowed_type_namespaces_sources_in};
    use novarocks_scalar_types::FunctionValueType;
    struct Control {
        stop: Option<(usize, CompileControlError)>,
        trace: Mutex<Vec<u32>>,
    }
    impl PureCompileControl for Control {
        fn checkpoint(&self, _: CompilePhase, units: u32) -> Result<(), CompileControlError> {
            let mut trace = self.trace.lock().unwrap();
            let at = trace.len();
            if let Some((stop, _)) = self.stop {
                assert!(at <= stop, "callback after refusal");
            }
            trace.push(units);
            if let Some((stop, cause)) = self.stop.clone()
                && stop == at
            {
                Err(cause)
            } else {
                Ok(())
            }
        }
    }
    let ty = FunctionValueType::new(
        DataType::Struct(
            (0..320)
                .map(|id| Field::new(format!("c{id}"), DataType::Int32, false))
                .collect::<Vec<_>>()
                .into(),
        ),
        false,
    );
    let roots = [(0, &ty)];
    let caps = PackageTypeProjectionLimits {
        max_definitions: 16384,
        max_expanded_nodes: 65536,
        max_string_bytes: 65536,
        max_allocation_requests: 1_000_000,
        max_allocation_request_bytes: 128 * 1024 * 1024,
        max_coexisting_source_and_request_bytes: 256 * 1024 * 1024,
        max_work: 2_000_000_000,
    };
    let run = |source, caps, control: &Control| {
        let mut last = PackageTypeProjectionFacts::default();
        let mut work = CompileCheckpoints::try_new(control, CompilePhase::Encode)?;
        let result = encode_borrowed_type_namespaces_sources_in(
            &roots,
            &[],
            &[],
            &[],
            source,
            caps,
            &mut |facts| {
                last = *facts;
                Ok(())
            },
            &mut work,
        );
        if matches!(result, Err(TypeCodecError::Control(_))) {
            return result.map(|_| last);
        }
        work.finish()?;
        result.map(|_| last)
    };
    let low = Control {
        stop: None,
        trace: Mutex::new(Vec::new()),
    };
    let low_facts = run(1024 * 1024, caps, &low).unwrap();
    let high = Control {
        stop: None,
        trace: Mutex::new(Vec::new()),
    };
    let high_facts = run(2 * 1024 * 1024, caps, &high).unwrap();
    assert_eq!(
        high_facts.cumulative_work_upper_bound,
        low_facts.cumulative_work_upper_bound
    );
    assert_eq!(
        high_facts.coexisting_source_and_request_bytes_upper_bound
            - low_facts.coexisting_source_and_request_bytes_upper_bound,
        1024 * 1024
    );
    assert_eq!(*high.trace.lock().unwrap(), *low.trace.lock().unwrap());
    let exact = PackageTypeProjectionLimits {
        max_work: high_facts.cumulative_work_upper_bound,
        ..caps
    };
    let control = Control {
        stop: None,
        trace: Mutex::new(Vec::new()),
    };
    assert!(run(2 * 1024 * 1024, exact, &control).is_ok());
    let control = Control {
        stop: None,
        trace: Mutex::new(Vec::new()),
    };
    assert!(matches!(
        run(
            2 * 1024 * 1024,
            PackageTypeProjectionLimits {
                max_work: exact.max_work - 1,
                ..exact
            },
            &control
        ),
        Err(TypeCodecError::Control(
            CompileControlError::ResourceExhausted
        ))
    ));
    let baseline = high.trace.lock().unwrap().clone();
    for at in 0..baseline.len() {
        for cause in [
            CompileControlError::Cancelled,
            CompileControlError::DeadlineExceeded,
            CompileControlError::ResourceExhausted,
        ] {
            let control = Control {
                stop: Some((at, cause.clone())),
                trace: Mutex::new(Vec::new()),
            };
            assert!(
                matches!(run(2*1024*1024,caps,&control),Err(TypeCodecError::Control(actual))if actual==cause)
            );
            assert_eq!(*control.trace.lock().unwrap(), baseline[..=at]);
        }
    }
}
