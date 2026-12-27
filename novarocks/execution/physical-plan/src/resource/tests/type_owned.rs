//! Inspect type cursor work, raw layout checks and saturated counters.

// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

use super::super::*;
use novarocks_scalar_types::{CompilePhase, PureCompileControl, ValueLogicalType};
use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
};

const CAUSES: [CompileControlError; 3] = [
    CompileControlError::Cancelled,
    CompileControlError::DeadlineExceeded,
    CompileControlError::ResourceExhausted,
];
#[derive(Default)]
struct Control {
    trace: Mutex<Vec<u32>>,
    refusal: Option<(usize, CompileControlError)>,
}
impl Control {
    fn trace(&self) -> Vec<u32> {
        self.trace.lock().unwrap().clone()
    }
}
impl PureCompileControl for Control {
    fn checkpoint(&self, phase: CompilePhase, units: u32) -> Result<(), CompileControlError> {
        assert_eq!(phase, CompilePhase::Validate);
        assert!(units <= 256);
        let mut trace = self.trace.lock().unwrap();
        let at = trace.len();
        if let Some((stop, _)) = self.refusal {
            assert!(at <= stop, "callback after type refusal");
        }
        trace.push(units);
        match self.refusal.clone() {
            Some((stop, cause)) if at == stop => Err(cause),
            _ => Ok(()),
        }
    }
}
#[derive(Clone, Copy)]
struct Caps {
    requests: usize,
    bytes: usize,
    work: usize,
}
const OPEN: Caps = Caps {
    requests: usize::MAX,
    bytes: usize::MAX,
    work: usize::MAX,
};
fn gate(facts: &ControlOwnedResourceFacts, caps: Caps) -> Result<(), CompileControlError> {
    if facts.allocation_requests_upper_bound > caps.requests
        || facts.allocation_request_bytes_upper_bound > caps.bytes
        || facts.cumulative_work_upper_bound > caps.work
    {
        Err(CompileControlError::ResourceExhausted)
    } else {
        Ok(())
    }
}
#[derive(Debug)]
struct Outcome {
    errors: Vec<ValidationError>,
    facts: ControlOwnedResourceFacts,
}
fn run(ty: &ValueType, caps: Caps, control: &Control) -> Result<Outcome, ControlResourceError> {
    let mut work = CompileCheckpoints::try_new(control, CompilePhase::Validate)?;
    let mut resources = ControlResourceCounter::default();
    let mut errors = ValidationContext::new();
    validate_result_type_in(
        ty,
        "types.actual",
        &mut errors,
        &mut resources,
        &mut |facts| gate(facts, caps),
        &mut work,
    )?;
    work.finish()?;
    Ok(Outcome {
        errors: errors.into_vec(),
        facts: resources.facts(),
    })
}
fn run_raw(
    root: &DataType,
    caps: Caps,
    control: &Control,
) -> Result<Outcome, ControlResourceError> {
    let mut work = CompileCheckpoints::try_new(control, CompilePhase::Validate)?;
    let mut resources = ControlResourceCounter::default();
    let mut errors = ValidationContext::new();
    validate_data_type_core(
        root,
        "types.actual",
        &mut errors,
        &mut CallerTypeValidation {
            resources: &mut resources,
            admit: &mut |facts| gate(facts, caps),
            work: &mut work,
        },
    )?;
    work.finish()?;
    Ok(Outcome {
        errors: errors.into_vec(),
        facts: resources.facts(),
    })
}
fn raw(root: &DataType) -> Outcome {
    run_raw(root, OPEN, &Control::default()).unwrap()
}
fn plain(ty: &ValueType) -> Vec<ValidationError> {
    let mut errors = ValidationContext::new();
    validate_value_type(ty, "types.actual", &mut errors);
    errors.into_vec()
}
fn assert_plain(ty: &ValueType, actual: &Outcome) {
    let errors = plain(ty);
    assert_eq!(actual.errors, errors);
}
fn wide(count: usize) -> ValueType {
    let fields: Vec<_> = (0..count)
        .map(|_| Arc::new(Field::new("", DataType::Int64, false)))
        .collect();
    ValueType::new(DataType::Struct(fields.into()), false)
}
fn metadata_field(reserved: usize, retained: usize) -> DataType {
    let mut metadata = HashMap::new();
    metadata.try_reserve(reserved).unwrap();
    for i in 0..reserved {
        metadata.insert(format!("k{i}"), "v".to_owned());
    }
    for i in retained..reserved {
        metadata.remove(&format!("k{i}"));
    }
    let field = Arc::new(Field::new("", DataType::Int64, false).with_metadata(metadata));
    DataType::List(field)
}

#[test]
fn type_cursor_accepts_wide_nodes_without_allocation_requests() {
    let primitive = raw(&DataType::Int64);
    assert_eq!(primitive.facts.allocation_requests_upper_bound, 0);
    assert_eq!(primitive.facts.allocation_request_bytes_upper_bound, 0);

    let width = 4096;
    let ty = wide(width);
    let out = raw(ty.data_type());
    assert!(out.errors.is_empty());
    assert_eq!(out.facts.allocation_requests_upper_bound, 0);
    assert_eq!(out.facts.allocation_request_bytes_upper_bound, 0);
}

#[test]
fn declaration_order_preserves_decimal_dictionary_and_negative_fixed_size_diagnostics() {
    let ty = DataType::Struct(
        vec![
            Arc::new(Field::new("", DataType::Decimal128(0, 0), false)),
            Arc::new(Field::new("", DataType::FixedSizeBinary(-1), false)),
        ]
        .into(),
    );
    assert!(
        ValueType::try_with_logical_type(ty.clone(), false, ValueLogicalType::Physical).is_err()
    );
    let out = raw(&ty);
    assert_eq!(
        out.errors.iter().map(|e| e.message()).collect::<Vec<_>>(),
        [
            "Arrow decimal precision/scale (0, 0) is outside 1..=38 and -38..=38",
            "Arrow fixed-size length -1 is negative",
        ]
    );
    assert_eq!(
        out.errors[0].category(),
        ValidationErrorCategory::StructuralInvariant
    );
    let dictionary = DataType::Dictionary(
        Box::new(DataType::Utf8),
        Box::new(DataType::FixedSizeBinary(-1)),
    );
    assert!(
        ValueType::try_with_logical_type(dictionary.clone(), false, ValueLogicalType::Physical)
            .is_err()
    );
    let out = raw(&dictionary);
    assert_eq!(out.errors.len(), 1);
    assert_eq!(out.errors[0].message(), "invalid Arrow dictionary key type");
    assert_eq!(
        out.errors[0].category(),
        ValidationErrorCategory::StructuralInvariant
    );
}

#[test]
fn discarded_hashmap_capacity_does_not_affect_arrow_metadata_walk() {
    let fresh = metadata_field(1, 1);
    let deleted = metadata_field(2048, 1);
    let original_metadata = match &deleted {
        DataType::List(field) => field.metadata(),
        _ => unreachable!(),
    };
    assert_eq!(original_metadata.len(), 1);
    let fresh = raw(&fresh);
    let out = raw(&deleted);
    assert!(out.errors.is_empty());
    assert_eq!(
        out.facts.allocation_requests_upper_bound,
        fresh.facts.allocation_requests_upper_bound
    );
    assert_eq!(
        out.facts.cumulative_work_upper_bound,
        fresh.facts.cumulative_work_upper_bound
    );
    assert_eq!(out.facts.allocation_requests_upper_bound, 0);
}

#[test]
fn typed_semantic_author_refuses_invalid_domains_and_does_not_read_metadata() {
    assert_eq!(
        ValueType::try_with_logical_type(DataType::Utf8, true, ValueLogicalType::Variant)
            .unwrap_err(),
        novarocks_scalar_types::ValueTypeError::InvalidLogicalCarrier(ValueLogicalType::Variant)
    );
    let field = Arc::new(
        Field::new("ignored-role", DataType::Int64, false).with_metadata(
            std::collections::HashMap::<String, String>::from([(
                novarocks_scalar_types::NR_LOGICAL_TYPE_KEY.to_owned(),
                "unknown".to_owned(),
            )]),
        ),
    );
    let nested = ValueType::new(DataType::List(field), false);
    let out = run(&nested, OPEN, &Control::default()).unwrap();
    assert_plain(&nested, &out);
    assert!(out.errors.is_empty());
    let DataType::List(field) = nested.data_type() else {
        unreachable!()
    };
    assert!(field.metadata().is_empty());
    let primitive = ValueType::new(DataType::Int64, false);
    let out = run(&primitive, OPEN, &Control::default()).unwrap();
    let carrier = raw(primitive.data_type());
    assert_eq!(
        out.facts.allocation_requests_upper_bound,
        carrier.facts.allocation_requests_upper_bound
    );
    assert_eq!(
        out.facts.cumulative_work_upper_bound - carrier.facts.cumulative_work_upper_bound,
        1
    );
}

#[test]
fn every_actual_small_success_and_ordinary_type_callback_preserves_three_causes() {
    for ty in [
        ValueType::new(DataType::Int64, false),
        ValueType::new(DataType::Decimal32(9, 0), false),
    ] {
        let good = Control::default();
        let result = run(&ty, OPEN, &good).unwrap();
        assert_plain(&ty, &result);
        let trace = good.trace();
        assert!(trace.len() > 1 && trace.iter().any(|u| *u > 0));
        for at in 0..trace.len() {
            for cause in CAUSES {
                let control = Control {
                    refusal: Some((at, cause.clone())),
                    ..Control::default()
                };
                assert!(
                    matches!(run(&ty,OPEN,&control), Err(ControlResourceError::Control(actual)) if actual==cause)
                );
                assert_eq!(control.trace(), trace[..=at]);
            }
        }
    }
}

#[test]
fn type_cursor_observes_work_without_allocation_admission() {
    let ty = wide(3);
    let control = Control::default();
    let facts = run(
        &ty,
        Caps {
            requests: 0,
            bytes: 0,
            ..OPEN
        },
        &control,
    )
    .unwrap()
    .facts;
    assert_eq!(facts.allocation_requests_upper_bound, 0);
    assert_eq!(facts.allocation_request_bytes_upper_bound, 0);
    assert!(facts.cumulative_work_upper_bound > 0);
    assert!(matches!(
        run(&ty, Caps { work: 0, ..OPEN }, &Control::default()),
        Err(ControlResourceError::Control(
            CompileControlError::ResourceExhausted
        ))
    ));
}

#[test]
fn metadata_observes_each_actual_entry_and_preserves_control() {
    let ty = metadata_field(320, 320);
    let good = Control::default();
    let out = run_raw(&ty, OPEN, &good).unwrap();
    assert!(out.errors.is_empty());
    let trace = good.trace();
    let quantum = trace.iter().position(|u| *u == 256).unwrap();
    for at in [0, quantum, trace.len() - 1] {
        for cause in CAUSES {
            let control = Control {
                refusal: Some((at, cause.clone())),
                ..Control::default()
            };
            assert!(matches!(run_raw(&ty,OPEN,&control),
            Err(ControlResourceError::Control(actual)) if actual==cause));
            assert_eq!(control.trace(), trace[..=at]);
        }
    }
}

#[test]
fn exact_work_replay_needs_the_original_work_capacity() {
    let ty = ValueType::new(DataType::Int64, false);
    let measured = run(&ty, OPEN, &Control::default()).unwrap();
    let f = measured.facts;
    let exact = Caps {
        requests: f.allocation_requests_upper_bound,
        bytes: f.allocation_request_bytes_upper_bound,
        work: f.cumulative_work_upper_bound,
    };
    let replay = run(&ty, exact, &Control::default()).unwrap();
    assert_eq!(replay.facts, f);
    assert!(matches!(
        run(
            &ty,
            Caps {
                work: exact.work - 1,
                ..exact
            },
            &Control::default()
        ),
        Err(ControlResourceError::Control(
            CompileControlError::ResourceExhausted
        ))
    ));
}

#[test]
fn field_and_semantic_work_observes_nested_types() {
    let ty = ValueType::new(
        DataType::Struct(
            vec![
                Arc::new(Field::new("a", DataType::Int64, false)),
                Arc::new(Field::new("b", DataType::Utf8, true)),
            ]
            .into(),
        ),
        false,
    );
    let out = run(&ty, OPEN, &Control::default()).unwrap();
    assert_plain(&ty, &out);
    assert!(out.errors.is_empty());
    assert!(out.facts.cumulative_work_upper_bound > 0);
}

fn map_type(layers: usize) -> DataType {
    let mut value = DataType::Int64;
    for _ in 0..layers {
        value = DataType::Map(
            Arc::new(Field::new(
                "entries",
                DataType::Struct(
                    vec![
                        Arc::new(Field::new("key", DataType::Int32, false)),
                        Arc::new(Field::new("value", value, false)),
                    ]
                    .into(),
                ),
                false,
            )),
            false,
        );
    }
    value
}

#[test]
fn typed_map_logical64_validates_all_levels_without_allocating() {
    let ty = ValueType::new(map_type(MAX_VALUE_TYPE_DEPTH - 1), false);
    let out = run(&ty, OPEN, &Control::default()).unwrap();
    assert!(out.errors.is_empty(), "{:?}", out.errors);
    assert_plain(&ty, &out);
    assert_eq!(out.facts.allocation_requests_upper_bound, 0);
}

#[test]
fn raw_plan_type_uses_logical_depth_for_map_scaffolding() {
    assert!(raw(&map_type(MAX_VALUE_TYPE_DEPTH - 1)).errors.is_empty());
    let over = raw(&map_type(MAX_VALUE_TYPE_DEPTH));
    assert_eq!(
        over.errors[0].category(),
        ValidationErrorCategory::UnsupportedCapability
    );
    assert_eq!(
        over.errors[0].message(),
        format!("Arrow data type exceeds the nesting depth limit of {MAX_VALUE_TYPE_DEPTH}")
    );
}

#[test]
fn raw_plan_type_accepts_wide_parameters_and_field_metadata() {
    let name = "n".repeat(1025);
    let key = "k".repeat(1025);
    let value = "v".repeat(65537);
    let zone = "z".repeat(1025);
    let source = DataType::Struct(
        vec![
            Arc::new(
                Field::new(
                    name.clone(),
                    DataType::Timestamp(TimeUnit::Microsecond, Some(zone.clone().into())),
                    true,
                )
                .with_metadata(HashMap::from([(key.clone(), value.clone())])),
            ),
            Arc::new(Field::new(
                "bin",
                DataType::FixedSizeBinary(1_048_577),
                false,
            )),
            Arc::new(Field::new(
                "list",
                DataType::FixedSizeList(
                    Arc::new(Field::new("item", DataType::Int64, false)),
                    1_048_577,
                ),
                true,
            )),
        ]
        .into(),
    );
    let out = raw(&source);
    assert!(out.errors.is_empty());
    assert_eq!(out.facts.allocation_requests_upper_bound, 0);
}

// Physical source admission precedes compilation for either float destination.
fn assert_decimal_source_out_of_range_scale() {
    for (source, max) in [
        (DataType::Decimal128(1, -127), 38),
        (DataType::Decimal256(1, -127), 76),
    ] {
        let out = raw(&source);
        assert_eq!(out.errors.len(), 1);
        assert_eq!(
            out.errors[0].category(),
            ValidationErrorCategory::StructuralInvariant
        );
        assert_eq!(
            out.errors[0].message(),
            format!(
                "Arrow decimal precision/scale (1, -127) is outside 1..={max} and -{max}..={max}"
            ),
        );
    }
}

#[test]
fn decimal_float_actual_physical_source_rejects_out_of_range_scale_before_compile() {
    assert_decimal_source_out_of_range_scale();
}

#[test]
fn decimal_float32_actual_physical_source_rejects_out_of_range_scale_before_compile() {
    assert_decimal_source_out_of_range_scale();
}
