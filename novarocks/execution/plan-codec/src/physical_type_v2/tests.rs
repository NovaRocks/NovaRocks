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

use super::*;
use crate::physical_type_v2::testkit::table::*;
use arrow::datatypes::DataType;
use arrow::datatypes::Field;
use novarocks_scalar_types::CompileCheckpoints;
use novarocks_scalar_types::CompileControlError;
use novarocks_scalar_types::CompilePhase;
use novarocks_scalar_types::FunctionValueType;
use std::sync::Arc;
use std::sync::Mutex;

#[test]
fn composing_value_clone_shares_the_actual_semantic_and_layout_holders() {
    let nested = Arc::new(Field::new("shared", DataType::Utf8, false));
    for carrier in [
        DataType::Int32,
        DataType::List(nested),
        DataType::Dictionary(Box::new(DataType::Int8), Box::new(DataType::Utf8)),
    ] {
        let original = FunctionValueType::new(carrier, true);
        let control = Control::default();
        let mut work = CompileCheckpoints::try_new(&control, CompilePhase::Decode).unwrap();
        let facts = preflight_value_type_clone(&original, &mut work).unwrap();
        assert_eq!(facts.allocation_requests_upper_bound(), 0);
        assert_eq!(facts.allocation_request_bytes_upper_bound(), 0);
        assert_eq!(facts.work_upper_bound(), 2);
        let cloned = clone_value_type_observed(&original, &mut work).unwrap();
        work.finish().unwrap();
        assert_eq!(cloned, original);
        assert!(std::ptr::eq(
            cloned.value_type().kind(),
            original.value_type().kind()
        ));
        assert!(std::ptr::eq(cloned.data_type(), original.data_type()));
        // One preflight inspection plus the two actual handle increments.
        assert_eq!(
            control
                .events
                .lock()
                .unwrap()
                .iter()
                .map(|(_, n)| *n as usize)
                .sum::<usize>(),
            3
        );
    }
}

#[test]
fn composing_value_clone_observes_each_original_dictionary_request_boundary() {
    fn run(control: &Control) -> Result<FunctionValueType, TypeCodecError> {
        let value = FunctionValueType::new(
            DataType::Dictionary(Box::new(DataType::Int8), Box::new(DataType::Utf8)),
            true,
        );
        let mut work = CompileCheckpoints::try_new(control, CompilePhase::Decode)?;
        let result = (|| {
            preflight_value_type_clone(&value, &mut work)?;
            clone_value_type_observed(&value, &mut work)
        })();
        finish(work, result)
    }
    let base = Control::default();
    run(&base).unwrap();
    let expected = base.events.lock().unwrap().clone();
    for cause in [
        CompileControlError::Cancelled,
        CompileControlError::DeadlineExceeded,
        CompileControlError::ResourceExhausted,
    ] {
        for at in 1..=expected.len() {
            let control = Control {
                fail: Some((at, cause.clone())),
                events: Mutex::default(),
            };
            assert!(matches!(run(&control), Err(TypeCodecError::Control(got)) if got==cause));
            assert_eq!(*control.events.lock().unwrap(), expected[..at]);
        }
    }
}

#[test]
fn schema_field_ports_use_actual_sparse_namespace_and_necessary_inline_floor() {
    let mut raw = sparse_list();
    raw.fields.push(f(u32::MAX, 0));
    let decoded = decode_type_table(&raw, limits(), &Control::default()).unwrap();
    assert_eq!(decoded.field_count(), 2);
    let independent_floor = std::mem::size_of::<DecodedTypeTable>()
        + 2 * (std::mem::size_of::<u32>() + std::mem::size_of::<Arc<Field>>());
    assert_eq!(
        decoded.necessary_fields_retained_floor().unwrap(),
        independent_floor
    );
    let control = Control::default();
    let mut work = CompileCheckpoints::try_new(&control, CompilePhase::Decode).unwrap();
    for id in [0, u32::MAX, 0] {
        let found = decoded.field_observed(id, &mut work).unwrap().unwrap();
        assert!(Arc::ptr_eq(found, decoded.field(id).unwrap()));
    }
    assert!(decoded.field_observed(1, &mut work).unwrap().is_none());
    work.finish().unwrap();
    let trace = control.events.lock().unwrap();
    assert_eq!(
        trace.iter().map(|(_, units)| *units).collect::<Vec<_>>(),
        [0, 0, 1, 0, 1, 0, 1, 0, 1, 0]
    );
}

#[test]
fn schema_field_lookup_preserves_every_actual_opaque_boundary_control_cause() {
    let decoded = decode_type_table(&sparse_list(), limits(), &Control::default()).unwrap();
    for cause in [
        CompileControlError::Cancelled,
        CompileControlError::DeadlineExceeded,
        CompileControlError::ResourceExhausted,
    ] {
        for at in [2, 3] {
            let control = Control {
                fail: Some((at, cause.clone())),
                ..Default::default()
            };
            let mut work = CompileCheckpoints::try_new(&control, CompilePhase::Decode).unwrap();
            assert!(
                matches!(decoded.field_observed(0, &mut work), Err(TypeCodecError::Control(actual)) if actual==cause)
            );
            assert!(matches!(work.finish(), Err(actual) if actual==cause));
            assert_eq!(control.events.lock().unwrap().len(), at);
        }
    }
}

#[test]
fn captured_original_root_lookup_keeps_sparse_identity_and_plain_control_trace() {
    let roots = [
        (
            u32::MAX,
            FunctionValueType::new(
                DataType::Dictionary(Box::new(DataType::Int8), Box::new(DataType::Int64)),
                true,
            ),
        ),
        (0, FunctionValueType::new(DataType::Int64, true)),
    ];
    let table = encode_type_table_sources(&roots, &[], limits(), &Control::default()).unwrap();
    for id in [0, u32::MAX, 3] {
        let plain = Control::default();
        let mut work = CompileCheckpoints::try_new(&plain, CompilePhase::LowerProgram).unwrap();
        let expected = table.value_type_observed(id, &mut work).unwrap();
        work.finish().unwrap();
        let control = Control::default();
        let mut work = CompileCheckpoints::try_new(&control, CompilePhase::LowerProgram).unwrap();
        let mut captured = None;
        let actual = table
            .value_type_captured::<TypeCodecError>(
                id,
                &mut |value, _| {
                    captured = Some(value);
                    Ok(())
                },
                &mut work,
            )
            .unwrap();
        work.finish().unwrap();
        let source = roots
            .iter()
            .find(|(candidate, _)| *candidate == id)
            .map(|(_, value)| value);
        assert!(match (actual, source) {
            (Some(actual), Some(source)) => std::ptr::eq(actual, source),
            (None, None) => true,
            _ => false,
        });
        assert!(match (actual, expected, captured) {
            (Some(a), Some(b), Some(c)) => std::ptr::eq(a, b) && std::ptr::eq(a, c),
            (None, None, None) => true,
            _ => false,
        });
        assert_eq!(
            *control.events.lock().unwrap(),
            *plain.events.lock().unwrap()
        );
    }
}

#[test]
fn captured_root_known_refusal_precedes_matched_completed_quantum() {
    let roots = [(
        u32::MAX,
        FunctionValueType::new(
            DataType::Dictionary(Box::new(DataType::Int8), Box::new(DataType::Int64)),
            true,
        ),
    )];
    let table = encode_type_table_sources(&roots, &[], limits(), &Control::default()).unwrap();
    for cause in [
        CompileControlError::Cancelled,
        CompileControlError::DeadlineExceeded,
        CompileControlError::ResourceExhausted,
    ] {
        let control = Control {
            fail: Some((2, cause.clone())),
            ..Control::default()
        };
        let mut work = CompileCheckpoints::try_new(&control, CompilePhase::LowerProgram).unwrap();
        // A pending caller seam, not synthetic completed type-comparison work.
        for _ in 0..255 {
            work.step().unwrap();
        }
        let result = table.value_type_captured::<TypeCodecError>(
            u32::MAX,
            &mut |value, _| {
                assert!(std::ptr::eq(value, &roots[0].1));
                Err(CompileControlError::ResourceExhausted.into())
            },
            &mut work,
        );
        assert!(matches!(
            result,
            Err(TypeCodecError::Control(
                CompileControlError::ResourceExhausted
            ))
        ));
        assert_eq!(
            *control.events.lock().unwrap(),
            [(CompilePhase::LowerProgram, 0)]
        );
        let control = Control {
            fail: Some((2, cause.clone())),
            ..Control::default()
        };
        let mut work = CompileCheckpoints::try_new(&control, CompilePhase::LowerProgram).unwrap();
        for _ in 0..255 {
            work.step().unwrap();
        }
        let missing = table.value_type_captured::<TypeCodecError>(
            0,
            &mut |_, _| panic!("unmatched root must not be captured"),
            &mut work,
        );
        assert!(matches!(missing, Err(TypeCodecError::Control(actual)) if actual == cause));
        assert_eq!(
            *control.events.lock().unwrap(),
            [
                (CompilePhase::LowerProgram, 0),
                (CompilePhase::LowerProgram, 256)
            ]
        );
    }
}

mod borrowed_sender;
mod constant_source;
mod fields;
mod graph;
mod node;
mod package_graph;
mod receiver;
pub(crate) mod sender;
mod source_fields;
mod sources;
mod typed_binding;
