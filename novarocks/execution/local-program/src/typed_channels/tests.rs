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

//! Inspect the private definition counter, canonical carrier comparison
//! and the last owner of the internal slot map.

use super::*;
use crate::testkit::typed_channels::*;
use arrow_schema::{DataType, Field};
use novarocks_scalar_types::MAX_CONTROL_USE_REFERENCES;

#[test]
fn channel_count_position_and_ordinal_preserve_their_own_boundaries() {
    use novarocks_failure_types::{FailureClass, FailureProjection};
    use std::error::Error;
    let mut count = usize::MAX - 1;
    add_count(&mut count, 1).unwrap();
    let error = add_count(&mut count, 1).unwrap_err();
    assert_eq!(count, usize::MAX);
    assert_eq!(error, ProgramChannelTypeError::CountOverflow);
    assert_eq!(output_position(usize::MAX - 1, 1).unwrap(), usize::MAX);
    let position = output_position(usize::MAX, 1).unwrap_err();
    assert_eq!(position, ProgramChannelTypeError::PositionOverflow);
    assert_ne!(position.failure_fact(), error.failure_fact());
    assert_eq!(ordinal_id(u32::MAX as usize).unwrap(), u32::MAX);
    if let Some(n) = (u32::MAX as usize).checked_add(1) {
        let failure = ordinal_id(n).unwrap_err();
        assert_eq!(failure.failure_fact().class(), FailureClass::Representation);
        assert_eq!(
            failure.failure_fact(),
            crate::checked_program_ordinal(n)
                .unwrap_err()
                .failure_fact()
        );
        assert!(
            failure
                .source()
                .unwrap()
                .source()
                .unwrap()
                .is::<std::num::TryFromIntError>()
        );
    }
}

#[test]
fn schema_channel_positions_are_independent_of_expression_uses() {
    // Actual schema width beyond the invocation budget remains legal. Each
    // entry is a channel position, not an expression use or selected call.
    let width = MAX_CONTROL_USE_REFERENCES + 1;
    let source = values_program(
        (0..width)
            .map(|ordinal| Field::new(format!("column_{ordinal}"), DataType::Null, true))
            .collect(),
    );
    let entries = (0..width)
        .map(|ordinal| {
            (
                site(
                    0,
                    ProgramChannelLayoutRole::NodeOutput,
                    u32::try_from(ordinal).unwrap(),
                ),
                FunctionValueType::new(DataType::Null, true),
            )
        })
        .collect();
    let typed = check_channels(source, entries, &Control::default()).unwrap();
    assert_eq!(typed.channels().len(), width);
    assert!(typed.fixture.calls.calls().is_empty());
}

// The supplied owner is lifetime-only. Its observer records actual public
// requests and locked opaque operation bounds, without manufacturing a grant.
struct CreationHold(Arc<std::sync::atomic::AtomicUsize>);
impl novarocks_scalar_types::ValueTypeStorageHold for CreationHold {}
impl Drop for CreationHold {
    fn drop(&mut self) {
        self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    }
}

fn creation_storage(drops: &Arc<std::sync::atomic::AtomicUsize>) -> ValueTypeStorageLifetime {
    ValueTypeStorageLifetime::held(Arc::new(CreationHold(drops.clone())))
}

#[test]
fn created_channel_maps_and_independent_type_clones_retain_only_their_actual_owners() {
    use novarocks_scalar_types::{ValueKind, ValueLayout, ValueTypeRef};
    let original_drops = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let new_drops = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let source_storage = creation_storage(&original_drops);
    let ty = FunctionValueType::try_from_value(
        ValueTypeRef::try_new(
            ValueKind::Scalar(DataType::Int64),
            false,
            source_storage.clone(),
        )
        .unwrap(),
        ValueLayout::try_new(&DataType::Int64, source_storage.clone()).unwrap(),
    )
    .unwrap();
    let source = writer(crate::testkit::relational::UnitInputs {
        catalog: &crate::testkit::rng_catalogue(&novarocks_numeric_functions::NumericFunctions),
        environment: novarocks_expression::EvaluationEnvironment {
            constants: &novarocks_constant_types::ConstantPools::empty(),
            parameters: &novarocks_scalar_types::SemanticParameters::try_new([]).unwrap(),
        },
    });
    let channels = writer_channels()
        .into_iter()
        .map(|(site, _)| (site, ty.clone()))
        .collect::<Vec<_>>();
    let expected = check_channels(source.clone(), channels.clone(), &Control::default()).unwrap();
    let mut request = |_: std::alloc::Layout| -> Result<(), CallerRefusal> { Ok(()) };
    let mut opaque = |_: usize| -> Result<(), CallerRefusal> { Ok(()) };
    let mut creation =
        ValueSchemaCreation::new(creation_storage(&new_drops), &mut request, &mut opaque);
    let checked =
        check_channels_created(source, channels, &mut creation, &Control::default()).unwrap();
    assert_eq!(checked.channels(), expected.channels());
    let independent_type = checked.channel_type(output(0)).unwrap().clone();
    let late_map = checked.slots.clone();
    drop(checked);
    drop(creation);
    drop(expected);
    drop(ty);
    drop(source_storage);
    assert_eq!(new_drops.load(std::sync::atomic::Ordering::SeqCst), 0);
    drop(late_map);
    assert_eq!(new_drops.load(std::sync::atomic::Ordering::SeqCst), 1);
    assert_eq!(original_drops.load(std::sync::atomic::Ordering::SeqCst), 0);
    assert_eq!(independent_type, i64_type(false));
    drop(independent_type);
    assert_eq!(original_drops.load(std::sync::atomic::Ordering::SeqCst), 1);
}

#[test]
fn canonical_map64_carrier_consistency_keeps_type_and_control_refusals() {
    let map = |mut data_type: DataType| {
        for _ in 1..64 {
            data_type = DataType::Map(
                Arc::new(Field::new(
                    "entries",
                    DataType::Struct(
                        vec![
                            Arc::new(Field::new("key", DataType::Int32, false)),
                            Arc::new(Field::new("value", data_type, false)),
                        ]
                        .into(),
                    ),
                    false,
                )),
                false,
            );
        }
        data_type
    };
    let left = map(DataType::Utf8);
    let right = map(DataType::LargeUtf8);
    let good = Control::default();
    let mut work = CompileCheckpoints::try_new(&good, CompilePhase::LowerProgram).unwrap();
    same_carrier(&left, &left, &mut work).unwrap();
    assert_eq!(
        same_carrier(&left, &right, &mut work),
        Err(ProgramChannelTypeError::TypeMismatch)
    );
    work.finish().unwrap();
    for cause in [
        CompileControlError::Cancelled,
        CompileControlError::DeadlineExceeded,
        CompileControlError::ResourceExhausted,
    ] {
        let control = Control {
            failure: Some((256, cause.clone())),
            ..Control::default()
        };
        let mut work = CompileCheckpoints::try_new(&control, CompilePhase::LowerProgram).unwrap();
        assert_eq!(
            same_carrier(&left, &left, &mut work),
            Err(ProgramChannelTypeError::Control(cause))
        );
    }
}
