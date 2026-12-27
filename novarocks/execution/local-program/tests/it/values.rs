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

use arrow_array::{ArrayRef, Int64Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema};
use novarocks_local_program::testkit::values::{BATCH_COMPILE_CHECKPOINTS, Control, input};
use novarocks_local_program::*;
use novarocks_scalar_types::{CompileControlError, CompilePhase, PureCompileControl};
use novarocks_scalar_types::{ValueSchemaCreation, ValueTypeStorageLifetime};
use std::{alloc::Layout, sync::Arc};

struct UninterruptedControl;
impl PureCompileControl for UninterruptedControl {
    fn checkpoint(&self, _: CompilePhase, _: u32) -> Result<(), CompileControlError> {
        Ok(())
    }
}
struct Hold(Arc<std::sync::atomic::AtomicUsize>);
impl novarocks_scalar_types::ValueTypeStorageHold for Hold {}
impl Drop for Hold {
    fn drop(&mut self) {
        self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    }
}
#[test]
fn independent_values_batch_preserves_original_and_new_creation_until_last_reference() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    let original_drops = Arc::new(AtomicUsize::new(0));
    let new_drops = Arc::new(AtomicUsize::new(0));
    let original = ValueTypeStorageLifetime::held(Arc::new(Hold(original_drops.clone())));
    let mut request = |_: Layout| Ok::<_, std::convert::Infallible>(());
    let mut opaque = |_: usize| Ok::<_, std::convert::Infallible>(());
    let mut creation = ValueSchemaCreation::new(
        ValueTypeStorageLifetime::held(Arc::new(Hold(new_drops.clone()))),
        &mut request,
        &mut opaque,
    );
    let (batch, layout) = input();
    let values = StaticValues::try_new_with_creator(
        batch,
        layout,
        original,
        &mut creation,
        &UninterruptedControl,
    )
    .unwrap();
    let projection = values.batch_projection().unwrap();
    let cloned = projection.clone();
    let pointer = values
        .batch()
        .unwrap()
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap()
        .values()
        .as_ptr();
    drop(values);
    drop(creation);
    drop(projection);
    assert_eq!(original_drops.load(Ordering::SeqCst), 0);
    assert_eq!(new_drops.load(Ordering::SeqCst), 0);
    assert_eq!(
        cloned
            .record_batch()
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .values()
            .as_ptr(),
        pointer
    );
    drop(cloned);
    assert_eq!(original_drops.load(Ordering::SeqCst), 1);
    assert_eq!(new_drops.load(Ordering::SeqCst), 1);
}
#[test]
fn values_creator_refusal_precedes_holder_and_tail_control() {
    struct StopAfterRequest(std::sync::atomic::AtomicBool);
    impl PureCompileControl for StopAfterRequest {
        fn checkpoint(&self, _: CompilePhase, _: u32) -> Result<(), CompileControlError> {
            if self.0.load(std::sync::atomic::Ordering::SeqCst) {
                Err(CompileControlError::Cancelled)
            } else {
                Ok(())
            }
        }
    }
    #[derive(Debug, Eq, PartialEq)]
    struct Refusal(u32);
    let control = StopAfterRequest(std::sync::atomic::AtomicBool::new(false));
    let mut request = |_: Layout| {
        control.0.store(true, std::sync::atomic::Ordering::SeqCst);
        Err(Refusal(41))
    };
    let mut opaque = |_: usize| Ok::<_, Refusal>(());
    let mut creation =
        ValueSchemaCreation::new(ValueTypeStorageLifetime::pure(), &mut request, &mut opaque);
    let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Utf8, false)]));
    let text = "x".repeat(17 * 1024 * 1024);
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![Arc::new(arrow_array::StringArray::from(vec![
            text.as_str(),
        ]))],
    )
    .unwrap();
    assert!(batch.get_array_memory_size() > 16 * 1024 * 1024);
    let layout = StaticLayout::try_new(schema, Arc::from([SlotId::new(7)])).unwrap();
    assert!(matches!(
        StaticValues::try_new_with_creator(
            batch,
            layout,
            ValueTypeStorageLifetime::pure(),
            &mut creation,
            &control
        ),
        Err(ValuesCreationFailure::Creator(Refusal(41)))
    ));
}

#[test]
fn static_values_rejects_layout_mismatch() {
    let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, false)]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::new(Int64Array::from(vec![1]))],
    )
    .unwrap();
    let layout = StaticLayout::try_new(
        Arc::new(Schema::new(vec![Field::new("v", DataType::Int32, false)])),
        Arc::from([SlotId::new(7)]),
    )
    .unwrap();
    assert!(matches!(
        StaticValues::try_new(batch, layout),
        Err(StaticValuesError::SchemaMismatch)
    ));
}
#[test]
fn compile_values_refuse_every_boundary_with_original_cause_and_no_recheck() {
    use std::error::Error;
    for cause in [
        CompileControlError::Cancelled,
        CompileControlError::DeadlineExceeded,
        CompileControlError::ResourceExhausted,
    ] {
        for call in 1..=BATCH_COMPILE_CHECKPOINTS.len() {
            let (batch, layout) = input();
            let control = Control {
                calls: Default::default(),
                refusal: Some((call, cause.clone())),
            };
            let error = StaticValues::try_new_for_compile(batch, layout, &control).unwrap_err();
            assert_eq!(error, ValuesCompileError::Control(cause.clone()));
            assert_eq!(
                error
                    .source()
                    .unwrap()
                    .downcast_ref::<CompileControlError>(),
                Some(&cause)
            );
            assert_eq!(control.calls.lock().unwrap().len(), call);
        }
    }
}
#[test]
fn compile_values_schema_error_observes_completion_before_returning_or_interrupting() {
    let (batch, _) = input();
    let layout = StaticLayout::try_new(
        Arc::new(Schema::new(vec![Field::new(
            "other",
            DataType::Int64,
            false,
        )])),
        Arc::from([SlotId::new(7)]),
    )
    .unwrap();
    let ordinary = Control::default();
    assert!(matches!(
        StaticValues::try_new_for_compile(batch.clone(), layout.clone(), &ordinary),
        Err(ValuesCompileError::Values(
            StaticValuesError::SchemaMismatch
        ))
    ));
    assert_eq!(*ordinary.calls.lock().unwrap(), vec![0, 0, 0, 0]);
    let control = Control {
        calls: Default::default(),
        refusal: Some((4, CompileControlError::DeadlineExceeded)),
    };
    assert!(matches!(
        StaticValues::try_new_for_compile(batch, layout, &control),
        Err(ValuesCompileError::Control(
            CompileControlError::DeadlineExceeded
        ))
    ));
    assert_eq!(*control.calls.lock().unwrap(), vec![0, 0, 0, 0]);
}

fn cell_layout() -> StaticLayout {
    StaticLayout::try_new(
        Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int64, false),
            Field::new("b", DataType::Int64, true),
        ])),
        Arc::from([SlotId::new(1), SlotId::new(2)]),
    )
    .unwrap()
}
fn cell(row: u32, column: u32, definition: usize) -> StaticValuesCell {
    StaticValuesCell {
        row,
        column,
        definition: crate::fixtures::root(0, definition as u32),
    }
}
fn int64(values: Vec<Option<i64>>) -> ArrayRef {
    Arc::new(Int64Array::from(values))
}
fn cells(
    constants: Vec<ArrayRef>,
    dynamic: Vec<StaticValuesCell>,
) -> Result<StaticValues, ValuesCompileError> {
    StaticValues::try_new_with_cells_for_compile(
        3,
        constants,
        dynamic,
        cell_layout(),
        &Control::default(),
    )
}

#[test]
fn cell_values_keep_only_constant_cells_and_row_major_dynamic_positions() {
    let first = int64(vec![Some(1), Some(2)]);
    let second = int64(vec![None, Some(7)]);
    let dynamic = vec![cell(0, 1, 4), cell(2, 0, 5)];
    let values = cells(vec![first.clone(), second.clone()], dynamic.clone()).unwrap();
    assert!(values.batch().is_none());
    assert_eq!(values.num_rows(), 3);
    assert_eq!(values.dynamic_cells(), dynamic.as_slice());
    let StaticValuesBacking::Cells {
        rows,
        constants,
        dynamic: actual,
    } = values.backing()
    else {
        panic!("dynamic values keep cell sources")
    };
    assert_eq!(rows, 3);
    assert!(Arc::ptr_eq(&constants[0], &first));
    assert!(Arc::ptr_eq(&constants[1], &second));
    assert_eq!(actual, dynamic.as_slice());
    assert_eq!(
        values.retained_bytes(),
        first.get_array_memory_size() + second.get_array_memory_size()
    );
    // A column whose every cell is dynamic keeps an empty constant array.
    let all_dynamic = cells(
        vec![int64(vec![]), int64(vec![Some(1), None, Some(3)])],
        vec![cell(0, 0, 1), cell(1, 0, 2), cell(2, 0, 3)],
    )
    .unwrap();
    assert_eq!(all_dynamic.dynamic_cells().len(), 3);
}

#[test]
fn cell_values_refuse_invalid_positions_coverage_and_carriers() {
    let valid = || vec![int64(vec![Some(1), Some(2)]), int64(vec![None, Some(7)])];
    let refused = |constants, dynamic| match cells(constants, dynamic) {
        Err(ValuesCompileError::Values(error)) => error,
        other => panic!("expected a structural refusal, got {other:?}"),
    };
    let all_constant = vec![
        int64(vec![Some(1), Some(2), Some(3)]),
        int64(vec![None, Some(7), None]),
    ];
    assert_eq!(
        refused(all_constant, vec![]),
        StaticValuesError::NoDynamicCell
    );
    for dynamic in [
        vec![cell(3, 0, 1), cell(3, 1, 2)],
        vec![cell(0, 2, 1), cell(2, 0, 2)],
    ] {
        assert_eq!(refused(valid(), dynamic), StaticValuesError::CellOutOfRange);
    }
    for dynamic in [
        vec![cell(0, 1, 4), cell(0, 1, 5)],
        vec![cell(2, 0, 5), cell(0, 1, 4)],
    ] {
        assert_eq!(refused(valid(), dynamic), StaticValuesError::CellOrder);
    }
    let dynamic = || vec![cell(0, 1, 4), cell(2, 0, 5)];
    assert_eq!(
        refused(
            vec![
                int64(vec![Some(1), Some(2), Some(3)]),
                int64(vec![None, Some(7)])
            ],
            dynamic()
        ),
        StaticValuesError::ColumnCoverage
    );
    assert_eq!(
        refused(vec![int64(vec![Some(1), Some(2)])], dynamic()),
        StaticValuesError::ColumnCoverage
    );
    let narrow: ArrayRef = Arc::new(arrow_array::Int32Array::from(vec![1, 2]));
    assert_eq!(
        refused(vec![narrow, int64(vec![None, Some(7)])], dynamic()),
        StaticValuesError::SchemaMismatch
    );
    // A NULL constant in a non-null column is not a valid backing value.
    assert_eq!(
        refused(
            vec![int64(vec![Some(1), None]), int64(vec![None, Some(7)])],
            dynamic()
        ),
        StaticValuesError::SchemaMismatch
    );
}

#[test]
fn cell_values_refuse_every_boundary_with_original_cause_and_no_recheck() {
    let constants = || vec![int64(vec![Some(1), Some(2)]), int64(vec![None, Some(7)])];
    let dynamic = || vec![cell(0, 1, 4), cell(2, 0, 5)];
    let baseline = Control::default();
    StaticValues::try_new_with_cells_for_compile(
        3,
        constants(),
        dynamic(),
        cell_layout(),
        &baseline,
    )
    .unwrap();
    let observed = baseline.calls.lock().unwrap().len();
    assert!(observed > 1);
    for cause in [
        CompileControlError::Cancelled,
        CompileControlError::DeadlineExceeded,
        CompileControlError::ResourceExhausted,
    ] {
        for call in 1..=observed {
            let control = Control {
                calls: Default::default(),
                refusal: Some((call, cause.clone())),
            };
            let error = StaticValues::try_new_with_cells_for_compile(
                3,
                constants(),
                dynamic(),
                cell_layout(),
                &control,
            )
            .unwrap_err();
            assert_eq!(error, ValuesCompileError::Control(cause.clone()));
            assert_eq!(control.calls.lock().unwrap().len(), call);
        }
    }
}
