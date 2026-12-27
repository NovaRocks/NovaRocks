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

//! Inspect the private batch Arc and the exact allocation layout of its holder.
use super::*;
use crate::SlotId;
use crate::testkit::values::{BATCH_COMPILE_CHECKPOINTS, Control, input};
use arrow_array::Int64Array;
use arrow_schema::{DataType, Field, Schema};

#[test]
fn static_values_clone_shares_arrow_buffers_without_runtime_charge() {
    let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, false)]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::new(Int64Array::from(vec![1, 2, 3]))],
    )
    .unwrap();
    let layout = StaticLayout::try_new(schema, Arc::from([SlotId::new(7)])).unwrap();
    let values = StaticValues::try_new(batch, layout).unwrap();
    let cloned = values.clone();
    let (ValuesBacking::Batch(left), ValuesBacking::Batch(right)) =
        (&values.backing, &cloned.backing)
    else {
        panic!("constant values keep a batch")
    };
    assert!(Arc::ptr_eq(&left.0, &right.0));
    assert_eq!(values.retained_bytes(), cloned.retained_bytes());
}

#[test]
fn compile_values_observe_opaque_boundaries_preserving_backing_and_legacy_charge() {
    let (batch, layout) = input();
    let array = batch.column(0).clone();
    let schema = batch.schema();
    let legacy = StaticValues::try_new(batch.clone(), layout.clone()).unwrap();
    let creator_batch = batch.clone();
    let creator_layout = layout.clone();
    let control = Control::default();
    let actual = StaticValues::try_new_for_compile(batch, layout, &control).unwrap();
    assert!(Arc::ptr_eq(actual.batch().unwrap().column(0), &array));
    assert!(Arc::ptr_eq(&actual.batch().unwrap().schema(), &schema));
    assert_eq!(actual.retained_bytes(), legacy.retained_bytes());
    assert_eq!(actual.batch(), legacy.batch());
    assert!(actual.dynamic_cells().is_empty());
    assert_eq!(actual.num_rows(), 3);
    assert_eq!(
        control.calls.lock().unwrap().as_slice(),
        BATCH_COMPILE_CHECKPOINTS
    );

    // This explicit pure creator exposes the new operation itself. It is
    // not a grant: request observes the sole real Arc holder and the exact
    // control prefix before that allocation. The pure wrapper above uses
    // this same construction body and retains the original Arrow backing.
    let observed = Control::default();
    let mut requests = Vec::new();
    let mut request = |layout: Layout| {
        requests.push((layout, observed.calls.lock().unwrap().clone()));
        Ok::<_, std::convert::Infallible>(())
    };
    let mut opaque = |_: usize| Ok::<_, std::convert::Infallible>(());
    let mut creation =
        ValueSchemaCreation::new(ValueTypeStorageLifetime::pure(), &mut request, &mut opaque);
    let observed_values = StaticValues::try_new_with_creator(
        creator_batch,
        creator_layout,
        ValueTypeStorageLifetime::pure(),
        &mut creation,
        &observed,
    )
    .unwrap();
    assert_eq!(observed_values.batch(), actual.batch());
    assert_eq!(
        observed.calls.lock().unwrap().as_slice(),
        BATCH_COMPILE_CHECKPOINTS
    );
    assert_eq!(requests.len(), 1);
    assert_eq!(
        requests[0].0,
        arc_layout(Layout::new::<StaticValueBatchBacking>()).unwrap()
    );
    assert_eq!(requests[0].1.as_slice(), &BATCH_COMPILE_CHECKPOINTS[..6]);
}
