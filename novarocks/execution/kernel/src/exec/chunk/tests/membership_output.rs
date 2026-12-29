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

use super::super::{Chunk, typed_fixture};
use crate::exec::operators::compiled_expression::RuntimeKernelControl;
use crate::exec::pipeline::operator::input_construction::try_runtime_input_construction_factory;
use crate::exec::pipeline::pipeline::representation_construction_profile;
use crate::runtime::{
    layout_probe::LayoutProbe,
    runtime_state::RuntimeErrorState,
    task::{ExecutionFailureCause, ExecutionResult},
    tracked_state_allocator::expression_allocation_host,
};
use arrow::{
    array::{BooleanArray, Int32Array, RecordBatch},
    datatypes::{DataType, Field, Schema},
};
use novarocks_functions::{FunctionValueType, KernelFailure};
use novarocks_local_program::SlotId;
use std::sync::Arc;

fn input(rows: usize, source: Option<&Arc<LayoutProbe>>) -> Chunk {
    let batch = RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new("key", DataType::Int32, false)])),
        vec![Arc::new(Int32Array::from_iter_values(0..rows as i32))],
    )
    .unwrap();
    let mut input = typed_fixture::chunk(
        batch,
        &[SlotId::new(1)],
        &[FunctionValueType::new(DataType::Int32, false)],
    );
    if let Some(tracker) = source {
        if rows == 0 {
            // An empty slice can still retain its nonempty source allocation.
            let source =
                crate::exec::pipeline::async_writer::tests::test_output(tracker, size_of::<i32>())
                    .into_shared_source();
            input
                .attach_connector_source_holds(Arc::new(vec![source]))
                .unwrap();
        } else {
            input.attach_test_source(tracker);
        }
    }
    input
}

fn apply(
    input: Chunk,
    mask: Vec<bool>,
    selected: usize,
    tracker: &Arc<LayoutProbe>,
) -> ExecutionResult<Option<Chunk>> {
    let state = Arc::new(RuntimeErrorState::default());
    let factory = try_runtime_input_construction_factory(
        representation_construction_profile().unwrap(),
        LayoutProbe::new("membership-output-construction"),
        Arc::clone(&state),
    )
    .unwrap();
    let owner = factory
        .begin_typed_construction(input.chunk_schema())
        .unwrap();
    input.filter_counted_scan_controlled(
        &BooleanArray::from(mask),
        selected,
        expression_allocation_host(tracker.clone()),
        &RuntimeKernelControl::new(state),
        owner.as_ref(),
    )
}

#[test]
fn counted_scan_checks_source_length_and_budget_before_returning_empty() {
    let tracker = LayoutProbe::new("membership-empty");
    for rows in [0, 65] {
        let result = apply(input(rows, Some(&tracker)), vec![false; rows], 0, &tracker);
        assert!(result.unwrap().is_none());
        assert_eq!(tracker.current(), 0);

        for (chunk, len) in [
            (input(rows, None), rows),
            (input(rows, Some(&tracker)), rows + 1),
        ] {
            let error = apply(chunk, vec![false; len], 0, &tracker).unwrap_err();
            assert!(matches!(
                error.cause(),
                ExecutionFailureCause::Kernel(KernelFailure::InvalidProgram(_))
            ));
        }
        assert_eq!(tracker.current(), 0);

        let limited = LayoutProbe::new("membership-output-limit");
        limited.reject_above(1);
        let error = apply(input(rows, Some(&tracker)), vec![false; rows], 0, &limited).unwrap_err();
        crate::runtime_filter::assert_real_tracker_capacity(&error, 1);
        assert_eq!(limited.current(), 0);
        assert_eq!(tracker.current(), 0);
    }
}

#[test]
fn counted_scan_keeps_original_authority_and_charges_filtered_aliases() {
    let tracker = LayoutProbe::new("membership-output");
    let source = input(65, Some(&tracker));
    let original = source.source_authority().owner_identity();
    let stock = tracker.current();
    let output = apply(source, vec![true; 65], 65, &tracker)
        .unwrap()
        .unwrap();
    assert_eq!(output.source_authority().owner_identity(), original);
    assert_eq!(tracker.current(), stock);

    let mut mask = vec![false; 65];
    mask[1] = true;
    mask[64] = true;
    let filtered = apply(output, mask, 2, &tracker).unwrap().unwrap();
    let column = Arc::clone(&filtered.columns()[0]);
    drop(filtered);
    assert!(tracker.current() > 0);
    let rows = column.as_any().downcast_ref::<Int32Array>().unwrap();
    assert_eq!(rows.values(), &[1, 64]);
    drop(column);
    assert_eq!(tracker.current(), 0);
}
