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

//! Actual source Chunk lease handoff, separately from wrapping admission.
//! This probe covers one original input custody operation, not whole BY/MEM.
use super::*;
use crate::exec::operators::compiled_expression::RuntimeKernelControl;
#[cfg(test)]
use crate::runtime::layout_probe::LayoutProbe;
use novarocks_functions::{SourceBackingOwner, retain_source_backing};

fn owned_source(source_tracker: &Arc<LayoutProbe>) -> Chunk {
    let (program, batch) = source(
        &[
            vec![Some(1), Some(1), Some(4)],
            vec![Some(1), Some(2), Some(9)],
        ],
        false,
    );
    let mut source = chunk(&program, batch);
    source.attach_test_source(source_tracker);
    source
}

#[test]
fn by_window_source_custody_actual_chunk_charge_survives_last_buffer_loan() {
    let input_tracker = LayoutProbe::new("original input");
    let wrap_tracker = LayoutProbe::new("actual wrapping host");
    let original = owned_source(&input_tracker);
    let array = Arc::clone(original.record_batch().column(X));
    let stock = input_tracker.current();
    assert!(stock > 0);
    let mut control = RuntimeKernelControl::new(Arc::new(RuntimeErrorState::default()));
    control.observe_allocations(Arc::clone(&wrap_tracker));
    let host = control.allocator().unwrap();
    let source = SourceBackingOwner::try_from_owned(original, host, &control).unwrap();
    let result = retain_source_backing(array, &source, &control).unwrap();
    let data = result.to_data();
    let loan = data.buffers()[0].clone();
    assert_eq!(
        result
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .values()
            .as_ref(),
        &[4, 9]
    );
    drop(source);
    drop(result);
    drop(data);
    assert_eq!(
        input_tracker.current(),
        stock,
        "the original Chunk owner is still alive"
    );
    assert!(
        wrap_tracker.current() > 0,
        "real wrapper backing remains admitted"
    );
    drop(loan);
    assert_eq!(input_tracker.current(), 0);
    assert_eq!(wrap_tracker.current(), 0);
}

#[test]
fn by_window_source_custody_actual_metadata_refusal_drops_original_chunk_owner() {
    let input_tracker = LayoutProbe::new("original input");
    let wrap_tracker = LayoutProbe::new("refused wrapping");
    wrap_tracker.reject_above(1);
    let original = owned_source(&input_tracker);
    assert!(input_tracker.current() > 0);
    let mut control = RuntimeKernelControl::new(Arc::new(RuntimeErrorState::default()));
    control.observe_allocations(Arc::clone(&wrap_tracker));
    let host = control.allocator().unwrap();
    let cause = match SourceBackingOwner::try_from_owned(original, host, &control) {
        Ok(_) => panic!("actual metadata allocation must be refused"),
        Err(cause) => cause,
    };
    let fact = novarocks_failure_types::FailureProjection::failure_fact(&cause);
    assert_eq!(
        fact.class(),
        novarocks_failure_types::FailureClass::Resource
    );
    let resource = fact.resource().expect("the actual tracker capacity source");
    assert_eq!(resource.limit, Some(1));
    assert!(resource.requested.unwrap() > 1);
    assert!(resource.committed.unwrap() > 1);
    assert_eq!(input_tracker.current(), 0);
    assert_eq!(wrap_tracker.current(), 0);
}

#[path = "compiled_window_copy_entry_custody_tests.rs"]
mod copy_entry_custody_tests;
