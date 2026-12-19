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

use arrow_array::{Array, StringViewArray};
use arrow_schema::DataType;
use novarocks_functions::{
    AggregateStateAllocator, EvaluationCheckpoints, KernelFailure,
    selected_copy::{
        ByteCopyValue, ByteViewOutputCharge, copy_owned_byte_rows_in, observe_byte_view_work,
    },
    testkit::{CallbackControl, CountingAllocator},
};
use novarocks_value_arrays::{ByteLayout, build::ValueBuilder};
use std::sync::Arc;

#[test]
fn abandoned_growth_is_settled_before_publishing_only_the_borrowed_region() {
    let control = CallbackControl::new(KernelFailure::Cancelled, 0);
    let payload = "x".repeat(128 * 1024);
    let source_account = Arc::new(CountingAllocator::new(usize::MAX));
    let source_host: Arc<dyn AggregateStateAllocator> = source_account.clone();
    let source = copy_owned_byte_rows_in(
        &DataType::Utf8,
        [ByteCopyValue::Text(&payload)].into_iter(),
        Some(&source_host),
        &control,
    )
    .unwrap();

    let output_account = Arc::new(CountingAllocator::new(usize::MAX));
    let output_host: Arc<dyn AggregateStateAllocator> = output_account.clone();
    let charge = ByteViewOutputCharge::new(Some(&output_host)).unwrap();
    let mut builder = ValueBuilder::new(ByteLayout::Utf8View).single_output();
    let mut work = EvaluationCheckpoints::new(&control);
    {
        let mut growth = |layout| charge.grow(layout);
        let mut observe = |units| observe_byte_view_work(&mut work, units);
        let mut draft = builder.begin_row();
        draft
            .write_str(&payload, &mut growth, &mut observe)
            .unwrap();
        draft.abort();
        assert!(output_account.outstanding() >= payload.len());
        builder
            .append_array_value(source.as_ref(), 0, &mut growth, &mut observe)
            .unwrap();
    }
    drop(source);
    assert!(source_account.outstanding() >= payload.len());
    let result = charge.finish(builder, &mut work).unwrap();
    assert!((1..payload.len()).contains(&output_account.outstanding()));
    let alias = result.slice(0, 1);
    drop(result);
    let view = alias.as_any().downcast_ref::<StringViewArray>().unwrap();
    assert_eq!(view.data_buffers().len(), 1);
    assert_eq!(view.value(0), payload);
    assert!(source_account.outstanding() >= payload.len());
    assert!(output_account.outstanding() > 0);
    drop(alias);
    assert_eq!(source_account.outstanding(), 0);
    assert_eq!(output_account.outstanding(), 0);
}
