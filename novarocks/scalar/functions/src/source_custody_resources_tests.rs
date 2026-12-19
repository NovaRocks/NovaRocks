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

//! Private request geometry, arithmetic and recursive model observations.
use crate::fixtures::requests::measured;
use crate::testkit::custody::Control;
use crate::*;
use arrow_array::{types::*, *};
use arrow_buffer::{Buffer, ScalarBuffer};
use arrow_schema::{DataType, Field, UnionFields};
use std::{alloc::Layout, sync::Arc};

#[test]
fn source_custody_resources_sparse_union_and_view_tables_have_independent_request_deltas() {
    let control = Control::default();
    let mut work = EvaluationCheckpoints::new(&control);
    let union = |id| -> ArrayRef {
        Arc::new(
            UnionArray::try_new(
                UnionFields::try_new([id], [Field::new("value", DataType::Int32, false)]).unwrap(),
                ScalarBuffer::from(vec![id]),
                None,
                vec![Arc::new(Int32Array::from(vec![42]))],
            )
            .unwrap(),
        )
    };
    let low = union(0);
    let high = union(127);
    let low = PreparedSourceCustody::<()>::prepare(&low, &mut work)
        .unwrap()
        .request_facts();
    let high = PreparedSourceCustody::<()>::prepare(&high, &mut work)
        .unwrap()
        .request_facts();
    // Arrow's T indexed header and M indexed result each request max_id+1 slots.
    assert_eq!(
        high.global().bytes() - low.global().bytes(),
        2 * 127 * size_of::<Option<ArrayRef>>()
    );
    assert_eq!(high.global().requests(), low.global().requests());
    let base = StringViewArray::from(vec!["x"]);
    let many: ArrayRef = Arc::new(
        StringViewArray::try_new(
            base.views().clone(),
            vec![Buffer::from_vec(Vec::<u8>::new()); 512],
            None,
        )
        .unwrap(),
    );
    let base: ArrayRef = Arc::new(base);
    let base = PreparedSourceCustody::<()>::prepare(&base, &mut work)
        .unwrap()
        .request_facts();
    let many = PreparedSourceCustody::<()>::prepare(&many, &mut work)
        .unwrap()
        .request_facts();
    assert!(many.global().bytes() > base.global().bytes());
    assert!(many.global().requests() > base.global().requests());
}

#[test]
fn source_custody_resources_flat_ipc_quote_uses_the_original_request_geometry() {
    let control = Control::default();
    let mut work = EvaluationCheckpoints::new(&control);
    let view = StringViewArray::from(vec![
        Some("a long value stored in an external buffer"),
        None,
    ]);
    let inline = StringViewArray::from(vec![Some("inline"), None]);
    let mut previous = None::<SourceCustodyRequestFacts>;
    for (view, extra) in [
        (&inline, 0),
        (&view, 0),
        (&view, 1),
        (&view, 4),
        (&view, 511),
    ] {
        let mut buffers = view.data_buffers().to_vec();
        buffers.resize(buffers.len() + extra, Buffer::from_vec(Vec::<u8>::new()));
        let count = buffers.len();
        let array: ArrayRef = Arc::new(
            StringViewArray::try_new(view.views().clone(), buffers, view.nulls().cloned()).unwrap(),
        );
        let actual = PreparedSourceCustody::<()>::prepare(&array, &mut work)
            .unwrap()
            .request_facts();
        let (quote, allocation) = measured(|| {
            SourceBackingOwner::<()>::flat_ipc_request_upper(array.data_type(), count, 0).unwrap()
        });
        assert_eq!(allocation, (0, 0, 0, 0));
        assert_eq!(quote, actual);
        let (tagged, allocation) = measured(|| {
            SourceBackingOwner::<()>::flat_ipc_request_upper(array.data_type(), count, 512).unwrap()
        });
        assert_eq!(allocation, (0, 0, 0, 0));
        assert_eq!(tagged.typed(), quote.typed());
        assert_eq!(
            quote.global().requests() - tagged.global().requests(),
            2 * (count + 2)
        );
        assert!(tagged.global_peak_upper() < quote.global_peak_upper());
        if let Some(previous) = previous {
            assert_eq!(quote.typed(), previous.typed());
            assert!(quote.global().bytes() > previous.global().bytes());
        }
        previous = Some(quote);
    }

    let dictionary: ArrayRef = Arc::new(
        DictionaryArray::<Int32Type>::try_new(
            Int32Array::from(vec![Some(0), None, Some(1)]),
            Arc::new(StringArray::from(vec![Some("word"), None])),
        )
        .unwrap(),
    );
    let actual = PreparedSourceCustody::<()>::prepare(&dictionary, &mut work)
        .unwrap()
        .request_facts();
    let (quote, allocation) = measured(|| {
        SourceBackingOwner::<()>::flat_ipc_request_upper(dictionary.data_type(), 0, 0).unwrap()
    });
    assert_eq!(allocation, (0, 0, 0, 0));
    assert_eq!(quote, actual);
    assert!(
        SourceBackingOwner::<()>::flat_ipc_request_upper(dictionary.data_type(), 1, 0).is_err()
    );
    assert!(SourceBackingOwner::<()>::flat_ipc_request_upper(&DataType::Int64, 0, 0).is_err());
    assert_eq!(
        SourceBackingOwner::<()>::flat_ipc_request_upper(&DataType::Utf8View, usize::MAX, 0),
        Err(KernelFailure::ResourceExhausted)
    );
}

#[test]
fn source_custody_resources_prefix_and_checked_arithmetic_preserve_typed_failures() {
    let prefix = source_custody_prefix_facts();
    assert_eq!(prefix.requests().bytes(), MAX_ROW_ERROR_MESSAGE_BYTES);
    assert_eq!(prefix.requests().requests(), 1);
    assert_eq!(prefix.failure_retained_upper(), MAX_ROW_ERROR_MESSAGE_BYTES);
    use crate::source_custody_resources::*;
    assert_eq!(
        SourceCustodyRequestFacts::owned(Layout::new::<u64>(), usize::MAX),
        Err(ScalarResourceError::Arithmetic)
    );
    assert_eq!(
        model_failure(ScalarResourceError::Arithmetic),
        KernelFailure::ResourceExhausted
    );
    assert_eq!(
        model_failure(ScalarResourceError::SourceModel("original model refusal")),
        crate::kernel_control::invalid("original model refusal")
    );
    assert_eq!(
        SourceCustodyRequestFacts::from_parts(
            SourceCustodyAllocationFacts::layout(
                Layout::from_size_align(isize::MAX as usize, 1).unwrap()
            ),
            SourceCustodyAllocationFacts::layout(
                Layout::from_size_align(isize::MAX as usize, 1).unwrap()
            )
        )
        .unwrap()
        .global()
        .bytes(),
        isize::MAX as usize
    );
}

#[test]
fn source_custody_resources_metadata_recursion_observes_the_borrowed_work_quantum() {
    use crate::source_custody_resources::{
        RequestSourceNode, RequestSummary, SourceNodeRole, SourceRequestPricing,
        summarize_source_node,
    };
    struct Cancel(std::sync::Mutex<Vec<u32>>);
    impl KernelEvaluationControl for Cancel {
        fn checkpoint(&self, units: u32) -> Result<(), KernelFailure> {
            self.0.lock().unwrap().push(units);
            Err(KernelFailure::Cancelled)
        }
        fn wait(&self, _: std::time::Duration) -> Result<(), KernelFailure> {
            panic!("no wait")
        }
    }
    let control = Cancel(std::sync::Mutex::new(Vec::new()));
    let mut work = EvaluationCheckpoints::new(&control);
    let mut data_type = DataType::Int64;
    for _ in 0..300 {
        data_type = DataType::Dictionary(Box::new(DataType::Int8), Box::new(data_type));
    }
    let pricing = SourceRequestPricing {
        group: Layout::new::<u64>(),
        custodian: Layout::new::<u64>(),
        bufferless: Layout::new::<u64>(),
    };
    let result = summarize_source_node(
        RequestSourceNode {
            data_type: &data_type,
            data_buffers: 1,
            child_count: 1,
            nulls: None,
            header_fields: 0,
            body: Some(Layout::new::<u64>()),
            role: SourceNodeRole::Rebox,
        },
        RequestSummary::empty(),
        &pricing,
        &mut work,
    );
    assert!(matches!(result, Err(KernelFailure::Cancelled)));
    assert_eq!(*control.0.lock().unwrap(), vec![MAX_UNOBSERVED_KERNEL_WORK]);
    // The latched first refusal also precedes a deliberately oversized table.
    let result = summarize_source_node(
        RequestSourceNode {
            data_type: &DataType::Int64,
            data_buffers: 1,
            child_count: 0,
            nulls: None,
            header_fields: 0,
            body: Some(Layout::new::<u64>()),
            role: SourceNodeRole::Rebox,
        },
        RequestSummary::empty(),
        &pricing,
        &mut work,
    );
    assert!(matches!(result, Err(KernelFailure::Cancelled)));
    let fresh_control = Control::default();
    let mut fresh = EvaluationCheckpoints::new(&fresh_control);
    let result = summarize_source_node(
        RequestSourceNode {
            data_type: &DataType::Int64,
            data_buffers: usize::MAX,
            child_count: 0,
            nulls: None,
            header_fields: 0,
            body: Some(Layout::new::<u64>()),
            role: SourceNodeRole::Rebox,
        },
        RequestSummary::empty(),
        &pricing,
        &mut fresh,
    );
    assert!(matches!(result, Err(KernelFailure::ResourceExhausted)));
}
