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
use crate::exec::chunk::typed_fixture;
use crate::runtime::task::exchange::test_receiver_creation_factory;
use arrow::array::{BinaryArray, Int64Array};
use novarocks_failure_types::{FailureClass, FailureProjection};
use novarocks_functions::{KernelEvaluationControl, KernelFailure};
use std::{
    sync::atomic::{AtomicUsize, Ordering},
    time::Duration,
};

struct Control {
    remaining: AtomicUsize,
}
impl Control {
    fn new(remaining: usize) -> Self {
        Self {
            remaining: AtomicUsize::new(remaining),
        }
    }
}
impl KernelEvaluationControl for Control {
    fn checkpoint(&self, _: u32) -> Result<(), KernelFailure> {
        self.remaining
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |remaining| {
                remaining.checked_sub(1)
            })
            .map(|_| ())
            .map_err(|_| KernelFailure::Cancelled)
    }

    fn wait(&self, _: Duration) -> Result<(), KernelFailure> {
        panic!("online unit never waits within the synchronous codec")
    }
}

#[test]
fn consumed_unit_observes_driver_cancellation_and_preserves_fixed_values() {
    let slot = SlotId::new(17);
    let chunk = typed_fixture::columns(
        &["fixed"],
        &[slot],
        &[FunctionValueType::new(DataType::Int64, true)],
        vec![Arc::new(Int64Array::from(vec![Some(10), None, Some(20)]))],
        3,
    );
    let factory = test_receiver_creation_factory();
    let schema = chunk.chunk_schema_ref();
    let recipe = prepare_recipe(&schema, &[slot], factory.as_ref()).unwrap();
    let control = Control::new(usize::MAX);
    let bytes = encode(&recipe, &chunk, factory.as_ref(), &control).unwrap();
    let wire = AlignedExchangeUnit::copy_from(&bytes, &recipe, None).unwrap();
    assert_eq!(wire.as_slice(), bytes);
    assert_ne!(wire.as_slice().as_ptr(), bytes.as_ptr());
    let cancelled = decode_aligned(
        &recipe,
        &wire,
        &schema,
        factory.as_ref(),
        &Control::new(4),
        None,
    )
    .unwrap_err();
    assert_eq!(cancelled.failure_fact().class(), FailureClass::Control);

    let decoded =
        decode_aligned(&recipe, &wire, &schema, factory.as_ref(), &control, None).unwrap();
    let column = decoded.chunk.record_batch().column(0);
    let values = column.as_any().downcast_ref::<Int64Array>().unwrap();
    assert_eq!(
        values.iter().collect::<Vec<_>>(),
        [Some(10), None, Some(20)]
    );
}

#[test]
fn aligned_unit_decodes_nonzero_rows_without_columns() {
    let factory = test_receiver_creation_factory();
    let input = typed_fixture::columns(&[], &[], &[], vec![], 3);
    let schema = input.chunk_schema_ref();
    let recipe = prepare_recipe(&schema, &[], factory.as_ref()).unwrap();
    let control = Control::new(usize::MAX);
    let bytes = encode(&recipe, &input, factory.as_ref(), &control).unwrap();
    let wire = AlignedExchangeUnit::copy_from(&bytes, &recipe, None).unwrap();
    let decoded =
        decode_aligned(&recipe, &wire, &schema, factory.as_ref(), &control, None).unwrap();
    assert_eq!(decoded.chunk.record_batch().num_columns(), 0);
    assert_eq!(decoded.chunk.record_batch().num_rows(), 3);
}

#[test]
fn independent_units_let_a_binary_value_slice_outlive_transport_and_decoding() {
    use std::sync::atomic::AtomicBool;

    struct Transport {
        bytes: Vec<u8>,
        exited: Arc<AtomicBool>,
    }
    impl AsRef<[u8]> for Transport {
        fn as_ref(&self) -> &[u8] {
            &self.bytes
        }
    }
    impl Drop for Transport {
        fn drop(&mut self) {
            self.exited.store(true, Ordering::Release);
        }
    }

    let slot = SlotId::new(1);
    let make_chunk = |value| {
        typed_fixture::columns(
            &["fragment"],
            &[slot],
            &[FunctionValueType::new(DataType::Binary, true)],
            vec![Arc::new(BinaryArray::from(vec![None, Some(value)]))],
            2,
        )
    };
    let first = make_chunk(&b"fragment one"[..]);
    let second = make_chunk(&b"another fragment"[..]);
    let schema = first.chunk_schema_ref();
    let factory = test_receiver_creation_factory();
    let recipe = prepare_recipe(&schema, &[slot], factory.as_ref()).unwrap();
    let control = Control::new(usize::MAX);
    let mut bytes = encode(&recipe, &first, factory.as_ref(), &control).unwrap();
    let split = bytes.len();
    let second_wire = encode(&recipe, &second, factory.as_ref(), &control).unwrap();
    bytes.extend_from_slice(&second_wire);
    let exited = Arc::new(AtomicBool::new(false));
    let body = bytes::Bytes::from_owner(Transport {
        bytes,
        exited: Arc::clone(&exited),
    });
    let first_wire = AlignedExchangeUnit::copy_from(&body[..split], &recipe, None).unwrap();
    let second_wire = AlignedExchangeUnit::copy_from(&body[split..], &recipe, None).unwrap();
    drop(body);
    assert!(exited.load(Ordering::Acquire));

    let decode = |wire| {
        decode_aligned(&recipe, wire, &schema, factory.as_ref(), &control, None)
            .unwrap()
            .chunk
    };
    let actual_first = decode(&first_wire);
    let actual_second = decode(&second_wire);
    assert_eq!(actual_first.record_batch(), first.record_batch());
    assert_eq!(actual_second.record_batch(), second.record_batch());
    let values = actual_second.columns()[0]
        .as_any()
        .downcast_ref::<BinaryArray>()
        .unwrap();
    let data = values.values();
    let wire_address = second_wire.as_slice().as_ptr().addr();
    let offset = data.as_ptr().addr() - wire_address;
    assert!(offset + data.len() <= second_wire.as_slice().len());
    let alias = data.slice(2);
    drop(actual_first);
    drop(first_wire);
    drop(actual_second);
    drop(second_wire);
    assert_eq!(alias.as_slice(), b"other fragment");
}

#[test]
fn wire_prepayment_refuses_atomically_and_cannot_cover_a_different_extent() {
    use crate::runtime::query_memory::QueryMemoryBinding;
    use novarocks_execution_types::{AttemptId, QueryExecutionId, QueryId};
    use novarocks_memory::{AuthorityConfig, CapacityError, ExternalRef, MemoryAuthority};
    use std::num::NonZeroU64;

    let mut config = AuthorityConfig::new(65_536, 65_536, 0);
    config.max_accounts = 4;
    config.max_active_owners = 4;
    config.metadata_budget_bytes = 16_384;
    let authority = Arc::new(MemoryAuthority::new(config).unwrap());
    let work = authority
        .create_governed_work(ExternalRef::NONE, NonZeroU64::new(4_096).unwrap())
        .unwrap();
    let execution = QueryExecutionId::new(QueryId::new(19, 7), AttemptId::new(1).unwrap()).unwrap();
    let binding = QueryMemoryBinding::try_new(execution, authority, work.clone()).unwrap();
    let chunk = typed_fixture::columns(&[], &[], &[], vec![], 1);
    let factory = test_receiver_creation_factory();
    let recipe = prepare_recipe(&chunk.chunk_schema_ref(), &[], factory.as_ref()).unwrap();
    let committed = work.work_committed_bytes();
    let refunded = work.work_refund_revision();
    assert!(matches!(
        AlignedWireFunding::request(&binding, &recipe, 4_096),
        Err(funding::ExchangeFundingUnavailable::Refused(
            CapacityError::QueryLimit(_)
        ))
    ));
    assert_eq!(work.work_committed_bytes(), committed);
    assert_eq!(work.work_refund_revision(), refunded);
    assert!(work.work_terminal_failure().is_none());

    let first = AlignedWireFunding::request(&binding, &recipe, 128).unwrap();
    assert!(AlignedExchangeUnit::copy_from(&[0; 127], &recipe, Some(first)).is_err());
    let second = AlignedWireFunding::request(&binding, &recipe, 128).unwrap();
    let bytes = [1; 128];
    let accepted = AlignedExchangeUnit::copy_from(&bytes, &recipe, Some(second)).unwrap();
    assert_eq!(accepted.as_slice(), bytes);
}
