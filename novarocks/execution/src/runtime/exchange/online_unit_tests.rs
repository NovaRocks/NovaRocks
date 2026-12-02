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
use arrow::array::{Int64Array, StringViewArray};
use novarocks_failure_contract::{FailureClass, FailureProjection};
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
    let wire = RetainedExchangeUnit::copy_from(&bytes, None).unwrap();
    // The received allocation is independent of the original protobuf body.
    assert_eq!(wire.as_slice(), bytes);
    assert_ne!(wire.as_slice().as_ptr(), bytes.as_ptr());
    let bound = recipe.fixed_decode_bound(bytes.len() as u64).unwrap();
    assert!(bound > bytes.len());
    assert!(recipe.fixed_decode_bound(bytes.len() as u64 + 512).unwrap() > bound);
    assert!(recipe.fixed_decode_bound(u64::MAX).is_none());
    let policy = novarocks_spi::connector::ENGINE_OUTPUT_POLICY;
    assert!(recipe.can_deliver_as_complete_chunk(bytes.len() as u64, policy));
    assert!(!recipe.can_deliver_as_complete_chunk(u64::MAX, policy));
    let low_byte_target = novarocks_spi::connector::ScanOutputPolicy {
        soft_target_new_column_bytes: 4,
        ..policy
    };
    assert!(!recipe.can_deliver_as_complete_chunk(bytes.len() as u64, low_byte_target));

    let cancelled = decode_retained(
        &recipe,
        &wire,
        &schema,
        factory.as_ref(),
        &Control::new(4),
        None,
        DecoderWork::default(),
    )
    .unwrap_err();
    assert_eq!(cancelled.failure_fact().class(), FailureClass::Control);

    let decoded = decode_retained(
        &recipe,
        &wire,
        &schema,
        factory.as_ref(),
        &control,
        None,
        DecoderWork::default(),
    )
    .unwrap();
    let column = decoded.chunk.record_batch().column(0);
    let values = column.as_any().downcast_ref::<Int64Array>().unwrap();
    assert_eq!(
        values.iter().collect::<Vec<_>>(),
        [Some(10), None, Some(20)]
    );
}

#[test]
fn fixed_decode_bound_excludes_variable_width_and_keeps_zero_column_rows() {
    let factory = test_receiver_creation_factory();
    let slot = SlotId::new(18);
    let strings = typed_fixture::columns(
        &["variable"],
        &[slot],
        &[FunctionValueType::new(DataType::Utf8View, true)],
        vec![Arc::new(StringViewArray::from(vec![
            Some("an out-of-line exchange value"),
            None,
        ]))],
        2,
    );
    let recipe = prepare_recipe(&strings.chunk_schema_ref(), &[slot], factory.as_ref()).unwrap();
    assert!(recipe.fixed_decode_bound(1_024).is_none());

    let empty = typed_fixture::columns(&[], &[], &[], vec![], 3);
    let schema = empty.chunk_schema_ref();
    let recipe = prepare_recipe(&schema, &[], factory.as_ref()).unwrap();
    let control = Control::new(usize::MAX);
    let bytes = encode(&recipe, &empty, factory.as_ref(), &control).unwrap();
    assert!(recipe.fixed_decode_bound(bytes.len() as u64).is_some());
    assert!(!recipe.can_deliver_as_complete_chunk(
        bytes.len() as u64,
        novarocks_spi::connector::ENGINE_OUTPUT_POLICY,
    ));
    let wire = RetainedExchangeUnit::copy_from(&bytes, None).unwrap();
    let decoded = decode_retained(
        &recipe,
        &wire,
        &schema,
        factory.as_ref(),
        &control,
        None,
        DecoderWork::default(),
    )
    .unwrap();
    assert_eq!(decoded.chunk.record_batch().num_columns(), 0);
    assert_eq!(decoded.chunk.record_batch().num_rows(), 3);
}

#[test]
fn paired_wire_funding_refuses_atomically_and_cannot_cross_units() {
    use crate::runtime::query_memory::QueryMemoryBinding;
    use novarocks_memory::{AuthorityConfig, CapacityError, ExternalRef, MemoryAuthority};
    use novarocks_types::identity::{AttemptId, QueryExecutionId, QueryId};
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
    let committed = work.work_committed_bytes();
    let refunded = work.work_refund_revision();

    let refused =
        ExchangeWireFunding::request_with_decode(&binding, 128, 4_096, Default::default());
    assert!(matches!(
        refused,
        Err(ExchangeFundingUnavailable::Refused(
            CapacityError::QueryLimit(_)
        ))
    ));
    assert_eq!(work.work_committed_bytes(), committed);
    assert_eq!(work.work_refund_revision(), refunded);
    assert!(work.work_terminal_failure().is_none());

    let bytes = [0_u8; 128];
    let (first_wire, first_decode) =
        ExchangeWireFunding::request_with_decode(&binding, 128, 512, Default::default()).unwrap();
    let (second_wire, second_decode) =
        ExchangeWireFunding::request_with_decode(&binding, 128, 512, Default::default()).unwrap();
    let first = RetainedExchangeUnit::copy_from(&bytes, Some(first_wire)).unwrap();
    let second = RetainedExchangeUnit::copy_from(&bytes, Some(second_wire)).unwrap();
    assert!(first.accepts_decode_funding(Some(&first_decode)));
    assert!(second.accepts_decode_funding(Some(&second_decode)));
    assert!(!first.accepts_decode_funding(None));
    assert!(!first.accepts_decode_funding(Some(&second_decode)));
    assert!(!second.accepts_decode_funding(Some(&first_decode)));
}
