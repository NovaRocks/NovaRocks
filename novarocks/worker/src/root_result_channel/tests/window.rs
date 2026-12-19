// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

use super::*;
fn governed_channel(
    retained: u64,
    cap: u64,
) -> (
    Arc<RootResultChannel>,
    Arc<ResultRetainedBudget>,
    QueryMemoryBinding,
) {
    governed_channel_with_send(retained, cap, 0)
}

fn governed_channel_with_send(
    retained: u64,
    cap: u64,
    send_bytes: usize,
) -> (
    Arc<RootResultChannel>,
    Arc<ResultRetainedBudget>,
    QueryMemoryBinding,
) {
    let task = task();
    let execution = task.query_execution_id();
    let query_id = execution.query_id();
    let manager = novarocks_memory::LocalMemoryManager::for_worker(32 << 20, 0, cap).unwrap();
    let scope = manager
        .open_query(
            novarocks_memory::ExternalRef::new(query_id.high() as u64, query_id.low() as u64),
            None,
        )
        .unwrap()
        .open_memory_context(
            &Arc::new(novarocks_memory::AttemptMemoryLimit::new()),
            novarocks_memory::MemoryConsumer::Stage(task.stage_id().get()),
        )
        .unwrap();
    let binding = QueryMemoryBinding::for_worker_context(execution, &manager, scope).unwrap();
    let limits = WorkerResultRetainedLimits::try_new(retained as usize, retained as usize).unwrap();
    let budget = ResultRetainedBudget::new(limits.per_process());
    let channel = RootResultChannel::try_open_with_memory(
        RootResultWriteSpec {
            task,
            contract: Arc::new(RootOutputContract::new(RootProfileId::V1, facts())),
        },
        Arc::clone(&budget),
        limits,
        Arc::new(ExecutionHealth::default()),
        0,
        send_bytes,
        Some(&binding),
    )
    .unwrap();
    channel.mark_node_execution_owned().unwrap();
    (channel, budget, binding)
}

#[tokio::test]
async fn ack_retires_the_delivered_prefix_before_the_next_read_reports_the_limit() {
    use novarocks_execution_types::failure::{FailureProjection, memory_reason};
    use std::alloc::{GlobalAlloc, Layout, System};
    let (channel, budget, binding) = governed_channel(4 << 20, 8 << 20);
    let scope = binding.memory_context();
    publish(&channel, b"a", false);
    drop(channel.read(&read(&channel, Some(1), 0)).await.unwrap());
    let allocator = novarocks_memory::attribution::AttributingAllocator::new(System);
    let layout = Layout::from_size_align(8 << 20, 8).unwrap();
    let block = scope.run(|| unsafe { allocator.alloc(layout) }).unwrap();
    assert!(!block.is_null());
    unsafe { allocator.dealloc(block, layout) };
    let failure = scope.check_limit().unwrap_err();
    let writable = channel.writable_observable();
    let before = writable.generation();
    let reply = channel.read(&read(&channel, Some(2), 1)).await;
    assert!(matches!(reply, Err(RootChannelError::Execution(error))
            if error.failure_fact().reason() == memory_reason::EXCEEDED_LOCAL_MEMORY_LIMIT));
    assert_eq!(scope.check_limit(), Err(failure));
    assert_eq!(channel.snapshot().consumed_through, 1);
    assert_eq!(channel.snapshot().data_positions, 0);
    assert_ne!(writable.generation(), before);
    assert_eq!(budget.retained_bytes_for_test(), ROOT_FIXED_BYTES as usize);
    let ack = channel.read(&read(&channel, None, 1)).await.unwrap();
    assert_eq!(ack.reply().accepted_consumed, 1);
    assert_eq!(ack.reply().outcome, RootReadOutcome::AckOnly);
}

#[tokio::test]
async fn root_ack_accepts_send_metadata_after_its_attempt_reaches_the_limit() {
    use std::alloc::{GlobalAlloc, Layout, System};

    let send_bytes = 512;
    let (channel, _, binding) = governed_channel_with_send(4 << 20, 512, send_bytes);
    let scope = binding.memory_context();
    publish(&channel, b"a", false);
    let fetch = channel.begin_read(&read(&channel, Some(1), 0)).unwrap();
    // Offer sequence 1 without keeping a response alias.
    let delivery = fetch.read().await.unwrap();
    drop(delivery);
    let allocator = novarocks_memory::attribution::AttributingAllocator::new(System);
    let layout = Layout::from_size_align(512, 8).unwrap();
    let backing = scope.run(|| unsafe { allocator.alloc(layout) }).unwrap();
    assert!(!backing.is_null());
    let refusal = channel.accept_delivery();
    // SAFETY: the exact raw block was created by this allocator above.
    unsafe { allocator.dealloc(backing, layout) };
    assert!(matches!(
        refusal,
        Err(RootChannelError::Execution(error))
            if novarocks_execution_types::failure::FailureProjection::failure_fact(&error)
                .reason() == novarocks_execution_types::failure::memory_reason::EXCEEDED_LOCAL_MEMORY_LIMIT
    ));
    assert!(scope.check_limit().is_err());
    let admitted = channel.begin_read(&read(&channel, None, 1)).unwrap();
    let mut metadata = admitted.try_reserve_send_metadata(send_bytes).unwrap();
    assert_eq!(metadata.try_grow(1), Err(RootChannelError::SendGeometry));
    assert_eq!(scope.accounted_bytes(), 0);
    assert_eq!(admitted.apply_consumed().unwrap(), 1);
    assert_eq!(scope.accounted_bytes(), 0);
    drop(metadata);
    assert_eq!(
        channel
            .physical
            .send_metadata_holders
            .load(Ordering::Acquire),
        0
    );
}

#[tokio::test]
async fn governed_root_blocked_and_late_ack_keep_the_same_segment_position() {
    let fixed = crate::root_result_channel::ROOT_FIXED_BYTES;
    let segment = crate::root_result_channel::ROOT_SEGMENT_BACKING_BYTES;
    let envelope = fixed + segment;
    let (channel, budget, binding) = governed_channel(envelope, segment);
    let scope = binding.memory_context();
    // This target has no global attributing allocator. The position
    // must not manufacture a query charge for the builder or its aliases.
    assert_eq!(scope.accounted_bytes(), 0);
    publish(&channel, b"a", false);
    assert_eq!(scope.accounted_bytes(), 0);
    assert_eq!(budget.retained_bytes_for_test(), envelope as usize);
    let offered = channel.read(&read(&channel, Some(1), 0)).await.unwrap();
    let send_alias = data(&offered).body().clone();
    drop(offered);
    let admitted = channel.begin_read(&read(&channel, Some(2), 1)).unwrap();
    assert_eq!(admitted.apply_consumed().unwrap(), 1);
    assert!(channel.try_segment().unwrap().is_none());
    assert_eq!(scope.accounted_bytes(), 0);
    assert!(scope.check_limit().is_ok());

    channel.close(RootRetentionClose::NodeExecutionReleased);
    let late = admitted.read().await.unwrap();
    assert_eq!(late.reply().accepted_consumed, 1);
    drop(late);
    assert_eq!(budget.retained_bytes_for_test(), envelope as usize);
    assert_eq!(scope.accounted_bytes(), 0);
    drop(send_alias);
    assert_eq!(budget.retained_bytes_for_test(), fixed as usize);
    assert_eq!(scope.accounted_bytes(), 0);
    drop(channel);
    assert_eq!(budget.retained_bytes_for_test(), 0);
    assert_eq!(scope.accounted_bytes(), 0);
}

#[tokio::test]
async fn full_pool_does_not_block_the_original_root_window() {
    let fixed = ROOT_FIXED_BYTES;
    let segment = ROOT_SEGMENT_BACKING_BYTES;
    let (first, budget, binding) = governed_channel_with_send(fixed + segment, 32 << 20, 512);
    let spec = first.spec().clone();
    let limits = first.limits;
    first.close(RootRetentionClose::NodeExecutionReleased);
    drop(first);
    let task_scope = binding.memory_context();
    let pool = task_scope.query().pool();
    let mut held = task_scope.growth();
    held.set_bytes(32 << 20).unwrap();
    assert_eq!(pool.accounted_bytes(), 32 << 20);
    let peak = task_scope.peak_bytes();
    let channel = RootResultChannel::try_open_with_memory(
        spec,
        Arc::clone(&budget),
        limits,
        Arc::new(ExecutionHealth::default()),
        0,
        512,
        Some(&binding),
    )
    .expect("a full pool does not deny a retained window");
    channel.mark_node_execution_owned().unwrap();
    publish(&channel, b"a", false);
    let fetch = channel.begin_read(&read(&channel, Some(1), 0)).unwrap();
    let send = fetch.try_reserve_send_metadata(512).unwrap();
    let delivery = fetch.read().await.unwrap();
    let alias = data(&delivery).body().clone();
    drop((delivery, send));
    let ack = channel.begin_read(&read(&channel, None, 1)).unwrap();
    assert_eq!(ack.apply_consumed().unwrap(), 1);
    drop(ack);
    assert_eq!(pool.accounted_bytes(), 32 << 20);
    assert_eq!(task_scope.peak_bytes(), peak);
    channel.close(RootRetentionClose::NodeExecutionReleased);
    drop(channel);
    assert_eq!(budget.retained_bytes_for_test(), (fixed + segment) as usize);
    drop(alias);
    assert_eq!(budget.retained_bytes_for_test(), 0);
    drop(held);
    assert_eq!(pool.accounted_bytes(), 0);
    assert_eq!(pool.residual_bytes(), 0);
}

#[test]
fn governed_root_resource_refusal_leaves_the_original_credit_unpublished() {
    use novarocks_execution_types::failure::{FailureProjection, ResourceScope};

    let fixed = crate::root_result_channel::ROOT_FIXED_BYTES;
    let segment = crate::root_result_channel::ROOT_SEGMENT_BACKING_BYTES;
    let (channel, budget, binding) = governed_channel(fixed + segment, segment - 1);
    let scope = binding.memory_context();
    use std::alloc::{GlobalAlloc, Layout, System};
    let allocator = novarocks_memory::attribution::AttributingAllocator::new(System);
    let mut backing = None;
    let refusal = channel.try_segment_allocating(|_, capacity| {
        let layout = Layout::from_size_align(capacity, 1).unwrap();
        // SAFETY: this injected allocation uses the requested layout and
        // remains live until it is freed after the original refusal.
        let block = unsafe { allocator.alloc(layout) };
        assert!(!block.is_null());
        backing = Some((block, layout));
        Ok(())
    });
    let (block, layout) = backing.unwrap();
    assert_eq!(
        channel.memory_context().unwrap().accounted_bytes(),
        segment as i64
    );
    unsafe { allocator.dealloc(block, layout) };
    let error = match refusal {
        Err(error @ RootChannelError::Execution(_)) => error,
        _ => panic!("the real segment allocation must exceed the query limit"),
    };
    let resources = error.failure_fact().resource().unwrap();
    assert_eq!(resources.constraint_scope, Some(ResourceScope::Query));
    assert_eq!(resources.requested, Some(segment));
    assert_eq!(budget.retained_bytes_for_test(), fixed as usize);
    assert_eq!(scope.accounted_bytes(), 0);
    assert!(scope.check_limit().is_err());
    assert!(!channel.state.lock().unwrap().active_builder);
    assert_eq!(channel.physical.segments.load(Ordering::Acquire), 0);
}

#[test]
fn governed_root_retained_growth_refuses_finishing_and_end_before_visibility() {
    use novarocks_execution_types::failure::{FailureProjection, ResourceScope};
    use std::alloc::{GlobalAlloc, Layout, System};

    let fixed = crate::root_result_channel::ROOT_FIXED_BYTES;
    let (channel, budget, binding) = governed_channel(2 << 20, 128);
    let scope = binding.memory_context();
    let allocator = novarocks_memory::attribution::AttributingAllocator::new(System);
    let layout = Layout::from_size_align(512, 8).unwrap();
    let backing = scope.run(|| unsafe { allocator.alloc(layout) }).unwrap();
    assert!(!backing.is_null());
    let refusal = channel.request_finish();
    // The allocator was invoked with this identical layout and still
    // owns the pointer, whether publication accepted or refused it.
    unsafe { allocator.dealloc(backing, layout) };
    let error = refusal.unwrap_err();
    let resources = error.failure_fact().resource().unwrap();
    assert_eq!(resources.constraint_scope, Some(ResourceScope::Query));
    assert_eq!(
        resources.requested,
        Some(512 + novarocks_memory::attribution::ATTRIBUTION_TOKEN_BYTES as u64)
    );
    assert_eq!(resources.required_growth, None);
    assert_eq!(resources.live, None);
    assert_eq!(resources.committed, Some(0));
    assert_eq!(
        scope.peak_bytes(),
        512 + novarocks_memory::attribution::ATTRIBUTION_TOKEN_BYTES as u64
    );
    assert!(matches!(
        channel.producer_state(),
        RootProducerState::Accepting
    ));
    assert_eq!(channel.publish_end(), Err(RootChannelError::Producer));
    assert!(channel.snapshot().end_sequence.is_none());
    assert_eq!(budget.retained_bytes_for_test(), fixed as usize);
    assert_eq!(scope.accounted_bytes(), 0);
    assert!(scope.check_limit().is_err());
}

#[test]
fn ordinary_and_send_metadata_keep_separate_positions_through_growth() {
    let size = std::mem::size_of::<RootMetadataReservation>();
    let send_limit = size + 8;
    let (channel, budget, binding) = governed_channel_with_send(2 << 20, 1, send_limit);
    let initial = channel
        .physical
        .fixed_metadata_bytes
        .load(Ordering::Acquire);
    let counts = || {
        (
            channel
                .physical
                .fixed_metadata_bytes
                .load(Ordering::Acquire)
                - initial,
            channel
                .physical
                .fixed_metadata_holders
                .load(Ordering::Acquire),
            channel
                .physical
                .send_metadata_holders
                .load(Ordering::Acquire),
        )
    };
    let read = channel.begin_read(&read(&channel, None, 0)).unwrap();
    assert!(matches!(
        read.try_reserve_send_metadata(send_limit + 1),
        Err(RootChannelError::SendGeometry)
    ));
    assert_eq!(counts(), (0, 0, 0));
    let mut ordinary = channel.try_reserve_metadata(size).unwrap();
    let mut first = read.try_reserve_send_metadata(size).unwrap();
    let second = read.try_reserve_send_metadata(size).unwrap();
    assert_eq!(counts(), (3 * size, 3, 2));
    first.try_grow(8).unwrap();
    ordinary.try_grow(9).unwrap();
    assert_eq!(counts(), (3 * size + 17, 3, 2));
    drop(ordinary);
    assert_eq!(counts(), (2 * size + 8, 2, 2));
    assert_eq!(first.try_grow(1), Err(RootChannelError::SendGeometry));
    assert!(matches!(
        read.try_reserve_send_metadata(size),
        Err(RootChannelError::Capacity(_))
    ));
    assert_eq!(counts(), (2 * size + 8, 2, 2));
    drop(first);
    let replacement = read.try_reserve_send_metadata(size).unwrap();
    assert_eq!(counts(), (2 * size, 2, 2));
    drop((replacement, second));
    assert_eq!(counts(), (0, 0, 0));
    assert_eq!(budget.retained_bytes_for_test(), ROOT_FIXED_BYTES as usize);
    assert_eq!(binding.memory_context().accounted_bytes(), 0);
}

#[test]
fn opening_the_exact_metadata_layout_does_not_preallocate_future_sends() {
    let fixed = ROOT_FIXED_BYTES as usize;
    let limits = WorkerResultRetainedLimits::try_new(2 * fixed, 2 * fixed).unwrap();
    let budget = ResultRetainedBudget::new(limits.per_process());
    // Measure the visible base window with a real opened channel and no
    // variable schema. Do not derive this test's threshold from the quote.
    let (baseline, _) = channel(FrozenRootOutput::CountOnly);
    let core = baseline
        .try_ownership_snapshot()
        .unwrap()
        .unwrap()
        .metadata_bytes;
    drop(baseline);
    let over = RootResultChannel::try_open_with_memory(
        RootResultWriteSpec {
            task: task(),
            contract: Arc::new(RootOutputContract::new(RootProfileId::V1, facts())),
        },
        Arc::clone(&budget),
        limits,
        Arc::new(ExecutionHealth::default()),
        fixed - core + 1,
        fixed / 2,
        None,
    );
    assert!(matches!(over,Err(RootChannelError::Capacity(ref refusal))
        if refusal.resource_facts().requested == Some(fixed as u64 + 1)
        && refusal.resource_facts().limit == Some(fixed as u64)));
    assert_eq!(budget.retained_bytes_for_test(), 0);
    let channel = RootResultChannel::try_open_with_memory(
        RootResultWriteSpec {
            task: task(),
            contract: Arc::new(RootOutputContract::new(RootProfileId::V1, facts())),
        },
        Arc::clone(&budget),
        limits,
        Arc::new(ExecutionHealth::default()),
        fixed - core,
        fixed / 2,
        None,
    )
    .unwrap();
    assert_eq!(
        channel
            .physical
            .fixed_metadata_bytes
            .load(Ordering::Acquire),
        fixed
    );
    channel.mark_node_execution_owned().unwrap();
    let read = channel.begin_read(&read(&channel, None, 0)).unwrap();
    assert!(matches!(
        read.try_reserve_send_metadata(fixed / 2 + 1),
        Err(RootChannelError::SendGeometry)
    ));
    assert!(matches!(
        read.try_reserve_send_metadata(fixed / 2),
        Err(RootChannelError::Capacity(_))
    ));
    assert_eq!(
        channel
            .physical
            .send_metadata_holders
            .load(Ordering::Acquire),
        0
    );
}
