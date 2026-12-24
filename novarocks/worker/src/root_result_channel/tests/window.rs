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
fn governed_channel(watermark: usize, cap: u64) -> (Arc<RootResultChannel>, QueryMemoryBinding) {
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
    let channel = RootResultChannel::try_open_with_memory(
        RootResultWriteSpec {
            task,
            contract: Arc::new(RootOutputContract::new(RootProfileId::V1, facts())),
        },
        watermark,
        Arc::new(ExecutionHealth::default()),
        Some(&binding),
    )
    .unwrap();
    channel.mark_node_execution_owned().unwrap();
    (channel, binding)
}

#[tokio::test]
async fn ack_retires_the_delivered_prefix_before_the_next_read_reports_the_limit() {
    use novarocks_execution_types::failure::{FailureProjection, memory_reason};
    use std::alloc::{GlobalAlloc, Layout, System};
    let (channel, binding) = governed_channel(4 << 20, 8 << 20);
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
    let ack = channel.read(&read(&channel, None, 1)).await.unwrap();
    assert_eq!(ack.reply().accepted_consumed, 1);
    assert_eq!(ack.reply().outcome, RootReadOutcome::AckOnly);
}

#[tokio::test]
async fn root_ack_uses_the_original_delivery_after_its_attempt_reaches_the_limit() {
    use std::alloc::{GlobalAlloc, Layout, System};

    let (channel, binding) = governed_channel(4 << 20, 512);
    let scope = binding.memory_context();
    publish(&channel, b"a", false);
    let fetch = channel
        .begin_read(&read(&channel, Some(1), 0), &RootDeliveries::default())
        .unwrap();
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
    let admitted = channel
        .begin_read(&read(&channel, None, 1), &RootDeliveries::default())
        .unwrap();
    assert_eq!(scope.accounted_bytes(), 0);
    assert_eq!(admitted.apply_consumed().unwrap(), 1);
    assert_eq!(scope.accounted_bytes(), 0);
    assert_eq!(channel.physical.deliveries.load(Ordering::Acquire), 1);
    drop(admitted);
    assert_eq!(channel.physical.deliveries.load(Ordering::Acquire), 0);
}

#[tokio::test]
async fn governed_root_blocked_and_late_ack_keep_the_same_segment_position() {
    let (channel, binding) = governed_channel(1, 1 << 20);
    let scope = binding.memory_context();
    // This target has no global attributing allocator. The position
    // must not manufacture a query charge for the builder or its aliases.
    assert_eq!(scope.accounted_bytes(), 0);
    publish(&channel, b"a", false);
    assert_eq!(scope.accounted_bytes(), 0);
    assert!(channel.try_segment().unwrap().is_none());
    let offered = channel.read(&read(&channel, Some(1), 0)).await.unwrap();
    let send_alias = data(&offered).body().clone();
    drop(offered);
    let admitted = channel
        .begin_read(&read(&channel, Some(2), 1), &RootDeliveries::default())
        .unwrap();
    assert_eq!(admitted.apply_consumed().unwrap(), 1);
    assert!(channel.try_segment().unwrap().is_some());
    assert!(scope.check_limit().is_ok());

    channel.close(RootRetentionClose::NodeExecutionReleased);
    let late = admitted.read().await.unwrap();
    assert_eq!(late.reply().accepted_consumed, 1);
    drop(late);
    assert_eq!(scope.accounted_bytes(), 0);
    drop(send_alias);
    assert_eq!(scope.accounted_bytes(), 0);
    drop(channel);
    assert_eq!(scope.accounted_bytes(), 0);
}

#[tokio::test]
async fn full_pool_does_not_block_the_original_root_window() {
    let (first, binding) = governed_channel(1, 32 << 20);
    let spec = first.spec().clone();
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
        1,
        Arc::new(ExecutionHealth::default()),
        Some(&binding),
    )
    .expect("a full pool does not deny a retained window");
    channel.mark_node_execution_owned().unwrap();
    publish(&channel, b"a", false);
    let fetch = channel
        .begin_read(&read(&channel, Some(1), 0), &RootDeliveries::default())
        .unwrap();
    let delivery = fetch.read().await.unwrap();
    let alias = data(&delivery).body().clone();
    drop(delivery);
    let ack = channel
        .begin_read(&read(&channel, None, 1), &RootDeliveries::default())
        .unwrap();
    assert_eq!(ack.apply_consumed().unwrap(), 1);
    drop(ack);
    assert_eq!(pool.accounted_bytes(), 32 << 20);
    assert_eq!(task_scope.peak_bytes(), peak);
    channel.close(RootRetentionClose::NodeExecutionReleased);
    drop(channel);
    drop(alias);
    drop(held);
    assert_eq!(pool.accounted_bytes(), 0);
    assert_eq!(pool.residual_bytes(), 0);
}

#[test]
fn governed_root_resource_refusal_leaves_the_original_segment_unpublished() {
    use novarocks_execution_types::failure::{FailureProjection, ResourceScope};

    let capacity = RootProfileV1::EMIT_BYTES_PER_TURN;
    let segment = (capacity + novarocks_memory::attribution::ATTRIBUTION_TOKEN_BYTES) as u64;
    let (channel, _binding) = governed_channel(1, segment - 1);
    let scope = channel.memory_context().unwrap();
    use std::alloc::{GlobalAlloc, Layout, System};
    let allocator = novarocks_memory::attribution::AttributingAllocator::new(System);
    let mut builder = channel.first_segment().unwrap();
    builder.output_at(0).unwrap()[0] = 1;
    let (block, layout) = scope
        .run(|| {
            let layout = Layout::from_size_align(capacity, 1).unwrap();
            // SAFETY: this injected allocation uses the requested layout and
            // remains live until it is freed after the original refusal.
            let block = unsafe { allocator.alloc(layout) };
            assert!(!block.is_null());
            (block, layout)
        })
        .unwrap();
    let refusal = channel.publish_segment(builder, 1, false);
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
    assert_eq!(channel.queue_snapshot().1, 0);
    assert_eq!(scope.accounted_bytes(), 0);
    assert!(scope.check_limit().is_err());
    assert!(!channel.state.lock().unwrap().active_builder);
    assert_eq!(channel.physical.segments.load(Ordering::Acquire), 0);
}

#[test]
fn governed_root_retained_growth_refuses_finishing_and_end_before_visibility() {
    use novarocks_execution_types::failure::{FailureProjection, ResourceScope};
    use std::alloc::{GlobalAlloc, Layout, System};

    let (channel, binding) = governed_channel(2 << 20, 128);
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
    assert_eq!(scope.accounted_bytes(), 0);
    assert!(scope.check_limit().is_err());
}

#[tokio::test]
async fn cumulative_ack_reopens_a_growing_queue_before_last_alias_exit() {
    let quantum = RootProfileV1::EMIT_BYTES_PER_TURN;
    let channel = with_watermark(facts(), 4 * quantum);
    channel.mark_node_execution_owned().unwrap();
    let mut capacity = 0;
    for byte in 1..=4 {
        let mut builder = channel.try_segment().unwrap().unwrap();
        builder.output_at(0).unwrap()[0] = byte;
        capacity += builder.capacity_bytes();
        channel.publish_segment(builder, 1, false).unwrap();
        assert_eq!(channel.queued_bytes(), capacity);
    }
    assert!(channel.try_segment().unwrap().is_none());
    let first = channel.read(&read(&channel, Some(1), 0)).await.unwrap();
    for wanted in 2..=4 {
        let item = channel
            .read(&read(&channel, Some(wanted), 0))
            .await
            .unwrap();
        assert_eq!(&data(&item).body()[..], &[wanted as u8]);
    }
    let missing = RootResultRead::try_new(
        channel.spec.task,
        channel.spec.contract.profile(),
        channel.spec.contract.kind(),
        NonZeroU64::new(5),
        0,
        Duration::from_secs(1),
    )
    .unwrap();
    let immediate = tokio::time::timeout(Duration::from_millis(100), channel.read(&missing))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(immediate.reply().outcome, RootReadOutcome::NotReady);
    drop(immediate);
    let ack = channel
        .begin_read(&read(&channel, None, 3), &RootDeliveries::default())
        .unwrap();
    assert_eq!(ack.apply_consumed().unwrap(), 3);
    assert_eq!(ack.apply_consumed().unwrap(), 3);
    assert_eq!(channel.queued_bytes(), quantum);
    assert_eq!(channel.snapshot().data_positions, 1);
    assert_eq!(channel.physical.segments.load(Ordering::Acquire), 2);
    assert_eq!(&data(&first).body()[..], &[1]);
    drop(ack);
    let mut builder = channel.try_segment().unwrap().unwrap();
    builder.output_at(0).unwrap().fill(5);
    builder.output_at(quantum).unwrap()[0] = 6;
    let actual = builder.capacity_bytes();
    let mut waiting = Box::pin(channel.read(&missing));
    std::future::poll_fn(|cx| {
        assert!(std::future::Future::poll(waiting.as_mut(), cx).is_pending());
        std::task::Poll::Ready(())
    })
    .await;
    channel
        .publish_segment(builder, quantum + 1, false)
        .unwrap();
    let last = waiting.await.unwrap();
    assert_eq!(data(&last).body()[quantum], 6);
    assert_eq!(channel.queued_bytes(), quantum + actual);
    drop((first, last));
    channel.close(RootRetentionClose::NodeExecutionReleased);
    assert!(channel.physical_idle());
}
