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

//! Finishing: the mapper, the seal and the released inventory.

use super::*;
use crate::runtime::layout_probe::LayoutReceipt;

#[test]
fn task_writer_checks_original_pooled_backing_before_connector_seals() {
    use novarocks_connector_api::connector::write_stack::ConnectorPreparedWriterFinish;
    use novarocks_failure_types::FailureProjection;
    use novarocks_memory::attribution::{ATTRIBUTION_TOKEN_BYTES, AttributingAllocator};
    use novarocks_memory::{AttemptMemoryLimit, ExternalRef, LocalMemoryManager, MemoryConsumer};
    use std::alloc::{GlobalAlloc, Layout, System};
    use std::ptr::NonNull;
    use std::sync::atomic::AtomicU64;

    struct Backing {
        allocator: Arc<AttributingAllocator<System>>,
        pointer: NonNull<u8>,
        layout: Layout,
    }
    // SAFETY: Backing uniquely owns the original block. It exposes no
    // reference to those bytes and releases them once from any thread.
    unsafe impl Send for Backing {}
    impl Backing {
        fn new(allocator: Arc<AttributingAllocator<System>>, layout: Layout) -> Self {
            // SAFETY: the exact valid Layout is retained until release.
            let pointer = NonNull::new(unsafe { allocator.alloc(layout) }).unwrap();
            Self {
                allocator,
                pointer,
                layout,
            }
        }

        fn grow(&mut self) {
            let new_layout =
                Layout::from_size_align(2 * self.layout.size(), self.layout.align()).unwrap();
            // SAFETY: the previous block is still uniquely owned. A
            // successful realloc replaces the pointer and exact layout.
            let grown = unsafe {
                self.allocator
                    .realloc(self.pointer.as_ptr(), self.layout, new_layout.size())
            };
            self.pointer = NonNull::new(grown).unwrap();
            self.layout = new_layout;
        }
    }
    impl Drop for Backing {
        fn drop(&mut self) {
            // SAFETY: this exactly matches the successful allocation.
            unsafe { self.allocator.dealloc(self.pointer.as_ptr(), self.layout) };
        }
    }

    #[derive(Default)]
    struct Events {
        prepared: AtomicUsize,
        mapped: AtomicUsize,
        sealed: AtomicUsize,
        observed: AtomicUsize,
        aborted: AtomicUsize,
        encoded_live_bytes: AtomicU64,
    }
    struct Writer {
        events: Arc<Events>,
        allocator: Arc<AttributingAllocator<System>>,
        layout: Layout,
        backing: Option<Backing>,
        fragments: Vec<ConnectorCommitFragment>,
    }
    struct Prepared<'a>(&'a mut Writer);
    impl ConnectorPreparedWriterFinish for Prepared<'_> {
        fn fragments(&self) -> &[ConnectorCommitFragment] {
            &self.0.fragments
        }
        fn seal(self: Box<Self>) -> Vec<ConnectorCommitFragment> {
            let writer = self.0;
            assert_eq!(
                writer.events.encoded_live_bytes.load(Ordering::SeqCst),
                writer.allocator.snapshot().live_bytes
            );
            assert_eq!(writer.events.mapped.load(Ordering::SeqCst), 1);
            assert_eq!(writer.events.sealed.fetch_add(1, Ordering::SeqCst), 0);
            std::mem::take(&mut writer.fragments)
        }
    }
    #[async_trait::async_trait]
    impl ConnectorBatchWriter for Writer {
        async fn append(&mut self, batch: RecordBatch) -> Result<(), ConnectorError> {
            assert_eq!(batch.num_rows(), 1);
            assert!(self.backing.is_none());
            self.backing = Some(Backing::new(self.allocator.clone(), self.layout));
            Ok(())
        }
        async fn finish(&mut self) -> Result<Vec<ConnectorCommitFragment>, ConnectorError> {
            panic!("a governed writer cannot use the legacy seal path")
        }
        async fn prepare_finish(
            &mut self,
        ) -> Result<Box<dyn ConnectorPreparedWriterFinish + '_>, ConnectorError> {
            let backing = self
                .backing
                .as_mut()
                .expect("original retained Append backing");
            assert_eq!(
                self.allocator.snapshot().live_bytes,
                (self.layout.size() + ATTRIBUTION_TOKEN_BYTES) as u64
            );
            backing.grow();
            self.fragments.push(
                crate::exec::operators::table_writer::tests::commit_fragment(
                    b"original fragment".to_vec(),
                ),
            );
            self.events.prepared.fetch_add(1, Ordering::SeqCst);
            Ok(Box::new(Prepared(self)))
        }
        fn observe_sealed_finish(&self, fragments: usize) {
            assert_eq!(fragments, 1);
            assert_eq!(self.events.sealed.load(Ordering::SeqCst), 1);
            self.events.observed.fetch_add(1, Ordering::SeqCst);
        }
        async fn abort(&mut self) -> Result<(), ConnectorError> {
            assert_eq!(self.events.sealed.load(Ordering::SeqCst), 0);
            assert_eq!(self.fragments.len(), 1);
            self.fragments.clear();
            self.backing.take().expect("original unsealed backing");
            self.events.aborted.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
    }
    struct Connector {
        catalog: CatalogHandle,
        writer: Mutex<Option<Writer>>,
    }
    #[async_trait::async_trait]
    impl ConnectorWriteExecution for Connector {
        fn catalog_handle(&self) -> &CatalogHandle {
            &self.catalog
        }
        async fn open_writer(
            &self,
            _: ConnectorOpenWriterRequest,
        ) -> Result<Box<dyn ConnectorBatchWriter>, ConnectorError> {
            Ok(Box::new(self.writer.lock().unwrap().take().unwrap()))
        }
    }

    let layout = Layout::from_size_align(1024, 8).unwrap();
    let charge = (layout.size() + ATTRIBUTION_TOKEN_BYTES) as u64;
    for (limit, accepted) in [(4 * charge, true), (2 * charge + charge / 2, false)] {
        let runtime = runtime();
        let manager = LocalMemoryManager::for_worker(1 << 20, 0, limit).unwrap();
        let query = manager.open_query(ExternalRef::new(65, 3), None).unwrap();
        let scope = query
            .open_memory_context(
                &Arc::new(AttemptMemoryLimit::new()),
                MemoryConsumer::Stage(4),
            )
            .unwrap();
        let allocated = Arc::new(AttributingAllocator::new(System));
        let events = Arc::new(Events::default());
        let connector = Arc::new(Connector {
            catalog: catalog_handle(),
            writer: Mutex::new(Some(Writer {
                events: events.clone(),
                allocator: allocated.clone(),
                layout,
                backing: None,
                fragments: Vec::new(),
            })),
        });
        let mapper_events = events.clone();
        let mapper_allocator = allocated.clone();
        let mut owner = AsyncWriterOwner::new_dormant(
            connector,
            request(),
            AsyncWriterQueueConfig::default(),
            Box::new(move |rows, fragments| {
                assert_eq!((rows, fragments.len()), (1, 1));
                assert_eq!(mapper_events.prepared.load(Ordering::SeqCst), 1);
                assert_eq!(mapper_events.sealed.load(Ordering::SeqCst), 0);
                mapper_events.mapped.fetch_add(1, Ordering::SeqCst);
                let encoded = Backing::new(mapper_allocator.clone(), layout);
                mapper_events
                    .encoded_live_bytes
                    .store(mapper_allocator.snapshot().live_bytes, Ordering::SeqCst);
                Ok(encoded)
            }),
        );
        let signal = Arc::new(RuntimeErrorState::default());
        owner
            .bind_with_delivery(
                runtime.services().sink_io().clone(),
                signal.clone(),
                None,
                Some(&scope),
            )
            .unwrap();
        owner.enqueue(batch(1), layout.size()).unwrap();
        owner.request_finish().unwrap();
        wait_until(|| owner.actor_exited());
        assert!(owner.is_done());
        assert_eq!(events.mapped.load(Ordering::SeqCst), 1);
        assert_eq!(events.sealed.load(Ordering::SeqCst), usize::from(accepted));
        assert_eq!(
            events.observed.load(Ordering::SeqCst),
            usize::from(accepted)
        );
        assert_eq!(
            events.aborted.load(Ordering::SeqCst),
            usize::from(!accepted)
        );
        if accepted {
            let output = owner.take_output().expect("authorized encoded backing");
            assert!(signal.error().is_none());
            drop(output);
        } else {
            assert!(owner.take_output().is_none());
            let refusal = scope.check_limit().unwrap_err();
            assert_eq!(refusal.limit_bytes, limit);
            assert_eq!(
                i128::from(refusal.allocated_bytes) + i128::from(refusal.delta_bytes),
                i128::from(events.encoded_live_bytes.load(Ordering::SeqCst))
            );
            assert_eq!(
                signal.error().unwrap().failure_fact(),
                novarocks_memory_failure::ExceededMemoryLimitFailure(refusal).failure_fact()
            );
        }
        assert_eq!(query.accounted_bytes(), 0);
        assert_eq!(allocated.snapshot().live_bytes, 0);
    }
}

#[test]
fn cancellation_during_finish_retains_exit_and_never_publishes_success() {
    struct FinishExecution {
        catalog: CatalogHandle,
        started: Arc<AtomicBool>,
        gate: Arc<Notify>,
        aborted: Arc<AtomicUsize>,
    }
    struct FinishWriter {
        started: Arc<AtomicBool>,
        gate: Arc<Notify>,
        aborted: Arc<AtomicUsize>,
    }
    #[async_trait::async_trait]
    impl ConnectorWriteExecution for FinishExecution {
        fn catalog_handle(&self) -> &CatalogHandle {
            &self.catalog
        }
        async fn open_writer(
            &self,
            _: ConnectorOpenWriterRequest,
        ) -> Result<Box<dyn ConnectorBatchWriter>, ConnectorError> {
            Ok(Box::new(FinishWriter {
                started: Arc::clone(&self.started),
                gate: Arc::clone(&self.gate),
                aborted: Arc::clone(&self.aborted),
            }))
        }
    }
    #[async_trait::async_trait]
    impl ConnectorBatchWriter for FinishWriter {
        async fn append(&mut self, _: RecordBatch) -> Result<(), ConnectorError> {
            Ok(())
        }
        async fn finish(&mut self) -> Result<Vec<ConnectorCommitFragment>, ConnectorError> {
            self.started.store(true, Ordering::Release);
            self.gate.notified().await;
            Ok(Vec::new())
        }
        async fn abort(&mut self) -> Result<(), ConnectorError> {
            self.aborted.fetch_add(1, Ordering::Relaxed);
            Ok(())
        }
    }
    let runtime = runtime();
    let error = Arc::new(RuntimeErrorState::default());
    let started = Arc::new(AtomicBool::new(false));
    let gate = Arc::new(Notify::new());
    let aborted = Arc::new(AtomicUsize::new(0));
    let mut owner = AsyncWriterOwner::new(
        Arc::new(FinishExecution {
            catalog: catalog_handle(),
            started: Arc::clone(&started),
            gate: Arc::clone(&gate),
            aborted: Arc::clone(&aborted),
        }),
        request(),
        AsyncWriterQueueConfig::default(),
        Box::new(|rows, _| Ok(rows)),
    );
    owner
        .bind(
            runtime.services().sink_io().clone(),
            Arc::clone(&error),
            None,
        )
        .unwrap();
    owner.request_finish().unwrap();
    wait_until(|| started.load(Ordering::Acquire));
    owner.request_abort();
    assert!(!owner.is_done());
    assert!(!owner.actor_exited());
    assert!(owner.take_output().is_none());
    assert_eq!(aborted.load(Ordering::Relaxed), 0);
    gate.notify_one();
    wait_until(|| owner.actor_exited());
    assert!(owner.is_done());
    assert!(owner.take_output().is_none());
    assert_eq!(aborted.load(Ordering::Relaxed), 1);
    assert!(error.error().is_none());
}

#[test]
fn finish_is_idempotently_requested_and_invoked_exactly_once() {
    let calls = Arc::new(Calls::default());
    let (mut owner, error, _tracker, _runtime) = owner(
        Arc::clone(&calls),
        None,
        false,
        false,
        AsyncWriterQueueConfig::default(),
    );
    owner.request_finish().expect("first finish request");
    owner.request_finish().expect("second finish request");
    wait_until(|| owner.has_output());
    assert_eq!(owner.take_output(), Some(0));
    assert_eq!(calls.finished.load(Ordering::Relaxed), 1);
    assert_eq!(calls.aborted.load(Ordering::Relaxed), 0);
    assert!(error.error().is_none());
}

#[test]
fn real_fragment_encoder_map_call_and_owned_retirement_preserve_their_actual_roles_and_funding() {
    use crate::exec::node::table_write_relation::ConnectorCommitFragmentEncoder;
    use novarocks_connector_api::connector::write_stack::{
        TypedConnectorWriteRuntime, WriteRuntimeAdapter,
    };
    use novarocks_connector_types::WriteTargetOrdinal;
    #[derive(Clone, Copy, Eq, PartialEq)]
    enum Mode {
        KnownCall,
        UnknownCall,
        MapperDrop,
        FragmentDrop,
    }
    struct Data {
        bytes: Vec<u8>,
        _funding: LayoutReceipt,
        drops: Arc<AtomicUsize>,
    }
    impl Drop for Data {
        fn drop(&mut self) {
            self.drops.fetch_add(1, Ordering::SeqCst);
        }
    }
    struct Secondary {
        data: std::mem::ManuallyDrop<Arc<Data>>,
        drops: Arc<AtomicUsize>,
    }
    impl Drop for Secondary {
        fn drop(&mut self) {
            self.drops.fetch_add(1, Ordering::SeqCst);
            unsafe {
                std::mem::ManuallyDrop::drop(&mut self.data);
            }
        }
    }
    struct Primary {
        data: std::mem::ManuallyDrop<Arc<Data>>,
        primary: Arc<AtomicUsize>,
        secondary: Arc<AtomicUsize>,
    }
    impl Drop for Primary {
        fn drop(&mut self) {
            self.primary.fetch_add(1, Ordering::SeqCst);
            let data = unsafe { std::mem::ManuallyDrop::take(&mut self.data) };
            std::panic::panic_any(Secondary {
                data: std::mem::ManuallyDrop::new(data),
                drops: self.secondary.clone(),
            });
        }
    }
    struct Fragment {
        data: std::mem::ManuallyDrop<Arc<Data>>,
        mode: Mode,
        drops: Arc<AtomicUsize>,
        primary: Arc<AtomicUsize>,
        secondary: Arc<AtomicUsize>,
    }
    impl std::fmt::Debug for Fragment {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.debug_tuple("Fragment").field(&self.data.bytes).finish()
        }
    }
    impl Drop for Fragment {
        fn drop(&mut self) {
            self.drops.fetch_add(1, Ordering::SeqCst);
            let data = unsafe { std::mem::ManuallyDrop::take(&mut self.data) };
            if self.mode == Mode::FragmentDrop {
                std::panic::panic_any(Primary {
                    data: std::mem::ManuallyDrop::new(data),
                    primary: self.primary.clone(),
                    secondary: self.secondary.clone(),
                });
            }
            drop(data);
        }
    }
    struct Runtime {
        binding: novarocks_connector_types::ConnectorWriteBinding,
    }
    impl TypedConnectorWriteRuntime for Runtime {
        type CommitSession = ();
        type WriterHandle = ();
        type CommitFragment = Fragment;
        fn binding(&self) -> &novarocks_connector_types::ConnectorWriteBinding {
            &self.binding
        }
    }
    struct Encoder {
        adapter: WriteRuntimeAdapter<Runtime>,
        mode: Mode,
        calls: Arc<AtomicUsize>,
        primary: Arc<AtomicUsize>,
        secondary: Arc<AtomicUsize>,
    }
    impl ConnectorCommitFragmentEncoder for Encoder {
        fn encode(
            &self,
            _: WriteTargetOrdinal,
            fragment: &ConnectorCommitFragment,
        ) -> Result<Vec<u8>, ConnectorError> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            let source = self.adapter.commit_fragment(fragment)?;
            assert_eq!(
                source.data.bytes,
                [7, 11, 13],
                "the real connector encoder reads its original fragment"
            );
            match self.mode {
                Mode::KnownCall => panic!("actual connector fragment encoder panicked"),
                Mode::UnknownCall => std::panic::panic_any(Primary {
                    data: std::mem::ManuallyDrop::new(Arc::clone(&source.data)),
                    primary: self.primary.clone(),
                    secondary: self.secondary.clone(),
                }),
                _ => Ok(source.data.bytes.clone()),
            }
        }
    }
    struct Capture {
        data: std::mem::ManuallyDrop<Arc<Data>>,
        mode: Mode,
        drops: Arc<AtomicUsize>,
        primary: Arc<AtomicUsize>,
        secondary: Arc<AtomicUsize>,
    }
    impl Capture {
        fn output(&self) -> Arc<Data> {
            Arc::clone(&self.data)
        }
    }
    impl Drop for Capture {
        fn drop(&mut self) {
            self.drops.fetch_add(1, Ordering::SeqCst);
            let data = unsafe { std::mem::ManuallyDrop::take(&mut self.data) };
            if self.mode == Mode::MapperDrop {
                std::panic::panic_any(Primary {
                    data: std::mem::ManuallyDrop::new(data),
                    primary: self.primary.clone(),
                    secondary: self.secondary.clone(),
                });
            }
            drop(data);
        }
    }
    struct Execution {
        adapter: WriteRuntimeAdapter<Runtime>,
        calls: Arc<Calls>,
        tracker: Arc<LayoutProbe>,
        mode: Mode,
        fragment: Arc<Mutex<Option<std::sync::Weak<Data>>>>,
        drops: Arc<AtomicUsize>,
        data_drops: Arc<AtomicUsize>,
        primary: Arc<AtomicUsize>,
        secondary: Arc<AtomicUsize>,
    }
    struct Writer {
        adapter: WriteRuntimeAdapter<Runtime>,
        calls: Arc<Calls>,
        tracker: Arc<LayoutProbe>,
        mode: Mode,
        fragment: Arc<Mutex<Option<std::sync::Weak<Data>>>>,
        drops: Arc<AtomicUsize>,
        data_drops: Arc<AtomicUsize>,
        primary: Arc<AtomicUsize>,
        secondary: Arc<AtomicUsize>,
    }
    #[async_trait::async_trait]
    impl ConnectorWriteExecution for Execution {
        fn catalog_handle(&self) -> &CatalogHandle {
            self.adapter.binding().catalog_handle()
        }
        async fn open_writer(
            &self,
            _: ConnectorOpenWriterRequest,
        ) -> Result<Box<dyn ConnectorBatchWriter>, ConnectorError> {
            self.calls.opened.fetch_add(1, Ordering::SeqCst);
            Ok(Box::new(Writer {
                adapter: self.adapter.clone(),
                calls: self.calls.clone(),
                tracker: self.tracker.clone(),
                mode: self.mode,
                fragment: self.fragment.clone(),
                drops: self.drops.clone(),
                data_drops: self.data_drops.clone(),
                primary: self.primary.clone(),
                secondary: self.secondary.clone(),
            }))
        }
    }
    #[async_trait::async_trait]
    impl ConnectorBatchWriter for Writer {
        async fn append(&mut self, batch: RecordBatch) -> Result<(), ConnectorError> {
            self.calls.append_started.fetch_add(1, Ordering::SeqCst);
            self.calls
                .appended
                .fetch_add(batch.num_rows(), Ordering::SeqCst);
            Ok(())
        }
        async fn finish(&mut self) -> Result<Vec<ConnectorCommitFragment>, ConnectorError> {
            self.calls.finished.fetch_add(1, Ordering::SeqCst);
            let bytes = vec![7, 11, 13];
            let retained = bytes.capacity();
            let data = Arc::new(Data {
                bytes,
                _funding: LayoutReceipt::try_new(retained, self.tracker.clone()).unwrap(),
                drops: self.data_drops.clone(),
            });
            *self.fragment.lock().unwrap() = Some(Arc::downgrade(&data));
            Ok(vec![self.adapter.wrap_commit_fragment(Fragment {
                data: std::mem::ManuallyDrop::new(data),
                mode: self.mode,
                drops: self.drops.clone(),
                primary: self.primary.clone(),
                secondary: self.secondary.clone(),
            })])
        }
        async fn abort(&mut self) -> Result<(), ConnectorError> {
            self.calls.aborted.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
    }
    for mode in [
        Mode::KnownCall,
        Mode::UnknownCall,
        Mode::MapperDrop,
        Mode::FragmentDrop,
    ] {
        let runtime = runtime();
        let signal = Arc::new(RuntimeErrorState::default());
        let tracker = LayoutProbe::new("actual encoder input output funding");
        let binding = crate::exec::operators::table_writer::tests::adapter()
            .binding()
            .clone();
        let adapter = WriteRuntimeAdapter::new(Arc::new(Runtime { binding }));
        let calls = Arc::new(Calls::default());
        let encoder_calls = Arc::new(AtomicUsize::new(0));
        let primary = Arc::new(AtomicUsize::new(0));
        let secondary = Arc::new(AtomicUsize::new(0));
        let fragment = Arc::new(Mutex::new(None::<std::sync::Weak<Data>>));
        let fragment_drops = Arc::new(AtomicUsize::new(0));
        let fragment_data_drops = Arc::new(AtomicUsize::new(0));
        let output_drops = Arc::new(AtomicUsize::new(0));
        let capture_drops = Arc::new(AtomicUsize::new(0));
        let bytes = vec![19, 23];
        let retained = bytes.capacity();
        let output = Arc::new(Data {
            bytes,
            _funding: LayoutReceipt::try_new(retained, tracker.clone()).unwrap(),
            drops: output_drops.clone(),
        });
        let output_weak = Arc::downgrade(&output);
        let capture = Capture {
            data: std::mem::ManuallyDrop::new(output),
            mode,
            drops: capture_drops.clone(),
            primary: primary.clone(),
            secondary: secondary.clone(),
        };
        let encoder = Encoder {
            adapter: adapter.clone(),
            mode,
            calls: encoder_calls.clone(),
            primary: primary.clone(),
            secondary: secondary.clone(),
        };
        let mut owner = AsyncWriterOwner::new(
            Arc::new(Execution {
                adapter,
                calls: calls.clone(),
                tracker: tracker.clone(),
                mode,
                fragment: fragment.clone(),
                drops: fragment_drops.clone(),
                data_drops: fragment_data_drops.clone(),
                primary: primary.clone(),
                secondary: secondary.clone(),
            }),
            request(),
            AsyncWriterQueueConfig::default(),
            Box::new(move |_, fragments| {
                encoder.encode(target(0), &fragments[0]).map_err(|cause| {
                    ConnectorCallFailure::new(ConnectorOperation::EncodeCommitFragment, cause)
                })?;
                Ok(capture.output())
            }),
        );
        owner
            .bind(runtime.services().sink_io().clone(), signal.clone(), None)
            .unwrap();
        let input = batch(3);
        let bytes = crate::exec::chunk::record_batch_bytes(&input);
        owner.enqueue(input, bytes).unwrap();
        wait_until(|| owner.queued_usage() == (0, 0));
        owner.request_finish().unwrap();
        wait_until(|| calls.aborted.load(Ordering::SeqCst) == 1);
        assert_eq!(calls.finished.load(Ordering::SeqCst), 1);
        assert_eq!(
            encoder_calls.load(Ordering::SeqCst),
            1,
            "the original mapper is logically once"
        );
        assert!(
            owner.take_output().is_none(),
            "no output is published across failed finalization"
        );
        assert!(joined_failure(&mut owner).is_none());
        assert_eq!(calls.aborted.load(Ordering::SeqCst), 1);
        let original = signal
            .error()
            .expect("an unusable finalization fails the writer");
        assert!(owner.error().unwrap().same_occurrence(&original));
        assert!(signal.local_exit_fault().is_none());
        let opaque = usize::from(mode != Mode::KnownCall);
        assert_eq!(primary.load(Ordering::SeqCst), opaque);
        assert_eq!(secondary.load(Ordering::SeqCst), opaque);
        assert_eq!(fragment_drops.load(Ordering::SeqCst), 1);
        assert_eq!(capture_drops.load(Ordering::SeqCst), 1);
        assert_eq!(fragment_data_drops.load(Ordering::SeqCst), 1);
        assert_eq!(output_drops.load(Ordering::SeqCst), 1);
        assert_eq!(tracker.current(), 0);
        assert!(
            fragment
                .lock()
                .unwrap()
                .as_ref()
                .unwrap()
                .upgrade()
                .is_none()
        );
        assert!(output_weak.upgrade().is_none());
    }
}

#[test]
fn seal_panic_ends_the_actor_without_abort_or_deletion() {
    use novarocks_connector_api::connector::write_stack::ConnectorPreparedWriterFinish;

    struct Execution {
        catalog: CatalogHandle,
        calls: Arc<Calls>,
    }
    struct Writer(Arc<Calls>);
    struct Prepared;
    impl ConnectorPreparedWriterFinish for Prepared {
        fn fragments(&self) -> &[ConnectorCommitFragment] {
            &[]
        }
        fn seal(self: Box<Self>) -> Vec<ConnectorCommitFragment> {
            panic!("injected seal panic")
        }
    }
    #[async_trait::async_trait]
    impl ConnectorWriteExecution for Execution {
        fn catalog_handle(&self) -> &CatalogHandle {
            &self.catalog
        }
        async fn open_writer(
            &self,
            _: ConnectorOpenWriterRequest,
        ) -> Result<Box<dyn ConnectorBatchWriter>, ConnectorError> {
            Ok(Box::new(Writer(self.calls.clone())))
        }
    }
    #[async_trait::async_trait]
    impl ConnectorBatchWriter for Writer {
        async fn append(&mut self, _: RecordBatch) -> Result<(), ConnectorError> {
            Ok(())
        }
        async fn finish(&mut self) -> Result<Vec<ConnectorCommitFragment>, ConnectorError> {
            panic!("a governed writer cannot use the legacy seal path")
        }
        async fn prepare_finish(
            &mut self,
        ) -> Result<Box<dyn ConnectorPreparedWriterFinish + '_>, ConnectorError> {
            self.0.finished.fetch_add(1, Ordering::SeqCst);
            Ok(Box::new(Prepared))
        }
        async fn abort(&mut self) -> Result<(), ConnectorError> {
            self.0.aborted.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
    }
    let runtime = runtime();
    let scope = crate::runtime::query_memory::test_task_memory_context(1 << 20);
    let signal = Arc::new(RuntimeErrorState::default());
    let calls = Arc::new(Calls::default());
    let mut owner = AsyncWriterOwner::new_dormant(
        Arc::new(Execution {
            catalog: catalog_handle(),
            calls: calls.clone(),
        }),
        request(),
        AsyncWriterQueueConfig::default(),
        Box::new(|rows, _| Ok(rows)),
    );
    owner
        .bind_with_delivery(
            runtime.services().sink_io().clone(),
            signal.clone(),
            None,
            Some(&scope),
        )
        .unwrap();
    owner.request_finish().unwrap();
    assert!(joined_failure(&mut owner).is_none());
    assert!(owner.is_done());
    assert!(owner.take_output().is_none());
    assert_eq!(calls.finished.load(Ordering::SeqCst), 1);
    assert_eq!(
        calls.aborted.load(Ordering::SeqCst),
        0,
        "the unwind does not prove who may delete the files"
    );
    let cause = signal.error().expect("the seal panic fails the writer");
    assert!(owner.error().unwrap().same_occurrence(&cause));
    assert!(cause.detail().contains("injected seal panic"));
}
