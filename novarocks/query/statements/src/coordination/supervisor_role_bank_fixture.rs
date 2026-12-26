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

// Included only inside the original supervisor unit-test module. This is an
// explicit neutral test policy, never a complete production profile.

type TestRoleFactory<F> = fn(WorkOwner, BackgroundRoleInput) -> F;
type TestRoleBank<F> =
    RolePollBank<BackgroundRoleInput, F, TestRoleFactory<F>, Arc<OriginalLogicalExit>>;
struct TestGovernance<F: Future> {
    control: Option<WorkloadControl>,
    // A metadata-only Option move transfers this SAME bank into the root.
    bank: std::sync::Mutex<Option<TestRoleBank<F>>>,
    progress: Option<TestProgressOwner>,
    dispatcher: crate::cpu::DispatchExecutorOwner,
    finished: bool,
}
impl<F: Future> std::ops::Deref for TestGovernance<F> {
    type Target = WorkloadControl;
    fn deref(&self) -> &Self::Target {
        self.control.as_ref().expect("original test authority")
    }
}
impl<F: Future> TestGovernance<F> {
    async fn begin_root(&self) -> RootWork {
        self.begin_root_request(WorkRequest::new(WorkClass::Query))
            .await
    }
    async fn begin_root_request(&self, request: WorkRequest) -> RootWork {
        self.try_begin_root(request).unwrap()
    }

    async fn finish_for_process_exit(&mut self) {
        // This test deliberately proved unresolved Backend custody. Stop and
        // observe only the real fixture service; retain the actual unproven
        // ledger/backing to process exit without fabricating WC.drained.
        self.close_admission();
        self.progress.as_mut().unwrap().finish().await;
        std::mem::forget(self.progress.take());
        std::mem::forget(self.control.take());
        let bank = { self.bank.lock().unwrap().take() };
        std::mem::forget(bank);
        self.finished = true;
    }

    async fn finish(&mut self) {
        // Caller returns this owner from an inner test block: every ordinary
        // local View/Bytes/window/source alias has already actually dropped.
        let bank = { self.bank.lock().unwrap().take() };
        drop(bank);
        self.close_admission();
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        loop {
            let revision = self.progress_revision();
            let progress = tokio::time::timeout_at(deadline, self.wait_progress(revision))
                .await
                .unwrap_or_else(|error| {
                    panic!(
                        "original test authority did not actually drain: {error}; {:?}",
                        self.observation().snapshot()
                    )
                });
            if matches!(
                progress,
                novarocks_workload_control::WorkloadProgress::Drained(_)
            ) {
                break;
            }
        }
        self.progress.as_mut().unwrap().finish().await;
        drop(self.progress.take());
        let owner = self.control.take().unwrap();
        match owner.shutdown() {
            Ok(_) => {}
            Err(failure) => {
                let (error, owner) = failure.into_parts();
                self.control = Some(owner);
                panic!("original fixed test authority refused shutdown: {error}");
            }
        }
        self.finished = true;
    }
}
impl<F: Future> Drop for TestGovernance<F> {
    fn drop(&mut self) {
        if !self.finished {
            // Preserve original finite owners on a failed assertion. This is
            // NOT cleanup success, abort or a substitute for explicit finish.
            std::mem::forget(self.progress.take());
        }
    }
}

fn governance_empty() -> TestGovernance<impl Future<Output = Result<(), QueryExecutionError>> + Send>
{
    governance_with_client_compute(false)
}
fn governance_with_client_compute(
    client: bool,
) -> TestGovernance<impl Future<Output = Result<(), QueryExecutionError>> + Send> {
    governance_with_query_limit(client, None)
}
fn governance_with_query_limit(
    client: bool,
    query_limit: Option<usize>,
) -> TestGovernance<impl Future<Output = Result<(), QueryExecutionError>> + Send> {
    let factory: TestRoleFactory<_> = make_background_role;
    let query_concurrency_limit = query_limit.unwrap_or(if client { 1 } else { 8 });
    let mut control = WorkloadControl::try_new(
        WorkloadConfig {
            query_concurrency_limit,
            ..WorkloadConfig::default()
        },
        ResourceConfig {
            total_bytes: 1 << 20,
            control_bytes: 1 << 12,
            per_scope_bytes: (1 << 20) - (1 << 12),
        },
    )
    .unwrap();
    let bank =
        RolePollBank::<_, _, _, Arc<OriginalLogicalExit>>::install_with_context(
            &mut control,
            0,
            factory,
        )
        .unwrap();
    control.mark_ready().unwrap();
    let progress = TestProgressOwner::start(control.deadline_expiry_handle());
    TestGovernance {
        control: Some(control),
        bank: std::sync::Mutex::new(Some(bank)),
        progress: Some(progress),
        dispatcher: crate::cpu::DispatchExecutorOwner::new(),
        finished: false,
    }
}
async fn governance() -> (
    TestGovernance<impl Future<Output = Result<(), QueryExecutionError>> + Send>,
    RootWork,
) {
    let control = governance_empty();
    let root = control.begin_root().await;
    (control, root)
}
fn test_supervisor_with_clock<F>(
    control: &TestGovernance<F>,
    runtime: Handle,
    backend: Arc<dyn LogicalExecutionBackendPort>,
    namespace: QueryProcessNamespace,
    coordinator_process_id: CoordinatorProcessId,
    config: LogicalExecutionSupervisorConfig,
    clock: Arc<dyn MonotonicClock>,
) -> (LogicalExecutionSupervisor, QueryExecutionClient)
where
    F: Future<Output = Result<(), QueryExecutionError>> + Send + 'static,
{
    let bank = {
        control
            .bank
            .lock()
            .unwrap()
            .take()
            .expect("transfer original installed bank exactly once")
    };
    LogicalExecutionSupervisor::start_installed_bank(
        bank,
        NonZeroUsize::new(7).unwrap(),
        runtime,
        control.dispatcher.executor(),
        backend,
        namespace,
        coordinator_process_id,
        config,
        clock,
    )
    .unwrap()
}
fn test_supervisor<F>(
    control: &TestGovernance<F>,
    runtime: Handle,
    backend: Arc<dyn LogicalExecutionBackendPort>,
    namespace: QueryProcessNamespace,
    coordinator_process_id: CoordinatorProcessId,
    config: LogicalExecutionSupervisorConfig,
) -> (LogicalExecutionSupervisor, QueryExecutionClient)
where
    F: Future<Output = Result<(), QueryExecutionError>> + Send + 'static,
{
    test_supervisor_with_clock(
        control,
        runtime,
        backend,
        namespace,
        coordinator_process_id,
        config,
        Arc::new(super::super::ProcessMonotonicClock::new()),
    )
}

struct TestProgressOwner {
    stop: Option<watch::Sender<bool>>,
    join: Option<JoinHandle<()>>,
    failure: Option<tokio::task::JoinError>,
    joined: bool,
}
impl TestProgressOwner {
    fn start(
        deadlines: novarocks_workload_control::DeadlineExpiryHandle,
    ) -> Self {
        let (stop, mut stopped) = watch::channel(false);
        let mut owner = Self {
            stop: Some(stop),
            join: None,
            failure: None,
            joined: false,
        };
        #[expect(
            clippy::disallowed_methods,
            reason = "This fixture retains the supervisor service JoinHandle and observes its actual shutdown or join failure."
        )]
        let join = Handle::current().spawn(async move {
            loop {
                if *stopped.borrow() { return; }
                deadlines.expire_deadlines();
                let revision = deadlines.progress_revision();
                let next = deadlines.next_deadline();
                tokio::select! {
                    _ = stopped.changed() => {},
                    _ = deadlines.wait_state_change(revision) => {},
                    _ = async {
                        match next {
                            Some(when) => tokio::time::sleep_until(when).await,
                            None => std::future::pending().await,
                        }
                    } => {},
                }
            }
        });
        owner.join = Some(join);
        owner
    }
    async fn finish(&mut self) {
        self.stop.as_ref().unwrap().send_replace(true);
        let result = self.join.as_mut().expect("same fixture driver join").await;
        if let Err(error) = result {
            self.failure = Some(error);
        }
        self.join.take();
        if self.failure.is_some() {
            panic!("original fixture progress task failed: {:?}", self.failure);
        }
        self.joined = true;
    }
}
impl Drop for TestProgressOwner {
    fn drop(&mut self) {
        if !self.joined {
            std::mem::forget(self.join.take());
            std::mem::forget(self.failure.take());
            std::mem::forget(self.stop.take());
        }
    }
}

// A real producer can be paused before its original root starts polling. The
// test still consumes the production driver and actual factory, not a mailbox.
fn unpolled_test_driver<F>(
    control: &TestGovernance<F>,
    backend: Arc<dyn LogicalExecutionBackendPort>,
) -> (
    TestRoleBank<F>,
    watch::Sender<bool>,
    LogicalExecutionRuntimeRegistry,
    QueryExecutionClient,
)
where
    F: Future<Output = Result<(), QueryExecutionError>> + Send + 'static,
{
    let bank = { control.bank.lock().unwrap().take().unwrap() };
    let ingress = bank.ingress().unwrap();
    let registry = LogicalExecutionRuntimeRegistry::new();
    let (shutdown, receiver) = watch::channel(false);
    let driver = QueryExecutionDriverHandle {
        reclaimer: Default::default(),
        ingress,
        dispatch: control.dispatcher.executor(),
        shutdown: receiver,
        query_ids: Arc::new(ProcessQueryIdAllocator::new(QueryProcessNamespace::new(
            0x50,
        ))),
        backend,
        coordinator_process_id: novarocks_cluster_types::testkit::coordinator_process_id(),
        config: supervisor_config(),
        clock: Arc::new(super::super::ProcessMonotonicClock::new()),
        registry: registry.handle(),
    };
    (bank, shutdown, registry, QueryExecutionClient::new(driver))
}
