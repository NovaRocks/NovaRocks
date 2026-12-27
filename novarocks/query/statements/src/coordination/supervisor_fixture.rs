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

struct TestGovernance {
    control: Option<StatementService>,
    progress: Option<TestProgressOwner>,
    dispatcher: crate::cpu::DispatchExecutorOwner,
    finished: bool,
}
impl std::ops::Deref for TestGovernance {
    type Target = StatementService;
    fn deref(&self) -> &Self::Target {
        self.control.as_ref().expect("original test authority")
    }
}
impl TestGovernance {
    fn begin_root(&self) -> AdmittedQuery {
        self.test_query()
    }

    async fn finish(&mut self) {
        // Caller returns this owner from an inner test block: every ordinary
        // local View/Bytes/window/source alias has already actually dropped.
        self.admission.close();
        self.wait_until_idle().await;
        self.progress.as_mut().unwrap().finish().await;
        drop(self.progress.take());
        self.control.take().unwrap().assert_idle();
        self.finished = true;
    }
}
impl Drop for TestGovernance {
    fn drop(&mut self) {
        if !self.finished {
            // Preserve original finite owners on a failed assertion. This is
            // NOT cleanup success, abort or a substitute for explicit finish.
            std::mem::forget(self.progress.take());
        }
    }
}

fn governance_empty() -> TestGovernance {
    let control = StatementService::new(
        AdmissionConfig {
            query_concurrency_limit: 8,
            ..AdmissionConfig::default()
        },
        std::task::Waker::wake,
    )
    .unwrap();
    control.admission.open();
    let progress = TestProgressOwner::start(control.clone());
    TestGovernance {
        control: Some(control),
        progress: Some(progress),
        dispatcher: crate::cpu::DispatchExecutorOwner::new(),
        finished: false,
    }
}
fn governance() -> (TestGovernance, AdmittedQuery) {
    let control = governance_empty();
    let root = control.begin_root();
    (control, root)
}
fn test_supervisor(
    control: &TestGovernance,
    runtime: Handle,
    backend: Arc<dyn LogicalExecutionBackendPort>,
    namespace: QueryProcessNamespace,
    coordinator_process_id: CoordinatorProcessId,
    config: LogicalExecutionSupervisorConfig,
) -> (LogicalExecutionSupervisor, QueryExecutionClient) {
    LogicalExecutionSupervisor::new(
        NonZeroUsize::new(7).unwrap(),
        runtime,
        control.dispatcher.executor(),
        backend,
        namespace,
        coordinator_process_id,
        config,
    )
}

struct TestProgressOwner {
    stop: Option<watch::Sender<bool>>,
    join: Option<JoinHandle<()>>,
    failure: Option<tokio::task::JoinError>,
    joined: bool,
}
impl TestProgressOwner {
    fn start(deadlines: StatementService) -> Self {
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
            let stop = novarocks_resource_api::stop::StopSource::new();
            tokio::select! {
                _ = deadlines.run_deadlines(stop.view()) => panic!("deadline service returned before stop"),
                _ = stopped.changed() => (),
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

// Keep the actual producer and exit registration without a polling task.
fn unpolled_test_driver(
    control: &TestGovernance,
    backend: Arc<dyn LogicalExecutionBackendPort>,
) -> (
    watch::Sender<bool>,
    LogicalExecutionRuntimeRegistry,
    QueryExecutionClient,
) {
    let registry = LogicalExecutionRuntimeRegistry::new();
    let (shutdown, receiver) = watch::channel(false);
    let driver = QueryExecutionDriverHandle {reclaimer:Default::default(),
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
    (shutdown, registry, QueryExecutionClient::new(driver))
}
