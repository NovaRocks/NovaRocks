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

// Shared logical execution supervision fixtures.
#[derive(Clone, Copy, Debug)]
enum FixtureFailureReason {
    InjectedExecution,
}
impl FailureProjection for FixtureFailureReason {
    fn failure_fact(&self) -> novarocks_execution_types::failure::FailureFact {
        use novarocks_execution_types::failure::{FailureClass, FailureFact, FailureReason};
        match self {
            Self::InjectedExecution => FailureFact::new(
                FailureClass::Unexpected,
                FailureReason::new(
                    std::num::NonZeroU16::MAX,
                    std::num::NonZeroU16::new(1).unwrap(),
                ),
            ),
        }
    }
}
fn fixture_execution_input(message: &'static str) -> ExecutionFailureInput {
    ExecutionFailureInput::new(
        FixtureFailureReason::InjectedExecution.failure_fact(),
        SafeDetail::truncating(message),
        ExecutionFailureSite::Coordinator,
    )
}
fn supervisor_config() -> LogicalExecutionSupervisorConfig {
    LogicalExecutionSupervisorConfig::new(
        std::time::Duration::from_secs(5),
        novarocks_execution_types::OperationWaitCaps::DEFAULT, std::time::Duration::from_secs(3),
        LogicalExecutionRowsConfig::new(NonZeroUsize::new(2).unwrap()),
    )
}

fn fixture_version() -> [u8; 16] {
    static NEXT_VERSION: AtomicU64 = AtomicU64::new(1);
    let sequence = NEXT_VERSION.fetch_add(1, Ordering::Relaxed);
    let mut version = [72; 16];
    version[8..].copy_from_slice(&sequence.to_be_bytes());
    version
}

fn completion_request(attempts: impl AttemptPreparationPort) -> QueryExecutionRequest {
    completion_request_in(&Arc::new(TestExecutions::default()), attempts)
}

fn completion_request_in(
    executions: &Arc<TestExecutions>,
    attempts: impl AttemptPreparationPort,
) -> QueryExecutionRequest {
    let plan = crate::completed_plan_fixture::completed_noop_plan(fixture_version());
    let description = FrozenExecutionDescription::for_completed_plan(
        crate::api::QueryExecutionKind::Maintenance,
        plan.candidate().clone(),
        Vec::new(),
        OutputContract::CompletionOnly,
        novarocks_coordination_types::ExecutionEffect::None,
        Vec::new(),
        FrozenCostEstimate::unknown(FrozenEstimateUnknownReason::NotProjected),
        ExecutionResourceRequirements::unknown(FrozenEstimateUnknownReason::NotProjected),
    )
    .unwrap();
    QueryExecutionRequest::bind(description, attempts).with_logical_runtime(
        crate::api::LogicalRuntimeComposition::new(executions.clone(), executions.clone(), None),
    )
}

#[derive(Debug)]
struct UnreachablePreparationPort;

impl AttemptPreparationPort for UnreachablePreparationPort {
    fn prepare_in(
        &mut self,
        _request: &mut crate::api::AttemptPreparationWork,
    ) -> Result<(), crate::api::AttemptPreparationError> {
        panic!("unreachable Attempt preparation")
    }
}

#[derive(Debug)]
struct DropTrackedPreparationPort {
    drops: Arc<AtomicU64>,
}

impl Drop for DropTrackedPreparationPort {
    fn drop(&mut self) {
        self.drops.fetch_add(1, Ordering::SeqCst);
    }
}

impl AttemptPreparationPort for DropTrackedPreparationPort {
    fn prepare_in(
        &mut self,
        _request: &mut crate::api::AttemptPreparationWork,
    ) -> Result<(), crate::api::AttemptPreparationError> {
        panic!("the holding port never delegates")
    }
}

#[derive(Debug)]
struct BindingBackendPort;

impl LogicalExecutionBackendPort for BindingBackendPort {
    fn bind_in(
        &self,
        source: &mut Option<LogicalBackendOpenRequest>,
        target: &mut Option<LogicalBackendSession>,
    ) -> Result<(), LogicalBackendOpenError> {
        LogicalBackendOpenRequest::bind_in(source, target).map_err(Into::into)
    }
}

#[derive(Debug)]
struct PanickingOpenBackendPort;

impl LogicalExecutionBackendPort for PanickingOpenBackendPort {
    fn bind_in(
        &self,
        _source: &mut Option<LogicalBackendOpenRequest>,
        _target: &mut Option<LogicalBackendSession>,
    ) -> Result<(), LogicalBackendOpenError> {
        panic!("injected backend bind panic")
    }
}

/// Blocks its placement job until the execution is cancelled.
#[derive(Debug)]
struct HeldPreparation {
    _original: DropTrackedPreparationPort,
    entered: Arc<tokio::sync::Notify>,
}
impl AttemptPreparationPort for HeldPreparation {
    fn prepare_in(
        &mut self,
        request: &mut crate::api::AttemptPreparationWork,
    ) -> Result<(), crate::api::AttemptPreparationError> {
        self.entered.notify_one();
        let reason = loop {
            if let Some(reason) = request.cancellation().reason() {
                break reason;
            }
            std::thread::sleep(std::time::Duration::from_millis(1));
        };
        Err(
            AttemptPreparationFailure::from_input(ExecutionFailureInput::new(
                QueryFailureReason::Cancelled.failure_fact(),
                SafeDetail::truncating(&format!("placement stopped after {reason:?}")),
                ExecutionFailureSite::Coordinator,
            ))
            .into(),
        )
    }
}

/// Accepts executions that end before a writer is built.
#[derive(Default)]
struct TestExecutions {
    cancels: std::sync::Mutex<Vec<crate::cancellation::deadlines::StatementContext>>,
    tasks: std::sync::Mutex<Vec<JoinHandle<crate::api::LogicalExit>>>,
}
impl TestExecutions {
    fn stop(&self) {
        for cancel in std::mem::take(&mut *self.cancels.lock().unwrap()) {
            cancel.cancel(CancellationReason::ServerShutdown);
        }
    }
    async fn join(&self) {
        let tasks = std::mem::take(&mut *self.tasks.lock().unwrap());
        for task in tasks {
            task.await.unwrap();
        }
    }
}
impl crate::api::LogicalRuntimeInstall for TestExecutions {
    fn accept(
        &self,
        _: QueryExecutionId,
        accepted: crate::api::AcceptedExecution,
    ) -> Result<(), crate::api::LogicalInstallRefusal> {
        self.cancels.lock().unwrap().push(accepted.cancel);
        #[expect(
            clippy::disallowed_methods,
            reason = "This fixture keeps the JoinHandle of every task it accepts."
        )]
        let task = Handle::current().spawn(accepted.task);
        self.tasks.lock().unwrap().push(task);
        Ok(())
    }
    fn install(
        &self,
        _: novarocks_logical_execution::start::LogicalStart,
        _: novarocks_coordination::execution::LogicalExecutionSupervisorConfig,
        _: crate::coordination::executor::LogicalExecutors,
    ) -> Result<crate::api::InstalledRun, crate::api::LogicalInstallRefusal> {
        unreachable!("these executions end before installation")
    }
}
impl crate::api::BackendInstalledAttemptPort for TestExecutions {
    fn resources_exited(
        &self,
        _: novarocks_coordination_types::AttemptActivationIdentity,
    ) -> novarocks_coordination::logical_source::LogicalFuture<
        '_,
        Result<(), StatementBackendHealthFailure>,
    > {
        unreachable!("these executions end before installation")
    }
}

/// The caller's own slots around one observed start.
struct StartSlots {
    input: Option<crate::coordination::OriginalLogicalStartInput>,
    owner: Option<StatementContext>,
    ready: Option<crate::api::QueryExecutionFuture>,
    exit: Option<crate::coordination::LogicalExecutionExitObserver>,
}
impl StartSlots {
    fn new(
        client: &QueryExecutionClient,
        request: QueryExecutionRequest,
        owner: StatementContext,
    ) -> Self {
        Self {
            input: Some(
                client
                    .prepare_observed_start(request, None)
                    .unwrap_or_else(|(error, _, _)| panic!("start input: {error}")),
            ),
            owner: Some(owner),
            ready: None,
            exit: None,
        }
    }
    fn accept(&mut self, client: &QueryExecutionClient) -> Result<(), QueryExecutionError> {
        client.start_observed_in(
            &mut self.input,
            &mut self.owner,
            &mut self.ready,
            &mut self.exit,
        )
    }
}
