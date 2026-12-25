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

//! task-result transport and submission DTO.
//!
//! Task observation reads and the bounded V1 root relay address the exact
//! task and process frozen by this attempt. Root bodies stay encoded until
//! their admitted domain owner consumes them.

use futures::future::BoxFuture;
use std::collections::BTreeMap;
use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use novarocks_cluster_types::WorkerProcessId;
use novarocks_execution::runtime::endpoint::RuntimeEndpoint;

use super::data_runtime::CoordinatorDataRuntime;
use super::transport::Client;
pub use novarocks_coordinator_rpc::reads::{
    DynamicFilterRead, DynamicFilterReadError, FinalNodeExecutionInfoRead, FinalTaskInfoRead,
};
use novarocks_coordinator_rpc::reads::{FinalTaskReadError, RootFailureKind, RootReadFailure};
use novarocks_execution_types::{
    DomainVersion, FinalTaskInfoKey, NodeExecutionRef, TaskIdentity, TaskOperationId,
};
use novarocks_execution_types::{SafeDetail, WorkerProcessDescriptor, failure::FailureProjection};
use novarocks_query::{
    api::QueryExecutionError,
    coordination::RootResultFetchFailure,
    execution_error::{ExecutionFailureInput, ExecutionFailureSite, QueryFailureReason},
};

/// The longest one dynamic filter read may hold the coordinator's turn.
///
/// The read is answered immediately by the backend -- it is a projection of a
/// retained payload, not a long poll -- so this only bounds a backend that has
/// stopped answering. It has to be bounded here because the request carries no
/// wait field of its own, and the same thread that makes this call also settles
/// acknowledgements and opens exchange edges: an unbounded read would stop the
/// whole attempt to chase a pruning optimization.
const DYNAMIC_FILTER_READ_TIMEOUT: std::time::Duration = std::time::Duration::from_millis(500);

/// Extra time for a response after the original BE wait. Preserve the
/// existing 15-second read allowance independently of Apply dispatch.
#[derive(Copy, Clone, Debug)]
pub(crate) struct TaskReadGrace(std::time::Duration);

impl TaskReadGrace {
    pub(crate) const DEFAULT: Self = Self::new(std::time::Duration::from_secs(15));
    pub(crate) const fn new(grace: std::time::Duration) -> Self {
        Self(grace)
    }

    /// The deadline for a read that asked the backend to block for `wait`.
    fn deadline_for(self, wait: std::time::Duration) -> std::time::Duration {
        wait.saturating_add(self.0)
    }
}

pub trait TaskResultTransport: Send + Sync + 'static {
    fn final_node_execution_info(
        &self,
        node_execution: NodeExecutionRef,
        deadline: tokio::time::Instant,
    ) -> BoxFuture<'_, Result<FinalNodeExecutionInfoRead, String>>;
    /// Reads one stopped task's bounded final info without blocking a turn.
    /// The caller keeps this future in its original local owner while pending;
    /// a read result is not a Task lifecycle or resource-exit receipt.
    fn final_task_info(
        &self,
        key: FinalTaskInfoKey,
    ) -> BoxFuture<'_, Result<FinalTaskInfoRead, String>>;
}

/// The RPC implementation over one frozen backend process set.
///
/// The set is frozen at construction from one live topology snapshot, exactly
/// as the operation transport freezes its own: a task identity naming a
/// process that is not in it is not looked up elsewhere, because a replaced
/// process is a different process.
pub(crate) struct RpcTaskResultTransport {
    clients: BTreeMap<WorkerProcessId, Client>,
    endpoints: BTreeMap<WorkerProcessId, RuntimeEndpoint>,
    grace: TaskReadGrace,
}

impl fmt::Debug for RpcTaskResultTransport {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("RpcTaskResultTransport")
            .field("backends", &self.clients.len())
            .finish_non_exhaustive()
    }
}
impl RpcTaskResultTransport {
    pub(crate) fn new(
        backends: Arc<[WorkerProcessDescriptor]>,
        data_runtime: CoordinatorDataRuntime,
        grace: TaskReadGrace,
    ) -> Result<Self, String> {
        if backends.is_empty() {
            return Err("the root result transport requires at least one backend".to_owned());
        }
        let mut clients = BTreeMap::new();
        let mut endpoints = BTreeMap::new();
        for (index, descriptor) in backends.iter().enumerate() {
            let process_id = descriptor.process_id();
            let client = Client::for_backend_in(backends.clone(), index, data_runtime.clone());
            if clients.insert(process_id, client).is_some() {
                return Err(format!("duplicate backend process {process_id}"));
            }
            endpoints.insert(process_id, descriptor.endpoint().clone());
        }
        #[cfg(novarocks_dev_controls)]
        if let (Some(control), Some(execution)) = (
            &data_runtime.control_rpc,
            data_runtime.observation_execution,
        ) {
            control.retire_short_reads(execution, clients.values())?;
        }
        Ok(Self {
            clients,
            endpoints,
            grace,
        })
    }

    /// Asynchronous form over the same original Client/cache. The admitted
    /// executor supplies the operation identity; no ID or retry is minted here.
    pub(crate) fn dynamic_filters_async(
        &self,
        operation: TaskOperationId,
        identity: TaskIdentity,
        acknowledged: Option<DomainVersion>,
    ) -> BoxFuture<'_, Result<DynamicFilterRead, DynamicFilterReadError>> {
        Box::pin(async move {
            let (client, address) = self
                .client_of(identity)
                .map_err(DynamicFilterReadError::Refused)?;
            let expires_at = tokio::time::Instant::now() + DYNAMIC_FILTER_READ_TIMEOUT;

            let read = client
                .dynamic_filters(operation, identity, acknowledged, &address, expires_at)
                .await?;
            #[cfg(novarocks_dev_controls)]
            if let Some(control) = client.control_rpc() {
                control.read(identity, "filter", read.feedback().len());
            }
            Ok(read)
        })
    }

    fn client_of(&self, identity: TaskIdentity) -> Result<(&Client, String), String> {
        let process = identity.worker_process_id();
        let client = self.clients.get(&process).ok_or_else(|| {
            format!("task {identity} names a backend process this attempt did not freeze")
        })?;
        let address = self.endpoints[&process].to_string();
        Ok((client, address))
    }
}

fn root_failure_input(
    reason: QueryFailureReason,
    site: ExecutionFailureSite,
    detail: &'static str,
) -> ExecutionFailureInput {
    ExecutionFailureInput::new(reason.failure_fact(), SafeDetail::truncating(detail), site)
}

fn project_root_failure(failure: RootReadFailure, root: TaskIdentity) -> RootResultFetchFailure {
    let read = ExecutionFailureSite::RootRead { root };
    let (reason, site) = match failure.kind {
        RootFailureKind::BackendLost => (
            QueryFailureReason::BackendLost,
            ExecutionFailureSite::Backend {
                process: root.worker_process_id(),
            },
        ),
        RootFailureKind::TransportDeadline => (QueryFailureReason::TransportDeadline, read),
        RootFailureKind::TransportCapacity => (QueryFailureReason::TransportCapacity, read),
        RootFailureKind::TransportRefused => (QueryFailureReason::TransportRefused, read),
        RootFailureKind::ResultProtocol => (QueryFailureReason::ResultProtocol, read),
    };
    let input = root_failure_input(reason, site, failure.detail);
    if failure.retryable {
        RootResultFetchFailure::transient(input)
    } else {
        RootResultFetchFailure::fatal(input)
    }
}

impl TaskResultTransport for RpcTaskResultTransport {
    fn final_node_execution_info(
        &self,
        node_execution: NodeExecutionRef,
        deadline: tokio::time::Instant,
    ) -> BoxFuture<'_, Result<FinalNodeExecutionInfoRead, String>> {
        Box::pin(async move {
            let client = self
                .clients
                .get(&node_execution.worker_process_id())
                .ok_or("final node execution read is outside the frozen roster")?;

            client
                .final_node_execution_info(node_execution, deadline)
                .await
        })
    }

    fn final_task_info(
        &self,
        key: FinalTaskInfoKey,
    ) -> BoxFuture<'_, Result<FinalTaskInfoRead, String>> {
        #[cfg(novarocks_dev_controls)]
        if let Ok((client, _)) = self.client_of(key.identity())
            && let Some(control) = client.control_rpc()
            && let Some((replay, dial_held)) = control.replay_for(key.identity())
        {
            return Box::pin(async move {
                self.client_of(replay.identity())?
                    .0
                    .retire_short_probe_channel()?;
                // Independent pool jobs can start in either order. Start the
                // other read only once the replay's cold dial is actually held.
                let mut replay_read = self.read_final_info(replay);
                tokio::select! {
                    _ = dial_held => {}
                    early = &mut replay_read => {
                        early?;
                        return Err("statistics replay completed before its cold dial was held".into());
                    }
                }
                let (held, actual) = tokio::join!(replay_read, self.read_final_info(key));
                if !matches!(held?, FinalTaskInfoRead::Available(_)) {
                    return Err("retained statistics were unavailable on replay".into());
                }
                actual
            });
        }
        self.read_final_info(key)
    }
}

impl RpcTaskResultTransport {
    fn read_final_info(
        &self,
        key: FinalTaskInfoKey,
    ) -> BoxFuture<'_, Result<FinalTaskInfoRead, String>> {
        Box::pin(async move {
            let identity = key.identity();
            let (client, address) = self.client_of(identity)?;
            // Final info is a projection of a retained record, answered
            // immediately, so this bound only covers a backend that stopped
            // answering. It has to be bounded for the same reason as the poll
            // above, and more sharply: this read runs inside the attempt's drain,
            // whose whole point is not to hold a client-visible completion.
            let deadline = self.grace.deadline_for(std::time::Duration::ZERO);
            let expires_at = tokio::time::Instant::now() + deadline;
            let mut retry = true;

            // Only the FE can authorize the original one retry on Unavailable.
            loop {
                match client
                    .final_task_info(key, &address, expires_at, deadline)
                    .await
                {
                    Ok(answer) => {
                        #[cfg(novarocks_dev_controls)]
                        if matches!(answer, FinalTaskInfoRead::Available(_))
                            && let Some(control) = client.control_rpc()
                        {
                            control.remember_statistics(key);
                            control.read(identity, "statistics", 1);
                        }
                        return Ok(answer);
                    }
                    Err(FinalTaskReadError::Unavailable(_)) if retry => retry = false,
                    Err(
                        FinalTaskReadError::Unavailable(error) | FinalTaskReadError::Failed(error),
                    ) => return Err(error),
                }
            }
        })
    }
}

/// The Coordinator side of `FetchRootResult` for one frozen attempt: bounded
/// root reads relayed without decode. Each reply retains the caller's window
/// alias until its delivery exits. The result window granted at admission is
/// this read's carrier commitment, so no separate fetch permit is taken.
/// Passive copy of an actual original read failure. It grants no input,
/// failure marker, recovery permission, resource or exit authority.
#[cfg(all(test, novarocks_dev_controls))]
#[derive(Default)]
pub(crate) struct OriginalRootReadObservation {
    first_failure: std::sync::Mutex<Option<ExecutionFailureInput>>,
}
#[cfg(all(test, novarocks_dev_controls))]
impl OriginalRootReadObservation {
    pub(crate) fn failure(&self) -> Option<ExecutionFailureInput> {
        self.first_failure.lock().unwrap().clone()
    }
    fn observe(&self, original: &RootResultFetchFailure) {
        let mut first = self.first_failure.lock().unwrap();
        if first.is_none() {
            *first = Some(original.input().clone());
        }
    }
}

pub(crate) struct RpcBoundedRootReadPort {
    #[cfg(all(test, novarocks_dev_controls))]
    original_read_observation:
        std::sync::Mutex<Option<std::sync::Weak<OriginalRootReadObservation>>>,
    transport: Arc<RpcTaskResultTransport>,
    sealed: std::sync::atomic::AtomicBool,
    #[cfg(novarocks_dev_controls)]
    root_observer: Option<crate::preparation_diagnostics::StatementObservationHandle>,
    #[cfg(novarocks_dev_controls)]
    read_observed: std::sync::atomic::AtomicBool,
}

impl RpcBoundedRootReadPort {
    pub(crate) fn new(transport: Arc<RpcTaskResultTransport>) -> Self {
        Self {
            #[cfg(all(test, novarocks_dev_controls))]
            original_read_observation: std::sync::Mutex::new(None),
            transport,
            sealed: std::sync::atomic::AtomicBool::new(false),
            #[cfg(novarocks_dev_controls)]
            root_observer: None,
            #[cfg(novarocks_dev_controls)]
            read_observed: std::sync::atomic::AtomicBool::new(false),
        }
    }

    #[cfg(all(test, novarocks_dev_controls))]
    pub(crate) fn observe_original_read_for_fixture(
        &self,
        original: std::sync::Weak<OriginalRootReadObservation>,
    ) {
        assert!(
            self.original_read_observation
                .lock()
                .unwrap()
                .replace(original)
                .is_none()
        );
    }

    #[cfg(novarocks_dev_controls)]
    pub(crate) fn with_root_observer(
        mut self,
        observer: Option<crate::preparation_diagnostics::StatementObservationHandle>,
    ) -> Self {
        self.root_observer = observer;
        self
    }
}

impl novarocks_query::api::BoundedRootReadPort for RpcBoundedRootReadPort {
    #[cfg(novarocks_dev_controls)]
    fn observe_delivery_receipt(
        &self,
        root: novarocks_execution_types::TaskIdentity,
        sequence: u64,
    ) {
        if let Some(observer) = &self.root_observer {
            observer.observe_root_delivery(root, sequence);
        }
    }

    fn read(
        &self,
        request: novarocks_execution_types::root_result::RootResultRead,
        physical_guard: novarocks_workload_control::ResultWindowAlias,
    ) -> Pin<
        Box<
            dyn Future<
                    Output = Result<
                        novarocks_query::api::RetainedRootReply,
                        RootResultFetchFailure,
                    >,
                > + Send
                + 'static,
        >,
    > {
        #[cfg(novarocks_dev_controls)]
        if let Some(observer) = &self.root_observer
            && !self
                .read_observed
                .swap(true, std::sync::atomic::Ordering::Relaxed)
        {
            observer.observe_first_root_read(&request);
        }
        let root = request.root_task();
        let sealed = self.sealed.load(std::sync::atomic::Ordering::Acquire);
        let route = self
            .transport
            .client_of(root)
            .map(|(client, address)| (client.clone(), address));
        let grace = self.transport.grace;
        #[cfg(all(test, novarocks_dev_controls))]
        let observation = self.original_read_observation.lock().unwrap().clone();
        let original = async move {
            let site = ExecutionFailureSite::RootRead { root };
            if sealed {
                return Err(RootResultFetchFailure::fatal(root_failure_input(
                    QueryFailureReason::ResultProtocol,
                    site,
                    "root reads are sealed",
                )));
            }
            let (client, address) = route.map_err(|error| {
                tracing::warn!(task = %root, error = %error, "Root read has no frozen route");
                RootResultFetchFailure::fatal(root_failure_input(
                    QueryFailureReason::ResultProtocol,
                    site,
                    "root read has no frozen route",
                ))
            })?;
            let deadline = grace.deadline_for(request.max_wait());
            let expires_at = tokio::time::Instant::now() + deadline;

            let response = client
                .fetch_root_result(&request, &address, expires_at)
                .await
                .map_err(|failure| project_root_failure(failure, root))?;
            // This checks the visible carrier against its full retained window;
            // logical body length supplies no physical refund or allocation
            // capacity receipt. The complete original grant stays owned below.
            let visible = match &response {
                novarocks_execution_types::root_result::RootReadResponse::Reply(reply) => {
                    match &reply.outcome {
                        novarocks_execution_types::root_result::RootReadOutcome::Data(data) => {
                            data.body().len() as u64
                        }
                        _ => 0,
                    }
                }
                _ => 0,
            } + novarocks_result_types::RootProfileV1::ENVELOPE_BYTES as u64;
            novarocks_query::api::RetainedRootReply::try_new(response, physical_guard, visible)
                .map_err(|error| {
                    tracing::warn!(task = %root, error = %error, "Root response conflicts with its retained window");
                    RootResultFetchFailure::fatal(root_failure_input(
                        QueryFailureReason::ResultProtocol,
                        site,
                        "root response conflicts with its retained window",
                    ))
                })
        };
        #[cfg(all(test, novarocks_dev_controls))]
        let original = async move {
            let result = original.await;
            if let (Err(failure), Some(observation)) =
                (&result, observation.and_then(|weak| weak.upgrade()))
            {
                observation.observe(failure);
            }
            result
        };
        Box::pin(original)
    }

    fn seal(
        &self,
        _sealed: novarocks_execution_types::root_lifetime::RootReadSealed,
    ) -> Result<(), QueryExecutionError> {
        self.sealed
            .store(true, std::sync::atomic::Ordering::Release);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn classify_fetch_root_result_rpc_status(
        error: tonic::Status,
        root: TaskIdentity,
    ) -> RootResultFetchFailure {
        project_root_failure(
            novarocks_coordinator_rpc::reads::root_status_for_test(error, root),
            root,
        )
    }

    fn root() -> TaskIdentity {
        TaskIdentity::new(
            novarocks_execution_types::QueryExecutionId::new(
                novarocks_execution_types::QueryId::new(61, 20),
                novarocks_execution_types::AttemptId::new(1).unwrap(),
            )
            .unwrap(),
            novarocks_execution_types::StageId::new(1).unwrap(),
            novarocks_execution_types::TaskId::new(1).unwrap(),
            novarocks_cluster_types::testkit::worker_process_id(),
        )
    }
    /// Every answered row: the reported reason, whether the same segment may
    /// be asked for again, and which owner the failure blames.
    fn assert_row(error: tonic::Status, reason: QueryFailureReason, retryable: bool) {
        assert_row_of(root(), error, reason, retryable);
    }
    fn assert_row_of(
        root: TaskIdentity,
        error: tonic::Status,
        reason: QueryFailureReason,
        retryable: bool,
    ) {
        let code = error.code();
        let failure = classify_fetch_root_result_rpc_status(error, root);
        assert_eq!(
            failure.input().fact(),
            reason.failure_fact(),
            "reason of {code:?}"
        );
        assert_eq!(failure.is_retryable(), retryable, "retry of {code:?}");
        let site = if reason == QueryFailureReason::BackendLost {
            ExecutionFailureSite::Backend {
                process: root.worker_process_id(),
            }
        } else {
            ExecutionFailureSite::RootRead { root }
        };
        assert_eq!(failure.input().site(), site, "site of {code:?}");
        assert!(!failure.error().message().contains("private"));
    }
    #[test]
    fn transient_statuses_may_be_asked_again_without_blaming_the_backend() {
        for (code, reason) in [
            (
                tonic::Code::DeadlineExceeded,
                QueryFailureReason::TransportDeadline,
            ),
            (
                tonic::Code::Unavailable,
                QueryFailureReason::TransportRefused,
            ),
            (tonic::Code::Cancelled, QueryFailureReason::TransportRefused),
            (tonic::Code::Unknown, QueryFailureReason::TransportRefused),
        ] {
            assert_row(
                tonic::Status::new(code, "private: transport error"),
                reason,
                true,
            );
        }
        // Text and a local timeout are not evidence of a lost connection.
        for error in [
            std::io::Error::other("connection closed"),
            std::io::Error::new(std::io::ErrorKind::TimedOut, "timed out"),
        ] {
            let mut status = tonic::Status::cancelled("private operation canceled");
            status.set_source(Arc::new(error));
            assert_row(status, QueryFailureReason::TransportRefused, true);
        }
    }
    #[test]
    fn an_observed_connection_loss_may_be_asked_again_and_blames_its_exact_backend() {
        let status = tonic::Status::from_error(Box::new(std::io::Error::new(
            std::io::ErrorKind::ConnectionReset,
            "private socket detail",
        )));
        assert_row(status, QueryFailureReason::BackendLost, true);
    }
    #[test]
    fn capacity_and_authorization_refusals_do_not_heal_by_asking_again() {
        assert_row(
            tonic::Status::resource_exhausted("private remote diagnostic"),
            QueryFailureReason::TransportCapacity,
            false,
        );
        for code in [
            tonic::Code::Unauthenticated,
            tonic::Code::PermissionDenied,
            tonic::Code::AlreadyExists,
            tonic::Code::Aborted,
        ] {
            assert_row(
                tonic::Status::new(code, "private refusal"),
                QueryFailureReason::TransportRefused,
                false,
            );
        }
    }
    #[test]
    fn outer_framing_and_answered_protocol_codes_are_not_remote_application_refusals() {
        for code in [
            tonic::Code::OutOfRange,
            tonic::Code::DataLoss,
            tonic::Code::Internal,
            tonic::Code::InvalidArgument,
            tonic::Code::FailedPrecondition,
            tonic::Code::Unimplemented,
            tonic::Code::NotFound,
        ] {
            assert_row(
                tonic::Status::new(code, "private text"),
                QueryFailureReason::ResultProtocol,
                false,
            );
        }
    }
    #[test]
    fn a_refusal_naming_a_process_reports_the_original_execution_as_gone() {
        let root = root();
        for responder in [
            root.worker_process_id(),
            novarocks_cluster_types::testkit::worker_process_id(),
        ] {
            assert_row_of(
                root,
                novarocks_rpc_transport::process_refusal::process_refusal(responder),
                QueryFailureReason::BackendLost,
                false,
            );
        }
    }
    #[tokio::test]
    async fn core_publication_async_dynamic_read_preserves_original_refused_classification() {
        let task = root();
        let transport = RpcTaskResultTransport {
            clients: BTreeMap::new(),
            endpoints: BTreeMap::new(),
            grace: TaskReadGrace::new(std::time::Duration::from_secs(1)),
        };
        let original = match transport.client_of(task) {
            Err(original) => original,
            Ok(_) => panic!("the original task has no frozen Client"),
        };
        let reply = transport
            .dynamic_filters_async(
                novarocks_execution_types::testkit::task_operation_id(),
                task,
                None,
            )
            .await;
        assert!(
            matches!(reply, Err(DynamicFilterReadError::Refused(detail)) if detail == original)
        );
    }
}
