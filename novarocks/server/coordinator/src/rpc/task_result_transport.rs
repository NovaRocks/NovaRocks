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
use novarocks_execution::task_execution::domain::DomainVersion;
use novarocks_execution::task_execution::operation::FetchTaskDynamicFilters;
use novarocks_execution::task_execution::{
    FinalTaskInfo, FinalTaskInfoKey, OperationOutcome, TaskIdentity, TaskOperationId,
};
use novarocks_execution_types::{SafeDetail, WorkerProcessDescriptor, failure::FailureProjection};
use novarocks_query::{
    api::QueryExecutionError,
    coordination::RootResultFetchFailure,
    execution_error::{ExecutionFailureInput, ExecutionFailureSite, QueryFailureReason},
};
use novarocks_rpc_codec::FieldPath;
use novarocks_rpc_codec::operation::{
    decode_operation_outcome, encode_fetch_dynamic_filters, encode_get_final_task_info,
};
use novarocks_rpc_codec::rpc::RpcMethod;
use novarocks_rpc_codec::status::decode_final_task_info;

use crate::runtime_filter::feedback::TaskRuntimeFilterFeedback;

use super::data_runtime::CoordinatorDataRuntime;
use super::transport::Client;

pub(crate) mod wire;
use wire::{
    classify_dynamic_filter_status, decode_dynamic_filter_response, encode_dynamic_filter_request,
};

/// What a final task info read answered.
///
/// Losing final info costs diagnostics only, so absence is a reported category
/// rather than an error: success and failure are decided by `TaskStatus`
/// alone.
#[derive(Clone, Debug)]
pub enum FinalTaskInfoRead {
    Available(Arc<FinalTaskInfo>),
    Unavailable(OperationOutcome),
}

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

/// What one dynamic filter read answered.
///
/// A version of `None` is the settled "nothing to fetch": either the task has
/// advertised nothing at all, or it went terminal and no longer retains the
/// payload it advertised. Both are answers, not failures -- the split source's
/// own wait cap degrades to unpruned enumeration -- so neither is an error
/// here.
#[derive(Clone, Debug)]
pub struct DynamicFilterRead {
    version: Option<DomainVersion>,
    feedback: Vec<TaskRuntimeFilterFeedback>,
}

impl DynamicFilterRead {
    pub const fn version(&self) -> Option<DomainVersion> {
        self.version
    }

    pub fn feedback(&self) -> &[TaskRuntimeFilterFeedback] {
        &self.feedback
    }
}

/// Why one dynamic filter read produced no answer.
///
/// The two are acted on differently and must not be collapsed. `Unavailable`
/// means the read did not complete -- the next turn asks again, and the split
/// source keeps waiting inside its own cap. `Refused` means the backend
/// answered that the request itself is not legal against the task it names,
/// which is a real disagreement between this coordinator's view of the task and
/// the backend's, and is never repaired by asking again.
#[derive(Clone, Debug)]
pub enum DynamicFilterReadError {
    Unavailable(String),
    Refused(String),
}

impl fmt::Display for DynamicFilterReadError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Unavailable(detail) | Self::Refused(detail) => formatter.write_str(detail),
        }
    }
}

use novarocks_execution_types::NodeExecutionRef;

#[derive(Debug, Clone)]
pub enum FinalNodeExecutionInfoRead {
    Available(novarocks_rpc_codec::lifecycle::terminal::QueryTerminalProfileContributionTelemetry),
    Unavailable(OperationOutcome),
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
            control.bind_clients(execution, data_runtime.handle(), &clients)?;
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
            let request = encode_dynamic_filter_request(operation, identity, acknowledged);
            let expires_at = tokio::time::Instant::now() + DYNAMIC_FILTER_READ_TIMEOUT;
            let mut grpc = tokio::time::timeout_at(
                expires_at,
                client.grpc_for_short_read(RpcMethod::FetchTaskDynamicFilters, expires_at),
            )
            .await
            .map_err(|_| {
                DynamicFilterReadError::Unavailable(format!(
                    "{address}: dynamic filter read could not acquire a channel in time"
                ))
            })?
            .map_err(|error| DynamicFilterReadError::Unavailable(error.to_string()))?;
            let response =
                tokio::time::timeout_at(expires_at, grpc.fetch_task_dynamic_filters(request))
                    .await
                    .map_err(|_| {
                        DynamicFilterReadError::Unavailable(format!(
                            "{address}: dynamic filter read did not answer in time"
                        ))
                    })?
                    .map(tonic::Response::into_inner)
                    .map_err(|error| classify_dynamic_filter_status(&address, &error))?;
            let read = decode_dynamic_filter_response(&address, identity, response)?;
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

/// What a `tonic::Status` is hiding, which its own `Display` never prints.
///
/// The classification below already reads `source()` to tell an HTTP/2
/// failure from a service-readiness one, and then the message threw it away.
/// So a broken connection reached every log and every client as the fixed
/// text `transport error`, and the io or h2 error that actually broke it --
/// a reset, a refused connection, a TLS alert -- was not recoverable from
/// outside the process. Whoever hits this next should not have to guess.
///
/// Transport-layer sources carry addresses and syscall errors, never
/// credential material; the status message itself is unchanged, so nothing
/// that was already redacted becomes visible here.
fn transport_error_chain(error: &tonic::Status) -> String {
    /// Enough to reach the io error under tonic and h2, bounded so a cyclic
    /// or pathological chain cannot turn one diagnostic into a flood.
    const MAX_DEPTH: usize = 8;

    let mut chain = String::new();
    let mut source = std::error::Error::source(error);
    for _ in 0..MAX_DEPTH {
        let Some(current) = source else {
            break;
        };
        chain.push_str(&format!("; caused by: {current}"));
        source = current.source();
    }
    if source.is_some() {
        chain.push_str("; caused by: ...");
    }
    chain
}

fn root_failure(
    reason: QueryFailureReason,
    site: ExecutionFailureSite,
    detail: &'static str,
) -> RootResultFetchFailure {
    RootResultFetchFailure::from_input(ExecutionFailureInput::new(
        reason.failure_fact(),
        SafeDetail::truncating(detail),
        site,
    ))
}

fn classify_fetch_root_result_rpc_status(
    error: tonic::Status,
    root: TaskIdentity,
) -> RootResultFetchFailure {
    // Private transport diagnostics are not a credential-redaction contract.
    tracing::warn!(task = %root, error = %error, chain = %transport_error_chain(&error), "Root result RPC failed");
    let mut source = std::error::Error::source(&error);
    for _ in 0..16 {
        let Some(current) = source else {
            break;
        };
        if current.is::<super::root_result_codec::RootWireProtocolError>() {
            return root_failure(
                QueryFailureReason::ResultProtocol,
                ExecutionFailureSite::RootRead { root },
                "root response violates its wire contract",
            );
        }
        source = current.source();
    }
    if super::transport::is_observed_connection_loss(&error) {
        return root_failure(
            QueryFailureReason::BackendLost,
            ExecutionFailureSite::Backend {
                process: root.worker_process_id(),
            },
            "the original backend connection was lost",
        );
    }
    let reason = match error.code() {
        tonic::Code::DeadlineExceeded => QueryFailureReason::TransportDeadline,
        tonic::Code::ResourceExhausted => QueryFailureReason::TransportCapacity,
        // Application-owned admission/refusal travels in the closed response
        // sum. These codes therefore report a broken request, framing, codec
        // or service contract, whether authored locally or by this endpoint.
        // Tonic can reject framing before the custom decoder supplies a source.
        tonic::Code::InvalidArgument
        | tonic::Code::FailedPrecondition
        | tonic::Code::Internal
        | tonic::Code::OutOfRange
        | tonic::Code::DataLoss
        | tonic::Code::Unimplemented
        | tonic::Code::NotFound => QueryFailureReason::ResultProtocol,
        _ => QueryFailureReason::TransportRefused,
    };
    root_failure(
        reason,
        ExecutionFailureSite::RootRead { root },
        "the root result transport did not complete the read",
    )
}

impl TaskResultTransport for RpcTaskResultTransport {
    fn final_node_execution_info(
        &self,
        node_execution: NodeExecutionRef,
        deadline: tokio::time::Instant,
    ) -> BoxFuture<'_, Result<FinalNodeExecutionInfoRead, String>> {
        Box::pin(async move {
            use novarocks_rpc_codec::operation::{
                FinalNodeExecutionRead, decode_final_node_execution_info,
                encode_final_node_execution_read,
            };
            let client = self
                .clients
                .get(&node_execution.worker_process_id())
                .ok_or("final node execution read is outside the frozen roster")?;
            let method = RpcMethod::GetFinalNodeExecutionInfo;
            // This is the single read for the entire node execution. Do not
            // retry or extend the diagnostic window after a late handshake.
            let mut grpc = client
                .grpc_for_short_read(method, deadline)
                .await
                .map_err(|err| err.to_string())?;
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            let max_wait = novarocks_execution_types::MaxWait::new(remaining)
                .map_err(|err| err.to_string())?;
            let response_max_bytes =
                std::num::NonZeroU64::new(client.method_message_limits(method).1 as u64)
                    .ok_or("zero node execution reply limit")?;
            let request = encode_final_node_execution_read(FinalNodeExecutionRead {
                node_execution,
                max_wait,
                response_max_bytes,
            });
            let response =
                tokio::time::timeout_at(deadline, grpc.get_final_node_execution_info(request))
                    .await
                    .map_err(|_| "final node execution read expired")?
                    .map_err(|err| format!("get_final_node_execution_info RPC failed: {err}"))?
                    .into_inner();
            match decode_final_node_execution_info(
                &response,
                node_execution,
                FieldPath::root("final_node_execution_info"),
            )
            .map_err(|e| e.to_string())?
            {
                Ok(info) => Ok(FinalNodeExecutionInfoRead::Available(info)),
                Err(outcome) => Ok(FinalNodeExecutionInfoRead::Unavailable(outcome)),
            }
        })
    }

    fn final_task_info(
        &self,
        key: FinalTaskInfoKey,
    ) -> BoxFuture<'_, Result<FinalTaskInfoRead, String>> {
        #[cfg(novarocks_dev_controls)]
        if let Ok((client, _)) = self.client_of(key.identity())
            && let Some(control) = client.control_rpc()
            && let Some(replay) = control.replay_for(key.identity())
        {
            return Box::pin(async move {
                self.client_of(replay.identity())?
                    .0
                    .retire_short_probe_channel()?;
                let (held, actual) = tokio::join!(biased;
                    self.read_final_info(replay),
                    self.read_final_info(key),
                );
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
            let request = encode_get_final_task_info(key);
            // Final info is a projection of a retained record, answered
            // immediately, so this bound only covers a backend that stopped
            // answering. It has to be bounded for the same reason as the poll
            // above, and more sharply: this read runs inside the attempt's drain,
            // whose whole point is not to hold a client-visible completion.
            let deadline = self.grace.deadline_for(std::time::Duration::ZERO);
            let expires_at = tokio::time::Instant::now() + deadline;
            let mut retry = true;
            let response = loop {
                let mut grpc = tokio::time::timeout_at(
                    expires_at,
                    client.grpc_for_short_read(RpcMethod::GetFinalTaskInfo, expires_at),
                )
                .await
                .map_err(|_| {
                    format!(
                        "{address}: final info read for task {identity} could not acquire a \
                         channel within {deadline:?}"
                    )
                })?
                .map_err(|error| error.to_string())?;
                let reply = tokio::time::timeout_at(
                    expires_at,
                    grpc.get_final_task_info(request.clone()),
                )
                .await
                .map_err(|_| {
                    format!(
                        "{address}: final info read for task {identity} did not answer within \
                         {deadline:?}"
                    )
                })?;
                match reply {
                    Ok(response) => break response.into_inner(),
                    Err(error) if error.code() == tonic::Code::Unavailable && retry => {
                        retry = false;
                    }
                    Err(error) => return Err(format!("get_final_task_info rpc failed: {error}")),
                }
            };
            let result = response
                .result
                .ok_or_else(|| format!("{address}: final info response carries no result"))?;
            match result {
                novarocks_proto::novarocks::get_final_task_info_response::Result::Info(info) => {
                    decode_final_task_info(key, &info, FieldPath::root("final_task_info"))
                        .map(|info| {
                            #[cfg(novarocks_dev_controls)]
                            if let Some(control) = client.control_rpc() {
                                control.remember_statistics(key);
                                control.read(identity, "statistics", 1);
                            }
                            FinalTaskInfoRead::Available(Arc::new(info))
                        })
                        .map_err(|error| format!("{address}: {error}"))
                }
                novarocks_proto::novarocks::get_final_task_info_response::Result::Unavailable(
                    outcome,
                ) => decode_operation_outcome(outcome, FieldPath::root("final_task_info"))
                    .map(FinalTaskInfoRead::Unavailable)
                    .map_err(|error| format!("{address}: {error}")),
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

    #[cfg(test)]
    pub(crate) fn is_sealed_for_fixture(&self) -> bool {
        self.sealed.load(std::sync::atomic::Ordering::Acquire)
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
        let backend = root.worker_process_id();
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
                return Err(root_failure(
                    QueryFailureReason::ResultProtocol,
                    site,
                    "root reads are sealed",
                ));
            }
            let (client, address) = route.map_err(|error| {
                tracing::warn!(task = %root, error = %error, "Root read has no frozen route");
                root_failure(
                    QueryFailureReason::ResultProtocol,
                    site,
                    "root read has no frozen route",
                )
            })?;
            let wire = novarocks_rpc_codec::root_result::transport::encode_read(&request);
            let deadline = grace.deadline_for(request.max_wait());
            let expires_at = tokio::time::Instant::now() + deadline;
            let (mut grpc, acquired) = tokio::time::timeout_at(
                expires_at, client.root_result_grpc_with_channel_identity(),
            ).await.map_err(|_| root_failure(QueryFailureReason::TransportDeadline, site,
                "root read channel acquisition exceeded its transport window"))?
                .map_err(|error| {
                    tracing::warn!(task = %root, address = %address, error = %error, "Root read channel acquisition failed");
                    if error.observed_connection_loss() {
                        root_failure(QueryFailureReason::BackendLost, ExecutionFailureSite::Backend { process: backend },
                            "the original backend connection was lost")
                    } else if matches!(error, super::transport::ChannelAcquisitionError::Fatal(_)) {
                        root_failure(QueryFailureReason::ResultProtocol, site, "root read channel binding violates its contract")
                    } else {
                        root_failure(QueryFailureReason::TransportRefused, site, "root read channel acquisition was refused")
                    }
                })?;
            // Cancelling a read only releases its HTTP/2 stream. Other roots
            // can still hold this multiplexed connection and its peer charge.
            let response = tokio::time::timeout_at(expires_at, async {
                grpc.ready().await.map_err(|error| {
                    tracing::warn!(task = %root, error = %error, "Root read channel was not ready");
                    if super::transport::is_observed_connection_loss(error.as_ref()) {
                        client.invalidate_channel_if_current(RpcMethod::FetchRootResult, &acquired);
                        root_failure(
                            QueryFailureReason::BackendLost,
                            ExecutionFailureSite::Backend { process: backend },
                            "the original backend connection was lost",
                        )
                    } else {
                        root_failure(
                            QueryFailureReason::TransportRefused,
                            site,
                            "root read channel was not ready",
                        )
                    }
                })?;
                let mut wire = tonic::Request::new(wire);
                wire.extensions_mut().insert(tonic::GrpcMethod::new(
                    "novarocks.WorkerService",
                    "FetchRootResult",
                ));
                let path = tonic::codegen::http::uri::PathAndQuery::from_static(
                    RpcMethod::FetchRootResult.contract().path,
                );
                grpc.unary(wire, path, super::root_result_codec::RootResultCodec)
                    .await
                    .map(tonic::Response::into_inner)
                    .map_err(|status| {
                        if super::transport::is_observed_connection_loss(&status) {
                            client.invalidate_channel_if_current(
                                RpcMethod::FetchRootResult,
                                &acquired,
                            );
                        }
                        classify_fetch_root_result_rpc_status(status, root)
                    })
            })
            .await
            .map_err(|_| {
                root_failure(
                    QueryFailureReason::TransportDeadline,
                    site,
                    "root read exceeded its transport window",
                )
            })??;
            let response = novarocks_rpc_codec::root_result::transport::decode_response(
                response,
                &request,
                request.consumed(),
                FieldPath::root("fetch_root_result"),
            )
            .map_err(|error| {
                tracing::warn!(task = %root, error = %error, "Invalid root response");
                root_failure(
                    QueryFailureReason::ResultProtocol,
                    site,
                    "root response violates its contract",
                )
            })?;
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
                    root_failure(QueryFailureReason::ResultProtocol, site, "root response conflicts with its retained window")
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
    use novarocks_coordination_types::AttemptFailureClass;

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
    #[test]
    fn remote_status_and_local_deadline_do_not_prove_backend_loss() {
        let root = root();
        for code in [
            tonic::Code::Unavailable,
            tonic::Code::DeadlineExceeded,
            tonic::Code::Unknown,
            tonic::Code::Cancelled,
        ] {
            let failure = classify_fetch_root_result_rpc_status(
                tonic::Status::new(code, "Service was not ready: transport error"),
                root,
            );
            assert_eq!(failure.class(), AttemptFailureClass::ExecutionFailure);
            assert_eq!(
                failure.input().site(),
                ExecutionFailureSite::RootRead { root }
            );
        }
        let capacity = classify_fetch_root_result_rpc_status(
            tonic::Status::resource_exhausted("private remote diagnostic"),
            root,
        );
        assert_eq!(capacity.class(), AttemptFailureClass::ResourceGovernance);
        assert_eq!(capacity.input().fact().resource(), None);
        assert!(!capacity.error().message().contains("private"));
    }
    #[test]
    fn original_typed_connection_loss_preserves_its_exact_backend() {
        let root = root();
        let status = tonic::Status::from_error(Box::new(std::io::Error::new(
            std::io::ErrorKind::ConnectionReset,
            "private socket detail",
        )));
        let failure = classify_fetch_root_result_rpc_status(status, root);
        assert_eq!(failure.class(), AttemptFailureClass::ExecutionFailure);
        assert_eq!(
            failure.input().site(),
            ExecutionFailureSite::Backend {
                process: root.worker_process_id()
            }
        );
        assert_eq!(
            failure.input().fact(),
            QueryFailureReason::BackendLost.failure_fact()
        );
        assert!(!failure.error().message().contains("private"));
    }
    #[test]
    fn unrelated_source_and_timeout_do_not_manufacture_connection_loss() {
        let root = root();
        for error in [
            std::io::Error::other("connection closed"),
            std::io::Error::new(std::io::ErrorKind::TimedOut, "timed out"),
        ] {
            let mut status = tonic::Status::cancelled("operation canceled");
            status.set_source(Arc::new(error));
            assert_eq!(
                classify_fetch_root_result_rpc_status(status, root).class(),
                AttemptFailureClass::ExecutionFailure
            );
        }
    }
    #[test]
    fn outer_framing_and_answered_protocol_codes_are_not_remote_application_refusals() {
        let root = root();
        for code in [
            tonic::Code::OutOfRange,
            tonic::Code::DataLoss,
            tonic::Code::Internal,
            tonic::Code::InvalidArgument,
            tonic::Code::FailedPrecondition,
            tonic::Code::Unimplemented,
            tonic::Code::NotFound,
        ] {
            let failure = classify_fetch_root_result_rpc_status(
                tonic::Status::new(code, "arbitrary text"),
                root,
            );
            assert_eq!(failure.class(), AttemptFailureClass::ContractViolation);
            assert_eq!(
                failure.input().site(),
                ExecutionFailureSite::RootRead { root }
            );
        }
    }
    #[test]
    fn a_status_with_no_cause_reports_no_chain() {
        assert!(transport_error_chain(&tonic::Status::resource_exhausted("full")).is_empty());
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
