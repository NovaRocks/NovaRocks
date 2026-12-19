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

//! Frozen task creation across the real 1FE+3BE process boundary.
//!
//! A create is decided by its exact task identity: the first legal round wins
//! and prepares the task, and every later request for that identity is
//! answered from the task that round created, whatever body it carries. The
//! coordinator freezes each static plan once per statement, freezes a create's
//! metadata once when the create is first admitted, resends exactly those
//! bytes, and lets go of them once the create is answered.
//!
//! The backend half is observed through its own receipts and the create
//! markers it prints; the coordinator half through the task-creation gauges it
//! exports, which fall only when a payload's last holder drops it.

use crate::scenario::{ScenarioDeclaration, ScenarioHeavyReason, ScenarioObservation};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc;
use std::thread;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail, ensure};
use novarocks_cluster_harness::{QueryLifecycleStatementObservation, TestClusterOwner};
use novarocks_cluster_types::RpcEndpoint;
use novarocks_cluster_types::{CoordinatorProcessId, WorkerProcessId};
use novarocks_execution_types::ordered_retained_stream::exchange::ExchangeUnitSequence;
use novarocks_execution_types::{MaxWait, OperationKind};
use novarocks_proto::{common, novarocks as proto};
use novarocks_rpc_trust::RpcEndpointConnector;
use novarocks_test_trino_client::{
    CancelHandle, PendingStatement, StatementFailure, StatementResult, TrinoError, TrinoValue,
};

use crate::actors::sql::SqlSession;
use crate::scenario::{Scenario, ScenarioContext, ScenarioFeatures, ScenarioLaunchConfig};

use super::query_lifecycle::{
    NID2_FENCE_QUERY, await_fresh_task_create, await_resource_convergence,
    await_token_scoped_marker, resource_snapshot,
};
use super::rpc::{
    HEARTBEAT_PATH, RawUnaryConnection, RawUnaryResponse, authorization_header,
    combine_raw_cleanup, heartbeat_catalog_mode, only_successful_receipt,
    raw_apply_task_operations_until, raw_creation_header, raw_operation_envelope, raw_unary,
    raw_unary_response, raw_unary_until,
};
use super::sql_execution_controls::{SelectedStatement, SqlIntentOwner, StatementSpec};

#[path = "task_creation_constant_capacity.rs"]
pub(super) mod constant_capacity;

#[path = "raw_creation_controls.rs"]
mod raw_creation_controls;

const REQUIRED_BACKENDS: usize = 3;
const BASELINE_QUERY: &str = "SELECT v FROM (SELECT 1 AS v UNION ALL SELECT 2) t ORDER BY v";
const POLL_INTERVAL: Duration = Duration::from_millis(50);
/// Normal context fencing and release are small control operations.
const CONTROL_PATH: &str = "/novarocks.WorkerService/ApplyTaskControlOperations";

const CREATE_APPLIED: &str = novarocks_observation_markers::TASK_CREATE_APPLIED;
const CREATE_IDEMPOTENT: &str = novarocks_observation_markers::TASK_CREATE_IDEMPOTENT;
const CREATE_ACK_DROPPED: &str = novarocks_observation_markers::TASK_CREATE_ACK_DROPPED;

const STATIC_FRAGMENTS_FROZEN: &str = "novarocks_task_static_fragments_frozen_total";
const STATIC_FRAGMENTS_RETAINED: &str = "novarocks_task_static_fragments_retained";
const CREATES_PRICED: &str = "novarocks_task_creates_priced_total";
const CREATES_FROZEN: &str = "novarocks_task_creates_frozen_total";
const CREATE_PAYLOADS_RETAINED: &str = "novarocks_task_create_payloads_retained";

pub fn scenarios() -> Vec<Box<dyn Scenario>> {
    let mut scenarios: Vec<Box<dyn Scenario>> = vec![
        Box::new(FrozenReplayAndMembership::default()),
        Box::new(CreationPayloadLifetime::default()),
        Box::new(NormalCloseRetainedAdmission),
        Box::new(AcceptedPreparationControlRaces),
        Box::new(CumulativeTaskCreation { explicit: false }),
        Box::new(CumulativeTaskCreation { explicit: true }),
    ];
    scenarios.extend(constant_capacity::scenarios());
    scenarios
}

fn require_three_backends(context: &mut ScenarioContext) -> Result<()> {
    let actual = context.handle().be_count();
    ensure!(
        actual == REQUIRED_BACKENDS,
        "{} requires 1FE+3BE, but the runner launched 1FE+{actual}BE",
        context.name()
    );
    context.action("verified 1FE+3BE topology");
    Ok(())
}

struct CumulativeTaskCreation {
    explicit: bool,
}

fn default_cumulative_wait_millis(kind: OperationKind) -> u64 {
    u64::try_from(MaxWait::default_for(kind).get().as_millis())
        .expect("the production operation default fits the wire")
}

const CUMULATIVE_CREATION_WINDOW: u32 = 256;
const CUMULATIVE_RECEIVER_STAGE: u32 = 1;
const CUMULATIVE_SENDER_STAGE: u32 = 2;
const CUMULATIVE_RECEIVER_NODE: i32 = 10;

struct CumulativeExchange<'a> {
    receiver: &'a RawBackendSession,
    receiver_count: u32,
    endpoint: proto::QueryControlEndpoint,
    sender_fragment: bytes::Bytes,
    receiver_fragment: proto::FrozenFragment,
    edge: u32,
}

impl<'a> CumulativeExchange<'a> {
    fn new(context: &mut ScenarioContext, receiver: &'a RawBackendSession) -> Result<Self> {
        use prost::Message;
        let endpoint = context.handle().rpc_be_endpoint(receiver.index)?;
        let physical_edge = 1;
        let edge =
            novarocks_execution_types::task_execution::domain::ExchangeEdgeId::from_physical_ordinal(physical_edge)
                .context("project the cumulative physical exchange edge")?
                .get();
        Ok(Self {
            receiver,
            receiver_count: 0,
            endpoint: proto::QueryControlEndpoint {
                host: endpoint.host().into(),
                port: u32::from(endpoint.port()),
            },
            sender_fragment: compiled_fragment(
                CUMULATIVE_SENDER_STAGE,
                1,
                None,
                RawSink::Stream { multicast: false },
                &[],
            )
            .encode_to_vec()
            .into(),
            receiver_fragment: compiled_fragment(
                CUMULATIVE_RECEIVER_STAGE,
                1,
                Some((physical_edge, false)),
                RawSink::CountOnly,
                &[],
            ),
            edge,
        })
    }

    fn install_receiver(
        &mut self,
        context: &mut ScenarioContext,
        sender: &RawBackendSession,
        tasks: &std::ops::RangeInclusive<u32>,
    ) -> Result<CumulativeExchangeRoute> {
        let first = *tasks.start();
        let last = *tasks.end();
        let id = self.receiver_count + 1;
        let mut receiver = RawCreate::values(self.receiver, id);
        receiver.pipeline_dop = 1;
        receiver.exchange_input = true;
        let mut metadata = receiver.metadata();
        let descriptor = metadata.descriptor.as_mut().expect("fixture descriptor");
        let destination = proto::TaskExchangeDestination {
            task: descriptor.identity.clone(),
            task_key: descriptor.task_key,
            destination_node_id: CUMULATIVE_RECEIVER_NODE,
            endpoint: Some(self.endpoint.clone()),
        };
        descriptor
            .topology
            .as_mut()
            .expect("fixture topology")
            .inbound[0]
            .sources = tasks
            .clone()
            .map(|task_id| {
                let task = RawCreate::values(sender, task_id);
                proto::TaskExchangeSource {
                    task: Some(proto::TaskIdentity {
                        query_execution_id: task.node_execution.query_execution_id,
                        stage_id: CUMULATIVE_SENDER_STAGE,
                        task_id,
                        worker_process_id: task.node_execution.worker_process_id.clone(),
                    }),
                    task_key: Some(task.task_key()),
                    sender_ordinal: task_id - first,
                }
            })
            .collect();
        super::exchange_normal_close::install_prepared_exchange_task(
            context,
            self.receiver,
            self.receiver_fragment.clone(),
            metadata,
            id == 1,
        )
        .with_context(|| {
            format!(
                "install BE[{}] receiver {id} for cumulative Tasks {first} through {last}",
                self.receiver.index
            )
        })?;
        self.receiver_count = id;
        Ok(CumulativeExchangeRoute {
            destination,
            fragment: self.sender_fragment.clone(),
            edge: self.edge,
            first,
            sender_count: last - first + 1,
        })
    }
}

struct CumulativeExchangeRoute {
    destination: proto::TaskExchangeDestination,
    fragment: bytes::Bytes,
    edge: u32,
    first: u32,
    sender_count: u32,
}

impl CumulativeExchangeRoute {
    fn sender_operation(&self, session: &RawBackendSession, task_id: u32) -> proto::TaskOperation {
        use prost::Message;
        let mut sender = RawCreate::values(session, task_id);
        sender.pipeline_dop = 1;
        sender.initial_domains.push(proto::TaskDomainUpdate {
            domain: Some(proto::task_domain_update::Domain::OpenExchangeEdges(
                proto::OpenExchangeEdgesDomain {
                    version: 1,
                    edge_ids: vec![self.edge],
                },
            )),
        });
        let mut metadata = sender.metadata();
        let descriptor = metadata.descriptor.as_mut().expect("fixture descriptor");
        descriptor
            .identity
            .as_mut()
            .expect("fixture identity")
            .stage_id = CUMULATIVE_SENDER_STAGE;
        descriptor
            .topology
            .as_mut()
            .expect("fixture topology")
            .outbound = vec![proto::TaskExchangeEdge {
            edge_id: self.edge,
            destination_node_id: CUMULATIVE_RECEIVER_NODE,
            partitioning: proto::ExchangePartitioning::Unpartitioned as i32,
            destinations: vec![self.destination.clone()],
            sender_ordinal: task_id - self.first,
            sender_count: self.sender_count,
        }];
        metadata
            .assignment
            .as_mut()
            .expect("fixture assignment")
            .sink_edge_ids = vec![self.edge];
        proto::TaskOperation {
            envelope: Some(raw_operation_envelope(sender.max_wait_millis)),
            operation: Some(proto::task_operation::Operation::CreateTask(
                proto::CreateTaskRequest {
                    frozen_fragment: self.fragment.clone(),
                    creation_metadata: metadata.encode_to_vec().into(),
                },
            )),
        }
    }
}

fn create_cumulative_tasks(
    context: &mut ScenarioContext,
    session: &RawBackendSession,
    client: &super::rpc::RawUnaryClient,
    tasks: std::ops::RangeInclusive<u32>,
    exchange: &mut CumulativeExchange<'_>,
) -> Result<()> {
    let route = exchange.install_receiver(context, session, &tasks)?;
    let mut tasks = tasks;
    let mut batch_index = 0;
    while !tasks.is_empty() {
        let batch_first = *tasks.start();
        let operations = tasks
            .by_ref()
            .take(CUMULATIVE_CREATION_WINDOW as usize)
            .map(|task| route.sender_operation(session, task))
            .collect::<Vec<_>>();
        let batch_last = batch_first + u32::try_from(operations.len())? - 1;
        let operation_ids = operations
            .iter()
            .map(|op| {
                op.envelope
                    .as_ref()
                    .and_then(|env| env.operation_id.clone())
                    .context("missing Create operation ID")
            })
            .collect::<Result<Vec<_>>>()?;
        let response: RawUnaryResponse<proto::ApplyTaskOperationsResponse> = client
            .response_with_hold_until(
                "/novarocks.WorkerService/ApplyTaskOperations",
                &session.authorization,
                proto::ApplyTaskOperationsRequest {
                    creation_header: if batch_first == 1 {
                        session.creation_header.clone()
                    } else {
                        None
                    },
                    operations,
                    response_max_bytes: super::rpc::RAW_ORDINARY_RESPONSE_MAX_BYTES,
                },
                None,
                session.original_deadline,
            )
            .with_context(|| format!("cumulative Apply for Tasks {batch_first}–{batch_last}"))?;
        ensure!(
            response.grpc_status == 0,
            "cumulative Apply for Tasks {batch_first}–{batch_last} returned grpc-status={} message={:?}",
            response.grpc_status,
            response.grpc_message,
        );
        let body = response
            .message
            .context("cumulative Apply omitted its reply payload")?;
        if batch_first == 1 {
            session.verify_first_header(&body)?;
        } else {
            ensure!(
                body.header_receipt.is_none(),
                "unexpected cumulative header"
            );
        }
        let replies = body.receipts;
        ensure!(
            replies.len() == operation_ids.len(),
            "cumulative Apply omitted a Task reply"
        );
        for (reply, expected) in replies.iter().zip(operation_ids) {
            ensure!(
                reply.operation_id.as_ref() == Some(&expected),
                "cumulative Apply changed the original operation ID"
            );
            ensure!(
                outcome(reply)? == proto::TaskOperationOutcome::Accepted,
                "cumulative Apply for Tasks {batch_first}–{batch_last} did not accept an original identity: {reply:?}"
            );
        }
        batch_index += 1usize;
        if batch_index.is_multiple_of(16) || tasks.is_empty() {
            context.action(format!(
                "accepted cumulative Create Tasks through {batch_last}"
            ));
        }
    }
    Ok(())
}

fn create_paced_cumulative_tasks(
    context: &mut ScenarioContext,
    session: &RawBackendSession,
    client: &super::rpc::RawUnaryClient,
    first: u32,
    count: u32,
    exchange: &mut CumulativeExchange<'_>,
) -> Result<()> {
    context.action(format!(
        "start an independent pacing stream with at most {CUMULATIVE_CREATION_WINDOW} unfinished Tasks"
    ));
    thread::scope(|scope| {
        let (confirm, confirmations) = mpsc::sync_channel(1);
        let (cancel, canceled) = tokio::sync::oneshot::channel::<()>();
        let stream = scope.spawn(move || {
            let mut tasks = BTreeMap::new();
            let mut pacing = CumulativeTaskPacing {
                confirm,
                stopped_prefix: 0,
                confirmed: 0,
                previously_created: first - 1,
            };
            tokio::runtime::Runtime::new()?.block_on(async {
                let observation = read_cumulative_tasks(
                    session,
                    cumulative_subscription(session, 2, 0),
                    count,
                    CUMULATIVE_SENDER_STAGE,
                    true,
                    &mut tasks,
                    Some(&mut pacing),
                );
                tokio::select! {
                    biased;
                    result = observation => result.map(|_| ()),
                    _ = canceled => Ok(()),
                }
            })
        });
        // The sender subscription is live throughout pacing. Receiver
        // creates are valid accesses at each new exchange window.
        let wait_for_stopped = |through| -> Result<()> {
            let confirmed = confirmations
                .recv_timeout(
                    session
                        .original_deadline
                        .saturating_duration_since(Instant::now()),
                )
                .with_context(|| format!("wait for a pacing Bookmark through {through}"))?;
            ensure!(
                confirmed == through,
                "pacing expected actual Task stops through {through}, observed through {confirmed}"
            );
            Ok(())
        };
        let creation = (|| {
            wait_for_stopped(first - 1)?;
            for start in (first..=count).step_by(CUMULATIVE_CREATION_WINDOW as usize) {
                let through = count.min(start + CUMULATIVE_CREATION_WINDOW - 1);
                create_cumulative_tasks(context, session, client, start..=through, exchange)?;
                wait_for_stopped(through)?;
            }
            Ok(())
        })();
        if creation.is_err() {
            drop(cancel);
        }
        let observation = stream
            .join()
            .map_err(|_| anyhow::anyhow!("cumulative Task pacing stream panicked"))
            .and_then(|result| result)
            .context("read the independent cumulative Task pacing stream");
        combine_raw_cleanup(creation, observation)
    })?;
    context.action(format!(
        "confirmed actual Task stops through {count} in the pacing stream"
    ));
    Ok(())
}

struct CumulativeTaskPacing {
    confirm: mpsc::SyncSender<u32>,
    stopped_prefix: u32,
    confirmed: u32,
    previously_created: u32,
}

impl CumulativeTaskPacing {
    fn confirm_bookmark(
        &mut self,
        tasks: &BTreeMap<u32, CumulativeTaskObservation>,
        count: u32,
    ) -> Result<()> {
        while self.stopped_prefix < count
            && tasks
                .get(&(self.stopped_prefix + 1))
                .is_some_and(|task| task.ready(true))
        {
            self.stopped_prefix += 1;
        }
        let through = if self.confirmed < self.previously_created {
            self.previously_created
        } else {
            (self.confirmed + CUMULATIVE_CREATION_WINDOW).min(count)
        };
        if self.confirmed < through && through <= self.stopped_prefix {
            self.confirm
                .try_send(through)
                .context("confirm the current cumulative Task pacing window")?;
            self.confirmed = through;
        }
        Ok(())
    }
}

fn cumulative_subscription(
    session: &RawBackendSession,
    generation: u64,
    resume_revision: u64,
) -> proto::SubscribeTaskStatusRequest {
    proto::SubscribeTaskStatusRequest {
        node_execution: Some(session.node_execution_under(session.coordinator, 1)),
        generation,
        resume_revision,
    }
}

#[derive(Default, Debug, Eq, PartialEq)]
struct CumulativeTaskObservation {
    status: Option<novarocks_execution_types::TaskState>,
    stopped_version: Option<u64>,
}

impl CumulativeTaskObservation {
    fn ready(&self, require_stop: bool) -> bool {
        use novarocks_execution_types::TaskState;
        if require_stop {
            self.stopped_version.is_some()
                && matches!(self.status, Some(TaskState::Finished | TaskState::Canceled))
        } else {
            self.status.is_some()
        }
    }

    fn observe(&mut self, require_stop: bool, ready: &mut usize, update: impl FnOnce(&mut Self)) {
        *ready -= usize::from(self.ready(require_stop));
        update(self);
        *ready += usize::from(self.ready(require_stop));
    }
}

fn observe_cumulative_tasks(
    session: &RawBackendSession,
    request: proto::SubscribeTaskStatusRequest,
    expected: u32,
    stage: u32,
    require_stop: bool,
    tasks: &mut BTreeMap<u32, CumulativeTaskObservation>,
) -> Result<u64> {
    tokio::runtime::Runtime::new()?.block_on(read_cumulative_tasks(
        session,
        request,
        expected,
        stage,
        require_stop,
        tasks,
        None,
    ))
}

async fn read_cumulative_tasks(
    session: &RawBackendSession,
    request: proto::SubscribeTaskStatusRequest,
    expected: u32,
    stage: u32,
    require_stop: bool,
    tasks: &mut BTreeMap<u32, CumulativeTaskObservation>,
    mut pacing: Option<&mut CumulativeTaskPacing>,
) -> Result<u64> {
    use bytes::{Buf, Bytes, BytesMut};
    use novarocks_rpc_codec::FieldPath;
    use novarocks_rpc_codec::identity::decode_node_execution_ref;
    use novarocks_rpc_codec::operation::{CoveredStatusStreamFact, decode_revision_status_event};
    use prost::Message;

    let node_execution = decode_node_execution_ref(
        request
            .node_execution
            .as_ref()
            .context("missing cumulative NodeExecution")?,
        FieldPath::root("cumulative_node_execution"),
    )?;
    let mut ready = tasks
        .values()
        .filter(|task| task.ready(require_stop))
        .count();
    let mut last_bookmark = None;
    tokio::time::timeout_at(session.original_deadline.into(), async {
        let stream = session
            .connector
            .connect()
            .await
            .map_err(anyhow::Error::msg)?;
        let (mut sender, connection) = h2::client::handshake(stream).await?;
        let connection_job = tokio::spawn(connection);
        let result = async {
            let headers = http::Request::builder()
                .method("POST")
                .uri("/novarocks.WorkerService/SubscribeTaskStatus")
                .header(http::header::CONTENT_TYPE, "application/grpc")
                .header("te", "trailers")
                .header(http::header::AUTHORIZATION, &session.authorization)
                .body(())?;
            let (response, mut send) = sender.send_request(headers, false)?;
            let payload = request.encode_to_vec();
            let mut frame = vec![0];
            frame.extend_from_slice(&u32::try_from(payload.len())?.to_be_bytes());
            frame.extend_from_slice(&payload);
            send.send_data(Bytes::from(frame), true)?;
            let response = response.await?;
            ensure!(
                response.status().as_u16() == 200,
                "cumulative stream HTTP {}",
                response.status()
            );
            let mut body = response.into_body();
            let mut pending = BytesMut::new();
            let mut initial_complete = false;
            while let Some(chunk) = body.data().await {
                let chunk = chunk?;
                body.flow_control().release_capacity(chunk.len())?;
                pending.extend_from_slice(&chunk);
                while pending.len() >= 5 {
                    ensure!(
                        pending[0] == 0,
                        "cumulative stream returned compressed data"
                    );
                    let length = u32::from_be_bytes(pending[1..5].try_into()?) as usize;
                    ensure!(
                        length <= 8 * 1024 * 1024,
                        "cumulative stream frame exceeds fixture capacity"
                    );
                    if pending.len() < length + 5 {
                        break;
                    }
                    let frame = proto::TaskStatusStreamEvent::decode(&pending[5..length + 5])?;
                    pending.advance(length + 5);
                    let event =
                        decode_revision_status_event(&frame, FieldPath::root("cumulative_stream"))?;
                    let task_index =
                        |task: novarocks_execution_types::TaskIdentity| -> Result<u32> {
                            task.verify_node_execution(node_execution)?;
                            let id = task.task_id().get();
                            ensure!(
                                task.stage_id().get() == stage && (1..=expected).contains(&id),
                                "cumulative stream named unexpected Task {task:?}"
                            );
                            Ok(id)
                        };
                    match event.fact {
                        CoveredStatusStreamFact::Status(value) => {
                            use novarocks_execution_types::TaskState;
                            ensure!(
                                !matches!(value.state(), TaskState::Failed | TaskState::Aborted),
                                "cumulative Task reached an unexpected terminal state: {value:?}"
                            );
                            tasks
                                .entry(task_index(value.identity())?)
                                .or_default()
                                .observe(require_stop, &mut ready, |task| {
                                    task.status = Some(value.state())
                                });
                        }
                        CoveredStatusStreamFact::FinalCounters(value) => {
                            tasks
                                .entry(task_index(value.identity())?)
                                .or_default()
                                .observe(require_stop, &mut ready, |task| {
                                    task.stopped_version = Some(value.version().get())
                                });
                        }
                        CoveredStatusStreamFact::CatchUpComplete(value) => {
                            ensure!(
                                value.generation == request.generation && !initial_complete,
                                "cumulative stream returned an invalid catch-up boundary"
                            );
                            initial_complete = true;
                        }
                        CoveredStatusStreamFact::Bookmark(value) => {
                            last_bookmark = Some((value.covered_prefix, value.source_cut));
                            ensure!(
                                value.generation == request.generation
                                    && value.covered_prefix >= request.resume_revision,
                                "cumulative stream returned an invalid bookmark"
                            );
                            if initial_complete
                                && value.covered_prefix == value.source_cut
                            {
                                if let Some(pacing) = pacing.as_deref_mut() {
                                    pacing.confirm_bookmark(tasks, expected)?;
                                }
                                if ready == expected as usize {
                                    return Ok(value.covered_prefix);
                                }
                            }
                        }
                    }
                }
            }
            bail!(
                "cumulative stream ended with {} of {expected} Tasks: {:?}",
                tasks.len(),
                body.trailers().await?
            )
        }
        .await;
        connection_job.abort();
        let _ = connection_job.await;
        result
    })
    .await
    .with_context(|| {
        let first_missing = (1..=expected).find(|id| {
            !tasks.get(id).is_some_and(|task| task.ready(require_stop))
        });
        format!(
            "cumulative observation exhausted the original scenario deadline: \
             ready={ready}/{expected}, first_missing={first_missing:?}, last_bookmark={last_bookmark:?}"
        )
    })?
}

impl Scenario for CumulativeTaskCreation {
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures::primary("task.lifecycle")
    }

    fn declaration(&self) -> ScenarioDeclaration {
        let declaration = ScenarioDeclaration::container(file!()).with_workers(REQUIRED_BACKENDS);
        if self.explicit {
            declaration.with_heavy(ScenarioHeavyReason {
                reason: "scale",
                detail: "Exercises 32,769 actual Task admissions on one Worker NodeExecution",
            })
        } else {
            declaration
        }
    }

    fn is_explicit_stage(&self) -> bool {
        self.explicit
    }

    fn name(&self) -> &'static str {
        if self.explicit {
            "task-creation/backend-cumulative-beyond-former-count"
        } else {
            "task-creation/node-execution-beyond-former-count"
        }
    }

    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        use prost::Message;

        require_three_backends(context)?;
        let started = Instant::now();
        context.action("freeze the original cumulative Task header for BE[0]");
        let session = RawBackendSession::connect(context, 0, None, None)?;
        let count = if self.explicit { 32_769 } else { 4_096 };
        let mut receiver_session = None;
        let result = (|| {
            let memory_before = self
                .explicit
                .then(|| super::result_delivery_support::observe_process_memory(context, 0))
                .transpose()?;
            receiver_session = Some(
                RawBackendSession::connect(
                    context,
                    1,
                    Some((session.query_id, session.coordinator)),
                    None,
                )
                .context("establish the matching cumulative exchange NodeExecution on BE[1]")?,
            );
            let receiver = receiver_session
                .as_ref()
                .expect("cumulative receiver NodeExecution");
            let mut exchange = CumulativeExchange::new(context, receiver)?;
            let mut connection =
                RawUnaryConnection::connect_until(&session.connector, session.original_deadline)?;
            let client = connection.client();
            let creation = (|| {
                let mut observed = BTreeMap::new();
                let mut resume = 0;
                let mut request_bytes = None;
                // The first Apply installs the node execution. A subscription
                // before its header receipt would race a missing address.
                let initial = if self.explicit {
                    CUMULATIVE_CREATION_WINDOW
                } else {
                    10
                };
                create_cumulative_tasks(context, &session, &client, 1..=initial, &mut exchange)?;
                if !self.explicit {
                    let request = cumulative_subscription(&session, 1, 0);
                    context
                        .action("observe the first ten cumulative Tasks with generation 1 and R=0");
                    resume = observe_cumulative_tasks(
                        &session,
                        request,
                        10,
                        CUMULATIVE_SENDER_STAGE,
                        false,
                        &mut observed,
                    )
                    .context(
                        "apply the generation 1 Bookmark for the first ten cumulative Tasks",
                    )?;
                    context.action(format!(
                        "applied the generation 1 Bookmark and disconnected at R={resume}"
                    ));
                    request_bytes =
                        Some(cumulative_subscription(&session, 3, resume).encoded_len());
                }
                create_paced_cumulative_tasks(
                    context,
                    &session,
                    &client,
                    initial + 1,
                    count,
                    &mut exchange,
                )?;
                Ok((observed, resume, request_bytes))
            })();
            drop(client);
            let (mut observed, resume, request_bytes) =
                combine_raw_cleanup(creation, connection.close())?;
            let mut receiver_facts = BTreeMap::new();
            let drained = observe_cumulative_tasks(
                receiver,
                cumulative_subscription(receiver, 1, 0),
                exchange.receiver_count,
                CUMULATIVE_RECEIVER_STAGE,
                true,
                &mut receiver_facts,
            )
            .context("observe each cumulative exchange receiver finish after native EOF")?;
            ensure!(
                receiver_facts
                    .values()
                    .all(|task| task.status
                        == Some(novarocks_execution_types::TaskState::Finished)),
                "a cumulative exchange receiver stopped without successful EOF"
            );
            context.action(format!(
                "BE[1] drained {} exact exchange receiver rosters and stopped at covered revision {drained}",
                exchange.receiver_count,
            ));
            let wait = default_cumulative_wait_millis(OperationKind::ReleaseNodeExecution);
            for owner in [receiver, &session] {
                let receipt =
                    release_session_with_wait(owner, wait, "close after cumulative creation")?;
                ensure!(
                    receipt.outcome == proto::ReleaseNodeExecutionOutcome::Released as i32,
                    "first close failed: {receipt:?}"
                );
            }
            let generation = 3;
            let subscription = cumulative_subscription(&session, generation, resume);
            if let Some(bytes) = request_bytes {
                ensure!(
                    subscription.encoded_len() == bytes,
                    "Task count changed the resume request size"
                );
            }
            context.action(format!(
                "observe cumulative terminal facts with generation {generation}, R={resume}"
            ));
            let covered = observe_cumulative_tasks(
                &session,
                subscription,
                count,
                CUMULATIVE_SENDER_STAGE,
                true,
                &mut observed,
            )
            .with_context(|| {
                format!("apply cumulative terminal facts for generation {generation} at R={resume}")
            })?;
            context.action(format!("applied cumulative terminal Bookmark at {covered}"));
            if !self.explicit {
                let mut unbroken = BTreeMap::new();
                observe_cumulative_tasks(
                    &session,
                    cumulative_subscription(&session, 4, 0),
                    count,
                    CUMULATIVE_SENDER_STAGE,
                    true,
                    &mut unbroken,
                )
                .context(
                    "compare cumulative terminal facts against a generation 4 replay from R=0",
                )?;
                ensure!(
                    observed == unbroken,
                    "resumed and full streams disagree on terminal Task evidence"
                );
                let late = session.apply(
                    RawCreate::values(&session, count + 1).operation(),
                    "late Create after Release",
                )?;
                ensure!(
                    outcome(&late)? == proto::TaskOperationOutcome::NodeExecutionTerminalReceipt,
                    "late Task crossed the Release fence: {late:?}"
                );
            }
            context.action(format!("BE[0] accepted {count} Tasks and reported their stops through revision {covered} after resuming at {resume}"));
            let memory = self
                .explicit
                .then(|| super::result_delivery_support::observe_process_memory(context, 0))
                .transpose()?;
            Ok((resume, covered, memory_before, memory))
        })();
        let closed = result.is_ok();
        let mut release = |session: &RawBackendSession| {
            let receipt = session.release(context)?;
            ensure!(
                receipt == proto::ReleaseNodeExecutionOutcome::AlreadyTerminal
                    || !closed && receipt == proto::ReleaseNodeExecutionOutcome::Released,
                "unexpected cleanup reply on BE[{}]: {receipt:?}",
                session.index
            );
            context.action(format!(
                "released cumulative NodeExecution on BE[{}]",
                session.index
            ));
            Ok(())
        };
        let sender_cleanup = release(&session);
        let receiver_cleanup = receiver_session.as_ref().map_or(Ok(()), release);
        let cleanup = combine_raw_cleanup(sender_cleanup, receiver_cleanup);
        let (resume, covered, memory_before, memory_before_release) =
            combine_raw_cleanup(result, cleanup)?;
        if self.explicit {
            let memory_after_release =
                super::result_delivery_support::observe_process_memory(context, 0)?;
            std::fs::write(
                context
                    .scenario_root()
                    .join("cumulative-task-creation.json"),
                serde_json::to_vec_pretty(&serde_json::json!({
                    "accepted_count": count,
                "resume_revision":resume,
                    "covered_prefix": covered,
                    "elapsed_millis": started.elapsed().as_millis(),
                    "worker_memory_before": memory_before,
                    "worker_memory_before_release": memory_before_release,
                    "worker_memory_after_release": memory_after_release,
                }))?,
            )?;
        }
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// task-creation/frozen-replay-and-membership
// ---------------------------------------------------------------------------

/// Same-identity creates across the real authenticated boundary.
///
/// One backend receives, over its own RPC listener, a legal create, the
/// identical create again, and a create for the same identity whose every
/// body fact differs. The first wins; both replays are answered with the
/// winner's identity and a current status, without interpreting the replay a
/// second time. A request under another coordinator process, another attempt or
/// another backend's identity never reads that receipt. A create whose initial
/// domain names a member its descriptor never froze is accepted, then fails
/// preparation while retaining its identity. After
/// the context is released, a replay still cannot bring a task back.
#[derive(Default)]
struct FrozenReplayAndMembership {
    observation: raw_creation_controls::RawCreationObservationOwner,
}

impl Scenario for FrozenReplayAndMembership {
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures::primary("task.lifecycle")
    }

    fn declaration(&self) -> ScenarioDeclaration {
        ScenarioDeclaration::container(file!())
            .with_workers(REQUIRED_BACKENDS)
            .with_observation(ScenarioObservation::Prelaunch(
                "direct Task control for frozen replay and membership",
            ))
    }

    fn name(&self) -> &'static str {
        "task-creation/frozen-replay-and-membership"
    }

    fn test_session_plan(
        &self,
        _launch: &ScenarioLaunchConfig,
        _root: &std::path::Path,
        cluster_size: usize,
        deadline: std::time::Instant,
    ) -> Result<Option<novarocks_cluster_harness::test_sessions::ClusterTestSessionPlan>> {
        Ok(Some(self.observation.freeze(cluster_size, deadline)?))
    }

    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        require_three_backends(context)?;
        let (query_id, coordinator) = self.observation.take_identity(context.deadline())?;
        let session = RawBackendSession::establish_declared(context, 0, query_id, coordinator)?;
        self.observation.verify_worker(session.backend)?;
        let applied = |context: &mut ScenarioContext| session.marker_count(context, CREATE_APPLIED);
        let idempotent =
            |context: &mut ScenarioContext| session.marker_count(context, CREATE_IDEMPOTENT);
        context.action(format!(
            "established raw query context {} on BE[0] through its authenticated RPC listener",
            session.execution_label()
        ));

        let replay_epoch = std::time::Instant::now();
        // Each new RPC gets a real new Worker carrier. Preserve the complete
        // original header/credential snapshot for every replay.
        let original_header = session
            .creation_header
            .clone()
            .context("the raw session lost its original Establish")?;
        let active =
            session.apply_header(original_header.clone(), "active original Establish replay")?;
        ensure!(
            outcome(&active)? == proto::TaskOperationOutcome::Idempotent,
            "the unchanged active Establish must be idempotent: {active:?}"
        );
        let Some(proto::task_operation_verdict::Ack::NodeExecution(active_ack)) =
            receipt_verdict(&active)?.ack.as_ref()
        else {
            bail!("active Establish replay lost its typed Context acknowledgement: {active:?}");
        };
        ensure!(
            active_ack.node_execution.as_ref()
                == Some(&session.node_execution_under(session.coordinator, 1))
                && active_ack.state == proto::NodeExecutionState::Active as i32,
            "active Establish replay changed the actual Context: {active_ack:?}"
        );
        let current_credential = session.advance_original_credential_epoch()?;
        ensure!(
            session.creation_header.as_ref() == Some(&original_header),
            "credential advance rewrote the immutable original Establish"
        );
        let stale = session.apply_header(
            original_header.clone(),
            "unchanged original Establish after actual credential advance",
        )?;
        ensure!(
            outcome(&stale)? == proto::TaskOperationOutcome::NodeExecutionConflict,
            "the old original Establish must conflict with the advanced current credential: {stale:?}"
        );
        let Some(proto::task_operation_verdict::Ack::NodeExecution(stale_ack)) =
            receipt_verdict(&stale)?.ack.as_ref()
        else {
            bail!("conflicting original Establish lost its current Context receipt: {stale:?}");
        };
        ensure!(
            stale_ack.node_execution.as_ref()
                == Some(&session.node_execution_under(session.coordinator, 1))
                && stale_ack.state == proto::NodeExecutionState::Active as i32,
            "conflicting original Establish changed the active Context: {stale_ack:?}"
        );
        ensure!(
            session.creation_header.as_ref() == Some(&original_header),
            "the exact replay source changed after credential comparison"
        );
        std::fs::write(
            context.scenario_root().join("active-establish-replay.json"),
            serde_json::to_vec_pretty(&serde_json::json!({
                "query_id_high": session.query_id.hi,
                "query_id_low": session.query_id.lo,
                "worker_process": session.backend.to_string(),
                "original_operation_preserved": true,
                "active_replay": "Idempotent",
                "credential_advance": "Apply",
                "current_credential_lease": current_credential.credential_domain_id,
                "current_credential_epoch": current_credential.epoch,
                "unchanged_original_replay_after_advance": "NodeExecutionConflict",
                "carrier_evidence": "distinct RPC submissions; Worker issues carrier identities",
                "comparison_evidence": "active Pure Idempotent requires the actual current-credential comparison; no independent M or getter counter",
                "material_omitted": true,
            }))?,
        )?;
        context.action("the unchanged active Establish replay returned Idempotent; an actual same-lease credential advance returned Apply, and replaying the untouched original operation then returned NodeExecutionConflict; the original snapshot and all later Create bodies remain unchanged");

        // The winner.
        let first = RawCreate::values(&session, 1);
        let accepted = session.apply(first.operation(), "first CreateTask")?;
        ensure!(
            outcome(&accepted)? == proto::TaskOperationOutcome::Accepted,
            "the first legal create must win, got {accepted:?}"
        );
        let original = receipt_verdict(&accepted)?
            .ack
            .clone()
            .context("the winning create returned no acknowledgement")?;
        ensure!(
            matches!(original, proto::task_operation_verdict::Ack::CreateTask(_)),
            "the winning create acknowledged something other than a task: {original:?}"
        );
        await_count(context, "the winner's create marker", 1, applied)?;
        context.action("the first legal create won and applied exactly one task on BE[0]");

        // The identical request, and the same identity with every body fact
        // changed: parallelism and its frozen domain, kernel key, instance
        // ordinal and sink.
        let exact = session.apply(first.operation(), "exact CreateTask replay")?;
        let mut variant = first.clone();
        variant.kernel_key_low = 2;
        variant.pipeline_dop = 3;
        variant.sink = RawSink::Result;
        variant.instance_ordinal = 9;
        let changed = session.apply(variant.operation(), "changed-body CreateTask replay")?;
        for (label, replay) in [("exact", &exact), ("changed-body", &changed)] {
            ensure!(
                outcome(replay)? == proto::TaskOperationOutcome::Idempotent,
                "an {label} replay of a created identity must be idempotent, got {replay:?}"
            );
            ensure!(
                receipt_verdict(replay)?
                    .ack
                    .as_ref()
                    .is_some_and(|ack| same_create_entity(&original, ack)),
                "an {label} replay must retain the winner's entity with a current status, got {replay:?}"
            );
        }
        await_count(context, "both replays' idempotent markers", 2, idempotent)?;
        ensure!(
            applied(context)? == 1,
            "a replay applied a second creation for one identity"
        );
        context.action(
            "exact and changed-body replays retained the original entity; nothing was applied, interpreted again",
        );

        // Another scope never reads this identity's receipt.
        let mut foreign_coordinator = first.clone();
        foreign_coordinator.node_execution = session.node_execution_under(
            CoordinatorProcessId::try_from_uuid(uuid::Uuid::now_v7())
                .expect("fresh UUIDv7 is a valid CoordinatorProcessId"),
            1,
        );
        let mut next_attempt = first.clone();
        next_attempt.node_execution = session.node_execution_under(session.coordinator, 2);
        let mut foreign_backend = first.clone();
        let stranger = WorkerProcessId::try_from_uuid(uuid::Uuid::now_v7())
            .expect("fresh UUIDv7 is a valid WorkerProcessId");
        foreign_backend.backend_override = Some(stranger);
        let mut scope_outcomes = Vec::new();
        for (label, mut request) in [
            ("another coordinator process", foreign_coordinator),
            ("another attempt", next_attempt),
            ("another backend's identity", foreign_backend),
        ] {
            request.max_wait_millis = 50;
            let receipt = session.apply(request.operation(), label)?;
            let verdict = outcome(&receipt)?;
            ensure!(
                !matches!(
                    verdict,
                    proto::TaskOperationOutcome::Accepted | proto::TaskOperationOutcome::Idempotent
                ) && receipt_verdict(&receipt)?.ack.is_none(),
                "a create under {label} read or created a task: {receipt:?}"
            );
            scope_outcomes.push(format!("{label}={verdict:?}"));
        }
        ensure!(
            applied(context)? == 1,
            "a create under another scope applied a task"
        );
        context.action(format!(
            "creates under other scopes read no receipt and applied nothing: {}",
            scope_outcomes.join(", ")
        ));

        // Membership is checked by the accepted preparation. Failure retains
        // the spent identity, so a later legal body cannot replace it.
        let mut refused = RawCreate::values(&session, 2);
        refused.initial_domains = vec![proto::TaskDomainUpdate {
            domain: Some(proto::task_domain_update::Domain::OpenExchangeEdges(
                proto::OpenExchangeEdgesDomain {
                    version: 1,
                    edge_ids: vec![7],
                },
            )),
        }];
        let refusal = session.apply(refused.operation(), "CreateTask naming an unfrozen edge")?;
        ensure!(
            outcome(&refusal)? == proto::TaskOperationOutcome::Accepted,
            "the task is accepted before its initial domain is interpreted, got {refusal:?}"
        );
        await_count(
            context,
            "the failed preparation's terminal marker",
            2,
            |context| {
                session.marker_count(
                    context,
                    novarocks_observation_markers::TASK_TERMINAL_RETAINED,
                )
            },
        )?;
        let mut legal = refused.clone();
        legal.initial_domains.clear();
        let won = session.apply(
            legal.operation(),
            "legal body replay after failed preparation",
        )?;
        let refusal_ack = receipt_verdict(&refusal)?.ack.as_ref();
        ensure!(
            outcome(&won)? == proto::TaskOperationOutcome::Idempotent
                && receipt_verdict(&won)?.ack.as_ref().is_some_and(|ack| {
                    refusal_ack.is_some_and(|first| same_create_entity(first, ack))
                }),
            "a failed accepted identity cannot be replaced by another body, got {won:?}"
        );
        ensure!(
            applied(context)? == 2,
            "the second identity must be accepted only once"
        );
        context.action(
            "an initial domain naming an unfrozen edge failed after acceptance, and the same identity remained spent",
        );

        // After release nothing is created again.
        let released = session.release(context)?;
        let after = session.apply(first.operation(), "CreateTask replay after release")?;
        let verdict = outcome(&after)?;
        ensure!(
            verdict != proto::TaskOperationOutcome::Accepted,
            "a replay after release created a task again: {after:?}"
        );
        if verdict == proto::TaskOperationOutcome::Idempotent {
            ensure!(
                receipt_verdict(&after)?
                    .ack
                    .as_ref()
                    .is_some_and(|ack| same_create_entity(&original, ack)),
                "a retained answer after release must name the original entity, got {after:?}"
            );
        }
        ensure!(
            applied(context)? == 2,
            "a replay after release applied a creation"
        );
        context.action(format!(
            "released the context ({released:?}); a later replay answered {verdict:?} and applied nothing"
        ));
        super::result_delivery_support::await_idle(
            context,
            "active-establish-replay",
            "after-original-release",
            replay_epoch,
        )?;
        Ok(())
    }
}

/// One raw, authenticated Session against one backend, holding an
/// established query context of its own.
pub(super) struct RawBackendSession {
    pub(super) next_snapshot_generation: AtomicU64,
    pub(super) index: usize,
    pub(super) connector: RpcEndpointConnector,
    pub(super) control_connector: RpcEndpointConnector,
    pub(super) authorization: String,
    pub(super) backend: WorkerProcessId,
    pub(super) coordinator: CoordinatorProcessId,
    pub(super) query_id: common::UniqueId,
    pub(super) creation_header: Option<proto::NodeExecutionCreationHeader>,
    pub(super) original_deadline: std::time::Instant,
}

impl RawBackendSession {
    // A fresh snapshot starts from revision zero, but the Worker remembers
    // the last stream generation even after its connection has closed.
    pub(super) fn fresh_status_snapshot(&self) -> proto::SubscribeTaskStatusRequest {
        let generation = self
            .next_snapshot_generation
            .fetch_add(1, Ordering::Relaxed);
        cumulative_subscription(self, generation, 0)
    }

    pub(super) fn establish(context: &mut ScenarioContext, index: usize) -> Result<Self> {
        Self::establish_with_identity(context, index, None, None, None)
    }

    /// Allocate the existing fixture identity once, before role launch when declared.
    pub(super) fn declare_identity() -> (common::UniqueId, CoordinatorProcessId) {
        static NEXT_SESSION: AtomicU64 = AtomicU64::new(1);
        let query_id = common::UniqueId {
            hi: 0x5b5b,
            lo: ((u64::from(std::process::id()) << 32)
                | NEXT_SESSION.fetch_add(1, Ordering::Relaxed)) as i64,
        };
        (
            query_id,
            CoordinatorProcessId::try_from_uuid(uuid::Uuid::now_v7())
                .expect("fresh UUIDv7 is a valid CoordinatorProcessId"),
        )
    }

    /// Use the request identities fixed by this direct consumer before role launch.
    pub(super) fn establish_declared(
        context: &mut ScenarioContext,
        index: usize,
        query_id: common::UniqueId,
        coordinator: CoordinatorProcessId,
    ) -> Result<Self> {
        Self::establish_with_identity(context, index, Some((query_id, coordinator)), None, None)
    }

    fn establish_with_identity(
        context: &mut ScenarioContext,
        index: usize,
        shared: Option<(common::UniqueId, CoordinatorProcessId)>,
        expected_backend: Option<WorkerProcessId>,
        catalog: Option<&novarocks_connector_types::CatalogHandle>,
    ) -> Result<Self> {
        let session =
            Self::connect_with_catalog(context, index, shared, expected_backend, catalog)?;
        let header = session
            .creation_header
            .clone()
            .context("missing original creation header")?;
        let receipt = session.apply_header(header, "create node execution")?;
        ensure!(
            outcome(&receipt)? == proto::TaskOperationOutcome::Accepted,
            "the raw creation header must be accepted, got {receipt:?}"
        );
        Ok(session)
    }

    pub(super) fn establish_catalog(
        context: &mut ScenarioContext,
        index: usize,
        backend: WorkerProcessId,
        catalog: &novarocks_connector_types::CatalogHandle,
    ) -> Result<Self> {
        Self::establish_with_identity(context, index, None, Some(backend), Some(catalog))
    }

    /// Authenticate the target and freeze an unsent header for a real first batch.
    pub(super) fn connect(
        context: &mut ScenarioContext,
        index: usize,
        shared: Option<(common::UniqueId, CoordinatorProcessId)>,
        expected_backend: Option<WorkerProcessId>,
    ) -> Result<Self> {
        Self::connect_with_catalog(context, index, shared, expected_backend, None)
    }
    fn connect_with_catalog(
        context: &mut ScenarioContext,
        index: usize,
        shared: Option<(common::UniqueId, CoordinatorProcessId)>,
        expected_backend: Option<WorkerProcessId>,
        catalog: Option<&novarocks_connector_types::CatalogHandle>,
    ) -> Result<Self> {
        // FE topology uses the harness-advertised endpoint, which can be a
        // proxy listener separate from the original installed Data endpoint.
        let endpoint = context.handle().rpc_be_endpoint(index)?;
        let port = endpoint.port();
        let rows = context.handle().coordinator_worker_topology()?;
        let row = rows
            .iter()
            .find(|row| row.grpc_port == Some(port))
            .with_context(|| format!("backend topology omitted BE[{index}] at {endpoint}"))?;
        ensure!(
            row.is_eligible_live(),
            "BE[{index}] must be eligible and live, row={row:?}"
        );
        let backend = row
            .verified_process_id()
            .context("parse the target backend process identity")?;
        ensure!(
            expected_backend.is_none_or(|expected| expected == backend),
            "BE[{index}] topology process {backend} differs from authenticated launch {expected_backend:?}"
        );
        let control_endpoint = context.handle().rpc_be_control_endpoint(index)?;
        let (endpoint, control_endpoint) = if expected_backend.is_some() {
            let installed = &context.handle().runtime().be[index];
            (
                RpcEndpoint::from_host_port(endpoint.host(), installed.grpc)
                    .map_err(anyhow::Error::msg)?,
                RpcEndpoint::from_host_port(control_endpoint.host(), installed.control_grpc)
                    .map_err(anyhow::Error::msg)?,
            )
        } else {
            (endpoint, control_endpoint)
        };
        let mode = context.handle().rpc_trust_mode();
        let connector = context.handle().rpc_probe_connector(endpoint, mode)?;
        let control_connector = context
            .handle()
            .rpc_probe_connector(control_endpoint, mode)?;
        let trust = context.handle().rpc_probe_trust()?;
        let authorization = authorization_header(&trust)?;
        let heartbeat: proto::HeartbeatResponse = raw_unary_until(
            control_connector.clone(),
            HEARTBEAT_PATH,
            &authorization,
            proto::HeartbeatRequest {},
            context.deadline(),
        )?;
        super::rpc::verify_heartbeat_process(&heartbeat, backend)?;
        let catalog_mode = heartbeat_catalog_mode(&heartbeat)?;
        let (query_id, coordinator) = shared.unwrap_or_else(Self::declare_identity);
        let mut session = Self {
            next_snapshot_generation: AtomicU64::new(1),
            index,
            original_deadline: context.deadline(),
            connector,
            control_connector,
            authorization,
            backend,
            coordinator,
            creation_header: None,
            query_id,
        };
        let target_node_execution = session.node_execution_under(session.coordinator, 1);
        let mut header = raw_creation_header(target_node_execution, catalog_mode);
        if let Some(handle) = catalog {
            use novarocks_proto::catalog::node_execution_catalog_assignment::Mode;
            let Some(Mode::StaticHandles(handles)) = header
                .catalog_assignment
                .as_mut()
                .and_then(|assignment| assignment.mode.as_mut())
            else {
                bail!("large read requires the verified static catalog")
            };
            *handles =
                novarocks_rpc_codec::catalog::encode_catalog_handles(std::slice::from_ref(handle));
        }
        session.creation_header = Some(header);
        Ok(session)
    }

    /// Advance exactly the original empty-storage credential domain through
    /// the real task RPC. Keep the frozen creation header
    /// immutable; existing RawCreate carries no context credential epoch.
    fn advance_original_credential_epoch(&self) -> Result<proto::NodeExecutionCredentialDomain> {
        let establish = self
            .creation_header
            .as_ref()
            .context("the raw session lost its original Establish")?;
        let target_node_execution = establish
            .node_execution
            .clone()
            .context("the original Establish omitted its exact Context")?;
        ensure!(
            target_node_execution == self.node_execution_under(self.coordinator, 1),
            "the original Establish belongs to a different Context"
        );
        let mut credential = establish
            .initial_credential
            .clone()
            .context("the original Establish omitted its credential domain")?;
        ensure!(
            credential.descriptors.is_empty(),
            "the direct replay fixture must not depend on external storage credentials"
        );
        credential.epoch = credential
            .epoch
            .checked_add(1)
            .context("the original credential epoch cannot advance")?;
        let receipt = self.apply(
            proto::TaskOperation {
                envelope: Some(raw_operation_envelope(15_000)),
                operation: Some(proto::task_operation::Operation::UpdateNodeExecution(
                    proto::UpdateNodeExecutionRequest {
                        advance_domain: Some(proto::AdvanceNodeExecutionDomainRequest {
                            node_execution: Some(target_node_execution.clone()),
                            domain: Some(proto::NodeExecutionDomainUpdate {
                                domain: Some(
                                    proto::node_execution_domain_update::Domain::Credential(
                                        credential.clone(),
                                    ),
                                ),
                            }),
                        }),
                    },
                )),
            },
            "advance the exact original Context credential epoch",
        )?;
        ensure!(
            outcome(&receipt)? == proto::TaskOperationOutcome::Accepted,
            "the exact next credential epoch was not accepted: {receipt:?}"
        );
        let Some(proto::task_operation_verdict::Ack::NodeExecution(ack)) =
            receipt_verdict(&receipt)?.ack.as_ref()
        else {
            bail!("credential advance omitted its typed Context acknowledgement: {receipt:?}");
        };
        ensure!(
            ack.node_execution.as_ref() == Some(&target_node_execution)
                && ack.state == proto::NodeExecutionState::Active as i32
                && ack.accepted_domains.len() == 1,
            "credential advance changed the exact active Context or receipt cardinality: {ack:?}"
        );
        let domain = &ack.accepted_domains[0];
        ensure!(
            domain.progression == proto::AcceptedDomainProgression::Apply as i32
                && matches!(domain.receipt.as_ref(),
                Some(proto::node_execution_domain_receipt::Receipt::Credential(current))
                if current.credential_domain_id == credential.credential_domain_id && current.accepted_epoch == credential.epoch),
            "credential advance did not attest the same lease and actual next epoch Apply: {domain:?}"
        );
        Ok(credential)
    }

    /// This session's query context, under `coordinator` and `attempt`.
    pub(super) fn node_execution_under(
        &self,
        coordinator: CoordinatorProcessId,
        attempt: u64,
    ) -> proto::NodeExecutionRef {
        proto::NodeExecutionRef {
            query_execution_id: Some(proto::QueryExecutionId {
                query_id: Some(self.query_id),
                attempt_id: attempt,
            }),
            coordinator_process_id: Some(proto::CoordinatorProcessId {
                value: coordinator.to_bytes().to_vec(),
            }),
            worker_process_id: Some(proto::WorkerProcessId {
                value: self.backend.to_bytes().to_vec(),
            }),
        }
    }

    fn execution_label(&self) -> String {
        format!("{}:{}", self.query_id.hi, self.query_id.lo)
    }

    /// How many `marker` lines this backend printed for this session's first
    /// attempt.
    fn marker_count(&self, context: &mut ScenarioContext, marker: &str) -> Result<usize> {
        let needle = format!("{marker} execution_id={}:1 ", self.execution_label());
        context.handle().be_log_count(self.index, &needle)
    }

    pub(super) fn apply(
        &self,
        operation: proto::TaskOperation,
        subject: &str,
    ) -> Result<proto::TaskOperationReceipt> {
        only_successful_receipt(
            raw_apply_task_operations_until(
                &self.connector,
                &self.authorization,
                vec![operation],
                self.original_deadline,
            )?,
            subject,
        )
    }

    fn verify_first_header(&self, body: &proto::ApplyTaskOperationsResponse) -> Result<()> {
        let header = self
            .creation_header
            .as_ref()
            .context("missing frozen header")?;
        let id = header
            .envelope
            .as_ref()
            .and_then(|e| e.operation_id.as_ref())
            .context("missing original header ID")?;
        let receipt = body
            .header_receipt
            .as_ref()
            .context("missing first header receipt")?;
        ensure!(
            receipt.operation_id.as_ref() == Some(id)
                && outcome(receipt)? == proto::TaskOperationOutcome::Accepted
                && matches!(receipt_verdict(receipt)?.ack.as_ref(), Some(proto::task_operation_verdict::Ack::NodeExecution(ack)) if ack.node_execution==header.node_execution),
            "first batch returned an incorrect header: {receipt:?}"
        );
        Ok(())
    }

    pub(super) fn first_create(
        &self,
        operation: proto::TaskOperation,
    ) -> Result<proto::TaskOperationReceipt> {
        let id = operation
            .envelope
            .as_ref()
            .and_then(|e| e.operation_id.clone())
            .context("missing first Create ID")?;
        let response = super::rpc::raw_apply_until(
            &self.connector,
            &self.authorization,
            self.creation_header.clone(),
            vec![operation],
            self.original_deadline,
        )?;
        ensure!(
            response.grpc_status == 0,
            "first batch failed: {:?}",
            response.grpc_message
        );
        let mut body = response.message.context("missing first batch reply")?;
        self.verify_first_header(&body)?;
        ensure!(
            body.receipts.len() == 1 && body.receipts[0].operation_id.as_ref() == Some(&id),
            "first batch must answer the original Create: {body:?}"
        );
        Ok(body.receipts.remove(0))
    }

    pub(super) fn apply_header(
        &self,
        header: proto::NodeExecutionCreationHeader,
        subject: &str,
    ) -> Result<proto::TaskOperationReceipt> {
        let response = super::rpc::raw_apply_until(
            &self.connector,
            &self.authorization,
            Some(header.clone()),
            Vec::new(),
            self.original_deadline,
        )?;
        super::rpc::only_header_receipt(response, &header, subject)
    }
    /// The acknowledgement seals admission. Observe actual stops separately.
    pub(super) fn release(
        &self,
        context: &mut ScenarioContext,
    ) -> Result<proto::ReleaseNodeExecutionOutcome> {
        let ack = release_session(self)?;
        let outcome = proto::ReleaseNodeExecutionOutcome::try_from(ack.outcome)?;
        context.action(format!(
            "BE[{}] acknowledged closure of {}: {outcome:?}",
            self.index,
            self.execution_label()
        ));
        Ok(outcome)
    }
}

#[derive(Clone, Copy)]
pub(super) enum RawSink {
    CountOnly,
    ClientRows,
    Result,
    Stream { multicast: bool },
}

/// Author immutable package facts through the checked production constructors.
/// No runtime capability, legacy tree, or test-only library helper is involved.
pub(super) fn compiled_fragment(
    fragment_id: u32,
    dop: u32,
    input: Option<(u32, bool)>,
    sink: RawSink,
    rows: &[i64],
) -> proto::FrozenFragment {
    use arrow_array::Int64Array;
    use arrow_schema::{DataType, Field};
    use novarocks_expression_types::{ExprKind, RootOrdinal, RootScope};
    use novarocks_functions::{ConstantPool, FunctionValueType};
    use novarocks_physical_plan::*;
    use novarocks_scalar_types::{
        CompileCheckpoints, CompileControlError, CompilePhase, EvaluationDemand,
        PureCompileControl, SemanticParameters,
    };
    use prost::Message;
    use std::collections::BTreeMap;
    use std::sync::Arc;
    struct Control;
    impl PureCompileControl for Control {
        fn checkpoint(&self, _: CompilePhase, _: u32) -> Result<(), CompileControlError> {
            Ok(())
        }
    }
    let root = NodeId::new(10);
    let value = ValueId::new(1);
    let ty = FunctionValueType::new(DataType::Int64, false);
    let mut builder = FragmentBuilder::new(FragmentId::new(fragment_id));
    let mut cuts = FragmentCuts::default();
    let partitioning = || EdgePartitioning {
        source: Distribution::Singleton,
        source_multiplicity: RowMultiplicity::SingleCopy,
        destination: Distribution::Singleton,
        destination_multiplicity: RowMultiplicity::SingleCopy,
        routing_only: Box::default(),
    };
    let cut_value = || CutValue {
        value,
        ty: ty.clone(),
    };
    let mut constants = ConstantPools::empty();
    if let Some((edge, multicast)) = input {
        let edge = EdgeId::new(edge);
        builder
            .insert_value(ValueDef {
                id: value,
                ty: ty.clone(),
                origin: if multicast {
                    ValueOrigin::CteImport {
                        edge,
                        producer_fragment: FragmentId::new(2),
                        producer_value: value,
                    }
                } else {
                    ValueOrigin::ExchangeImport {
                        edge,
                        source_value: value,
                    }
                },
            })
            .expect("receiver value");
        builder
            .add_exchange_source(
                root,
                edge,
                Box::from([(value, value)]),
                Box::from([value]),
                Distribution::Singleton,
                RowMultiplicity::SingleCopy,
            )
            .expect("receiver node");
        cuts.inbound = Box::from([InboundFragmentCut {
            order: novarocks_physical_plan::ExchangeInputOrder::Unordered,
            edge,
            kind: if multicast {
                EdgeKind::CteMulticast(novarocks_physical_plan::CteDeliveryMode::Coupled)
            } else {
                EdgeKind::Stream
            },
            source_fragment: FragmentId::new(2),
            destination_node: root,
            imports: Box::from([CutImport {
                source: cut_value(),
                destination: value,
            }]),
            partitioning: partitioning(),
            source_port: novarocks_physical_plan::FragmentOutputPort::Root,
            delivery: novarocks_physical_plan::DeliveryRequirement::DemandDriven,
            payload: novarocks_physical_plan::ExchangePayloadContract::Relational,
        }]);
    } else {
        builder
            .insert_value(ValueDef {
                id: value,
                ty: ty.clone(),
                origin: ValueOrigin::NodeOutput {
                    node: root,
                    output_ordinal: 0,
                },
            })
            .expect("values output");
        let mut cells: Vec<Box<[RootOrdinal]>> = Vec::new();
        if !rows.is_empty() {
            let array = Int64Array::from(rows.to_vec());
            let source = ConstantPool::try_new(
                Arc::new(Field::new("v", DataType::Int64, false)),
                ty.clone(),
                arrow_array::Array::to_data(&array),
                novarocks_functions::ConstantValidation::INPUT_DERIVED,
                CompilePhase::Validate,
                &Control,
            )
            .expect("BIGINT constant owner");
            constants
                .insert(ConstantPoolId::new(0), source)
                .expect("constant pool");
            for ordinal in 0..rows.len() {
                let expression = builder
                    .unit(root)
                    .unwrap()
                    .add(
                        None,
                        ty.clone(),
                        ExprKind::Constant(ConstantReference {
                            pool: ConstantPoolId::new(0),
                            ordinal: ordinal as u32,
                        }),
                    )
                    .expect("constant expression");
                let ordinal = builder
                    .unit(root)
                    .unwrap()
                    .root(expression, EvaluationDemand::Value, RootScope::AllPorts)
                    .unwrap();
                cells.push(Box::from([ordinal]));
            }
        }
        builder
            .add_values(root, cells.into_boxed_slice(), Box::from([value]))
            .expect("values node");
        if !rows.is_empty() {
            let mut work = CompileCheckpoints::try_new(&Control, CompilePhase::Validate).unwrap();
            let ports = builder.node_ports(root).unwrap();
            let unit = builder
                .take_unit_builder(root)
                .unwrap()
                .seal(ports, &mut work)
                .unwrap()
                .finish(BTreeMap::new(), &mut work)
                .unwrap();
            builder.install_unit(root, Arc::new(unit)).unwrap();
            work.finish().unwrap();
        }
    }
    let sink = match sink {
        RawSink::CountOnly => {
            FragmentSink::RootResult(Box::new(novarocks_result_types::RootOutputContract::new(
                novarocks_result_types::RootProfileId::V1,
                novarocks_result_types::FrozenRootOutput::CountOnly,
            )))
        }
        RawSink::ClientRows => {
            use novarocks_result_types::{
                ClientRenderSchema, FrozenRootOutput, RenderColumn, RenderField,
                RenderPresentation, RenderType, RootOutputContract, RootProfileId,
            };
            // This fixture authors one actual non-null I64 root occurrence.
            // LocalCompiler binds its slot from the original package layout.
            let schema = ClientRenderSchema::try_new(
                novarocks_result_types::ClientPresentationFamily::TrinoJson(
                    novarocks_result_types::TrinoJsonFacts {
                        parametric_datetime: true,
                        parametric_interval: false,
                        variant: true,
                        variant_binary: true,
                        number: false,
                    },
                ),
                vec![RenderColumn {
                    source_ordinal: 0,
                    source_slot: None,
                    name: "v".into(),
                    field: RenderField {
                        presentation: RenderPresentation::TrinoValue,
                        nullable: false,
                        render_type: RenderType::SignedInteger(64),
                    },
                }],
                1,
            )
            .expect("checked original one-column ClientRows root declaration");
            FragmentSink::RootResult(Box::new(RootOutputContract::new(
                RootProfileId::V1,
                FrozenRootOutput::ClientRows(schema),
            )))
        }
        RawSink::Result => FragmentSink::Result,
        RawSink::Stream { multicast } => {
            cuts.outbound = (1..=if multicast { 2 } else { 1 })
                .map(|edge| OutboundFragmentCut {
                    edge: EdgeId::new(edge),
                    kind: if multicast {
                        EdgeKind::CteMulticast(novarocks_physical_plan::CteDeliveryMode::Coupled)
                    } else {
                        EdgeKind::Stream
                    },
                    destination_fragment: FragmentId::new(if edge == 2 { 3 } else { 1 }),
                    destination_node: root,
                    projection: Box::from([cut_value()]),
                    destination_imports: Box::from([CutImport {
                        source: cut_value(),
                        destination: value,
                    }]),
                    partitioning: partitioning(),
                    source_port: novarocks_physical_plan::FragmentOutputPort::Root,
                    delivery: novarocks_physical_plan::DeliveryRequirement::DemandDriven,
                    payload: novarocks_physical_plan::ExchangePayloadContract::Relational,
                })
                .collect::<Vec<_>>()
                .into_boxed_slice();
            if multicast {
                FragmentSink::Multicast {
                    edges: Box::from([EdgeId::new(1), EdgeId::new(2)]),
                }
            } else {
                FragmentSink::Stream {
                    edge: EdgeId::new(1),
                }
            }
        }
    };
    let fragment = builder
        .finish_definition(
            root,
            sink,
            PipelineDopDomain {
                min: dop,
                max: dop,
                requires_power_of_two: false,
            },
            novarocks_physical_plan::StagePlacementPolicy::Singleton,
        )
        .expect("checked fragment");
    let result = matches!(
        fragment.sink(),
        FragmentSink::Result | FragmentSink::RootResult(_)
    )
    .then(|| ResultPort {
        fragment: fragment.id(),
        output: fragment.nodes()[&root].output.clone(),
        fields: vec![ResultField {
            domain: ResultValueDomain::Plain,
            name: "v".into(),
            alias: None,
            value,
            ty: ty.clone(),
        }]
        .into_boxed_slice(),
    });
    let package = FragmentPackage::try_new_input_derived(
        FragmentPackageInput {
            constants,
            version: PlanVersionId::try_new([0x5b; 16]).expect("version"),
            pruning: FrozenFragmentPruning::try_new(fragment.id(), vec![], &Control)
                .expect("empty pruning"),
            fragment,

            cuts,
            result,
            parameters: SemanticParameters::try_new([]).expect("parameters"),
            scans: BTreeMap::new(),
            writes: BTreeMap::new(),
            annotations: Box::default(),
            layouts: Default::default(),
        },
        novarocks_physical_plan::PlanLimits::FROZEN,
        &Control,
    )
    .expect("checked package");
    let wire =
        novarocks_plan_codec::physical_package_v2::encode_fragment_package(&package, &Control)
            .expect("package codec");
    proto::FrozenFragment {
        package: wire.encode_to_vec().into(),
    }
}

/// Every fact one raw create carries, so a test can vary exactly one body
/// fact and keep the identity.
#[derive(Clone)]
pub(super) struct RawCreate {
    pub(super) node_execution: proto::NodeExecutionRef,
    pub(super) task_id: u32,
    pub(super) backend_override: Option<WorkerProcessId>,
    pub(super) kernel_key_low: i64,
    pub(super) pipeline_dop: u32,
    pub(super) sink: RawSink,
    pub(super) instance_ordinal: u32,
    pub(super) initial_domains: Vec<proto::TaskDomainUpdate>,
    pub(super) max_wait_millis: u64,
    pub(super) exchange_input: bool,
    pub(super) exchange_source_backend: Option<WorkerProcessId>,
}

impl RawCreate {
    /// A checked, self-contained task: one VALUES node into a count-only root,
    /// frozen for exactly its own parallelism.
    pub(super) fn values(session: &RawBackendSession, task_id: u32) -> Self {
        Self {
            node_execution: session.node_execution_under(session.coordinator, 1),
            task_id,
            backend_override: None,
            kernel_key_low: session
                .query_id
                .lo
                .wrapping_mul(1024)
                .wrapping_add(i64::from(task_id) * 100 + 1),
            pipeline_dop: 2,
            sink: RawSink::CountOnly,
            instance_ordinal: 0,
            initial_domains: Vec::new(),
            max_wait_millis: 15_000,
            exchange_input: false,
            exchange_source_backend: None,
        }
    }

    pub(super) fn operation(&self) -> proto::TaskOperation {
        use prost::Message;

        let frozen = compiled_fragment(
            1,
            self.pipeline_dop,
            self.exchange_input.then_some((1, false)),
            self.sink,
            &[],
        );
        proto::TaskOperation {
            envelope: Some(raw_operation_envelope(self.max_wait_millis)),
            operation: Some(proto::task_operation::Operation::CreateTask(
                proto::CreateTaskRequest {
                    frozen_fragment: frozen.encode_to_vec().into(),
                    creation_metadata: self.metadata().encode_to_vec().into(),
                },
            )),
        }
    }

    fn task_key(&self) -> common::UniqueId {
        common::UniqueId {
            hi: 0x5b,
            lo: self.kernel_key_low,
        }
    }

    pub(super) fn metadata(&self) -> proto::CreationMetadata {
        let execution = self
            .node_execution
            .query_execution_id
            .expect("a raw context carries its execution");
        let mut node_execution = self.node_execution.clone();
        let backend = match self.backend_override {
            Some(backend) => {
                let backend = proto::WorkerProcessId {
                    value: backend.to_bytes().to_vec(),
                };
                node_execution.worker_process_id = Some(backend.clone());
                backend
            }
            None => node_execution
                .worker_process_id
                .clone()
                .expect("a raw context carries its backend"),
        };
        proto::CreationMetadata {
            node_execution: Some(node_execution),
            descriptor: Some(proto::TaskDescriptor {
                catalog_handles: Some(Default::default()),
                identity: Some(proto::TaskIdentity {
                    query_execution_id: Some(execution),
                    stage_id: 1,
                    task_id: self.task_id,
                    worker_process_id: Some(backend),
                }),
                task_key: Some(self.task_key()),
                pipeline_dop: self.pipeline_dop,
                split_plan_nodes: Vec::new(),
                topology: Some(proto::TaskExchangeTopology {
                    outbound: Vec::new(),
                    inbound: if self.exchange_input {
                        vec![proto::TaskExchangeInbound {
                            destination_node_id: 10,
                            delivery: proto::ExchangeDeliveryRequirement::DemandDriven as i32,
                            position_shard_source_dops: None,
                            sources: vec![proto::TaskExchangeSource {
                                task: Some(proto::TaskIdentity {
                                    query_execution_id: Some(execution),
                                    stage_id: 2,
                                    task_id: self.task_id,
                                    worker_process_id: self
                                        .exchange_source_backend
                                        .map(|process| proto::WorkerProcessId {
                                            value: process.to_bytes().to_vec(),
                                        })
                                        .or_else(|| self.node_execution.worker_process_id.clone()),
                                }),
                                task_key: Some(common::UniqueId {
                                    hi: 0x5c,
                                    lo: self.kernel_key_low,
                                }),
                                sender_ordinal: 0,
                            }],
                        }]
                    } else {
                        Vec::new()
                    },
                }),
            }),
            initial_domains: self.initial_domains.clone(),
            assignment: Some(proto::TaskAssignment {
                instance_ordinal: self.instance_ordinal,
                initial_scan_ranges: Vec::new(),
                sink_edge_ids: Vec::new(),
            }),
        }
    }
}

/// ACKs and protocol outcomes belong only to the explicit Verdict branch.
pub(super) fn receipt_verdict(
    receipt: &proto::TaskOperationReceipt,
) -> Result<&proto::TaskOperationVerdict> {
    novarocks_rpc_codec::operation::decode_receipt_header(
        receipt,
        novarocks_rpc_codec::FieldPath::root("scenario_receipt"),
    )?;
    match receipt
        .result
        .as_ref()
        .context("receipt omitted its mandatory result")?
    {
        proto::task_operation_receipt::Result::Verdict(verdict) => Ok(verdict),
        proto::task_operation_receipt::Result::DomainFailure(failure) => {
            bail!(
                "expected a protocol verdict, got the producer's domain failure without an ACK: {failure:?}"
            )
        }
    }
}

pub(super) fn outcome(
    receipt: &proto::TaskOperationReceipt,
) -> Result<proto::TaskOperationOutcome> {
    Ok(proto::TaskOperationOutcome::try_from(
        receipt_verdict(receipt)?.outcome,
    )?)
}

fn same_create_entity(
    original: &proto::task_operation_verdict::Ack,
    replay: &proto::task_operation_verdict::Ack,
) -> bool {
    let (
        proto::task_operation_verdict::Ack::CreateTask(original),
        proto::task_operation_verdict::Ack::CreateTask(replay),
    ) = (original, replay)
    else {
        return false;
    };
    let (Some(first_status), Some(current_status)) = (
        original.current_status.as_ref(),
        replay.current_status.as_ref(),
    ) else {
        return false;
    };
    original.identity == replay.identity
        && original.accepted_domains == replay.accepted_domains
        && first_status.identity == current_status.identity
        && current_status.status_version >= first_status.status_version
}

/// Polls `count` until it reaches `expected`: backend output reaches the
/// harness through an asynchronous pump, so one read can be a little early.
fn await_count(
    context: &mut ScenarioContext,
    subject: &str,
    expected: usize,
    count: impl Fn(&mut ScenarioContext) -> Result<usize>,
) -> Result<()> {
    loop {
        let current = count(context)?;
        ensure!(
            current <= expected,
            "{subject}: observed {current}, more than the expected {expected}"
        );
        if current == expected {
            return Ok(());
        }
        // These creation scenarios require the same live roles. A marker
        // cannot arrive from an already exited producer; report its original
        // process failure while the remaining roles can still shut down.
        context
            .recheck_live_process_launch_identities()
            .with_context(|| format!("verify original processes while observing {subject}"))?;
        let remaining = context.remaining(&format!("observe {subject}"))?;
        thread::sleep(remaining.min(POLL_INTERVAL));
    }
}

// ---------------------------------------------------------------------------
// task-creation/creation-payload-lifetime
// ---------------------------------------------------------------------------

/// Where the coordinator's creation payloads are, through the real statement
/// path.
///
/// An exactly answered create releases its FE replay payload while the statement runs;
/// the statement's static plans stay until the statement ends. A create
/// whose acknowledgement is lost retains its payload until ownership is
/// proved by covered Installed/terminal facts or an exact replay; it is never
/// frozen or applied twice. A cancelled statement releases everything it froze.
#[derive(Default)]
struct CreationPayloadLifetime {
    intent: SqlIntentOwner,
}

const HOLD_HEADER: &str = "node-execution-header-before-worker-hold";

/// Let the real SQL cancellation reach the directory while its entire first
/// data batch is held outside Worker. A separate direct probe below proves a
/// late retry's exact wire verdict even if HTTP/2 resets the parked request.
fn cancel_held_header(context: &mut ScenarioContext, selected: SelectedStatement) -> Result<()> {
    use novarocks_observation_markers as markers;
    let token = selected.token.clone();
    let deadline = selected.deadline;
    let pending = PendingRead::start(context, selected)?;
    let observation = pending.observation.clone();
    let phase = (|| {
        let index = await_token_scoped_marker(
            context,
            markers::NODE_EXECUTION_HEADER_BEFORE_WORKER_HELD,
            std::slice::from_ref(&token),
        )?;
        ensure!(
            context
                .handle()
                .selected_query_lifecycle_fault_hit(index, HOLD_HEADER, &token)?,
            "missing original header hold"
        );
        pending.cancel()?;
        let aborted = await_token_scoped_marker(
            context,
            markers::NODE_EXECUTION_EARLY_ABORT_ACCEPTED,
            std::slice::from_ref(&token),
        )?;
        let log = context.handle().be_log_contents(aborted)?;
        let find = |marker: &str| {
            log.lines().find(|line| {
                line.contains(marker)
                    && super::trino_protocol::marker_value(line, "token=").ok()
                        == Some(token.as_str())
            })
        };
        let header = find(markers::NODE_EXECUTION_HEADER_BEFORE_WORKER_HELD)
            .context("early Abort missing held header")?;
        let abort =
            find(markers::NODE_EXECUTION_EARLY_ABORT_ACCEPTED).context("missing original Abort")?;
        let execution = super::trino_protocol::marker_value(header, "execution_id=")?;
        ensure!(
            super::trino_protocol::marker_value(abort, "execution_id=")? == execution,
            "Abort confirmed for another execution"
        );
        Ok((aborted, execution.to_owned()))
    })();
    let cancel = if phase.is_err() {
        pending.cancel_active()
    } else {
        Ok(())
    };
    let end = context.handle().clear_query_lifecycle_faults();
    let result = pending.finish(context);
    let drain = context
        .handle()
        .drain_query_lifecycle_statement_binding(&observation, deadline);
    let (index, execution) =
        creation_merge(phase, creation_merge(cancel, creation_merge(end, drain)))?;
    let error = result?.expect_err("cancelled statement returned rows");
    ensure!(
        matches!(creation_sql_error(&error),Some(wire) if wire.error_code==3 && wire.error_name=="USER_CANCELED" && wire.error_type=="USER_ERROR"),
        "wrong header race failure: {error:#}"
    );
    let log = context.handle().be_log_contents(index)?;
    for marker in [
        markers::NODE_EXECUTION_HEADER_APPLIED,
        CREATE_APPLIED,
        markers::TASK_PREPARED_DOP,
    ] {
        ensure!(
            !log.lines().any(|line| line.contains(marker)
                && super::trino_protocol::marker_value(line, "execution_id=").ok()
                    == Some(execution.as_str())),
            "BE[{index}] {execution} produced {marker} after early Abort"
        );
    }
    context.action(format!(
        "BE[{index}] accepted Abort for held first batch {execution} without Task preparation"
    ));
    Ok(())
}

fn creation_statement(sql: &str, fault: Option<&'static str>) -> StatementSpec {
    StatementSpec {
        sql: sql.into(),
        faults: fault.map_or_else(Vec::new, |kind| {
            (0..REQUIRED_BACKENDS).map(|index| (index, kind)).collect()
        }),
        observations: (0..REQUIRED_BACKENDS)
            .map(|index| {
                (
                    index,
                    novarocks_observation_markers::ObservationAction::TaskProtocol.as_str(),
                    Some(1),
                )
            })
            .collect(),
    }
}

impl Scenario for CreationPayloadLifetime {
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures::primary("query.memory")
    }

    fn declaration(&self) -> ScenarioDeclaration {
        ScenarioDeclaration::container(file!())
            .with_workers(REQUIRED_BACKENDS)
            .with_observation(ScenarioObservation::Prelaunch(
                "direct Task control for the original creation payload",
            ))
    }

    fn name(&self) -> &'static str {
        "task-creation/creation-payload-lifetime"
    }

    fn test_session_plan(
        &self,
        _launch: &ScenarioLaunchConfig,
        _root: &std::path::Path,
        cluster_size: usize,
        deadline: std::time::Instant,
    ) -> Result<Option<novarocks_cluster_harness::test_sessions::ClusterTestSessionPlan>> {
        Ok(Some(self.intent.freeze(
            vec![
                creation_statement(NID2_FENCE_QUERY, None),
                creation_statement(BASELINE_QUERY, Some("create-task-ack-drop")),
                creation_statement(NID2_FENCE_QUERY, None),
                creation_statement(NID2_FENCE_QUERY, Some(HOLD_HEADER)),
            ],
            &[],
            cluster_size,
            deadline,
        )?))
    }

    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        require_three_backends(context)?;
        let baseline = resource_snapshot(context)?;
        let idle = CoordinatorCreationGauges::scrape(context)?;
        context.action(format!("idle coordinator creation gauges: {idle:?}"));

        // Exact acknowledgements release the payload mid-statement.
        let mut pending = PendingRead::start(context, self.intent.take(0)?)?;
        let observation = pending.observation.clone();
        let phase = (|| -> Result<()> {
            let mut peak_payloads = 0;
            loop {
                let now = CoordinatorCreationGauges::scrape(context)?;
                peak_payloads = peak_payloads.max(now.create_payloads_retained);
                if now.static_fragments_frozen > idle.static_fragments_frozen
                    && now.creates_frozen > idle.creates_frozen
                    && now.create_payloads_retained == idle.create_payloads_retained
                    && now.static_fragments_retained > idle.static_fragments_retained
                {
                    ensure!(
                        pending.still_running(),
                        "the statement ended before its create payloads were observed released"
                    );
                    context.action(format!(
                    "while the statement still ran, every answered create released its payload \
                     (peak {peak_payloads} retained) and its static plans stayed retained ({} alive)",
                    now.static_fragments_retained
                ));
                    break;
                }
                ensure!(
                    pending.still_running(),
                    "the statement ended before its create payloads were observed released: {now:?}"
                );
                let remaining =
                    context.remaining("observe answered creates releasing their payloads")?;
                thread::sleep(remaining.min(POLL_INTERVAL));
            }
            Ok(())
        })();
        let cancellation = if phase.is_err() {
            pending.cancel_active()
        } else {
            Ok(())
        };
        let response = pending.finish(context);
        let deadline = context.deadline();
        let drain = context
            .handle()
            .drain_query_lifecycle_statement_binding(&observation, deadline);
        let cleanup = creation_merge(phase, creation_merge(cancellation, drain));
        let rows = creation_response(response, cleanup)??;
        ensure!(
            rows.len() == 2,
            "the delayed read returned {rows:?} instead of two rows"
        );
        await_idle_gauges(context, &idle, "a completed statement")?;
        context.action("the completed statement released its static plans");

        // A lost acknowledgement can settle through covered Installed/terminal
        // facts or an exact replay; nothing is frozen or applied twice.
        let before = CoordinatorCreationGauges::scrape(context)?;
        let applied_before = backend_marker_total(context, CREATE_APPLIED)?;
        let idempotent_before = backend_marker_total(context, CREATE_IDEMPOTENT)?;
        let selected = self.intent.take(1)?;
        let tokens = vec![selected.token.clone(); REQUIRED_BACKENDS];
        let result = run_baseline_query(context, &selected);
        let cleared = context
            .handle()
            .clear_query_lifecycle_faults()
            .context("clear create-task-ack-drop tokens");
        creation_merge(result, cleared)?;
        let dropped_on = await_token_scoped_marker(context, CREATE_ACK_DROPPED, &tokens)?;
        let after = CoordinatorCreationGauges::scrape(context)?;
        let applied = backend_marker_total(context, CREATE_APPLIED)? - applied_before;
        let replayed = backend_marker_total(context, CREATE_IDEMPOTENT)? - idempotent_before;
        let frozen = after.creates_frozen - before.creates_frozen;
        let priced = after.creates_priced - before.creates_priced;
        ensure!(
            frozen == i64::try_from(applied)? && priced == frozen,
            "every task must be priced, frozen and applied exactly once despite a lost \
             acknowledgement: priced={priced} frozen={frozen} applied={applied}"
        );
        await_idle_gauges(
            context,
            &idle,
            "a statement whose create acknowledgement was lost",
        )?;
        context.action(format!(
            "BE[{dropped_on}] dropped a create acknowledgement; ownership settled through covered \
             facts or exact replay, {replayed} replay(s) were answered idempotently, and \
             {applied} task(s) were priced, frozen and applied once each"
        ));

        // Cancellation releases everything the statement froze.
        let created_before = (0..context.handle().be_count())
            .map(|index| context.handle().be_log_count(index, CREATE_APPLIED))
            .collect::<Result<Vec<_>>>()?;
        let pending = PendingRead::start(context, self.intent.take(2)?)?;
        let observation = pending.observation.clone();
        let phase = (|| -> Result<()> {
            await_fresh_task_create(context, &created_before)?;
            pending.cancel().context("cancel the delayed read")
        })();
        let cancellation = if phase.is_err() {
            pending.cancel_active()
        } else {
            Ok(())
        };
        let response = pending.finish(context);
        let deadline = context.deadline();
        let drain = context
            .handle()
            .drain_query_lifecycle_statement_binding(&observation, deadline);
        let response = creation_response(
            response,
            creation_merge(phase, creation_merge(cancellation, drain)),
        )?;
        match response {
            Ok(rows) => bail!("a cancelled statement returned {rows:?}"),
            Err(error) => {
                if !matches!(creation_sql_error(&error), Some(wire)
                    if wire.error_code == 3
                        && wire.error_name == "USER_CANCELED"
                        && wire.error_type == "USER_ERROR")
                {
                    return Err(error
                        .context("cancelled delayed read did not return original USER_CANCELED"));
                }
                context.action(format!("the cancelled statement failed as asked: {error}"));
            }
        }
        await_idle_gauges(context, &idle, "a cancelled statement")?;
        await_resource_convergence(context, &baseline)?;
        context.action("the cancelled statement released every payload it froze");
        cancel_held_header(context, self.intent.take(3)?)?;
        await_idle_gauges(context, &idle, "cancelled held first batch")?;
        await_resource_convergence(context, &baseline)
    }
}

/// The coordinator's task-creation gauges and counters at one instant.
#[derive(Clone, Copy, Debug)]
struct CoordinatorCreationGauges {
    static_fragments_frozen: i64,
    static_fragments_retained: i64,
    creates_priced: i64,
    creates_frozen: i64,
    create_payloads_retained: i64,
}

impl CoordinatorCreationGauges {
    fn scrape(context: &mut ScenarioContext) -> Result<Self> {
        let body = scrape_coordinator_metrics(context)?;
        Ok(Self {
            static_fragments_frozen: metric(&body, STATIC_FRAGMENTS_FROZEN)?,
            static_fragments_retained: metric(&body, STATIC_FRAGMENTS_RETAINED)?,
            creates_priced: metric(&body, CREATES_PRICED)?,
            creates_frozen: metric(&body, CREATES_FROZEN)?,
            create_payloads_retained: metric(&body, CREATE_PAYLOADS_RETAINED)?,
        })
    }
}

fn completed_statement_freeze_bytes(context: &mut ScenarioContext) -> Result<(i64, i64)> {
    let body = scrape_coordinator_metrics(context)?;
    Ok((
        metric(
            &body,
            "novarocks_task_statement_static_fragment_bytes_count",
        )?,
        metric(&body, "novarocks_task_statement_static_fragment_bytes_sum")?,
    ))
}

fn scrape_coordinator_metrics(context: &mut ScenarioContext) -> Result<String> {
    let port = context.handle().runtime().fe_http_port;
    reqwest::blocking::Client::builder()
        .timeout(Duration::from_secs(5))
        .build()?
        .get(format!("http://127.0.0.1:{port}/metrics"))
        .header("X-Trino-User", "observer")
        .send()
        .context("scrape FE /metrics")?
        .error_for_status()
        .context("FE /metrics status")?
        .text()
        .context("read FE /metrics")
}

/// The one unlabelled sample of `name` in a Prometheus text body.
fn metric(body: &str, name: &str) -> Result<i64> {
    let samples = body
        .lines()
        .filter(|line| !line.starts_with('#'))
        .filter_map(|line| {
            let (metric, value) = line.split_once(' ')?;
            (metric == name).then_some(value.trim())
        })
        .collect::<Vec<_>>();
    let [value] = samples.as_slice() else {
        bail!("FE /metrics must carry exactly one {name} sample, found {samples:?}");
    };
    let value = value
        .parse::<f64>()
        .with_context(|| format!("parse {name} sample {value:?}"))?;
    Ok(value as i64)
}

/// Waits until the coordinator holds no more creation payload or static plan
/// than it did while idle.
fn await_idle_gauges(
    context: &mut ScenarioContext,
    idle: &CoordinatorCreationGauges,
    subject: &str,
) -> Result<()> {
    loop {
        let now = CoordinatorCreationGauges::scrape(context)?;
        if now.create_payloads_retained == idle.create_payloads_retained
            && now.static_fragments_retained == idle.static_fragments_retained
        {
            return Ok(());
        }
        let remaining = context.remaining(&format!(
            "observe {subject} releasing its payloads: {now:?}"
        ))?;
        thread::sleep(remaining.min(POLL_INTERVAL));
    }
}

fn backend_marker_total(context: &mut ScenarioContext, marker: &str) -> Result<usize> {
    let mut total = 0;
    for index in 0..context.handle().be_count() {
        total += context.handle().be_log_count(index, marker)?;
    }
    Ok(total)
}

fn run_baseline_query(context: &mut ScenarioContext, selected: &SelectedStatement) -> Result<()> {
    let mut session = creation_session(context)?;
    ensure!(
        selected.sql == BASELINE_QUERY,
        "baseline SQL differs from its original finite input"
    );
    ensure!(
        selected.faults.len() == REQUIRED_BACKENDS
            && (0..REQUIRED_BACKENDS)
                .all(|index| selected.faults.contains(&(index, "create-task-ack-drop"))),
        "all-backend arming differs from the exact finite fault set"
    );
    let (pending, observation) = creation_arm(context, &session, selected)?;
    let deadline = context.deadline();
    let phase = (|| -> Result<()> {
        let rows = creation_run_pending(&mut session, pending, deadline)
            .and_then(creation_baseline_rows)
            .context("run the baseline read")?;
        ensure!(
            rows == vec![1, 2],
            "the baseline read returned {rows:?} instead of [1, 2]"
        );
        context
            .handle()
            .await_query_lifecycle_statement_observation(&observation, true, deadline)?;
        Ok(())
    })();
    let drain = context
        .handle()
        .drain_query_lifecycle_statement_binding(&observation, deadline);
    creation_merge(phase, drain)
}

fn creation_session(context: &ScenarioContext) -> Result<SqlSession> {
    Ok(SqlSession::new(
        context.sql_user(),
        context.trino_port(),
        context.deadline(),
    )?)
}
fn creation_merge<T>(primary: Result<T>, cleanup: Result<()>) -> Result<T> {
    match (primary, cleanup) {
        (Ok(value), Ok(())) => Ok(value),
        (Err(error), Ok(())) | (Ok(_), Err(error)) => Err(error),
        (Err(primary), Err(cleanup)) => Err(CreationCleanupFailure { primary, cleanup }.into()),
    }
}
#[derive(Debug)]
struct CreationCleanupFailure {
    primary: anyhow::Error,
    cleanup: anyhow::Error,
}
impl std::fmt::Display for CreationCleanupFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{:#}; original creation cleanup also failed: {:#}",
            self.primary, self.cleanup
        )
    }
}
impl std::error::Error for CreationCleanupFailure {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(self.primary.as_ref())
    }
}
fn creation_sql_error(error: &anyhow::Error) -> Option<&TrinoError> {
    error
        .chain()
        .find_map(|source| match source.downcast_ref::<StatementFailure>() {
            Some(StatementFailure::Trino(wire)) => Some(wire),
            _ => None,
        })
}
fn creation_arm(
    context: &mut ScenarioContext,
    session: &SqlSession,
    selected: &SelectedStatement,
) -> Result<(PendingStatement, QueryLifecycleStatementObservation)> {
    let pending = session.submit(&selected.sql)?;
    let cancel = pending.cancel_handle();
    match selected.arm_client_query(context, &pending.query_id, &selected.sql) {
        Ok(observation) => Ok((pending, observation)),
        Err(primary) => {
            let cancelled = cancel.delete(selected.deadline).map_err(Into::into);
            let ended = context
                .handle()
                .clear_query_lifecycle_faults()
                .context("end original creation fault bindings after arm refusal");
            creation_merge(Err(primary), creation_merge(cancelled, ended))
        }
    }
}
fn creation_run_pending(
    session: &mut SqlSession,
    pending: PendingStatement,
    deadline: Instant,
) -> Result<StatementResult> {
    let cancel = pending.cancel_handle();
    let response = session.run_pending(pending);
    let cleanup = if matches!(&response, Err(error) if !matches!(error, StatementFailure::Trino(_)))
    {
        cancel.delete(deadline).map_err(anyhow::Error::from)
    } else {
        Ok(())
    };
    creation_merge(response.map_err(anyhow::Error::from), cleanup)
}
fn creation_column(result: &StatementResult, expected: &str) -> Result<()> {
    ensure!(
        result.is_result_set()
            && result.columns.len() == 1
            && result.columns[0].type_signature.raw_type == expected
            && result.columns[0].type_signature.arguments.is_empty(),
        "creation read expected one declared {expected} result column: {:?}",
        result.columns
    );
    Ok(())
}
fn creation_baseline_rows(result: StatementResult) -> Result<Vec<i64>> {
    creation_column(&result, "integer")?;
    result
        .rows
        .into_iter()
        .map(|row| match row.as_slice() {
            [TrinoValue::Integer(value)] => Ok(*value),
            _ => bail!("creation baseline requires one non-null INTEGER: {row:?}"),
        })
        .collect()
}
fn creation_sleep_rows(result: StatementResult) -> Result<Vec<bool>> {
    creation_column(&result, "boolean")?;
    result
        .rows
        .into_iter()
        .map(|row| match row.as_slice() {
            [TrinoValue::Boolean(value)] => Ok(*value),
            _ => bail!("creation SLEEP requires one non-null BOOLEAN: {row:?}"),
        })
        .collect()
}
fn creation_response<T>(response: Result<Result<T>>, cleanup: Result<()>) -> Result<Result<T>> {
    match cleanup {
        Ok(()) => response,
        Err(cleanup) => match response {
            Ok(Err(primary)) | Err(primary) => {
                Err(CreationCleanupFailure { primary, cleanup }.into())
            }
            Ok(Ok(_)) => Err(cleanup),
        },
    }
}
fn creation_publish(
    sender: &mpsc::SyncSender<Result<Vec<bool>>>,
    response: Result<Vec<bool>>,
) -> Result<()> {
    match sender.send(response) {
        Ok(()) => Ok(()),
        Err(mpsc::SendError(Err(actual))) => {
            Err(actual.context("original delayed read result owner closed"))
        }
        Err(mpsc::SendError(Ok(_))) => {
            bail!("original delayed read result owner closed before delivery")
        }
    }
}
struct CreationActorPanic(std::sync::Mutex<Box<dyn std::any::Any + Send>>);
impl std::fmt::Debug for CreationActorPanic {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("CreationActorPanic(original payload retained)")
    }
}
impl std::fmt::Display for CreationActorPanic {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let _ = &self.0;
        f.write_str("original delayed read actor panicked; payload retained")
    }
}
impl std::error::Error for CreationActorPanic {}

/// One actual POST/GET reader, with its exact cancellation capability and D.
struct PendingRead {
    observation: QueryLifecycleStatementObservation,
    thread: Option<thread::JoinHandle<Result<()>>>,
    cancel: CancelHandle,
    deadline: Instant,
    nonterminal: Arc<AtomicBool>,
    done: mpsc::Receiver<Result<Vec<bool>>>,
    observed: Option<Result<Vec<bool>>>,
}
impl PendingRead {
    fn start(context: &mut ScenarioContext, selected: SelectedStatement) -> Result<Self> {
        let mut session = creation_session(context)?;
        let (pending, observation) = creation_arm(context, &session, &selected)?;
        let cancel = pending.cancel_handle();
        let deadline = context.deadline();
        let (done_tx, done) = mpsc::sync_channel(1);
        let nonterminal = Arc::new(AtomicBool::new(true));
        let worker_nonterminal = nonterminal.clone();
        let thread = thread::Builder::new()
            .name("task-creation-read".into())
            .spawn(move || -> Result<()> {
                let response = session.run_pending(pending);
                worker_nonterminal.store(
                    matches!(&response, Err(error) if !matches!(error, StatementFailure::Trino(_))),
                    Ordering::Release,
                );
                creation_publish(
                    &done_tx,
                    response
                        .map_err(anyhow::Error::from)
                        .and_then(creation_sleep_rows),
                )
            });
        match thread {
            Ok(thread) => Ok(Self {
                observation,
                thread: Some(thread),
                cancel,
                deadline,
                nonterminal,
                done,
                observed: None,
            }),
            Err(primary) => {
                let cancelled = cancel.delete(deadline).map_err(Into::into);
                let drained = context
                    .handle()
                    .drain_query_lifecycle_statement_binding(&observation, deadline);
                creation_merge(Err(primary.into()), creation_merge(cancelled, drained))
            }
        }
    }
    fn still_running(&mut self) -> bool {
        if self.observed.is_some() {
            return false;
        }
        match self.done.try_recv() {
            Ok(response) => {
                self.observed = Some(response);
                false
            }
            Err(mpsc::TryRecvError::Empty) => true,
            Err(mpsc::TryRecvError::Disconnected) => false,
        }
    }
    fn cancel(&self) -> Result<()> {
        Ok(self.cancel.delete(self.deadline)?)
    }
    fn cancel_active(&self) -> Result<()> {
        if self.nonterminal.load(Ordering::Acquire)
            && self
                .thread
                .as_ref()
                .is_some_and(|worker| !worker.is_finished())
        {
            self.cancel()?;
        }
        Ok(())
    }
    fn join_original(&mut self) -> Result<()> {
        let joined = self
            .thread
            .take()
            .context("original delayed read actor already joined")?
            .join()
            .map_err(|payload| {
                anyhow::Error::new(CreationActorPanic(std::sync::Mutex::new(payload)))
            })
            .and_then(|result| result);
        let cancelled = if self.nonterminal.load(Ordering::Acquire) {
            self.cancel()
        } else {
            Ok(())
        };
        creation_merge(joined, cancelled)
    }
    /// The outer result is actual reader/cancel settlement. Only its inner
    /// result can be used as the expected SQL outcome.
    fn finish(mut self, context: &mut ScenarioContext) -> Result<Result<Vec<bool>>> {
        let response = match self.observed.take() {
            Some(response) => Ok(response),
            None => context
                .remaining("await the delayed read")
                .and_then(|remaining| {
                    self.done
                        .recv_timeout(remaining)
                        .context("the delayed read did not finish")
                }),
        };
        let cancellation = if response.is_err() {
            self.cancel_active()
        } else {
            Ok(())
        };
        let joined = self.join_original();
        let late = if response.is_err() {
            match self.done.try_recv() {
                Ok(Err(actual)) => {
                    Err(actual.context("original delayed SQL failed after receiver wait"))
                }
                _ => Ok(()),
            }
        } else {
            Ok(())
        };
        creation_response(
            response,
            creation_merge(joined, creation_merge(cancellation, late)),
        )
    }
}
impl Drop for PendingRead {
    fn drop(&mut self) {
        if self.thread.is_some() {
            let cancelled = self.cancel_active();
            let joined = self.join_original();
            let pending = self
                .observed
                .take()
                .or_else(|| self.done.try_recv().ok())
                .map_or(Ok(()), |outcome| outcome.map(|_| ()));
            if let Err(error) = creation_merge(joined, creation_merge(cancelled, pending)) {
                eprintln!("Original delayed read actor cleanup failed: {error:#}");
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Exchange normal-close retention keeps exact late-frame facts while execution
// resources admit new Tasks and Contexts throughout the original request horizon.
// ---------------------------------------------------------------------------

struct NormalCloseRetainedAdmission;

impl Scenario for NormalCloseRetainedAdmission {
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures::primary("task.lifecycle")
    }

    fn declaration(&self) -> ScenarioDeclaration {
        ScenarioDeclaration::container(file!()).with_workers(REQUIRED_BACKENDS)
    }

    fn name(&self) -> &'static str {
        "task-creation/normal-close-retention"
    }

    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        require_three_backends(context)?;
        let exchange_trust = context.handle().rpc_backend_probe_trust()?;
        let exchange_authorization = authorization_header(&exchange_trust)?;
        let source_process = match exchange_trust.local_process_identity() {
            Some(novarocks_rpc_trust::RpcProcessIdentity::Worker(process)) => process,
            _ => bail!("Exchange probe requires its authenticated backend process"),
        };
        let retained = RawBackendSession::establish(context, 0)?;
        let live = RawBackendSession::establish(context, 0)?;
        let receiver = |session: &RawBackendSession, id| {
            let mut create = RawCreate::values(session, id);
            create.pipeline_dop = 1;
            create.exchange_input = true;
            create.exchange_source_backend = Some(source_process);
            create
        };
        let originals = [receiver(&retained, 1), receiver(&retained, 2)];
        for original in &originals {
            ensure_accepted(&retained, original)?;
            await_installed(context, &retained, original)?;
        }
        let active = receiver(&live, 1);
        ensure_accepted(&live, &active)?;
        await_installed(context, &live, &active)?;
        retained.release(context)?;
        observe_all_canceled_and_stopped(
            context,
            &retained,
            &originals.each_ref().map(raw_create_identity),
        )?;
        let mut wire_bytes = 0usize;
        for original in &originals {
            wire_bytes += assert_normal_close(&retained, original, &exchange_authorization)?;
        }
        context.action(format!(
            "released one Context and read {} exact typed normal-close facts ({} protobuf bytes observed on the wire)",
            originals.len(), wire_bytes,
        ));

        let next_task = receiver(&live, 2);
        ensure_accepted(&live, &next_task)?;
        await_installed(context, &live, &next_task)?;
        // An already-live exact receiver remains usable while a different
        // Context retains its normal-close facts and another Task is admitted.
        let response = exchange_probe(&live, &active, true, &exchange_authorization)?;
        ensure!(
            matches!(response.outcome, Ok(facts)
                if facts.receiver_closed.is_none()
                    && facts.observed_end_sequence == Some(ExchangeUnitSequence::FIRST)),
            "the live exact receiver was evicted or prematurely closed: {response:?}"
        );
        for original in &originals {
            assert_normal_close(&retained, original, &exchange_authorization)?;
        }
        context.action("the existing live Context admitted and installed another Task, its first exact receiver accepted EOS, and every original retained normal-close fact remained readable");
        live.release(context)?;
        // The first receiver saw EOS and may have finished before Release.
        // Wait for actual stops before probing the retained Exchange routes.
        observe_terminal_and_stops_matching(
            context,
            &live,
            true,
            &[
                raw_create_identity(&active),
                raw_create_identity(&next_task),
            ],
            |index, state, _| {
                state == proto::TaskState::Canceled
                    || (index == 0 && state == proto::TaskState::Finished)
            },
        )?;
        assert_normal_close(&live, &active, &exchange_authorization)?;
        assert_normal_close(&live, &next_task, &exchange_authorization)?;

        let fresh = RawBackendSession::establish(context, 0)?;
        let fresh_create = receiver(&fresh, 1);
        ensure_accepted(&fresh, &fresh_create)?;
        await_installed(context, &fresh, &fresh_create)?;
        for original in &originals {
            assert_normal_close(&retained, original, &exchange_authorization)?;
        }
        assert_normal_close(&live, &active, &exchange_authorization)?;
        assert_normal_close(&live, &next_task, &exchange_authorization)?;
        fresh.release(context)?;
        observe_all_canceled_and_stopped(context, &fresh, &[raw_create_identity(&fresh_create)])?;
        context.action("with both earlier Contexts retaining exact normal-close facts, a fresh Context established and its new receiver was Accepted and Installed; retained facts did not occupy an execution-admission position");
        Ok(())
    }
}

pub(super) fn ensure_accepted(session: &RawBackendSession, create: &RawCreate) -> Result<()> {
    let receipt = session.apply(create.operation(), "accept the capacity receiver")?;
    ensure!(
        outcome(&receipt)? == proto::TaskOperationOutcome::Accepted,
        "receiver Create was not accepted: {receipt:?}"
    );
    Ok(())
}

pub(super) fn await_installed(
    context: &mut ScenarioContext,
    session: &RawBackendSession,
    create: &RawCreate,
) -> Result<()> {
    loop {
        let receipt = session.apply(create.operation(), "observe exact receiver installation")?;
        let Some(proto::task_operation_verdict::Ack::CreateTask(ack)) =
            receipt_verdict(&receipt)?.ack.clone()
        else {
            bail!("accepted receiver replay omitted its Create acknowledgement: {receipt:?}");
        };
        let status = ack
            .current_status
            .context("receiver acknowledgement omitted status")?;
        ensure!(
            status.state != proto::TaskState::Failed as i32,
            "receiver preparation failed: {status:?}"
        );
        if status.installed == Some(true) {
            return Ok(());
        }
        thread::sleep(
            context
                .remaining("await capacity receiver installation")?
                .min(POLL_INTERVAL),
        );
    }
}

#[derive(Debug)]
struct ExchangeProbeResponse {
    outcome: Result<
        novarocks_execution_types::ordered_retained_stream::exchange::ExchangeStreamFacts,
        novarocks_execution_types::failure::FailureFact,
    >,
    wire_bytes: usize,
}

fn exchange_probe(
    session: &RawBackendSession,
    create: &RawCreate,
    eos: bool,
    exchange_authorization: &str,
) -> Result<ExchangeProbeResponse> {
    use prost::Message;
    let Some(proto::task_operation::Operation::CreateTask(request)) = create.operation().operation
    else {
        bail!("exchange probe requires its actual frozen Create");
    };
    let metadata = proto::CreationMetadata::decode(request.creation_metadata.as_ref())?;
    let descriptor = metadata
        .descriptor
        .context("probe Create omits descriptor")?;
    let inbound = descriptor
        .topology
        .as_ref()
        .and_then(|topology| topology.inbound.first())
        .context("probe Create omits frozen input")?;
    let source = inbound
        .sources
        .first()
        .context("probe input omits source")?;
    let stream = proto::ExchangeStreamIdentity {
        source_task: source.task.clone(),
        destination_task: descriptor.identity.clone(),
        source_task_key_hi: source.task_key.context("probe source omits kernel")?.hi,
        source_task_key_lo: source.task_key.context("probe source omits kernel")?.lo,
        sender_ordinal: source.sender_ordinal,
        destination_task_key_hi: descriptor
            .task_key
            .context("probe destination omits kernel")?
            .hi,
        destination_task_key_lo: descriptor
            .task_key
            .context("probe destination omits kernel")?
            .lo,
        destination_node_id: inbound.destination_node_id,
    };
    use novarocks_execution_types::ordered_retained_stream::exchange::{
        ExchangeBatchRange, ExchangeEnd, ExchangeUnitRange,
    };
    use novarocks_rpc_codec::exchange_unit_codec as codec;
    let stream = novarocks_rpc_codec::exchange_flow_codec::decode_stream(
        &stream,
        novarocks_rpc_codec::FieldPath::root("probe_stream"),
    )?;
    let sequence = ExchangeUnitSequence::FIRST;
    let field = || novarocks_rpc_codec::FieldPath::root("exchange_probe");
    if eos {
        let request = codec::encode_demand_request(
            &[codec::DecodedExchangeDemandEntry {
                stream,
                operation: codec::ExchangeDemandOperation::TerminalEnd(ExchangeEnd {
                    sequence,
                    end_offset: 0,
                }),
            }],
            field(),
        )?;
        let response: proto::RegisterExchangeDemandResponse = raw_unary(
            session.connector.clone(),
            "/novarocks.WorkerService/RegisterExchangeDemand",
            exchange_authorization,
            request,
            session.original_deadline,
        )?;
        let result = codec::decode_demand_response(&response, &[stream], field())?
            .pop()
            .context("exchange End probe omitted its exact stream result")?;
        return Ok(ExchangeProbeResponse {
            wire_bytes: response.encoded_len(),
            outcome: result.outcome,
        });
    }
    let response: proto::DeliverExchangeUnitResponse = raw_unary(
        session.connector.clone(),
        "/novarocks.WorkerService/DeliverExchangeUnit",
        exchange_authorization,
        codec::encode_delivery_request(codec::DecodedExchangeUnitFrame {
            stream,
            sender_count: u32::try_from(inbound.sources.len())?,
            sender_id: 0,
            backend_number: 0,
            units: vec![codec::DecodedExchangeUnit {
                range: ExchangeUnitRange {
                    sequence,
                    start_offset: 0,
                    wire_bytes: 1,
                },
                payload: bytes::Bytes::from_static(&[0xff]),
            }],
            terminal_end: None,
            backlog: None,
        }),
        session.original_deadline,
    )?;
    // Decode binds the response to this original Create's complete Task,
    // kernel, source ordinal and item identity; a close for another route fails.
    Ok(ExchangeProbeResponse {
        wire_bytes: response.encoded_len(),
        outcome: match codec::decode_delivery_response(
            &response,
            stream,
            ExchangeBatchRange {
                first: sequence,
                last: sequence,
            },
            field(),
        )? {
            codec::DecodedExchangeDeliveryOutcome::Observed { facts, .. } => Ok(facts),
            codec::DecodedExchangeDeliveryOutcome::Refused(failure) => Err(failure),
        },
    })
}

fn assert_normal_close(
    session: &RawBackendSession,
    create: &RawCreate,
    exchange_authorization: &str,
) -> Result<usize> {
    let response = exchange_probe(session, create, false, exchange_authorization)?;
    // The actual decoder above already bound the complete frozen route and
    // sequence. Count the original wire response, not a reconstructed proof.
    ensure!(
        matches!(response.outcome, Ok(facts) if facts.receiver_closed.is_some()),
        "late Unit must retain this exact frozen route's typed normal close: {response:?}"
    );
    Ok(response.wire_bytes)
}

/// A real Accepted-to-Release schedule. Preparation can legitimately finish
/// first: no test delay is installed, and this scenario does not claim that
/// any particular instruction ran while the backend was Preparing.
struct AcceptedPreparationControlRaces;

fn delayed_first_batch(context: &mut ScenarioContext) -> Result<()> {
    use proto::TaskOperationOutcome as O;
    use proto::task_operation_verdict::Ack;
    let session = RawBackendSession::connect(context, 0, None, None)?;
    let header = session
        .creation_header
        .clone()
        .context("missing delayed header")?;
    let task = RawCreate::values(&session, 1).operation();
    let cause = proto::NodeExecutionAbortCause::QueryFailed as i32;
    let abort = session_control(
        &session,
        proto::task_control_operation::Control::AbortNodeExecution(
            proto::AbortNodeExecutionRequest {
                node_execution: header.node_execution.clone(),
                cause,
            },
        ),
    )?;
    let exact = |receipt: &proto::TaskOperationReceipt| -> Result<bool> {
        Ok(
            matches!(receipt_verdict(receipt)?.ack.as_ref(),Some(Ack::NodeExecution(ack)) if ack.node_execution==header.node_execution && ack.state==proto::NodeExecutionState::TerminalRetained as i32 && ack.termination_cause==Some(cause)),
        )
    };
    ensure!(
        outcome(&abort)? == O::Accepted && exact(&abort)?,
        "early Abort lost original cause or identity: {abort:?}"
    );
    for _ in 0..2 {
        let response = super::rpc::raw_apply_until(
            &session.connector,
            &session.authorization,
            Some(header.clone()),
            vec![task.clone()],
            session.original_deadline,
        )?;
        ensure!(
            response.grpc_status == 0,
            "late batch transport failure: {:?}",
            response.grpc_message
        );
        let body = response.message.context("missing late batch")?;
        let h = body.header_receipt.context("missing late header")?;
        ensure!(
            h.operation_id == header.envelope.as_ref().unwrap().operation_id
                && outcome(&h)? == O::NodeExecutionTerminalReceipt
                && exact(&h)?,
            "late first header revived a canceled node execution: {h:?}"
        );
        let [item] = body.receipts.as_slice() else {
            bail!("wrong late receipt count")
        };
        ensure!(
            item.operation_id == task.envelope.as_ref().unwrap().operation_id
                && outcome(item)? == O::NodeExecutionNotEstablished
                && receipt_verdict(item)?.ack.is_none(),
            "late Create reached Worker: {item:?}"
        );
    }
    Ok(())
}

impl Scenario for AcceptedPreparationControlRaces {
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures::primary("task.lifecycle")
    }

    fn declaration(&self) -> ScenarioDeclaration {
        ScenarioDeclaration::container(file!()).with_workers(REQUIRED_BACKENDS)
    }

    fn name(&self) -> &'static str {
        "task-creation/accepted-preparation-control-races"
    }

    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        require_three_backends(context)?;
        delayed_first_batch(context)?;
        let session = RawBackendSession::establish(context, 0)?;
        let mut failed = RawCreate::values(&session, 1);
        failed.initial_domains = vec![proto::TaskDomainUpdate {
            domain: Some(proto::task_domain_update::Domain::OpenExchangeEdges(
                proto::OpenExchangeEdgesDomain {
                    version: 1,
                    edge_ids: vec![7],
                },
            )),
        }];
        ensure_accepted(&session, &failed)?;
        loop {
            let receipt =
                session.apply(failed.operation(), "observe retained preparation failure")?;
            let Some(proto::task_operation_verdict::Ack::CreateTask(ack)) =
                receipt_verdict(&receipt)?.ack.clone()
            else {
                bail!("failed accepted identity lost its Create acknowledgement: {receipt:?}");
            };
            let status = ack
                .current_status
                .context("preparation failure replay omitted status")?;
            if status.state == proto::TaskState::Failed as i32 {
                ensure!(
                    status.installed == Some(false)
                        && matches!(status.termination.as_ref().and_then(|termination| termination.cause.as_ref()), Some(proto::task_termination::Cause::Failed(failure)) if failure.phase == proto::TaskFailurePhase::Preparation as i32),
                    "invalid initial domain did not retain a preparation failure: {status:?}"
                );
                break;
            }
            thread::sleep(
                context
                    .remaining("await accepted preparation failure")?
                    .min(POLL_INTERVAL),
            );
        }
        let mut legal_replay = failed.clone();
        legal_replay.initial_domains.clear();
        let replay = session.apply(
            legal_replay.operation(),
            "legal replay of failed accepted identity",
        )?;
        ensure!(
            outcome(&replay)? == proto::TaskOperationOutcome::Idempotent,
            "a failed accepted identity was replaced: {replay:?}"
        );
        context.action("an invalid initial domain was Accepted, then retained an explicit preparation failure; a later legal body replay was Idempotent for the retained identity");

        let receiver = |id| {
            let mut create = RawCreate::values(&session, id);
            create.pipeline_dop = 1;
            create.exchange_input = true;
            create
        };
        let canceled = receiver(2);
        ensure_accepted(&session, &canceled)?;
        await_installed(context, &session, &canceled)?;
        let cancel = session_control(
            &session,
            proto::task_control_operation::Control::CancelTask(proto::CancelTaskRequest {
                identity: Some(raw_create_identity(&canceled)),
                reason: proto::TaskCancelReason::UpstreamNoLongerNeeded as i32,
            }),
        )?;
        ensure!(
            matches!(
                outcome(&cancel)?,
                proto::TaskOperationOutcome::Accepted | proto::TaskOperationOutcome::Idempotent
            ),
            "normal Cancel of the installed receiver was not accepted: {cancel:?}"
        );
        let racing = receiver(3);
        ensure_accepted(&session, &racing)?;
        // Intentionally perform no poll or wait between the Accepted receipt
        // and this exact admission fence.
        let closure = release_session(&session)?;
        let expected = vec![
            raw_create_identity(&failed),
            raw_create_identity(&canceled),
            raw_create_identity(&racing),
        ];
        ensure!(
            closure.outcome == proto::ReleaseNodeExecutionOutcome::Released as i32,
            "first Release must close the original node execution"
        );
        let replay = release_session(&session)?;
        ensure!(
            replay.outcome == proto::ReleaseNodeExecutionOutcome::AlreadyTerminal as i32
                && replay.termination_cause == closure.termination_cause,
            "repeated closure changed the original outcome"
        );
        context.action("the third Accepted receipt was followed immediately by Release and a replay of the same closure");

        let late = receiver(4);
        let rejected = session.apply(late.operation(), "late Create after Release")?;
        ensure!(
            outcome(&rejected)? == proto::TaskOperationOutcome::NodeExecutionTerminalReceipt
                && receipt_verdict(&rejected)?.ack.is_none(),
            "Release admitted a late identity: {rejected:?}"
        );
        for _ in 0..2 {
            let duplicate = session.apply_header(
                session
                    .creation_header
                    .clone()
                    .context("raw session lost its original Establish")?,
                "duplicate original Establish after Release",
            )?;
            ensure!(
                !matches!(
                    outcome(&duplicate)?,
                    proto::TaskOperationOutcome::Accepted | proto::TaskOperationOutcome::NotReady
                ),
                "duplicate Establish reopened admission: {duplicate:?}"
            );
            if let Some(proto::task_operation_verdict::Ack::NodeExecution(ack)) =
                receipt_verdict(&duplicate)?.ack.clone()
            {
                ensure!(
                    ack.state != proto::NodeExecutionState::Active as i32
                        && ack.state != proto::NodeExecutionState::Establishing as i32,
                    "duplicate Establish returned an open Context: {ack:?}"
                );
            }
            let rejected =
                session.apply(late.operation(), "late Create after duplicate Establish")?;
            ensure!(
                outcome(&rejected)? == proto::TaskOperationOutcome::NodeExecutionTerminalReceipt
                    && receipt_verdict(&rejected)?.ack.is_none(),
                "duplicate Establish revived late Create: {rejected:?}"
            );
        }
        context.action("late Create returned NodeExecutionTerminalReceipt; two original Establish replays left the NodeExecution fenced and could not reopen admission");
        observe_terminal_and_stops(context, &session, &expected)?;
        reject_invalid_covered_subscriptions(context, &session)?;
        let released = session.release(context)?;
        ensure!(
            released == proto::ReleaseNodeExecutionOutcome::AlreadyTerminal,
            "normally fenced NodeExecution did not release: {released:?}"
        );
        let late_establish = session.apply_header(
            session
                .creation_header
                .clone()
                .context("raw session lost its original Establish")?,
            "original Establish after normal Release",
        )?;
        ensure!(
            outcome(&late_establish)? == proto::TaskOperationOutcome::NodeExecutionTerminalReceipt,
            "late header revived a released Context: {late_establish:?}"
        );
        let late_create = session.apply(late.operation(), "late Create after normal Release")?;
        ensure!(
            outcome(&late_create)? == proto::TaskOperationOutcome::NodeExecutionTerminalReceipt
                && receipt_verdict(&late_create)?.ack.is_none(),
            "late Create revived a released Context: {late_create:?}"
        );
        context.action("verified terminal status and stops for each exact Task and refused new work after closure");
        Ok(())
    }
}

pub(super) fn raw_create_identity(create: &RawCreate) -> proto::TaskIdentity {
    proto::TaskIdentity {
        query_execution_id: create.node_execution.query_execution_id,
        stage_id: 1,
        task_id: create.task_id,
        worker_process_id: create.node_execution.worker_process_id.clone(),
    }
}

pub(super) fn session_control(
    session: &RawBackendSession,
    control: proto::task_control_operation::Control,
) -> Result<proto::TaskOperationReceipt> {
    session_control_with_wait(session, control, 1_000, "control probe")
}

fn session_control_with_wait(
    session: &RawBackendSession,
    control: proto::task_control_operation::Control,
    max_wait_millis: u64,
    subject: &str,
) -> Result<proto::TaskOperationReceipt> {
    only_successful_receipt(
        raw_unary_response(
            &session.control_connector,
            CONTROL_PATH,
            &session.authorization,
            proto::ApplyTaskControlOperationsRequest {
                response_max_bytes: super::rpc::RAW_CONTROL_RESPONSE_MAX_BYTES,
                operations: vec![proto::TaskControlOperation {
                    envelope: Some(raw_operation_envelope(max_wait_millis)),
                    control: Some(control),
                }],
            },
            session.original_deadline,
        )
        .with_context(|| format!("{subject} transport"))?,
        subject,
    )
}

pub(super) fn release_session(
    session: &RawBackendSession,
) -> Result<proto::ReleaseNodeExecutionAck> {
    release_session_with_wait(session, 1_000, "control probe")
}
fn release_session_with_wait(
    session: &RawBackendSession,
    max_wait_millis: u64,
    subject: &str,
) -> Result<proto::ReleaseNodeExecutionAck> {
    let node_execution = session.node_execution_under(session.coordinator, 1);
    let receipt = session_control_with_wait(
        session,
        proto::task_control_operation::Control::ReleaseNodeExecution(
            proto::ReleaseNodeExecutionRequest {
                node_execution: Some(node_execution.clone()),
            },
        ),
        max_wait_millis,
        subject,
    )?;
    let Some(proto::task_operation_verdict::Ack::ReleaseNodeExecution(ack)) =
        receipt_verdict(&receipt)?.ack.clone()
    else {
        bail!("{subject} missing Release receipt: {receipt:?}")
    };
    ensure!(
        ack.node_execution.as_ref() == Some(&node_execution)
            && matches!(
                proto::NodeExecutionState::try_from(ack.state)?,
                proto::NodeExecutionState::Releasing
                    | proto::NodeExecutionState::Aborting
                    | proto::NodeExecutionState::TerminalRetained
            ),
        "invalid closure: {ack:?}"
    );
    Ok(ack)
}

/// Reject invalid requests at the authenticated server-streaming RPC boundary.
/// A server that accidentally admits a legacy stream fails this bounded probe
/// rather than hanging the scenario while waiting for its infinite stream.
fn reject_invalid_covered_subscriptions(
    context: &mut ScenarioContext,
    session: &RawBackendSession,
) -> Result<()> {
    use prost::Message;
    let base = proto::SubscribeTaskStatusRequest {
        node_execution: Some(session.node_execution_under(session.coordinator, 1)),
        generation: 1,
        resume_revision: 0,
    };
    let mut missing_generation = base.clone();
    missing_generation.generation = 0;
    let mut missing_node_execution = base.clone();
    missing_node_execution.node_execution = None;
    let mut future = base.clone();
    future.resume_revision = u64::MAX;
    let mut retired_cursor = base.encode_to_vec();
    retired_cursor.extend([0x12, 0]);
    let requests = [
        ("missing generation", missing_generation.encode_to_vec()),
        (
            "missing node execution",
            missing_node_execution.encode_to_vec(),
        ),
        ("future resume revision", future.encode_to_vec()),
        ("retired cursor field", retired_cursor),
    ];
    let connector = session.connector.clone();
    let authorization = session.authorization.clone();
    let budget = context.remaining("reject malformed covered subscriptions")?;
    tokio::runtime::Runtime::new()?.block_on(async move {
        tokio::time::timeout(budget, async move {
            for (name, request) in requests {
                let stream = connector.connect().await.map_err(anyhow::Error::msg)?;
                let (mut sender, connection) = h2::client::handshake(stream).await?;
                let connection_job = tokio::spawn(connection);
                let result = async {
                    let headers = http::Request::builder()
                        .method("POST")
                        .uri("/novarocks.WorkerService/SubscribeTaskStatus")
                        .header(http::header::CONTENT_TYPE, "application/grpc")
                        .header("te", "trailers")
                        .header(http::header::AUTHORIZATION, &authorization)
                        .body(())?;
                    let (response, mut send) = sender.send_request(headers, false)?;
                    let payload = request;
                    let mut frame = vec![0];
                    frame.extend_from_slice(&(payload.len() as u32).to_be_bytes());
                    frame.extend_from_slice(&payload);
                    send.send_data(bytes::Bytes::from(frame), true)?;
                    let response = response.await?;
                    ensure!(
                        response.status().as_u16() == 200,
                        "{name}: HTTP {}",
                        response.status()
                    );
                    let header_status = response
                        .headers()
                        .get("grpc-status")
                        .map(|value| value.to_str().map(str::to_owned))
                        .transpose()?;
                    let mut body = response.into_body();
                    let mut received_bytes = 0usize;
                    while let Some(chunk) = body.data().await {
                        let chunk = chunk?;
                        received_bytes += chunk.len();
                        body.flow_control().release_capacity(chunk.len())?;
                        ensure!(
                            received_bytes == 0,
                            "{name}: invalid request received stream data"
                        );
                    }
                    let trailers = body.trailers().await?;
                    let status = header_status.or_else(|| {
                        trailers
                            .as_ref()
                            .and_then(|values| values.get("grpc-status"))
                            .and_then(|value| value.to_str().ok())
                            .map(str::to_owned)
                    });
                    ensure!(
                        status.as_deref() == Some("3"),
                        "{name}: expected InvalidArgument, got {status:?}"
                    );
                    anyhow::Ok(())
                }
                .await;
                connection_job.abort();
                let _ = connection_job.await;
                result?;
            }
            anyhow::Ok(())
        })
        .await
        .context(
            "invalid covered subscription was admitted or did not settle within its deadline",
        )?
    })?;
    context.action("authenticated SubscribeTaskStatus rejected missing identity or generation, a future resume revision, and a retired cursor field without producing stream facts");
    Ok(())
}

/// Reads the production covered stream through the same authenticated RPC
/// listener. Full snapshots and real actual-stop facts are required; a Gone,
/// Unknown, bookmark, or RPC Release receipt cannot substitute for either.
pub(super) fn observe_terminal_and_stops(
    context: &mut ScenarioContext,
    session: &RawBackendSession,
    identities: &[proto::TaskIdentity],
) -> Result<()> {
    observe_terminal_and_stops_matching(
        context,
        session,
        true,
        identities,
        |index, state, installed| {
            if index == 0 {
                state == proto::TaskState::Failed && installed == Some(false)
            } else {
                state == proto::TaskState::Canceled
            }
        },
    )
}

pub(super) fn observe_all_canceled_and_stopped(
    context: &mut ScenarioContext,
    session: &RawBackendSession,
    identities: &[proto::TaskIdentity],
) -> Result<()> {
    observe_terminal_and_stops_matching(context, session, true, identities, |_, state, _| {
        state == proto::TaskState::Canceled
    })
}

/// Require real covered terminal and stop facts without fencing a sibling Task.
pub(super) fn observe_task_terminal_and_stopped(
    context: &mut ScenarioContext,
    session: &RawBackendSession,
    identity: &proto::TaskIdentity,
    state: proto::TaskState,
) -> Result<()> {
    observe_terminal_and_stops_matching(
        context,
        session,
        false,
        std::slice::from_ref(identity),
        |_, actual, _| actual == state,
    )
}

fn observe_terminal_and_stops_matching(
    context: &mut ScenarioContext,
    session: &RawBackendSession,
    all_members: bool,
    identities: &[proto::TaskIdentity],
    accepts: impl Fn(usize, proto::TaskState, Option<bool>) -> bool,
) -> Result<()> {
    use prost::Message;
    let connector = session.connector.clone();
    let authorization = session.authorization.clone();
    let expected = identities.to_vec();
    let request = session.fresh_status_snapshot();
    let budget = context.remaining("observe real covered terminal and actual-stop facts")?;
    tokio::runtime::Runtime::new()?.block_on(async move {
        tokio::time::timeout(budget, async move {
            let stream = connector.connect().await.map_err(anyhow::Error::msg)?;
            let (mut sender, connection) = h2::client::handshake(stream).await?;
            let connection_job = tokio::spawn(connection);
            let result = async {
                let request_headers = http::Request::builder().method("POST")
                    .uri("/novarocks.WorkerService/SubscribeTaskStatus")
                    .header(http::header::CONTENT_TYPE, "application/grpc")
                    .header("te", "trailers")
                    .header(http::header::AUTHORIZATION, authorization).body(())?;
                let (response, mut send) = sender.send_request(request_headers, false)?;
                let payload = request.encode_to_vec();
                let mut frame = vec![0];
                frame.extend_from_slice(&(payload.len() as u32).to_be_bytes());
                frame.extend_from_slice(&payload);
                send.send_data(bytes::Bytes::from(frame), true)?;
                let response = response.await?;
                ensure!(response.status().as_u16() == 200, "covered stream returned HTTP {}", response.status());
                let mut body = response.into_body();
                let mut pending = Vec::new();
                let mut terminal = vec![false; expected.len()];
                let mut stopped = vec![false; expected.len()];
                let mut complete = false;
                while let Some(chunk) = body.data().await {
                    let chunk = chunk?;
                    body.flow_control().release_capacity(chunk.len())?;
                    pending.extend_from_slice(&chunk);
                    while pending.len() >= 5 {
                        ensure!(pending[0] == 0, "covered stream unexpectedly compressed a frame");
                        let length = u32::from_be_bytes(pending[1..5].try_into().expect("gRPC header width")) as usize;
                        ensure!(length <= 8 * 1024 * 1024, "covered probe frame exceeded its bounded buffer");
                        if pending.len() < length + 5 { break; }
                        let event = proto::TaskStatusStreamEvent::decode(&pending[5..length + 5])?;
                        pending.drain(..length + 5);
                        match event.event.context("covered stream omitted event")? {
                            proto::task_status_stream_event::Event::TaskStatus(status) => {
                                let Some(index) = expected.iter().position(|identity| status.identity.as_ref() == Some(identity)) else {
                                    ensure!(!all_members, "covered status named an unexpected accepted Task: {status:?}");
                                    continue;
                                };
                                let state = proto::TaskState::try_from(status.state)?;
                                if matches!(state, proto::TaskState::Finished | proto::TaskState::Canceled | proto::TaskState::Aborted | proto::TaskState::Failed) {
                                    ensure!(accepts(index, state, status.installed), "unexpected terminal state for original Task: {status:?}");
                                    terminal[index] = true;
                                }
                            }
                            proto::task_status_stream_event::Event::FinalCounters(receipt) => {
                                let Some(index) = expected.iter().position(|identity| receipt.identity.as_ref() == Some(identity)) else {
                                    ensure!(!all_members, "covered actual stop named an unexpected accepted Task: {receipt:?}");
                                    continue;
                                };
                                ensure!(receipt.version != 0 && receipt.final_counters.is_some(), "missing final stop counters");
                                stopped[index] = true;
                            }
                            proto::task_status_stream_event::Event::CatchUpComplete(receipt) => {
                                ensure!(receipt.generation == request.generation, "covered catch-up names another generation");
                                complete = true;
                            }
                            proto::task_status_stream_event::Event::Bookmark(receipt) => {
                                ensure!(receipt.generation == request.generation && receipt.sequence != 0 && receipt.covered_prefix <= receipt.source_cut, "covered bookmark is invalid: {receipt:?}");
                                if complete && terminal.iter().all(|fact| *fact) && stopped.iter().all(|fact| *fact) && receipt.covered_prefix == receipt.source_cut {
                                    return Ok(());
                                }
                            }
                        }
                    }
                }
                bail!("covered stream ended before exact terminal/stop evidence; trailers={:?}", body.trailers().await?)
            }.await;
            connection_job.abort();
            let _ = connection_job.await;
            result
        }).await.context("covered terminal/actual-stop probe exhausted its scenario deadline")?
    })
}

#[cfg(test)]
mod finite_sql_authorization_tests {
    use super::*;
    use std::time::Instant;

    #[test]
    fn creation_payload_submissions_have_distinct_ack_and_first_header_faults() {
        let scenario = CreationPayloadLifetime::default();
        let deadline = Instant::now() + Duration::from_secs(10);
        let plan = scenario
            .test_session_plan(
                &ScenarioLaunchConfig::default(),
                std::path::Path::new("/unused"),
                3,
                deadline,
            )
            .unwrap()
            .unwrap();
        plan.validate_selected_intents(3).unwrap();
        let first = scenario.intent.take(0).unwrap();
        let lost_ack = scenario.intent.take(1).unwrap();
        let canceled = scenario.intent.take(2).unwrap();
        assert_eq!(first.sql, NID2_FENCE_QUERY);
        assert_eq!(canceled.sql, first.sql);
        assert_ne!(first.token, canceled.token);
        assert_eq!(lost_ack.sql, BASELINE_QUERY);
        assert_eq!(
            lost_ack.faults,
            (0..3)
                .map(|index| (index, "create-task-ack-drop"))
                .collect::<Vec<_>>()
        );
        assert!(first.faults.is_empty() && canceled.faults.is_empty());
        assert_eq!(first.deadline, deadline);
        assert!(scenario.intent.take(1).is_err());
        let held = scenario.intent.take(3).unwrap();
        assert_eq!(held.sql, first.sql);
        assert_ne!(held.token, canceled.token);
        assert_eq!(
            held.faults,
            (0..3).map(|index| (index, HOLD_HEADER)).collect::<Vec<_>>()
        );
        assert!(scenario.intent.take(4).is_err());
    }
}

#[cfg(test)]
mod trino_reader_settlement_tests {
    use super::*;
    #[test]
    fn cleanup_failure_is_not_an_expected_sql_cancellation() {
        let wire: TrinoError = serde_json::from_value(serde_json::json!({
            "message":"original cancellation", "errorCode":3,
            "errorName":"USER_CANCELED", "errorType":"USER_ERROR"
        }))
        .unwrap();
        let response: Result<Result<Vec<bool>>> = Ok(Err(StatementFailure::Trino(wire).into()));
        let outer = creation_response(response, Err(anyhow::anyhow!("actual reader Join failed")));
        let failure = outer.unwrap_err();
        assert_eq!(creation_sql_error(&failure).unwrap().error_code, 3);
        assert!(format!("{failure:#}").contains("actual reader Join failed"));
    }
}
