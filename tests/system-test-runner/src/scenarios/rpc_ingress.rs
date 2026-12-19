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

//! RPC ingress checks against the real 1FE+3BE process boundary.

use super::task_creation::{
    RawBackendSession, RawCreate, await_installed, ensure_accepted,
    observe_all_canceled_and_stopped, outcome, raw_create_identity, receipt_verdict,
    session_control,
};
use crate::scenario::ScenarioFeatures;
use crate::scenario::{ScenarioDeclaration, ScenarioObservation};
use crate::scenarios::declarations::EXPLICIT_DISTRIBUTED;
use anyhow::{Context, Result, ensure};
use bytes::Bytes;
use h2::client;
use http::{Request, header};
use novarocks_cluster_harness::TestClusterOwner;
use novarocks_cluster_harness::{RoleFile, RoleTarget};
use novarocks_cluster_types::WorkerProcessId;
use novarocks_proto::novarocks as proto;
use novarocks_rpc_trust::RpcEndpointConnector;
use prost::Message;
use reqwest::blocking::Client;
use serde_json::Value;
use std::time::Duration;
use std::{
    fs,
    os::unix::net::{UnixListener, UnixStream},
    path::{Path, PathBuf},
    sync::mpsc,
    thread,
    time::Instant,
};

use crate::{
    actors::sql,
    scenario::{Scenario, ScenarioContext, ScenarioLaunchConfig},
};
use novarocks_cluster_harness::LaunchProfile;

use super::direct_execution_controls::{
    DirectIntent, DirectIntentOwner, close_hold, read_marker, release_hold,
};

use super::rpc::{
    RawUnaryConnection, RawUnaryResponse, authorization_header, heartbeat_catalog_mode,
    raw_creation_header, raw_node_execution, raw_operation_envelope, raw_unary_response,
    raw_unary_response_until,
};

const REQUIRED_BACKENDS: usize = 3;
const HEARTBEAT_PATH: &str = "/novarocks.WorkerService/Heartbeat";
const ORDINARY_PATH: &str = "/novarocks.WorkerService/ApplyTaskOperations";
const CONTROL_PATH: &str = "/novarocks.WorkerService/ApplyTaskControlOperations";
// Historical batching target: a larger legal request must still be accepted.
const FORMER_ORDINARY_BATCH_TARGET: usize = 48 * 1024 * 1024;
const ORDINARY_FRAME_MAX: usize = 64 * 1024 * 1024;
const CONTROL_FRAME_MAX: usize = 1024 * 1024;

pub fn scenarios() -> Vec<Box<dyn Scenario>> {
    vec![
        Box::new(OuterPreflightRejection),
        Box::new(ApplyReplyCapacityRefusal),
        Box::new(QueryMessageBounds),
        Box::new(CurrentGateObservation::default()),
        Box::new(BlockingSaturationControl::default()),
        Box::new(AsyncSchedulingPressure),
        Box::new(PartialBodyDeadline),
        Box::new(RegistryContentionControl::default()),
        Box::new(DisposalControl::default()),
    ]
}

struct OuterPreflightRejection;
struct ApplyReplyCapacityRefusal;
struct QueryMessageBounds;
#[derive(Default)]
struct CurrentGateObservation {
    intent: DirectIntentOwner,
}
#[derive(Default)]
struct BlockingSaturationControl {
    intent: DirectIntentOwner,
}
struct AsyncSchedulingPressure;
struct PartialBodyDeadline;
#[derive(Default)]
struct RegistryContentionControl {
    intent: DirectIntentOwner,
}

#[derive(Clone, PartialEq, Message)]
struct PaddedOperations {
    #[prost(message, optional, tag = "3")]
    creation_header: Option<proto::NodeExecutionCreationHeader>,
    #[prost(uint64, tag = "2")]
    response_max_bytes: u64,
    #[prost(bytes, tag = "2047")]
    padding: Vec<u8>,
}

#[derive(Clone, PartialEq, Message)]
struct PaddedControls {
    #[prost(message, repeated, tag = "1")]
    operations: Vec<proto::TaskControlOperation>,
    #[prost(uint64, tag = "2")]
    response_max_bytes: u64,
    #[prost(bytes, tag = "2047")]
    padding: Vec<u8>,
}

impl Scenario for ApplyReplyCapacityRefusal {
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures::primary("rpc.ingress")
    }

    fn declaration(&self) -> ScenarioDeclaration {
        ScenarioDeclaration::container(file!()).with_workers(REQUIRED_BACKENDS)
    }

    fn name(&self) -> &'static str {
        "rpc-ingress/apply-reply-capacity-refusal"
    }

    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        use super::task_creation::{RawBackendSession, outcome, receipt_verdict};
        use proto::task_control_operation::Control;

        let session = RawBackendSession::establish(context, 0)?;
        let node_execution = session.node_execution_under(session.coordinator, 1);
        let result = (|| {
            let operation = |control| proto::TaskControlOperation {
                envelope: Some(raw_operation_envelope(1_000)),
                control: Some(control),
            };
            // Cancel can report a full task status. Release now only reports closure.
            let operations = vec![
                control_cancel(session.backend).operations.remove(0),
                operation(Control::ReleaseNodeExecution(
                    proto::ReleaseNodeExecutionRequest {
                        node_execution: Some(node_execution.clone()),
                    },
                )),
            ];
            let ids: Vec<_> = operations
                .iter()
                .map(|operation| operation.envelope.as_ref().unwrap().operation_id.clone())
                .collect();
            let request = proto::ApplyTaskControlOperationsRequest {
                operations: operations.clone(),
                response_max_bytes: super::rpc::RAW_CONTROL_RESPONSE_MAX_BYTES,
            };
            use novarocks_rpc_codec::operation::{decode_control_operation_batch, wire_size};
            let decoded = decode_control_operation_batch(
                &request,
                novarocks_rpc_codec::TransportBudget::DEFAULT,
                novarocks_rpc_codec::FieldPath::root("mixed_control"),
            )?;
            let release_bytes = wire_size::scalar_operation_reply_bound(&decoded[1])
                .map_err(|_| anyhow::anyhow!("release size overflow"))?;
            ensure!(
                wire_size::scalar_operation_reply_bound(&decoded[0])
                    .is_ok_and(|bytes| bytes > release_bytes),
                "fixture needs a larger Cancel bound"
            );
            let limit = u64::try_from(
                release_bytes
                    + wire_size::minimum_reply_capacity_refusal()
                        .map_err(|_| anyhow::anyhow!("refusal size overflow"))?,
            )?;
            let response: RawUnaryResponse<proto::ApplyTaskOperationsResponse> =
                raw_unary_response_until(
                    &session.control_connector,
                    CONTROL_PATH,
                    &session.authorization,
                    proto::ApplyTaskControlOperationsRequest {
                        response_max_bytes: limit,
                        operations,
                    },
                    session.original_deadline,
                )?;
            ensure!(
                response.grpc_status == 0 && response.ingress_rejection.is_none(),
                "mixed control batch failed: {:?} rejection={:?}",
                response.grpc_message,
                response.ingress_rejection
            );
            let body = response
                .message
                .context("mixed control batch omitted replies")?;
            ensure!(
                body.header_receipt.is_none() && body.encoded_len() as u64 <= limit,
                "mixed control reply included a header or exceeded the declared message limit"
            );
            let [cancel, release] = body.receipts.as_slice() else {
                anyhow::bail!("mixed control batch changed its two receipts: {body:?}");
            };
            ensure!(
                cancel.operation_id == ids[0] && release.operation_id == ids[1],
                "mixed control batch changed its original operation identities"
            );
            ensure!(
                outcome(cancel)? == proto::TaskOperationOutcome::ReplyCapacityExceeded
                    && receipt_verdict(cancel)?.ack.is_none(),
                "missing capacity refusal: {cancel:?}"
            );
            ensure!(
                outcome(release)? == proto::TaskOperationOutcome::Accepted
                    && matches!(receipt_verdict(release)?.ack.as_ref(),Some(proto::task_operation_verdict::Ack::ReleaseNodeExecution(ack)) if ack.node_execution.as_ref()==Some(&node_execution) && ack.outcome==proto::ReleaseNodeExecutionOutcome::Released as i32),
                "independent Release failed: {release:?}"
            );
            context.action("a bounded control response carried the exact Cancel refusal and the sibling Release acknowledgement");
            Ok(())
        })();
        let release = session.release(context).and_then(|outcome| {
            ensure!(
                outcome == proto::ReleaseNodeExecutionOutcome::AlreadyTerminal,
                "normal Release with the full receive limit did not settle: {outcome:?}"
            );
            Ok(())
        });
        super::rpc::combine_raw_cleanup(result, release)
    }
}

impl Scenario for OuterPreflightRejection {
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures::primary("rpc.ingress")
    }

    fn declaration(&self) -> ScenarioDeclaration {
        ScenarioDeclaration::container(file!()).with_workers(REQUIRED_BACKENDS)
    }

    fn name(&self) -> &'static str {
        "rpc-ingress/outer-preflight-rejection"
    }

    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        let (connector, control_connector, authorization, _) = probe(context)?;
        let before_worker = node_hot_resources(&read_worker_metrics(context, 0)?)?;
        let bad_timeout = header_rejection(
            &control_connector,
            HEARTBEAT_PATH,
            &authorization,
            "grpc-timeout",
            "invalid",
        )?;
        ensure!(
            bad_timeout.code() == tonic::Code::InvalidArgument,
            "malformed grpc-timeout must fail before body read, got {bad_timeout}"
        );
        context.action("malformed grpc-timeout rejected without sending a request body");

        let over_control = header_rejection(
            &control_connector,
            CONTROL_PATH,
            &authorization,
            "content-length",
            &(CONTROL_FRAME_MAX + 6).to_string(),
        )?;
        ensure!(
            over_control.code() == tonic::Code::ResourceExhausted,
            "oversized control Content-Length must fail before body read, got {over_control}"
        );
        ensure!(
            over_control.metadata().get("x-novarocks-ingress-rejection")
                == Some(&tonic::metadata::MetadataValue::from_static("body_limit")),
            "control body limit rejection lost its typed ingress category"
        );
        context.action("control method Content-Length rejected without sending a request body");

        let over_ordinary = header_rejection(
            &connector,
            ORDINARY_PATH,
            &authorization,
            "content-length",
            &(ORDINARY_FRAME_MAX + 6).to_string(),
        )?;
        ensure!(
            over_ordinary.code() == tonic::Code::ResourceExhausted,
            "oversized ordinary Content-Length must fail before body read, got {over_ordinary}"
        );
        ensure!(
            over_ordinary
                .metadata()
                .get("x-novarocks-ingress-rejection")
                == Some(&tonic::metadata::MetadataValue::from_static("body_limit")),
            "ordinary body limit rejection lost its typed ingress category"
        );
        context.action("ordinary method 64 MiB Content-Length rejected before reading DATA");

        let response: RawUnaryResponse<proto::ApplyTaskOperationsResponse> = raw_unary_response(
            &connector,
            ORDINARY_PATH,
            &authorization,
            proto::ApplyTaskOperationsRequest {
                creation_header: None,
                response_max_bytes: super::rpc::RAW_ORDINARY_RESPONSE_MAX_BYTES,
                operations: vec![proto::TaskOperation::default(); 33],
            },
            context.deadline(),
        )?;
        ensure!(
            response.grpc_status == tonic::Code::ResourceExhausted as u16
                && response.ingress_rejection.as_deref() == Some("request_preflight")
                && response.message.is_none(),
            "Apply missing operation identities must fail at request preflight: status={} rejection={:?} detail={:?}",
            response.grpc_status,
            response.ingress_rejection,
            response.grpc_message
        );
        context.action(
            "received request_preflight for 33 missing operation identities before dispatch",
        );
        let rows = read_worker_metrics(context, 0)?;
        for class in ["ordinary", "control"] {
            let header_rejections = metric(
                &rows,
                "novarocks_rpc_ingress_rejections_total",
                &[("class", class), ("reason", "body_limit")],
            )?;
            ensure!(
                header_rejections >= 1.0,
                "{class} header-stage body gate did not record rejection"
            );
        }
        let after_worker = node_hot_resources(&rows)?;
        let tasks_created = metric(&rows, "novarocks_task_execution_tasks_created_total", &[])?;
        ensure!(
            after_worker == before_worker && tasks_created == 0.0,
            "preflight rejection escaped into Worker: before={before_worker:?} after={after_worker:?} created={tasks_created}"
        );
        context.action("Tower body_limit counters advanced; Worker reservations and created tasks remained zero");
        verify_real_batches(context)
    }
}

fn verify_real_batches(context: &mut ScenarioContext) -> Result<()> {
    use proto::task_operation_verdict::Ack;
    // The same count with real identities must reach the Worker. Exchange
    // receivers stay open until their own Cancel, independent of preparation order.
    let session = RawBackendSession::connect(context, 0, None, None)?;
    let header = session
        .creation_header
        .clone()
        .context("missing first header")?;
    let creates: Vec<_> = (1..=33)
        .map(|id| {
            let mut create = RawCreate::values(&session, id);
            create.exchange_input = true;
            create.pipeline_dop = 1;
            create
        })
        .collect();
    let result = (|| {
        let operations = creates.iter().map(RawCreate::operation).collect::<Vec<_>>();
        let response = super::rpc::raw_apply_until(
            &session.connector,
            &session.authorization,
            Some(header.clone()),
            operations.clone(),
            session.original_deadline,
        )?;
        ensure!(
            response.grpc_status == tonic::Code::Ok as u16,
            "ordinary batch refused: {:?}",
            response.grpc_message
        );
        let batch = response.message.context("missing ordinary reply")?;
        let ack = batch
            .header_receipt
            .context("missing first header receipt")?;
        ensure!(
            ack.operation_id.is_some()
                && ack.operation_id
                    == header
                        .envelope
                        .context("missing header envelope")?
                        .operation_id
                && outcome(&ack)? == proto::TaskOperationOutcome::Accepted
                && matches!(receipt_verdict(&ack)?.ack.as_ref(), Some(Ack::NodeExecution(value)) if value.node_execution==header.node_execution),
            "incorrect creation header acknowledgement: {ack:?}"
        );
        ensure!(
            batch.receipts.len() == creates.len(),
            "lost ordinary receipts"
        );
        for ((item, operation), receipt) in creates.iter().zip(&operations).zip(&batch.receipts) {
            let identity = raw_create_identity(item);
            ensure!(
                receipt.operation_id.is_some()
                    && receipt.operation_id
                        == operation
                            .envelope
                            .as_ref()
                            .context("missing create envelope")?
                            .operation_id
                    && outcome(receipt)? == proto::TaskOperationOutcome::Accepted
                    && matches!(receipt_verdict(receipt)?.ack.as_ref(),Some(Ack::CreateTask(value)) if value.identity.as_ref()==Some(&identity)),
                "wrong Create for {:?}: {receipt:?}",
                identity
            );
        }
        let controls = creates
            .iter()
            .map(|create| proto::TaskControlOperation {
                envelope: Some(raw_operation_envelope(15_000)),
                control: Some(proto::task_control_operation::Control::CancelTask(
                    proto::CancelTaskRequest {
                        identity: Some(raw_create_identity(create)),
                        reason: proto::TaskCancelReason::UpstreamNoLongerNeeded as i32,
                    },
                )),
            })
            .collect::<Vec<_>>();
        let response: RawUnaryResponse<proto::ApplyTaskOperationsResponse> =
            raw_unary_response_until(
                &session.control_connector,
                CONTROL_PATH,
                &session.authorization,
                proto::ApplyTaskControlOperationsRequest {
                    response_max_bytes: super::rpc::RAW_CONTROL_RESPONSE_MAX_BYTES,
                    operations: controls.clone(),
                },
                session.original_deadline,
            )?;
        ensure!(
            response.grpc_status == tonic::Code::Ok as u16,
            "control batch refused: {:?}",
            response.grpc_message
        );
        let batch = response.message.context("missing control reply")?;
        ensure!(
            batch.header_receipt.is_none() && batch.receipts.len() == creates.len(),
            "control receipt count or header changed"
        );
        for ((item, operation), receipt) in creates.iter().zip(&controls).zip(&batch.receipts) {
            let identity = raw_create_identity(item);
            ensure!(
                receipt.operation_id.is_some()
                    && receipt.operation_id
                        == operation
                            .envelope
                            .as_ref()
                            .context("missing cancel envelope")?
                            .operation_id
                    && outcome(receipt)? == proto::TaskOperationOutcome::Accepted
                    && matches!(receipt_verdict(receipt)?.ack.as_ref(),Some(Ack::CancelTask(value)) if value.identity.as_ref()==Some(&identity)),
                "wrong Cancel for {:?}: {receipt:?}",
                identity
            );
        }
        // Reserve one exact Create reply and only the required minimum
        // refusal for its sibling. A full retry must recognize the first
        // identity and admit the second for the first time.
        use novarocks_rpc_codec::operation::wire_size;
        use proto::TaskOperationOutcome as O;
        let pair = [
            RawCreate::values(&session, 34),
            RawCreate::values(&session, 35),
        ];
        let operations = pair.iter().map(RawCreate::operation).collect::<Vec<_>>();
        let limited = wire_size::create_reply_bound()
            .map_err(|_| anyhow::anyhow!("Create bound overflow"))?
            + wire_size::minimum_reply_capacity_refusal()
                .map_err(|_| anyhow::anyhow!("minimum refusal overflow"))?;
        for (limit, expected) in [
            (
                u64::try_from(limited)?,
                [O::Accepted, O::ReplyCapacityExceeded],
            ),
            (
                super::rpc::RAW_ORDINARY_RESPONSE_MAX_BYTES,
                [O::Idempotent, O::Accepted],
            ),
        ] {
            let response: RawUnaryResponse<proto::ApplyTaskOperationsResponse> =
                raw_unary_response_until(
                    &session.connector,
                    ORDINARY_PATH,
                    &session.authorization,
                    proto::ApplyTaskOperationsRequest {
                        creation_header: None,
                        response_max_bytes: limit,
                        operations: operations.clone(),
                    },
                    session.original_deadline,
                )?;
            ensure!(
                response.grpc_status == 0 && response.ingress_rejection.is_none(),
                "partial batch failed: {:?} rejection={:?}",
                response.grpc_message,
                response.ingress_rejection
            );
            let body = response.message.context("partial batch omitted receipts")?;
            ensure!(
                body.encoded_len() as u64 <= limit
                    && body.receipts.len() == 2
                    && body.header_receipt.is_none(),
                "wrong partial reply size"
            );
            for (index, receipt) in body.receipts.iter().enumerate() {
                ensure!(
                    receipt.operation_id
                        == operations[index].envelope.as_ref().unwrap().operation_id
                        && outcome(receipt)? == expected[index],
                    "incorrect refusal/retry at item {index}: {receipt:?}"
                );
                let ack = receipt_verdict(receipt)?.ack.as_ref();
                if expected[index] == O::ReplyCapacityExceeded {
                    ensure!(ack.is_none(), "refused Create acquired an acknowledgement");
                } else {
                    ensure!(
                        matches!(ack,Some(Ack::CreateTask(ack)) if ack.identity==Some(raw_create_identity(&pair[index]))),
                        "foreign retried identity"
                    );
                }
            }
        }
        context.action("matched a creation header and 33 Create receipts followed by all 33 exact Cancel replies");
        Ok(())
    })();
    super::rpc::combine_raw_cleanup(result, session.release(context).map(|_| ()))
}

impl Scenario for QueryMessageBounds {
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures::primary("rpc.ingress")
    }

    fn declaration(&self) -> ScenarioDeclaration {
        ScenarioDeclaration::container(file!()).with_workers(REQUIRED_BACKENDS)
    }

    fn name(&self) -> &'static str {
        "rpc-ingress/query-message-bounds"
    }

    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        ensure!(
            context.handle().be_count() == REQUIRED_BACKENDS
                && context.handle().rpc_be_endpoint(0)?
                    != context.handle().rpc_be_control_endpoint(0)?,
            "message bounds require 1FE+3BE with distinct Data and Control listeners"
        );
        // Authenticate the live process on Control, then apply the unsent
        // header and its exact replays through its Data listener.
        let session = RawBackendSession::connect(context, 0, None, None)?;
        let connector = &session.connector;
        let control_connector = &session.control_connector;
        let authorization = &session.authorization;
        let binary = session
            .creation_header
            .as_ref()
            .context("missing bounds probe header")?;
        let ordinary = (|| {
            for (size, expected) in [
                (
                    FORMER_ORDINARY_BATCH_TARGET,
                    proto::TaskOperationOutcome::Accepted,
                ),
                (
                    FORMER_ORDINARY_BATCH_TARGET + 1,
                    proto::TaskOperationOutcome::Idempotent,
                ),
                (ORDINARY_FRAME_MAX, proto::TaskOperationOutcome::Idempotent),
            ] {
                let request = pad_ordinary(binary.clone(), size)?;
                let response = raw_unary_response(
                    connector,
                    ORDINARY_PATH,
                    authorization,
                    request,
                    context.deadline(),
                )?;
                ensure!(
                    response.ingress_rejection.is_none(),
                    "legal ordinary message received an ingress rejection: {:?}",
                    response.ingress_rejection
                );
                let receipt =
                    super::rpc::only_header_receipt(response, binary, "legal ordinary message")?;
                ensure!(
                    outcome(&receipt)? == expected
                        && matches!(receipt_verdict(&receipt)?.ack.as_ref(),
                            Some(proto::task_operation_verdict::Ack::NodeExecution(ack))
                            if ack.node_execution == binary.node_execution),
                    "legal ordinary message of {size} bytes did not return its original header: {receipt:?}"
                );
                context.action(format!(
                    "ordinary batch encoded_bytes={size} header={expected:?}"
                ));
            }
            Ok(())
        })();
        let cleanup = session.release(context).and_then(|reply| {
            ensure!(
                reply == proto::ReleaseNodeExecutionOutcome::Released,
                "bounds probe did not release its original execution: {reply:?}"
            );
            Ok(())
        });
        super::rpc::combine_raw_cleanup(ordinary, cleanup)?;

        // A declared over-limit gRPC frame can be refused by tonic before its
        // body is consumed. Use the real HTTP body gate's Content-Length path
        // for this distinct ingress claim: M+1 payload plus five framing bytes.
        let mut size_probe = RawUnaryConnection::connect_until(connector, context.deadline())?;
        let size_client = size_probe.client();
        let rejection = size_client.header_rejection_until(
            ORDINARY_PATH,
            authorization,
            "content-length",
            &(ORDINARY_FRAME_MAX + 6).to_string(),
            context.deadline(),
        );
        drop(size_client);
        let over_ordinary = super::rpc::combine_raw_cleanup(rejection, size_probe.close())?;
        ensure!(
            over_ordinary.code() == tonic::Code::ResourceExhausted
                && over_ordinary
                    .metadata()
                    .get("x-novarocks-ingress-rejection")
                    == Some(&tonic::metadata::MetadataValue::from_static("body_limit")),
            "ordinary over-limit body lost the typed ingress rejection: {over_ordinary}"
        );
        context.action(
            "ordinary over-limit Content-Length returned ResourceExhausted/body_limit before DATA",
        );

        let control = control_cancel(session.backend).operations.remove(0);
        let cancel_id = control
            .envelope
            .as_ref()
            .and_then(|e| e.operation_id.as_ref())
            .context("missing Cancel probe operation id")?;
        for (size, accepted) in [(CONTROL_FRAME_MAX, true), (CONTROL_FRAME_MAX + 1, false)] {
            let request = pad_control(control.clone(), size)?;
            let response: RawUnaryResponse<proto::ApplyTaskOperationsResponse> =
                raw_unary_response(
                    control_connector,
                    CONTROL_PATH,
                    authorization,
                    request,
                    context.deadline(),
                )?;
            ensure!(
                response.ingress_rejection.is_none(),
                "control frame size probe reached a different refusal path: {:?}",
                response.ingress_rejection
            );
            let status = response.grpc_status;
            if accepted {
                // A task-free Cancel reaches the Worker at the exact frame limit.
                let receipt = exact_probe_receipt(
                    response,
                    cancel_id,
                    proto::TaskOperationOutcome::InvalidStateOrRequest,
                    "legal control frame",
                )?;
                ensure!(
                    receipt_verdict(&receipt)?.ack.is_none(),
                    "task-free Cancel acquired a Task acknowledgement"
                );
            } else {
                ensure!(
                    status == tonic::Code::OutOfRange as u16 && response.message.is_none(),
                    "over-limit control frame did not fail at decoding: status={status} detail={:?}",
                    response.grpc_message
                );
            }
            context.action(format!(
                "control batch encoded_bytes={size} accepted={accepted} grpc_status={status}"
            ));
        }
        let streamed_status = streamed_control_over_limit(control_connector, authorization)?;
        ensure!(
            streamed_status.code() == tonic::Code::ResourceExhausted
                && streamed_status
                    .metadata()
                    .get("x-novarocks-ingress-rejection")
                    == Some(&tonic::metadata::MetadataValue::from_static("body_limit")),
            "control DATA body gate did not return its typed ingress rejection: {streamed_status}"
        );
        context.action(format!(
            "control over-limit DATA with legal frame length returned grpc_status={streamed_status}"
        ));
        let rows = read_worker_metrics(context, 0)?;
        let limited = metric(
            &rows,
            "novarocks_rpc_ingress_rejections_total",
            &[("class", "control"), ("reason", "body_limit")],
        )?;
        ensure!(
            limited >= 1.0,
            "control DATA size rejection did not reach the Tower body gate"
        );
        context.action(format!(
            "control DATA over-limit recorded by Tower body gate: body_limit_rejections={limited}"
        ));
        Ok(())
    }
}

impl Scenario for CurrentGateObservation {
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures::primary("rpc.ingress")
    }

    fn declaration(&self) -> ScenarioDeclaration {
        ScenarioDeclaration::container(file!())
            .with_workers(REQUIRED_BACKENDS)
            .with_heavy(EXPLICIT_DISTRIBUTED)
            .with_observation(ScenarioObservation::Prelaunch(
                "bounded RPC admission probes for the active roles",
            ))
    }

    fn name(&self) -> &'static str {
        "rpc-ingress/current-gate-observation"
    }

    fn is_explicit_stage(&self) -> bool {
        true
    }

    fn required_launch_profile(&self) -> Option<LaunchProfile> {
        Some(LaunchProfile::FaultScenario)
    }

    fn validate_runner_inputs(&self, launch_profile: LaunchProfile) -> Result<()> {
        ensure!(
            launch_profile == LaunchProfile::FaultScenario,
            "dynamic gate observation requires --launch-profile fault-scenario"
        );
        Ok(())
    }

    fn test_session_plan(
        &self,
        _launch: &ScenarioLaunchConfig,
        _root: &Path,
        cluster_size: usize,
        deadline: Instant,
    ) -> Result<Option<novarocks_cluster_harness::test_sessions::ClusterTestSessionPlan>> {
        let targets = (0..1).map(|query| (0, query, None)).collect::<Vec<_>>();
        Ok(Some(self.intent.freeze(
            "ingress-hold",
            1,
            &targets,
            false,
            cluster_size,
            deadline,
        )?))
    }

    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        ensure!(
            context.handle().be_count() == REQUIRED_BACKENDS,
            "current gate observation requires a real 1FE+3BE cluster"
        );
        for index in 0..REQUIRED_BACKENDS {
            let rows = read_worker_metrics(context, index)?;
            let rows = rows.as_slice();
            for class in ["ordinary", "control", "root_result", "exchange_control"] {
                if class != "ordinary" {
                    ensure!(
                        metric(
                            rows,
                            "novarocks_rpc_ingress_slots",
                            &[
                                ("class", class),
                                ("phase", "running"),
                                ("dimension", "used")
                            ]
                        )? == 0.0,
                        "BE[{index}] active {class} request before probing"
                    );
                    ensure!(
                        !rows.iter().any(|row| row["tags"]["metric"]
                            == "novarocks_rpc_ingress_slots"
                            && row["tags"]["class"] == class
                            && (row["tags"]["phase"] == "waiting"
                                || row["tags"]["dimension"] == "limit")),
                        "BE[{index}] obsolete slot budget for {class}"
                    );
                } else {
                    for phase in ["running", "waiting"] {
                        let used = metric(
                            rows,
                            "novarocks_rpc_ingress_slots",
                            &[("class", class), ("phase", phase), ("dimension", "used")],
                        )?;
                        let limit = metric(
                            rows,
                            "novarocks_rpc_ingress_slots",
                            &[("class", class), ("phase", phase), ("dimension", "limit")],
                        )?;
                        ensure!(
                            used == 0.0 && limit > 0.0,
                            "BE[{index}] {class} {phase} slots invalid: used={used} limit={limit}"
                        );
                    }
                }
                for kind in ["body", "data_backing"] {
                    let retained = metric(
                        rows,
                        "novarocks_rpc_response_backings",
                        &[("class", class), ("kind", kind)],
                    )?;
                    ensure!(
                        retained == 0.0,
                        "BE[{index}] {class} {kind} backing remained at rest: {retained}"
                    );
                }
            }
            let available = metric(rows, "novarocks_worker_node_snapshot_available", &[])?;
            ensure!(
                available == 1.0,
                "BE[{index}] original Node resource snapshot is unavailable"
            );
            for resource in [
                "active_tasks",
                "preparing_tasks",
                "preparing_bytes",
                "requests",
            ] {
                let used = metric(
                    rows,
                    "novarocks_worker_node_resources",
                    &[("resource", resource)],
                )?;
                ensure!(
                    used == 0.0,
                    "BE[{index}] original Node {resource} was live at rest: {used}"
                );
            }
            for (source, expected) in [
                ("native_ingress", 1.0),
                ("exchange_slot", 0.0),
                ("memory_charge", 0.0),
            ] {
                let available = metric(
                    rows,
                    "novarocks_saturation_source_available",
                    &[("source", source)],
                )?;
                ensure!(
                    available == expected,
                    "BE[{index}] {source} availability={available}, expected={expected}"
                );
            }
            context.action(format!("BE[{index}] current RPC ingress slots and actual Node charged resources exposed at rest; future Exchange/MEM readouts explicitly unavailable"));
        }
        let (connector, control_connector, authorization, backend) = probe(context)?;
        let intent = self.intent.get()?;
        intent.verify_worker(0, backend)?;
        ensure!(
            context.deadline() == intent.deadline,
            "RPC ingress deadline changed after freeze"
        );
        let operations = held_operations(&intent, &control_connector, &authorization, backend)?;
        let mut held = HeldOrdinary::start(
            &connector,
            &authorization,
            operations,
            backend,
            intent.deadline,
        )?;
        let primary = (|| -> Result<()> {
            held.await_entered(context.deadline())?;
            wait_ingress_slot(context, "ordinary", "running", 1.0)?;
            context.action(
                "BE[0] ordinary running slot rose to one during its original held asynchronous Request",
            );
            held.release_and_join()?;
            wait_ingress_slot(context, "ordinary", "running", 0.0)?;
            context.action(
                "BE[0] ordinary running slot returned to zero after the original Request exited",
            );
            Ok(())
        })();
        held.finish_after(primary)
    }
}

fn validate_fault_profile(launch_profile: LaunchProfile, scenario: &str) -> Result<()> {
    ensure!(
        launch_profile == LaunchProfile::FaultScenario,
        "{scenario} requires --launch-profile fault-scenario"
    );
    Ok(())
}

impl Scenario for BlockingSaturationControl {
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures::primary("rpc.ingress")
    }

    fn declaration(&self) -> ScenarioDeclaration {
        ScenarioDeclaration::container(file!())
            .with_workers(REQUIRED_BACKENDS)
            .with_heavy(EXPLICIT_DISTRIBUTED)
            .with_observation(ScenarioObservation::Prelaunch(
                "bounded RPC admission and the blocked preparation gate",
            ))
    }

    fn name(&self) -> &'static str {
        "rpc-ingress/blocking-saturation-control"
    }

    fn is_explicit_stage(&self) -> bool {
        true
    }

    fn required_launch_profile(&self) -> Option<LaunchProfile> {
        Some(LaunchProfile::FaultScenario)
    }

    fn validate_runner_inputs(&self, launch_profile: LaunchProfile) -> Result<()> {
        validate_fault_profile(launch_profile, self.name())
    }

    fn launch_config(&self, _scenario_root: &std::path::Path) -> Result<ScenarioLaunchConfig> {
        let mut launch = ScenarioLaunchConfig::default();
        for (key, value) in [
            (
                "novarocks.runtime.internal-communication-ingress.max-blocking-threads",
                "8",
            ),
            (
                "novarocks.runtime.internal-communication-ingress.ordinary-running",
                "8",
            ),
            (
                "novarocks.runtime.internal-communication-ingress.ordinary-waiting",
                "8",
            ),
            (
                "novarocks.runtime.internal-communication-ingress.control-worker-threads",
                "4",
            ),
        ] {
            launch
                .config_overlay
                .set(RoleTarget::AllBe, RoleFile::Sidecar, key, value);
        }
        launch.config_overlay.set(
            RoleTarget::AllBe,
            RoleFile::Config,
            "task.client.timeout",
            "3s",
        );
        Ok(launch)
    }

    fn test_session_plan(
        &self,
        _launch: &ScenarioLaunchConfig,
        _root: &Path,
        cluster_size: usize,
        deadline: Instant,
    ) -> Result<Option<novarocks_cluster_harness::test_sessions::ClusterTestSessionPlan>> {
        let targets = (0..8).map(|query| (0, query, None)).collect::<Vec<_>>();
        Ok(Some(self.intent.freeze(
            "ingress-hold",
            10,
            &targets,
            false,
            cluster_size,
            deadline,
        )?))
    }

    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        let (connector, control_connector, authorization, backend) = probe(context)?;
        let intent = self.intent.get()?;
        intent.verify_worker(0, backend)?;
        ensure!(
            context.deadline() == intent.deadline,
            "RPC ingress deadline changed after freeze"
        );
        // Positively observe the initial real owner inventory; do not assume
        // that a freshly launched process has no active NodeExecution custody.
        wait_execution_custody(context, 0.0)?;
        let operations = held_operations(&intent, &control_connector, &authorization, backend)?;
        let (operation, _) = header_operation(
            &control_connector,
            &authorization,
            backend,
            context.deadline(),
        )?;
        let releasable_query = intent
            .queries
            .get(8)
            .context("missing declared control NodeExecution")?;
        let releasable = establish_declared_node_execution(
            &connector,
            &control_connector,
            &authorization,
            backend,
            releasable_query.node_execution(backend),
            context.deadline(),
        )?;
        let mut listener = RawUnaryConnection::connect_until(&connector, context.deadline())?;
        let current = listener.hold_subscription(&authorization, releasable.clone(), 1)?;
        let expiring_query = intent
            .queries
            .get(9)
            .context("missing declared timer NodeExecution")?;
        let expiring = establish_declared_node_execution(
            &connector,
            &control_connector,
            &authorization,
            backend,
            expiring_query.node_execution(backend),
            context.deadline(),
        )?;
        let before_expiry = wait_execution_custody(context, 2.0)?;
        let running_limit = metric(
            &read_worker_metrics(context, 0)?,
            "novarocks_rpc_ingress_slots",
            &[
                ("class", "ordinary"),
                ("phase", "running"),
                ("dimension", "limit"),
            ],
        )?;
        ensure!(
            running_limit == 8.0,
            "expected eight ordinary slots, got {running_limit}"
        );
        let mut held = HeldOrdinary::start(
            &connector,
            &authorization,
            operations,
            backend,
            intent.deadline,
        )?;
        let primary = (|| -> Result<()> {
            held.await_entered(context.deadline())?;
            wait_ingress_slot(context, "ordinary", "running", 8.0)?;
            context.action("BE[0] eight original asynchronous RPC requests retained their actual ordinary running permits before Worker transfer; the ordinary running gate is full");

            held.start_waiter(
                &authorization,
                proto::ApplyTaskOperationsRequest {
                    creation_header: Some(operation.clone()),
                    operations: vec![],
                    response_max_bytes: super::rpc::RAW_ORDINARY_RESPONSE_MAX_BYTES,
                },
            )?;
            wait_ingress_slot(context, "ordinary", "waiting", 1.0)?;
            context.action("ninth ordinary request visibly waited at the RPC ingress gate");

            // Management sampling cannot deliver a Worker input to this
            // NodeExecution. Its actual execution Scope must disappear BEFORE a
            // typed RPC probe could itself observe the loss of the client.
            let after_expiry = wait_execution_custody(context, 1.0)?;
            ensure!(
                metric(
                    &after_expiry,
                    "novarocks_rpc_ingress_slots",
                    &[
                        ("class", "ordinary"),
                        ("phase", "running"),
                        ("dimension", "used")
                    ]
                )? == 8.0
                    && metric(
                        &after_expiry,
                        "novarocks_rpc_ingress_slots",
                        &[
                            ("class", "ordinary"),
                            ("phase", "waiting"),
                            ("dimension", "used")
                        ]
                    )? == 1.0,
                "original ordinary saturation ended before the independent timer observation"
            );
            let probe = control_release(expiring.clone());
            let probe_id = probe.operations[0]
                .envelope
                .as_ref()
                .and_then(|envelope| envelope.operation_id.clone())
                .context("timer probe omitted operation id")?;
            let timer = exact_probe_receipt(
                raw_unary_response_until(
                    &control_connector,
                    CONTROL_PATH,
                    &authorization,
                    probe,
                    intent.deadline,
                )?,
                &probe_id,
                proto::TaskOperationOutcome::NodeExecutionTerminalReceipt,
                "original timer NodeExecution",
            )?;
            let Some(proto::task_operation_verdict::Ack::ReleaseNodeExecution(ack)) =
                &receipt_verdict(&timer)?.ack
            else {
                anyhow::bail!("timer NodeExecution omitted its typed NodeExecution receipt");
            };
            ensure!(
                ack.node_execution.as_ref() == Some(&expiring)
                    && ack.termination_cause
                        == Some(proto::NodeExecutionAbortCause::Abandoned as i32)
                    && ack.outcome == proto::ReleaseNodeExecutionOutcome::AlreadyTerminal as i32
                    && matches!(
                        proto::NodeExecutionState::try_from(ack.state),
                        Ok(proto::NodeExecutionState::Aborting
                            | proto::NodeExecutionState::TerminalRetained)
                    ),
                "the already-retired timer NodeExecution changed identity/state: {ack:?}"
            );
            fs::write(
                context
                    .scenario_root()
                    .join("ordinary-full-original-timer.json"),
                serde_json::to_vec_pretty(
                    &serde_json::json!({"node_execution":format!("{expiring:?}"),
"task_client_timeout_ms":3000,
                    "before_probe_execution_custody":after_expiry,
                    "before_expiry_execution_custody":before_expiry,
"outcome":"Abandoned"}),
                )?,
            )?;
            context.action("execution custody fell from two to one before a typed probe confirmed abandonment, while the subscribed sibling remained active");

            // No task was created in this node execution. A typed Worker refusal proves
            // control-lane progress without claiming that a real task was canceled.
            let cancel_request = control_cancel(backend);
            let cancel_id = cancel_request.operations[0]
                .envelope
                .as_ref()
                .and_then(|envelope| envelope.operation_id.clone())
                .context("Cancel probe omitted operation id")?;
            let control = raw_unary_response_until(
                &control_connector,
                CONTROL_PATH,
                &authorization,
                cancel_request,
                intent.deadline,
            )?;
            let receipt = exact_probe_receipt(
                control,
                &cancel_id,
                proto::TaskOperationOutcome::InvalidStateOrRequest,
                "Cancel",
            )?;
            ensure!(
                receipt_verdict(&receipt)?.ack.is_none()
                    && receipt_verdict(&receipt)?.safe_field_path.is_none()
                    && receipt_verdict(&receipt)?.safe_detail
                        == "cancel names a task this backend does not own",
                "task-free Cancel did not return its Worker-owned refusal: {receipt:?}"
            );
            context.action(
            "task-free Cancel returned the exact Worker refusal while eight original ordinary requests and one waiter were present",
        );

            let release_request = control_release(releasable.clone());
            let release_id = release_request.operations[0]
                .envelope
                .as_ref()
                .and_then(|envelope| envelope.operation_id.clone())
                .context("Release probe omitted operation id")?;
            let release = raw_unary_response_until(
                &control_connector,
                CONTROL_PATH,
                &authorization,
                release_request,
                intent.deadline,
            )?;
            let receipt = exact_probe_receipt(
                release,
                &release_id,
                proto::TaskOperationOutcome::Accepted,
                "Release",
            )?;
            let Some(proto::task_operation_verdict::Ack::ReleaseNodeExecution(ack)) =
                &receipt_verdict(&receipt)?.ack
            else {
                anyhow::bail!("Release control omitted its typed acknowledgement: {receipt:?}");
            };
            ensure!(
                ack.node_execution.as_ref() == Some(&releasable)
                    && proto::ReleaseNodeExecutionOutcome::try_from(ack.outcome)
                        == Ok(proto::ReleaseNodeExecutionOutcome::Released)
                    && matches!(
                        proto::NodeExecutionState::try_from(ack.state)?,
                        proto::NodeExecutionState::Releasing
                            | proto::NodeExecutionState::TerminalRetained
                    )
                    && ack.termination_cause.is_none(),
                "task-free node execution did not release normally under ordinary saturation: {ack:?}"
            );
            context.action("the subscribed sibling acknowledged Release under ordinary saturation");

            let still_full = read_worker_metrics(context, 0)?;
            ensure!(
                metric(
                    &still_full,
                    "novarocks_rpc_ingress_slots",
                    &[
                        ("class", "ordinary"),
                        ("phase", "running"),
                        ("dimension", "used")
                    ]
                )? == 8.0
                    && metric(
                        &still_full,
                        "novarocks_rpc_ingress_slots",
                        &[
                            ("class", "ordinary"),
                            ("phase", "waiting"),
                            ("dimension", "used")
                        ]
                    )? == 1.0,
                "original ordinary saturation ended before control completion"
            );
            held.release_and_join()?;
            let queued = held.join_waiter()?;
            ensure!(
                queued.grpc_status == 0,
                "queued ordinary probe failed after release: {:?}",
                queued.grpc_message
            );
            wait_ingress_slot(context, "ordinary", "running", 0.0)?;
            wait_ingress_slot(context, "ordinary", "waiting", 0.0)?;
            context
                .action("ordinary running/waiting returned to zero after release and queue drain");
            Ok(())
        })();
        drop(current);
        super::rpc::combine_raw_cleanup(held.finish_after(primary), listener.close())
    }
}

impl Scenario for AsyncSchedulingPressure {
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures::primary("rpc.ingress")
    }

    fn declaration(&self) -> ScenarioDeclaration {
        ScenarioDeclaration::container(file!())
            .with_workers(REQUIRED_BACKENDS)
            .with_heavy(EXPLICIT_DISTRIBUTED)
    }

    fn name(&self) -> &'static str {
        "rpc-ingress/async-scheduling-pressure"
    }

    fn is_explicit_stage(&self) -> bool {
        true
    }

    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        let (_connector, control_connector, authorization, backend) = probe(context)?;
        let before = total_shuffle_bytes(context)?;
        let user = context.sql_user().to_owned();
        let port = context.trino_port();
        let statement_deadline = context.deadline();
        let (started_tx, started_rx) = mpsc::channel();
        let (done_tx, done_rx) = mpsc::channel();
        let mut workers = Vec::new();
        for _ in 0..4 {
            let user = user.clone();
            let started_tx = started_tx.clone();
            let done_tx = done_tx.clone();
            workers.push(thread::spawn(move || {
                let result = (|| -> Result<()> {
                    let mut connection = sql::SqlSession::new(&user, port, statement_deadline)?;
                    started_tx
                        .send(())
                        .context("publish Exchange query start")?;
                    connection.execute(
                        "SELECT sleep(2), COUNT(*) FROM (\
                           SELECT sequential_number AS x FROM TABLE(sequence(1, 100000)) \
                           UNION ALL \
                           SELECT sequential_number AS x FROM TABLE(sequence(100001, 200000))\
                         ) t",
                    )?;
                    Ok(())
                })();
                let _ = done_tx.send(result);
            }));
        }
        drop(started_tx);
        drop(done_tx);
        for _ in 0..4 {
            started_rx.recv_timeout(Duration::from_secs(10))?;
        }
        let deadline = Instant::now() + Duration::from_secs(10);
        let (active_shuffle, ordinary_running, ordinary_waiting) = loop {
            let active_shuffle = total_shuffle_bytes(context)?;
            let rows = read_worker_metrics(context, 0)?;
            let ordinary_running = metric(
                &rows,
                "novarocks_rpc_ingress_slots",
                &[
                    ("class", "ordinary"),
                    ("phase", "running"),
                    ("dimension", "used"),
                ],
            )?;
            let ordinary_waiting = metric(
                &rows,
                "novarocks_rpc_ingress_slots",
                &[
                    ("class", "ordinary"),
                    ("phase", "waiting"),
                    ("dimension", "used"),
                ],
            )?;
            if active_shuffle > before {
                break (active_shuffle, ordinary_running, ordinary_waiting);
            }
            ensure!(
                Instant::now() < deadline,
                "distributed query produced no observable backend exchange activity"
            );
            thread::yield_now();
        };
        let mut completed = 0;
        while let Ok(result) = done_rx.try_recv() {
            result?;
            completed += 1;
        }
        ensure!(
            completed < 4,
            "all Exchange workload queries completed before control probe"
        );
        context.action(format!(
            "distributed query active before control: shuffle_bytes={active_shuffle}, ordinary_running={ordinary_running}, ordinary_waiting={ordinary_waiting}"
        ));
        let control: RawUnaryResponse<proto::ApplyTaskOperationsResponse> = raw_unary_response(
            &control_connector,
            CONTROL_PATH,
            &authorization,
            control_cancel(backend),
            context.deadline(),
        )?;
        ensure!(
            control.grpc_status == 0
                && control
                    .message
                    .as_ref()
                    .is_some_and(|body| body.receipts.len() == 1),
            "small Cancel did not progress during distributed Exchange work: status={} detail={:?}",
            control.grpc_status,
            control.grpc_message
        );
        context.action(
            "small Cancel returned a real control receipt while distributed queries were active",
        );
        for _ in completed..4 {
            done_rx.recv_timeout(Duration::from_secs(60))??;
        }
        for worker in workers {
            worker
                .join()
                .map_err(|_| anyhow::anyhow!("Exchange workload actor panicked"))?;
        }
        let after = total_shuffle_bytes(context)?;
        ensure!(
            after > before,
            "distributed workload produced no Exchange shuffle bytes"
        );
        context.action(format!("four distributed queries completed; Exchange shuffle bytes before/after={before}/{after}"));
        Ok(())
    }
}

impl Scenario for PartialBodyDeadline {
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures::primary("rpc.ingress")
    }

    fn declaration(&self) -> ScenarioDeclaration {
        ScenarioDeclaration::container(file!())
            .with_workers(REQUIRED_BACKENDS)
            .with_heavy(EXPLICIT_DISTRIBUTED)
    }

    fn name(&self) -> &'static str {
        "rpc-ingress/partial-body-deadline"
    }

    fn is_explicit_stage(&self) -> bool {
        true
    }

    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        let (connector, control_connector, authorization, backend) = probe(context)?;
        let (outcome, elapsed) = partial_body_deadline(&connector, &authorization)?;
        ensure!(
            elapsed < Duration::from_secs(3),
            "stalled partial body exceeded coarse termination bound: {elapsed:?}"
        );
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            let rows = read_worker_metrics(context, 0)?;
            let rejected = rows.iter().any(|row| {
                row["tags"]["metric"] == "novarocks_rpc_ingress_rejections_total"
                    && row["tags"]["class"] == "ordinary"
                    && row["tags"]["reason"] == "running_deadline"
                    && row["value"].as_f64().is_some_and(|value| value >= 1.0)
            });
            if rejected {
                break;
            }
            ensure!(
                Instant::now() < deadline,
                "stalled partial body did not publish running_deadline rejection"
            );
            thread::yield_now();
        }
        context.action(format!("ordinary half-open DATA ended after {:?} with {:?}; running_deadline count advanced (RST has no readable gRPC status)", elapsed, outcome));
        wait_ingress_slot(context, "ordinary", "running", 0.0)?;
        let control: RawUnaryResponse<proto::ApplyTaskOperationsResponse> = raw_unary_response(
            &control_connector,
            CONTROL_PATH,
            &authorization,
            control_cancel(backend),
            context.deadline(),
        )?;
        ensure!(
            control.grpc_status == 0
                && control
                    .message
                    .as_ref()
                    .is_some_and(|body| body.receipts.len() == 1),
            "small control did not progress after partial-body timeout: {:?}",
            control.grpc_message
        );
        context.action("partial-body holder returned and a later small Cancel completed");
        Ok(())
    }
}

fn create_operation_id(operation: &proto::TaskOperation) -> Result<proto::TaskOperationId> {
    operation
        .envelope
        .as_ref()
        .and_then(|envelope| envelope.operation_id.clone())
        .context("missing Create operation id")
}

/// Replays can have separate operation IDs but must all name the first Task.
fn replay_status<'a>(
    receipt: &'a proto::TaskOperationReceipt,
    operation: &proto::TaskOperationId,
    identity: &proto::TaskIdentity,
) -> Result<&'a proto::TaskStatus> {
    ensure!(
        receipt.operation_id.as_ref() == Some(operation)
            && outcome(receipt)? == proto::TaskOperationOutcome::Idempotent,
        "Create replay lost its original operation or outcome: {receipt:?}"
    );
    let Some(proto::task_operation_verdict::Ack::CreateTask(ack)) =
        receipt_verdict(receipt)?.ack.as_ref()
    else {
        anyhow::bail!("Create replay omitted its acknowledgement: {receipt:?}");
    };
    let status = ack
        .current_status
        .as_ref()
        .context("Create replay omitted its current status")?;
    ensure!(
        ack.identity.as_ref() == Some(identity) && status.identity.as_ref() == Some(identity),
        "Create replay returned another Task in its receipt or status: {ack:?}"
    );
    Ok(status)
}

#[derive(Default)]
struct DisposalControl {
    intent: DirectIntentOwner,
}
impl Scenario for DisposalControl {
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures::primary("task.lifecycle")
    }

    fn declaration(&self) -> ScenarioDeclaration {
        ScenarioDeclaration::container(file!())
            .with_workers(REQUIRED_BACKENDS)
            .with_heavy(EXPLICIT_DISTRIBUTED)
            .with_observation(ScenarioObservation::Prelaunch(
                "the exact replay body and the installed Task stop signal",
            ))
    }

    fn name(&self) -> &'static str {
        "rpc-ingress/unused-create-disposal-control"
    }

    fn is_explicit_stage(&self) -> bool {
        true
    }

    fn required_launch_profile(&self) -> Option<LaunchProfile> {
        Some(LaunchProfile::FaultScenario)
    }

    fn validate_runner_inputs(&self, launch_profile: LaunchProfile) -> Result<()> {
        validate_fault_profile(launch_profile, self.name())
    }

    fn test_session_plan(
        &self,
        _launch: &ScenarioLaunchConfig,
        _root: &Path,
        cluster_size: usize,
        deadline: Instant,
    ) -> Result<Option<novarocks_cluster_harness::test_sessions::ClusterTestSessionPlan>> {
        Ok(Some(self.intent.freeze(
            "unused-create-disposal-hold",
            1,
            &[(0, 0, Some(1))],
            false,
            cluster_size,
            deadline,
        )?))
    }

    fn launch_config(&self, _: &Path) -> Result<ScenarioLaunchConfig> {
        let mut launch = ScenarioLaunchConfig::default();
        // One real lifecycle worker, one ordinary running position.
        for key in [
            "novarocks.runtime.internal-communication-ingress.control-worker-threads",
            "novarocks.runtime.internal-communication-ingress.ordinary-running",
        ] {
            launch
                .config_overlay
                .set(RoleTarget::AllBe, RoleFile::Sidecar, key, "1");
        }
        Ok(launch)
    }

    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        use std::io::{Read, Write};
        let epoch = Instant::now();
        let intent = self.intent.get()?;
        ensure!(
            context.handle().be_count() == REQUIRED_BACKENDS
                && context.deadline() == intent.deadline,
            "disposal control requires the original 1FE+3BE launch"
        );
        context.recheck_live_process_launch_identities()?;
        let token = intent.token(0)?;
        let mut hold = HostActionRendezvous::bind(token)?;
        let query = &intent.queries[0];
        let session =
            RawBackendSession::establish_declared(context, 0, query.query_id, query.coordinator)?;
        intent.verify_worker(0, session.backend)?;
        let mut create = RawCreate::values(&session, 1);
        create.pipeline_dop = 1;
        create.exchange_input = true;
        let mut pending = HeldOrdinary::start(
            &session.connector,
            &session.authorization,
            vec![],
            session.backend,
            intent.deadline,
        )?;
        let mut waiter = HeldOrdinary::start(
            &session.connector,
            &session.authorization,
            vec![],
            session.backend,
            intent.deadline,
        )?;
        let primary = (|| -> Result<()> {
            ensure_accepted(&session, &create)?;
            await_installed(context, &session, &create)?;
            let mut replay = create.operation();
            replay
                .envelope
                .as_mut()
                .context("missing replay envelope")?
                .operation_id = Some(proto::TaskOperationId {
                value: intent.holds[0]
                    .trigger_operation
                    .context("missing exact replay")?
                    .to_vec(),
            });
            let identity = raw_create_identity(&create);
            let replay_id = create_operation_id(&replay)?;
            let replay = session.apply(replay, "exact unused Create")?;
            let status = replay_status(&replay, &replay_id, &identity)?;
            ensure!(
                status.installed == Some(true),
                "unused Create lost the installed Task: {status:?}"
            );
            let deadline = context
                .deadline()
                .min(Instant::now() + Duration::from_secs(10));
            let mut stream = loop {
                match hold.listener.accept() {
                    Ok((stream, _)) => break stream,
                    Err(error)
                        if error.kind() == std::io::ErrorKind::WouldBlock
                            && Instant::now() < deadline =>
                    {
                        thread::yield_now()
                    }
                    Err(error) => return Err(error.into()),
                }
            };
            // Darwin can inherit O_NONBLOCK from the listening socket.
            // The stop signal arrives after the initial identity handshake.
            stream.set_nonblocking(false)?;
            stream.set_read_timeout(Some(Duration::from_secs(10)))?;
            stream.set_write_timeout(Some(Duration::from_secs(1)))?;
            let mut exact = vec![0; token.len()];
            stream.read_exact(&mut exact)?;
            ensure!(
                exact == token.as_bytes(),
                "disposal rendezvous target changed"
            );
            hold.stream = Some(stream);
            let stream = hold.stream.as_mut().expect("owned disposal rendezvous");
            context.action("the original unused replay assignment entered its destructor on the sole lifecycle worker");
            // Keep both calls in flight. The occupied lifecycle worker can
            // delay the second reply while a third call waits for ingress.
            let start_replay = |call: &mut HeldOrdinary| -> Result<_> {
                let operation = create.operation();
                let id = create_operation_id(&operation)?;
                call.start_waiter(
                    &session.authorization,
                    proto::ApplyTaskOperationsRequest {
                        creation_header: None,
                        operations: vec![operation],
                        response_max_bytes: super::rpc::RAW_ORDINARY_RESPONSE_MAX_BYTES,
                    },
                )?;
                Ok(id)
            };
            let pending_id = start_replay(&mut pending)?;
            wait_ingress_slot(context, "ordinary", "running", 1.0)?;
            let waiter_id = start_replay(&mut waiter)?;
            wait_ingress_slot(context, "ordinary", "waiting", 1.0)?;
            let cancel = session_control(
                &session,
                proto::task_control_operation::Control::CancelTask(proto::CancelTaskRequest {
                    identity: Some(identity.clone()),
                    reason: proto::TaskCancelReason::UpstreamNoLongerNeeded as i32,
                }),
            )?;
            ensure!(
                outcome(&cancel)? == proto::TaskOperationOutcome::Accepted
                    && matches!(receipt_verdict(&cancel)?.ack.as_ref(),
                        Some(proto::task_operation_verdict::Ack::CancelTask(status))
                        if status.identity.as_ref() == Some(&identity)),
                "original Cancel did not acknowledge the installed Task: {cancel:?}"
            );
            context.action("the exact Cancel was accepted with a queued ordinary submitter");
            let mut event = [0];
            stream
                .read_exact(&mut event)
                .context("read the original Task stop signal")?;
            ensure!(event == *b"S", "original Task waiter did not observe stop");
            wait_ingress_slot(context, "ordinary", "waiting", 1.0)?;
            context.action("the installed Task observed its stop signal while the unused input and ordinary waiter remained held");
            stream.write_all(b"R")?;
            stream.read_exact(&mut event)?;
            ensure!(event == *b"D", "missing original destruction");
            ensure!(
                stream.read(&mut event)? == 0,
                "duplicate destruction observation"
            );
            hold.stream = None;
            for (call, operation, label) in [
                (&mut pending, pending_id, "queued replay"),
                (&mut waiter, waiter_id, "resumed replay"),
            ] {
                let receipt = super::rpc::only_successful_receipt(call.join_waiter()?, label)?;
                replay_status(&receipt, &operation, &identity)?;
            }
            wait_ingress_slot(context, "ordinary", "waiting", 0.0)?;
            wait_ingress_slot(context, "ordinary", "running", 0.0)?;
            super::task_creation::observe_task_terminal_and_stopped(
                context,
                &session,
                &identity,
                proto::TaskState::Canceled,
            )?;
            Ok(())
        })();
        drop(hold);
        let result = waiter.finish_after(pending.finish_after(primary));
        let cleanup = (|| -> Result<()> {
            ensure!(
                session.release(context)? == proto::ReleaseNodeExecutionOutcome::Released,
                "original NodeExecution did not release"
            );
            super::result_delivery_support::await_idle(
                context,
                "unused-create-disposal",
                "after-original-release",
                epoch,
            )?;
            Ok(())
        })();
        super::rpc::combine_raw_cleanup(result, cleanup)
    }
}

impl Scenario for RegistryContentionControl {
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures::primary("task.lifecycle")
    }

    fn declaration(&self) -> ScenarioDeclaration {
        ScenarioDeclaration::container(file!())
            .with_workers(REQUIRED_BACKENDS)
            .with_heavy(EXPLICIT_DISTRIBUTED)
            .with_observation(ScenarioObservation::Prelaunch(
                "same-backend progress during the exact accepted Task preparation",
            ))
    }

    fn name(&self) -> &'static str {
        "rpc-ingress/registry-contention-control"
    }

    fn is_explicit_stage(&self) -> bool {
        true
    }

    fn required_launch_profile(&self) -> Option<LaunchProfile> {
        Some(LaunchProfile::FaultScenario)
    }

    fn validate_runner_inputs(&self, launch_profile: LaunchProfile) -> Result<()> {
        validate_fault_profile(launch_profile, self.name())
    }

    fn test_session_plan(
        &self,
        _launch: &ScenarioLaunchConfig,
        _root: &Path,
        cluster_size: usize,
        deadline: Instant,
    ) -> Result<Option<novarocks_cluster_harness::test_sessions::ClusterTestSessionPlan>> {
        // One original NodeExecution's already Accepted preparation is the held
        // host action. The second NodeExecution uses the same live backend/poller.
        Ok(Some(self.intent.freeze(
            "preparation-hold",
            2,
            &[(0, 0, Some(1))],
            false,
            cluster_size,
            deadline,
        )?))
    }

    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        let epoch = Instant::now();
        let intent = self.intent.get()?;
        ensure!(
            context.deadline() == intent.deadline,
            "Backend host-action deadline changed after freeze"
        );
        ensure!(
            context.handle().be_count() == REQUIRED_BACKENDS,
            "host-action isolation requires the original 1FE+3BE cluster"
        );
        let mut rendezvous = HostActionRendezvous::bind(intent.token(0)?)?;
        let query = intent
            .queries
            .first()
            .context("missing held NodeExecution identity")?;
        let held =
            RawBackendSession::establish_declared(context, 0, query.query_id, query.coordinator)?;
        intent.verify_worker(0, held.backend)?;
        let mut create = RawCreate::values(&held, 1);
        // Reuse the existing capacity receiver shape: it remains live until
        // its own normal fence, rather than completing an unrelated query.
        create.pipeline_dop = 1;
        create.exchange_input = true;
        ensure_accepted(&held, &create)?;
        rendezvous.await_entered(&held, &create, context.deadline())?;
        context.action("one NodeExecution's exact Accepted preparation entered its supervised backend host action; no poller or registry lock is held");

        let query = intent
            .queries
            .get(1)
            .context("missing sibling NodeExecution identity")?;
        let sibling =
            RawBackendSession::establish_declared(context, 0, query.query_id, query.coordinator)?;
        intent.verify_worker(0, sibling.backend)?;
        ensure!(
            held.backend == sibling.backend && held.query_id != sibling.query_id,
            "host-action isolation must use two actual NodeExecutions on the same backend"
        );
        let header = sibling
            .creation_header
            .clone()
            .context("missing sibling creation header")?;
        let sibling_execution = sibling.node_execution_under(sibling.coordinator, 1);
        let replay = sibling.apply_header(header, "sibling creation replay")?;
        ensure!(
            outcome(&replay)? == proto::TaskOperationOutcome::Idempotent
                && matches!(receipt_verdict(&replay)?.ack.as_ref(),
                    Some(proto::task_operation_verdict::Ack::NodeExecution(ack))
                    if ack.node_execution.as_ref() == Some(&sibling_execution)
                        && ack.state == proto::NodeExecutionState::Active as i32),
            "sibling header replay did not retain the active sibling: {replay:?}"
        );
        ensure!(
            sibling.release(context)? == proto::ReleaseNodeExecutionOutcome::Released,
            "same-backend sibling did not actually release while the host action was held"
        );
        context.action("same-backend sibling replayed its original header and acknowledged closure during the held host action");

        let identity = raw_create_identity(&create);
        let operation = create.operation();
        let replay_id = create_operation_id(&operation)?;
        let replay = held.apply(operation, "observe the still-held original preparation")?;
        let status = replay_status(&replay, &replay_id, &identity)?;
        ensure!(
            status.installed == Some(false) && status.state == proto::TaskState::Planned as i32,
            "held host action unexpectedly installed or stopped before release: {status:?}"
        );
        rendezvous.release()?;
        await_installed(context, &held, &create)?;
        let identities = [identity];
        ensure!(
            held.release(context)? == proto::ReleaseNodeExecutionOutcome::Released,
            "held NodeExecution did not actually release after its host action exited"
        );
        observe_all_canceled_and_stopped(context, &held, &identities)?;
        super::result_delivery_support::await_idle(
            context,
            "node-execution-host-action",
            "after-original-release",
            epoch,
        )?;
        context.action("the original held host action exited, installed and normally stopped its exact Task, and both NodeExecutions released with the existing owner-idle barrier");
        Ok(())
    }
}

struct HostActionRendezvous {
    deadline: Option<Instant>,
    path: PathBuf,
    listener: UnixListener,
    stream: Option<UnixStream>,
    token: String,
}

impl HostActionRendezvous {
    fn bind(token: &str) -> Result<Self> {
        let path =
            novarocks_dev_controls::registry_hold_socket_path(token).map_err(anyhow::Error::msg)?;
        let listener = UnixListener::bind(&path)?;
        listener.set_nonblocking(true)?;
        Ok(Self {
            deadline: None,
            path,
            listener,
            stream: None,
            token: token.to_owned(),
        })
    }

    fn await_entered(
        &mut self,
        session: &RawBackendSession,
        create: &RawCreate,
        scenario_deadline: Instant,
    ) -> Result<()> {
        let deadline = scenario_deadline.min(Instant::now() + Duration::from_secs(10));
        let (mut stream, _) = loop {
            match self.listener.accept() {
                Ok(accepted) => break accepted,
                Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                    ensure!(
                        Instant::now() < deadline,
                        "the original preparation host-action rendezvous did not arrive"
                    );
                    thread::yield_now();
                }
                Err(error) => return Err(error.into()),
            }
        };
        let marker = read_marker(&mut stream, deadline)?;
        self.deadline = Some(scenario_deadline);
        ensure!(
            marker
                == format!(
                    "NTP1 {} {} {} 1 1 {} {}\n",
                    session.backend,
                    session.query_id.hi,
                    session.query_id.lo,
                    create.task_id,
                    self.token
                ),
            "unexpected original preparation host-action marker: {marker:?}"
        );
        self.stream = Some(stream);
        Ok(())
    }

    fn release(&mut self) -> Result<()> {
        release_hold(
            self.stream
                .as_mut()
                .context("original host action has not entered")?,
            self.deadline
                .context("original host action lacks its original deadline")?,
        )?;
        self.stream = None;
        Ok(())
    }
}

impl Drop for HostActionRendezvous {
    fn drop(&mut self) {
        if let Some(stream) = &mut self.stream {
            close_hold(stream);
        }
        let _ = fs::remove_file(&self.path);
    }
}

#[derive(Debug)]
enum PartialBodyOutcome {
    GrpcDeadline,
    TransportAbort,
}

fn partial_body_deadline(
    connector: &RpcEndpointConnector,
    authorization: &str,
) -> Result<(PartialBodyOutcome, Duration)> {
    let connector = connector.clone();
    let authorization = authorization.to_owned();
    tokio::runtime::Runtime::new()?.block_on(async move {
        let stream = connector.connect().await.map_err(anyhow::Error::msg)?;
        let (mut sender, connection) = client::handshake(stream).await?;
        let connection_job = tokio::spawn(connection);
        let request = Request::builder()
            .method("POST")
            .uri(ORDINARY_PATH)
            .header(header::CONTENT_TYPE, "application/grpc")
            .header("te", "trailers")
            .header(header::AUTHORIZATION, authorization)
            .header("grpc-timeout", "100m")
            .body(())?;
        let (response, mut send_stream) = sender.send_request(request, false)?;
        send_stream.send_data(Bytes::from_static(&[0, 0, 0, 0, 100, 0]), false)?;
        let started = Instant::now();
        let response = tokio::time::timeout(Duration::from_secs(3), response)
            .await
            .context("partial-body request was not rejected within a coarse 3-second bound")?;
        let response = match response {
            Ok(response) => response,
            Err(_) => {
                connection_job.abort();
                let _ = connection_job.await;
                return Ok((PartialBodyOutcome::TransportAbort, started.elapsed()));
            }
        };
        let status = response
            .headers()
            .get("grpc-status")
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.parse::<u16>().ok());
        let mut body = response.into_body();
        while let Some(chunk) = body.data().await {
            if chunk.is_err() {
                connection_job.abort();
                let _ = connection_job.await;
                return Ok((PartialBodyOutcome::TransportAbort, started.elapsed()));
            }
        }
        let trailers = match body.trailers().await {
            Ok(trailers) => trailers,
            Err(_) => {
                connection_job.abort();
                let _ = connection_job.await;
                return Ok((PartialBodyOutcome::TransportAbort, started.elapsed()));
            }
        };
        let status = status
            .or_else(|| {
                trailers
                    .as_ref()
                    .and_then(|headers| headers.get("grpc-status"))
                    .and_then(|value| value.to_str().ok())
                    .and_then(|value| value.parse::<u16>().ok())
            })
            .context("partial-body rejection omitted grpc-status")?;
        connection_job.abort();
        let _ = connection_job.await;
        ensure!(
            status == tonic::Code::DeadlineExceeded as u16,
            "partial-body grpc-status={status}"
        );
        Ok((PartialBodyOutcome::GrpcDeadline, started.elapsed()))
    })
}

fn total_shuffle_bytes(context: &mut ScenarioContext) -> Result<f64> {
    let mut total = 0.0;
    for index in 0..REQUIRED_BACKENDS {
        let rows = read_worker_metrics(context, index)?;
        total += metric(&rows, "novarocks_exchange_shuffle_bytes_total", &[])?;
    }
    Ok(total)
}

pub(super) fn read_worker_metrics(
    context: &mut ScenarioContext,
    index: usize,
) -> Result<Vec<Value>> {
    let port = context
        .handle()
        .runtime()
        .be
        .get(index)
        .context("BE metrics target index out of range")?
        .http;
    let url = format!("http://127.0.0.1:{port}/metrics?type=json");
    let client = Client::builder()
        .timeout(
            context
                .remaining("read RPC ingress metrics")?
                .min(Duration::from_secs(5)),
        )
        .build()?;
    let rows: Value = client
        .get(&url)
        .header("X-Trino-User", "observer")
        .send()?
        .error_for_status()?
        .json()?;
    rows.as_array()
        .cloned()
        .context("BE metrics JSON was not an array")
}

fn wait_ingress_slot(
    context: &mut ScenarioContext,
    class: &str,
    phase: &str,
    expected: f64,
) -> Result<()> {
    let deadline = context
        .deadline()
        .min(Instant::now() + Duration::from_secs(10));
    loop {
        let rows = read_worker_metrics(context, 0)?;
        let used = metric(
            &rows,
            "novarocks_rpc_ingress_slots",
            &[("class", class), ("phase", phase), ("dimension", "used")],
        )?;
        if used == expected {
            return Ok(());
        }
        ensure!(
            Instant::now() < deadline,
            "{class} {phase} slot count did not reach {expected}; last={used}"
        );
        thread::yield_now();
    }
}

fn held_operations(
    intent: &DirectIntent,
    connector: &RpcEndpointConnector,
    authorization: &str,
    backend: WorkerProcessId,
) -> Result<Vec<(proto::NodeExecutionCreationHeader, String)>> {
    let heartbeat: RawUnaryResponse<proto::HeartbeatResponse> = raw_unary_response_until(
        connector,
        HEARTBEAT_PATH,
        authorization,
        proto::HeartbeatRequest {},
        intent.deadline,
    )?;
    ensure!(
        heartbeat.grpc_status == 0,
        "RPC heartbeat for the held query failed"
    );
    let response = heartbeat.message.context("heartbeat omitted response")?;
    super::rpc::verify_heartbeat_process(&response, backend)?;
    let mode = heartbeat_catalog_mode(&response)?;
    intent
        .holds
        .iter()
        .map(|hold| {
            ensure!(
                hold.backend_index == 0 && hold.task_id.is_none(),
                "invalid ingress hold target"
            );
            let query = intent
                .queries
                .get(hold.query_index)
                .context("hold query outside frozen set")?;
            Ok((
                raw_creation_header(query.node_execution(backend), mode),
                hold.token.clone(),
            ))
        })
        .collect()
}

fn header_operation(
    control_connector: &RpcEndpointConnector,
    authorization: &str,
    backend: WorkerProcessId,
    deadline: Instant,
) -> Result<(
    proto::NodeExecutionCreationHeader,
    novarocks_execution_types::CatalogManagementMode,
)> {
    let heartbeat: RawUnaryResponse<proto::HeartbeatResponse> = raw_unary_response_until(
        control_connector,
        HEARTBEAT_PATH,
        authorization,
        proto::HeartbeatRequest {},
        deadline,
    )?;
    ensure!(
        heartbeat.grpc_status == 0,
        "heartbeat failed before held ordinary probe"
    );
    let response = heartbeat.message.context("heartbeat omitted response")?;
    super::rpc::verify_heartbeat_process(&response, backend)?;
    let catalog_mode = heartbeat_catalog_mode(&response)?;
    Ok((
        raw_creation_header(raw_node_execution(backend), catalog_mode),
        catalog_mode,
    ))
}

fn establish_declared_node_execution(
    connector: &RpcEndpointConnector,
    control_connector: &RpcEndpointConnector,
    authorization: &str,
    backend: WorkerProcessId,
    target_node_execution: proto::NodeExecutionRef,
    deadline: Instant,
) -> Result<proto::NodeExecutionRef> {
    let (_, mode) = header_operation(control_connector, authorization, backend, deadline)?;
    let establish = raw_creation_header(target_node_execution.clone(), mode);
    ensure!(
        establish.catalog_assignment.is_some() && establish.initial_runtime_filter.is_some(),
        "original Establish omitted its catalog or runtime-filter domain"
    );
    let credential = establish
        .initial_credential
        .as_ref()
        .context("original Establish omitted its credential domain")?;
    // Establish installs these actual three initial domains. Even empty
    // catalog/filter content receives its first-version Apply receipt.
    let expected_domains = vec![
        proto::NodeExecutionDomainReceipt {
            progression: proto::AcceptedDomainProgression::Apply as i32,
            receipt: Some(
                proto::node_execution_domain_receipt::Receipt::CatalogBinding(
                    proto::ScalarDomainReceipt {
                        accepted_version: novarocks_execution_types::DomainVersion::FIRST.get(),
                    },
                ),
            ),
        },
        proto::NodeExecutionDomainReceipt {
            progression: proto::AcceptedDomainProgression::Apply as i32,
            receipt: Some(
                proto::node_execution_domain_receipt::Receipt::SharedDynamicFilter(
                    proto::ScalarDomainReceipt {
                        accepted_version: novarocks_execution_types::DomainVersion::FIRST.get(),
                    },
                ),
            ),
        },
        proto::NodeExecutionDomainReceipt {
            progression: proto::AcceptedDomainProgression::Apply as i32,
            receipt: Some(proto::node_execution_domain_receipt::Receipt::Credential(
                proto::NodeExecutionCredentialReceipt {
                    credential_domain_id: credential.credential_domain_id,
                    accepted_epoch: credential.epoch,
                },
            )),
        },
    ];
    let response = super::rpc::raw_apply_until(
        connector,
        authorization,
        Some(establish.clone()),
        vec![],
        deadline,
    )?;
    let receipt = super::rpc::only_header_receipt(response, &establish, "creation")?;
    ensure!(
        outcome(&receipt)? == proto::TaskOperationOutcome::Accepted,
        "header refused: {receipt:?}"
    );
    let Some(proto::task_operation_verdict::Ack::NodeExecution(ack)) =
        receipt_verdict(&receipt)?.ack.clone()
    else {
        anyhow::bail!("Establish omitted its typed node execution acknowledgement");
    };
    ensure!(
        ack.node_execution.as_ref() == Some(&target_node_execution)
            && proto::NodeExecutionState::try_from(ack.state)
                == Ok(proto::NodeExecutionState::Active)
            && ack.termination_cause.is_none()
            && ack.accepted_domains == expected_domains,
        "Establish did not install the exact active node execution and initial facts: {ack:?}"
    );
    Ok(target_node_execution)
}

/// Read management-only original execution custody. A timer proof must be
/// recorded before any application input could itself advance that NodeExecution.
fn node_hot_resources(rows: &[Value]) -> Result<[f64; 4]> {
    ensure!(
        metric(rows, "novarocks_worker_node_snapshot_available", &[])? == 1.0,
        "original Node resource snapshot is unavailable"
    );
    let mut values = [0.0; 4];
    for (index, resource) in [
        "requests",
        "active_tasks",
        "preparing_tasks",
        "preparing_bytes",
    ]
    .into_iter()
    .enumerate()
    {
        values[index] = metric(
            rows,
            "novarocks_worker_node_resources",
            &[("resource", resource)],
        )?;
    }
    Ok(values)
}

fn wait_execution_custody(context: &mut ScenarioContext, expected: f64) -> Result<Vec<Value>> {
    let deadline = context
        .deadline()
        .min(Instant::now() + Duration::from_secs(10));
    loop {
        let rows = read_worker_metrics(context, 0)?;
        let available = metric(
            &rows,
            "novarocks_execution_quiescence_snapshot_available",
            &[],
        )?;
        ensure!(
            available == 0.0 || available == 1.0,
            "invalid execution custody availability: {available}"
        );
        if available == 1.0 {
            let actual = metric(
                &rows,
                "novarocks_execution_quiescence",
                &[("resource", "node_executions_with_execution_custody")],
            )?;
            if actual == expected {
                return Ok(rows);
            }
        }
        ensure!(
            Instant::now() < deadline,
            "actual execution custody did not reach {expected}"
        );
        thread::sleep(
            context
                .remaining("observe original execution custody")?
                .min(Duration::from_millis(10)),
        );
    }
}

fn control_cancel(backend: WorkerProcessId) -> proto::ApplyTaskControlOperationsRequest {
    proto::ApplyTaskControlOperationsRequest {
        response_max_bytes: super::rpc::RAW_CONTROL_RESPONSE_MAX_BYTES,
        operations: vec![proto::TaskControlOperation {
            envelope: Some(raw_operation_envelope(15_000)),
            control: Some(proto::task_control_operation::Control::CancelTask(
                proto::CancelTaskRequest {
                    identity: Some(proto::TaskIdentity {
                        query_execution_id: raw_node_execution(backend).query_execution_id,
                        stage_id: 1,
                        task_id: 1,
                        worker_process_id: Some(proto::WorkerProcessId {
                            value: backend.to_bytes().to_vec(),
                        }),
                    }),
                    reason: proto::TaskCancelReason::UpstreamNoLongerNeeded as i32,
                },
            )),
        }],
    }
}

fn exact_probe_receipt(
    response: RawUnaryResponse<proto::ApplyTaskOperationsResponse>,
    operation_id: &proto::TaskOperationId,
    expected: proto::TaskOperationOutcome,
    label: &str,
) -> Result<proto::TaskOperationReceipt> {
    ensure!(
        response.grpc_status == 0,
        "{label} failed at transport: status={} detail={:?}",
        response.grpc_status,
        response.grpc_message
    );
    let mut body = response.message.context("Control probe omitted response")?;
    ensure!(
        body.receipts.len() == 1,
        "{label} expected exactly one receipt, got {}",
        body.receipts.len()
    );
    let receipt = body.receipts.remove(0);
    ensure!(
        receipt.operation_id.as_ref() == Some(operation_id)
            && proto::TaskOperationOutcome::try_from(receipt_verdict(&receipt)?.outcome)
                == Ok(expected),
        "{label} did not return the exact operation and expected owner outcome: {receipt:?}"
    );
    Ok(receipt)
}

fn control_release(
    target_node_execution: proto::NodeExecutionRef,
) -> proto::ApplyTaskControlOperationsRequest {
    proto::ApplyTaskControlOperationsRequest {
        response_max_bytes: super::rpc::RAW_CONTROL_RESPONSE_MAX_BYTES,
        operations: vec![proto::TaskControlOperation {
            envelope: Some(raw_operation_envelope(15_000)),
            control: Some(
                proto::task_control_operation::Control::ReleaseNodeExecution(
                    proto::ReleaseNodeExecutionRequest {
                        node_execution: Some(target_node_execution),
                    },
                ),
            ),
        }],
    }
}

struct HeldCall {
    token: String,
    path: PathBuf,
    listener: UnixListener,
    stream: Option<UnixStream>,
    response:
        Option<thread::JoinHandle<Result<RawUnaryResponse<proto::ApplyTaskOperationsResponse>>>>,
}

struct HeldOrdinary {
    calls: Vec<HeldCall>,
    backend: WorkerProcessId,
    deadline: Instant,
    connection: RawUnaryConnection,
    waiter:
        Option<thread::JoinHandle<Result<RawUnaryResponse<proto::ApplyTaskOperationsResponse>>>>,
}

impl HeldOrdinary {
    fn start(
        connector: &RpcEndpointConnector,
        authorization: &str,
        operations: Vec<(proto::NodeExecutionCreationHeader, String)>,
        backend: WorkerProcessId,
        deadline: Instant,
    ) -> Result<Self> {
        let mut held = Self {
            calls: Vec::with_capacity(operations.len()),
            backend,
            connection: RawUnaryConnection::connect_until(connector, deadline)?,
            waiter: None,
            deadline,
        };
        for (operation, token) in operations {
            let path = novarocks_dev_controls::rpc_ingress_hold_socket_path(&token)
                .map_err(anyhow::Error::msg)?;
            let listener = UnixListener::bind(&path)
                .with_context(|| format!("bind Hold rendezvous {}", path.display()))?;
            listener.set_nonblocking(true)?;
            let client = held.connection.client();
            let authorization = authorization.to_owned();
            let token_for_request = token.clone();
            let response = thread::spawn(move || {
                client.response_with_hold_until::<_, proto::ApplyTaskOperationsResponse>(
                    ORDINARY_PATH,
                    &authorization,
                    proto::ApplyTaskOperationsRequest {
                        response_max_bytes: super::rpc::RAW_ORDINARY_RESPONSE_MAX_BYTES,
                        creation_header: Some(operation),
                        operations: vec![],
                    },
                    Some(&token_for_request),
                    deadline,
                )
            });
            held.calls.push(HeldCall {
                token,
                path,
                listener,
                stream: None,
                response: Some(response),
            });
        }
        Ok(held)
    }

    fn start_waiter(
        &mut self,
        authorization: &str,
        request: proto::ApplyTaskOperationsRequest,
    ) -> Result<()> {
        ensure!(self.waiter.is_none(), "ordinary waiter already started");
        let client = self.connection.client();
        let authorization = authorization.to_owned();
        let deadline = self.deadline;
        self.waiter = Some(thread::spawn(move || {
            client.response_with_hold_until(ORDINARY_PATH, &authorization, request, None, deadline)
        }));
        Ok(())
    }

    fn join_waiter(&mut self) -> Result<RawUnaryResponse<proto::ApplyTaskOperationsResponse>> {
        self.waiter
            .take()
            .context("ordinary waiter not started")?
            .join()
            .map_err(|_| anyhow::anyhow!("queued ordinary probe panicked"))?
    }

    fn await_entered(&mut self, scenario_deadline: Instant) -> Result<()> {
        let deadline = scenario_deadline.min(Instant::now() + Duration::from_secs(10));
        for call in &mut self.calls {
            let (mut stream, _) = loop {
                match call.listener.accept() {
                    Ok(accepted) => break accepted,
                    Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                        ensure!(
                            Instant::now() < deadline,
                            "ordinary asynchronous request did not enter token={}",
                            call.token
                        );
                        thread::yield_now();
                    }
                    Err(error) => return Err(error.into()),
                }
            };
            let marker = read_marker(&mut stream, deadline)?;
            ensure!(
                marker == format!("NIH1 0 {} {}\n", self.backend, call.token),
                "unexpected Hold marker: {marker:?}"
            );
            call.stream = Some(stream);
        }
        Ok(())
    }

    fn release_and_join(&mut self) -> Result<()> {
        let mut result = Ok(());
        for call in &mut self.calls {
            if let Some(stream) = &mut call.stream {
                result =
                    super::rpc::combine_raw_cleanup(result, release_hold(stream, self.deadline));
            }
        }
        for call in &mut self.calls {
            if let Some(response) = call.response.take() {
                let joined = response
                    .join()
                    .map_err(|_| anyhow::anyhow!("held ordinary probe panicked"))
                    .and_then(|response| response)
                    .and_then(|response| {
                        ensure!(
                            response.grpc_status == 0
                                && response
                                    .message
                                    .as_ref()
                                    .is_some_and(|body| body.receipts.is_empty()
                                        && body.header_receipt.is_some()),
                            "held ordinary probe failed: status={} detail={:?}",
                            response.grpc_status,
                            response.grpc_message
                        );
                        Ok(())
                    });
                result = super::rpc::combine_raw_cleanup(result, joined);
            }
        }
        result
    }

    fn finish_after<T>(&mut self, primary: Result<T>) -> Result<T> {
        let mut cleanup = Ok(());
        for call in &mut self.calls {
            if let Some(stream) = &mut call.stream {
                close_hold(stream);
            }
            while let Ok((mut stream, _)) = call.listener.accept() {
                close_hold(&mut stream);
            }
            let removed = fs::remove_file(&call.path);
            let removed = match removed {
                Ok(()) => Ok(()),
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
                Err(error) => Err(anyhow::Error::from(error).context("remove owned Hold socket")),
            };
            cleanup = super::rpc::combine_raw_cleanup(cleanup, removed);
        }
        cleanup = super::rpc::combine_raw_cleanup(cleanup, self.connection.close());
        for call in &mut self.calls {
            if let Some(response) = call.response.take() {
                let joined = response
                    .join()
                    .map_err(|_| anyhow::anyhow!("held ordinary probe panicked during cleanup"))
                    .and_then(|response| response)
                    .map(|_| ());
                cleanup = super::rpc::combine_raw_cleanup(cleanup, joined);
            }
        }
        if let Some(waiter) = self.waiter.take() {
            let joined = waiter
                .join()
                .map_err(|_| anyhow::anyhow!("ordinary waiter panicked during cleanup"))
                .and_then(|response| response)
                .map(|_| ());
            cleanup = super::rpc::combine_raw_cleanup(cleanup, joined);
        }
        super::rpc::combine_raw_cleanup(primary, cleanup)
    }
}

impl Drop for HeldOrdinary {
    fn drop(&mut self) {
        if let Err(error) = self.finish_after(Ok(())) {
            eprintln!("Cleanup of held ordinary RPC work failed: {error:#}");
        }
    }
}

fn metric(rows: &[Value], name: &str, labels: &[(&str, &str)]) -> Result<f64> {
    let mut matches = rows.iter().filter(|row| {
        row["tags"]["metric"] == name
            && labels
                .iter()
                .all(|(key, value)| row["tags"][*key] == *value)
    });
    let row = matches
        .next()
        .with_context(|| format!("missing BE metric {name} {labels:?}"))?;
    ensure!(
        matches.next().is_none(),
        "duplicate BE metric {name} {labels:?}"
    );
    row["value"]
        .as_f64()
        .with_context(|| format!("non-numeric BE metric {name} {labels:?}"))
}

fn probe(
    context: &mut ScenarioContext,
) -> Result<(
    RpcEndpointConnector,
    RpcEndpointConnector,
    String,
    WorkerProcessId,
)> {
    ensure!(
        context.handle().be_count() == REQUIRED_BACKENDS,
        "{} requires a real 1FE+3BE cluster",
        context.name()
    );
    let endpoint = context.handle().rpc_be_endpoint(0)?;
    let control_endpoint = context.handle().rpc_be_control_endpoint(0)?;
    ensure!(
        endpoint != control_endpoint,
        "RPC data and control endpoints must be distinct"
    );
    let port = endpoint.port();
    let rows = context.handle().coordinator_worker_topology()?;
    let row = rows
        .iter()
        .find(|row| row.grpc_port == Some(port))
        .context("backend topology omitted the RPC ingress target")?;
    ensure!(
        row.is_eligible_live(),
        "RPC ingress target is not eligible-live"
    );
    let backend = row.verified_process_id()?;
    let trust_mode = context.handle().rpc_trust_mode();
    let connector = context.handle().rpc_probe_connector(endpoint, trust_mode)?;
    let control_connector = context
        .handle()
        .rpc_probe_connector(control_endpoint, trust_mode)?;
    let authorization = authorization_header(&context.handle().rpc_probe_trust()?)?;
    Ok((connector, control_connector, authorization, backend))
}

fn pad_ordinary(
    operation: proto::NodeExecutionCreationHeader,
    target: usize,
) -> Result<PaddedOperations> {
    let mut request = PaddedOperations {
        creation_header: Some(operation),
        response_max_bytes: super::rpc::RAW_ORDINARY_RESPONSE_MAX_BYTES,
        padding: Vec::new(),
    };
    let length = padding_len(target, request.encoded_len())?;
    request.padding.resize(length, 0);
    ensure!(
        request.encoded_len() == target,
        "ordinary padding is inexact"
    );
    Ok(request)
}

fn pad_control(operation: proto::TaskControlOperation, target: usize) -> Result<PaddedControls> {
    let mut request = PaddedControls {
        operations: vec![operation],
        response_max_bytes: super::rpc::RAW_CONTROL_RESPONSE_MAX_BYTES,
        padding: Vec::new(),
    };
    let length = padding_len(target, request.encoded_len())?;
    request.padding.resize(length, 0);
    ensure!(
        request.encoded_len() == target,
        "control padding is inexact"
    );
    Ok(request)
}

fn padding_len(target: usize, base: usize) -> Result<usize> {
    ensure!(
        target >= base + 8,
        "target frame is smaller than the request"
    );
    // Field 2047 has a two-byte key. A nonempty bytes field also has a
    // varint length. Solve that small self-reference without allocating the
    // potentially large padding on each candidate.
    let mut length = target - base - 3;
    for _ in 0..3 {
        let actual = base + 2 + varint_len(length) + length;
        if actual == target {
            return Ok(length);
        }
        length = if actual < target {
            length + target - actual
        } else {
            length - (actual - target)
        };
    }
    anyhow::bail!("padding length did not converge")
}

fn varint_len(mut value: usize) -> usize {
    let mut bytes = 1;
    while value >= 128 {
        value >>= 7;
        bytes += 1;
    }
    bytes
}

fn header_rejection(
    connector: &RpcEndpointConnector,
    path: &str,
    authorization: &str,
    extra_name: &str,
    extra_value: &str,
) -> Result<tonic::Status> {
    let connector = connector.clone();
    let path = path.to_owned();
    let authorization = authorization.to_owned();
    let extra_name = extra_name.to_owned();
    let extra_value = extra_value.to_owned();
    tokio::runtime::Runtime::new()?.block_on(async move {
        let stream = connector.connect().await.map_err(anyhow::Error::msg)?;
        let (mut sender, connection) = client::handshake(stream).await?;
        let connection_job = tokio::spawn(connection);
        let request = Request::builder()
            .method("POST")
            .uri(path)
            .header(header::CONTENT_TYPE, "application/grpc")
            .header("te", "trailers")
            .header(header::AUTHORIZATION, authorization)
            .header(extra_name, extra_value)
            .body(())?;
        let (response, _unwritten_body) = sender.send_request(request, false)?;
        let response = tokio::time::timeout(Duration::from_secs(10), response)
            .await
            .context("RPC ingress did not reject headers before reading the body")??;
        let status = tonic::Status::from_header_map(response.headers())
            .context("early RPC ingress rejection omitted grpc-status")?;
        connection_job.abort();
        let _ = connection_job.await;
        Ok(status)
    })
}

fn streamed_control_over_limit(
    connector: &RpcEndpointConnector,
    authorization: &str,
) -> Result<tonic::Status> {
    let connector = connector.clone();
    let authorization = authorization.to_owned();
    tokio::runtime::Runtime::new()?.block_on(async move {
        let stream = connector.connect().await.map_err(anyhow::Error::msg)?;
        let (mut sender, connection) = client::handshake(stream).await?;
        let connection_job = tokio::spawn(connection);
        let request = Request::builder()
            .method("POST")
            .uri(CONTROL_PATH)
            .header(header::CONTENT_TYPE, "application/grpc")
            .header("te", "trailers")
            .header(header::AUTHORIZATION, authorization)
            .body(())?;
        let (response, mut send_stream) = sender.send_request(request, false)?;
        let mut bytes = vec![0; CONTROL_FRAME_MAX + 6];
        bytes[1..5].copy_from_slice(&(CONTROL_FRAME_MAX as u32).to_be_bytes());
        send_stream.send_data(Bytes::from(bytes), true)?;
        let response = tokio::time::timeout(Duration::from_secs(10), response).await??;
        let header_status = tonic::Status::from_header_map(response.headers());
        let mut body = response.into_body();
        while let Some(chunk) = body.data().await {
            let _ = chunk?;
        }
        let trailers = body.trailers().await?;
        let status = header_status
            .or_else(|| trailers.as_ref().and_then(tonic::Status::from_header_map))
            .context("streaming size rejection omitted grpc-status")?;
        connection_job.abort();
        let _ = connection_job.await;
        Ok(status)
    })
}
