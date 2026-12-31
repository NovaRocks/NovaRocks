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

//! Check the private pre-encoding choice between a complete diagnostic,
//! an exact refusal for the original identity and no encodable reply.

use super::{OperationOutcome, fit_reply, proto};

#[test]
fn diagnostic_reply_uses_the_exact_frame_or_a_capacity_refusal() {
    use novarocks_execution_types::{AttemptId, NodeExecutionRef, QueryExecutionId, QueryId};
    use novarocks_rpc_codec::{
        FieldPath,
        lifecycle::terminal::{
            QUERY_TERMINAL_PROFILE_CONTRIBUTION_VERSION_V1,
            QueryTerminalProfileContributionTelemetry,
        },
        operation::{decode_final_node_execution_info, encode_final_node_execution_info},
    };
    use prost::Message;
    let node = NodeExecutionRef::new(
        QueryExecutionId::new(QueryId::new(1, 2), AttemptId::new(1).unwrap()).unwrap(),
        novarocks_cluster_types::testkit::coordinator_process_id(),
        novarocks_cluster_types::testkit::worker_process_id(),
    );
    let telemetry = QueryTerminalProfileContributionTelemetry::parse(
        proto::QueryTerminalProfileContributionTelemetry {
            telemetry: Some(
                proto::query_terminal_profile_contribution_telemetry::Telemetry::Available(
                    proto::QueryTerminalProfileContributionV1 {
                        version: QUERY_TERMINAL_PROFILE_CONTRIBUTION_VERSION_V1,
                        ..Default::default()
                    },
                ),
            ),
        },
    )
    .unwrap();
    let actual = encode_final_node_execution_info(node, Ok(&telemetry));
    let maximum = actual.encoded_len();
    let fit = |reply, limit| {
        fit_reply(reply, limit, || {
            encode_final_node_execution_info(node, Err(OperationOutcome::ReplyCapacityExceeded))
        })
    };
    let decode = |reply: &proto::GetFinalNodeExecutionInfoResponse| {
        decode_final_node_execution_info(reply, node, FieldPath::root("diagnostic")).unwrap()
    };
    assert_eq!(
        decode(&fit(actual.clone(), maximum).unwrap()),
        Ok(telemetry)
    );
    let refused = fit(actual.clone(), maximum - 1).unwrap();
    assert_eq!(
        decode(&refused),
        Err(OperationOutcome::ReplyCapacityExceeded)
    );
    assert_eq!(
        fit(actual, refused.encoded_len() - 1).unwrap_err().code(),
        tonic::Code::ResourceExhausted
    );
}

#[test]
fn task_info_reply_fits_exactly_or_names_the_capacity() {
    use novarocks_execution_types::{
        AttemptId, OperatorStats, QueryExecutionId, QueryId, SafeDetail, StageId, TaskId,
        TaskIdentity, TaskInfo, TaskInfoUnavailable, TaskStatus,
    };
    use novarocks_rpc_codec::{
        FieldPath,
        status::{decode_task_info_response, encode_task_info_response},
    };
    use prost::Message;
    let task = TaskIdentity::new(
        QueryExecutionId::new(QueryId::new(1, 2), AttemptId::new(1).unwrap()).unwrap(),
        StageId::new(2).unwrap(),
        TaskId::new(3).unwrap(),
        novarocks_cluster_types::testkit::worker_process_id(),
    );
    let info = TaskInfo {
        status: TaskStatus::created(task),
        operators: vec![OperatorStats::new(1, SafeDetail::truncating("scan")); 40],
        drivers: Vec::new(),
    };
    let reply = encode_task_info_response(Ok(&info));
    let maximum = reply.encoded_len();
    let read = |limit| {
        let refusal = || encode_task_info_response(Err(TaskInfoUnavailable::ReplyCapacityExceeded));
        let reply = fit_reply(reply.clone(), limit, refusal).unwrap();
        decode_task_info_response(task, &reply, FieldPath::root("task")).unwrap()
    };
    assert_eq!(read(maximum + 1), Ok(info.clone()));
    assert_eq!(read(maximum), Ok(info));
    assert_eq!(
        read(maximum - 1),
        Err(TaskInfoUnavailable::ReplyCapacityExceeded)
    );
}

#[cfg(novarocks_dev_controls)]
mod task_update_ack;
