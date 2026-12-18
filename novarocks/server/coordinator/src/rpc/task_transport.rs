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

//! Task wire projection for the coordinator attempt host.
//!
//! Original sink/send wire capabilities and their current host tests.

use novarocks_coordination_types::OperationDispatchResult;
use novarocks_execution_types::{
    AdvanceNodeExecutionDomain, NodeExecutionCreationHeader, NodeExecutionRef, OperationKind,
    OperationOutcome, TaskIdentity, TaskOperationId,
};
use novarocks_proto::novarocks as proto;
use novarocks_rpc_codec::FieldPath;
use novarocks_rpc_codec::domain::{stored_credential, stored_message};
use novarocks_rpc_codec::operation as codec;
use novarocks_rpc_codec::operation::{
    CoveredStatusStreamEvent, CoveredStatusStreamFact, ReceiptHeader, RevisionStatusSubscription,
    decode_receipt_batch, encode_abort_node_execution, encode_advance_node_execution_domain,
    encode_cancel_task, encode_control_operation_batch_with_response_limit, encode_create_task,
    encode_operation_batch_with_response_limit, encode_release_node_execution, encode_update_task,
};
use novarocks_rpc_codec::rpc::RpcMethod;
use novarocks_rpc_codec::{TransportBudget, domain as codec_domain};
use std::{fmt, time::Duration};

use novarocks_execution::task_execution::operation::NodeExecutionReceipt;

use crate::task_execution::intent::{AckPayload, OperationAcknowledgement, OperationIntent};

pub(crate) struct RpcCallSource {
    pub(crate) acquired: super::data_runtime::CachedRpcChannel,
    pub(crate) call: novarocks_native_adapter::rpc_lane::ReservedRpcCall,
}

#[cfg(test)]
pub(crate) mod tests;
pub(crate) mod wire;
