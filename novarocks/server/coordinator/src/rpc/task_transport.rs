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
use novarocks_execution_types::{NodeExecutionCreationHeader, OperationKind};
use novarocks_proto::novarocks as proto;
use novarocks_rpc_codec::TransportBudget;
use novarocks_rpc_codec::operation as codec;
use novarocks_rpc_codec::rpc::RpcMethod;
use std::time::Duration;

#[cfg(test)]
use novarocks_execution_types::{
    NodeExecutionRef, OperationOutcome, TaskIdentity, TaskOperationId,
};
#[cfg(test)]
use novarocks_rpc_codec::operation::{
    CoveredStatusStreamEvent, CoveredStatusStreamFact, RevisionStatusSubscription,
    decode_receipt_batch,
};

use novarocks_coordination::intent::{AckPayload, OperationAcknowledgement, OperationIntent};

#[cfg(test)]
pub(crate) mod tests;
use novarocks_coordinator_rpc::wire;
