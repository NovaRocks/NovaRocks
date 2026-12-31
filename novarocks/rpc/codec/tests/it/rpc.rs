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

use novarocks_rpc_codec::{
    TransportMessageLimits,
    resource_preflight::{ROOT_READ_PROTOBUF_MAX_BYTES, ROOT_REPLY_PROTOBUF_MAX_BYTES},
    rpc::{RPC_METHODS, RpcMethod::*},
};

#[test]
fn both_directions_follow_the_method_and_local_configuration() {
    for ordinary in [90, 100_000_000] {
        let limits = TransportMessageLimits {
            exchange: TransportMessageLimits::DEFAULT.exchange,
            ordinary_request_max_bytes: ordinary,
            ordinary_response_max_bytes: ordinary + 1,
            control_request_max_bytes: 40,
            control_response_max_bytes: 60,
        };
        for contract in RPC_METHODS {
            let actual = contract.method.limits(limits);
            let expected = match contract.method {
                DeliverExchangeUnit => (64 * 1024 * 1024, ordinary + 1),
                FetchRootResult => (ROOT_READ_PROTOBUF_MAX_BYTES, ROOT_REPLY_PROTOBUF_MAX_BYTES),
                ApplyTaskControlOperations
                | Heartbeat
                | GetMemoryInfo
                | GetNodeStatus
                | FetchCatalogManifestPage
                | RegisterExchangeDemand
                | SubscribeExchangeGrants => (40, 60),
                SubscribeTaskStatus => (ordinary.min(128), ordinary + 1),
                ApplyTaskOperations
                | FetchTaskDynamicFilters
                | GetFinalTaskInfo
                | GetTaskInfo
                | GetFinalNodeExecutionInfo
                | PruneCatalogs
                | TransmitRuntimeFilterEnvelope => (ordinary, ordinary + 1),
            };
            let client = contract.method.client_limits(limits);
            assert_eq!(
                client.request_max_bytes,
                if contract.method == DeliverExchangeUnit {
                    u32::MAX as usize
                } else {
                    expected.0
                }
            );
            assert_eq!(client.response_max_bytes, expected.1);
            assert_eq!(
                (actual.request_max_bytes, actual.response_max_bytes),
                expected,
                "{}",
                contract.path
            );
        }
    }
}
