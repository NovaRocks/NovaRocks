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

//! Sole RPC wire routing manifest. Scheduling reserves remain with the
//! physical owners and share this method classification.
// Design: ADR-0297 (docs/adr/ADR-0297-name-engine-concepts-by-responsibility.md)

use novarocks_execution_types::operation::OperationKind;

#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub enum CoordinatorRpcLane {
    ResultData,
    Submission,
    Observation,
    LifecycleControl,
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RpcEndpointDomain {
    WorkerData,
    WorkerControl,
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RpcDirection {
    CoordinatorToWorker,
    WorkerToWorker,
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RpcTrafficClass {
    Coordinator(CoordinatorRpcLane),
    Exchange,
    RuntimeFilter,
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RpcBodyKind {
    Unary,
    ServerStream,
}

// Design: ADR-0353 (docs/adr/ADR-0353-separate-worker-rpc-from-role-policy-and-execution.md)
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub enum RpcMethod {
    FetchRootResult,
    ApplyTaskOperations,
    ApplyTaskControlOperations,
    SubscribeTaskStatus,
    FetchTaskDynamicFilters,
    GetFinalTaskInfo,
    GetTaskInfo,
    GetFinalNodeExecutionInfo,
    Heartbeat,
    GetMemoryInfo,
    GetNodeStatus,
    FetchCatalogManifestPage,
    PruneCatalogs,
    DeliverExchangeUnit,
    RegisterExchangeDemand,
    SubscribeExchangeGrants,
    TransmitRuntimeFilterEnvelope,
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RpcMethodContract {
    pub method: RpcMethod,
    pub path: &'static str,
    pub traffic: RpcTrafficClass,
    pub endpoint: RpcEndpointDomain,
    pub direction: RpcDirection,
    pub body: RpcBodyKind,
}
macro_rules! contract {
    ($method:ident, $name:literal, $traffic:expr, $endpoint:ident, $direction:ident, $body:ident) => {
        RpcMethodContract {
            method: RpcMethod::$method,
            path: concat!("/novarocks.WorkerService/", $name),
            traffic: $traffic,
            endpoint: RpcEndpointDomain::$endpoint,
            direction: RpcDirection::$direction,
            body: RpcBodyKind::$body,
        }
    };
}
use CoordinatorRpcLane::{LifecycleControl, Observation, ResultData, Submission};
use RpcTrafficClass::Coordinator;
pub const RPC_METHODS: &[RpcMethodContract] = &[
    contract!(
        FetchRootResult,
        "FetchRootResult",
        Coordinator(ResultData),
        WorkerData,
        CoordinatorToWorker,
        Unary
    ),
    contract!(
        ApplyTaskOperations,
        "ApplyTaskOperations",
        Coordinator(Submission),
        WorkerData,
        CoordinatorToWorker,
        Unary
    ),
    contract!(
        ApplyTaskControlOperations,
        "ApplyTaskControlOperations",
        Coordinator(LifecycleControl),
        WorkerControl,
        CoordinatorToWorker,
        Unary
    ),
    contract!(
        SubscribeTaskStatus,
        "SubscribeTaskStatus",
        Coordinator(Observation),
        WorkerData,
        CoordinatorToWorker,
        ServerStream
    ),
    contract!(
        FetchTaskDynamicFilters,
        "FetchTaskDynamicFilters",
        Coordinator(Observation),
        WorkerData,
        CoordinatorToWorker,
        Unary
    ),
    contract!(
        GetFinalTaskInfo,
        "GetFinalTaskInfo",
        Coordinator(Observation),
        WorkerData,
        CoordinatorToWorker,
        Unary
    ),
    contract!(
        GetTaskInfo,
        "GetTaskInfo",
        Coordinator(Observation),
        WorkerData,
        CoordinatorToWorker,
        Unary
    ),
    contract!(
        GetFinalNodeExecutionInfo,
        "GetFinalNodeExecutionInfo",
        Coordinator(Observation),
        WorkerData,
        CoordinatorToWorker,
        Unary
    ),
    contract!(
        Heartbeat,
        "Heartbeat",
        Coordinator(LifecycleControl),
        WorkerControl,
        CoordinatorToWorker,
        Unary
    ),
    contract!(
        GetMemoryInfo,
        "GetMemoryInfo",
        Coordinator(LifecycleControl),
        WorkerControl,
        CoordinatorToWorker,
        Unary
    ),
    contract!(
        GetNodeStatus,
        "GetNodeStatus",
        Coordinator(LifecycleControl),
        WorkerControl,
        CoordinatorToWorker,
        Unary
    ),
    contract!(
        FetchCatalogManifestPage,
        "FetchCatalogManifestPage",
        Coordinator(LifecycleControl),
        WorkerControl,
        CoordinatorToWorker,
        Unary
    ),
    contract!(
        PruneCatalogs,
        "PruneCatalogs",
        Coordinator(Submission),
        WorkerData,
        CoordinatorToWorker,
        Unary
    ),
    contract!(
        DeliverExchangeUnit,
        "DeliverExchangeUnit",
        RpcTrafficClass::Exchange,
        WorkerData,
        WorkerToWorker,
        Unary
    ),
    contract!(
        RegisterExchangeDemand,
        "RegisterExchangeDemand",
        RpcTrafficClass::Exchange,
        WorkerData,
        WorkerToWorker,
        Unary
    ),
    contract!(
        SubscribeExchangeGrants,
        "SubscribeExchangeGrants",
        RpcTrafficClass::Exchange,
        WorkerData,
        WorkerToWorker,
        ServerStream
    ),
    contract!(
        TransmitRuntimeFilterEnvelope,
        "TransmitRuntimeFilterEnvelope",
        RpcTrafficClass::RuntimeFilter,
        WorkerData,
        WorkerToWorker,
        Unary
    ),
];
/// Protobuf payload lengths. The gRPC frame prefix is separate.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct MethodLimits {
    pub request_max_bytes: usize,
    pub response_max_bytes: usize,
}

impl RpcMethod {
    /// Both ends select limits from their own configuration. Control-sized
    /// Exchange calls still use the data endpoint.
    pub fn limits(self, configured: crate::TransportMessageLimits) -> MethodLimits {
        use crate::resource_preflight::{
            MAX_STATUS_SUBSCRIPTION_BYTES, ROOT_READ_PROTOBUF_MAX_BYTES,
            ROOT_REPLY_PROTOBUF_MAX_BYTES,
        };
        if self == Self::FetchRootResult {
            return MethodLimits {
                request_max_bytes: ROOT_READ_PROTOBUF_MAX_BYTES,
                response_max_bytes: ROOT_REPLY_PROTOBUF_MAX_BYTES,
            };
        }
        let control = self.contract().endpoint == RpcEndpointDomain::WorkerControl
            || self.is_exchange_control();
        let request = configured.request_max_bytes(control);
        MethodLimits {
            request_max_bytes: if self == Self::DeliverExchangeUnit {
                configured.exchange.content_length
            } else if self == Self::SubscribeTaskStatus {
                request.min(MAX_STATUS_SUBSCRIPTION_BYTES)
            } else {
                request
            },
            response_max_bytes: configured.response_max_bytes(control),
        }
    }

    /// Deliver is governed by the peer's grant and packing target. Only the
    /// gRPC length representation bounds its encoding on the sender.
    pub fn client_limits(self, configured: crate::TransportMessageLimits) -> MethodLimits {
        let mut limits = self.limits(configured);
        if self == Self::DeliverExchangeUnit {
            limits.request_max_bytes = u32::MAX as usize;
        }
        limits
    }

    /// Short unary control and bounded stream establishment share the
    /// Exchange connection's control positions.
    pub const fn is_exchange_control(self) -> bool {
        matches!(
            self,
            Self::RegisterExchangeDemand | Self::SubscribeExchangeGrants
        )
    }

    pub fn contract(self) -> &'static RpcMethodContract {
        RPC_METHODS
            .iter()
            .find(|entry| entry.method == self)
            .expect("closed RPC method manifest")
    }
    pub fn from_path(path: &str) -> Option<Self> {
        RPC_METHODS
            .iter()
            .find(|entry| entry.path == path)
            .map(|entry| entry.method)
    }
    pub fn is_allowed_at(self, endpoint: RpcEndpointDomain) -> bool {
        let contract = self.contract();
        contract.endpoint == endpoint
    }
}

/// The caller proves a nonempty UpdateTask contains only closed destination
/// facts. Mixed or ordinary domain updates remain intact on Submission; a
/// frozen operation identity is never split into two different requests.
pub fn operation_method(kind: OperationKind, only_close_destinations: bool) -> RpcMethod {
    use RpcMethod::{ApplyTaskControlOperations, ApplyTaskOperations};
    match kind {
        OperationKind::CancelTask
        | OperationKind::AbortNodeExecution
        | OperationKind::ReleaseNodeExecution => ApplyTaskControlOperations,
        OperationKind::UpdateTask if only_close_destinations => ApplyTaskControlOperations,
        OperationKind::CreationHeader
        | OperationKind::CreateTask
        | OperationKind::UpdateTask
        | OperationKind::UpdateNodeExecution => ApplyTaskOperations,
        OperationKind::FetchTaskDynamicFilters => RpcMethod::FetchTaskDynamicFilters,
        OperationKind::GetFinalTaskInfo => RpcMethod::GetFinalTaskInfo,
        OperationKind::GetFinalNodeExecutionInfo => RpcMethod::GetFinalNodeExecutionInfo,
    }
}

/// HTTP/2 probes detect a broken connection. They provide no evidence of
/// progress on any particular subscription.
///
/// Both ends use these values. Their sum must stay below the default
/// `query.remote-task.max-error-duration`. The coordinator then closes a dead
/// connection and can resubscribe before it gives up on that Worker.
pub const SUBSCRIPTION_KEEPALIVE_INTERVAL: std::time::Duration = std::time::Duration::from_secs(20);
pub const SUBSCRIPTION_KEEPALIVE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(20);

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn every_idl_method_has_one_explicit_owner() {
        let idl = include_str!("../../../../idl/novarocks/service.proto");
        let methods: Vec<_> = idl
            .lines()
            .filter_map(|line| line.trim().strip_prefix("rpc "))
            .map(|line| line.split('(').next().unwrap().trim())
            .collect();
        assert_eq!(methods.len(), RPC_METHODS.len());
        for name in methods {
            let path = format!("/novarocks.WorkerService/{name}");
            assert_eq!(
                RPC_METHODS
                    .iter()
                    .filter(|entry| entry.path == path)
                    .count(),
                1
            );
            let method = RpcMethod::from_path(&path).unwrap();
            assert_eq!(method.contract().path, path);
        }
        assert_eq!(
            RpcMethod::from_path("/novarocks.WorkerService/Unknown"),
            None
        );
    }
    #[test]
    fn endpoint_domains_do_not_fall_back() {
        assert!(RpcMethod::Heartbeat.is_allowed_at(RpcEndpointDomain::WorkerControl));
        assert!(!RpcMethod::Heartbeat.is_allowed_at(RpcEndpointDomain::WorkerData));
        assert!(RpcMethod::FetchRootResult.is_allowed_at(RpcEndpointDomain::WorkerData));
        assert!(!RpcMethod::FetchRootResult.is_allowed_at(RpcEndpointDomain::WorkerControl));
        assert_eq!(
            RpcMethod::FetchRootResult.contract().traffic,
            RpcTrafficClass::Coordinator(CoordinatorRpcLane::ResultData)
        );
        assert_eq!(
            RpcMethod::from_path("/novarocks.WorkerService/ExchangeUnary"),
            None
        );
    }
    #[test]
    fn manifest_pages_use_only_the_authenticated_backend_control_route() {
        let method = RpcMethod::FetchCatalogManifestPage;
        assert!(method.is_allowed_at(RpcEndpointDomain::WorkerControl));
        assert!(!method.is_allowed_at(RpcEndpointDomain::WorkerData));
        assert_eq!(method.contract().traffic, Coordinator(LifecycleControl));
        assert_eq!(
            method.contract().direction,
            RpcDirection::CoordinatorToWorker
        );
        assert_eq!(method.contract().body, RpcBodyKind::Unary);
    }

    #[test]
    fn unit_methods_share_exchange_routing_and_keep_the_subscription_streaming() {
        assert_eq!(
            RPC_METHODS
                .iter()
                .filter(|entry| entry.traffic == RpcTrafficClass::Exchange)
                .count(),
            3
        );
        for method in [
            RpcMethod::DeliverExchangeUnit,
            RpcMethod::RegisterExchangeDemand,
            RpcMethod::SubscribeExchangeGrants,
        ] {
            assert_eq!(method.contract().traffic, RpcTrafficClass::Exchange);
            assert_eq!(method.contract().direction, RpcDirection::WorkerToWorker);
            assert!(method.is_allowed_at(RpcEndpointDomain::WorkerData));
            assert!(!method.is_allowed_at(RpcEndpointDomain::WorkerControl));
        }
        assert_eq!(
            RpcMethod::SubscribeExchangeGrants.contract().body,
            RpcBodyKind::ServerStream
        );
        assert_eq!(
            RpcMethod::RegisterExchangeDemand.contract().body,
            RpcBodyKind::Unary
        );
    }

    #[test]
    fn new_work_and_mixed_updates_never_use_urgent_control() {
        for kind in [
            OperationKind::CreationHeader,
            OperationKind::CreateTask,
            OperationKind::UpdateTask,
            OperationKind::UpdateNodeExecution,
        ] {
            assert_eq!(
                operation_method(kind, false),
                RpcMethod::ApplyTaskOperations
            );
        }
        assert_eq!(
            operation_method(OperationKind::UpdateTask, true),
            RpcMethod::ApplyTaskControlOperations
        );
        assert_eq!(
            operation_method(OperationKind::AbortNodeExecution, false),
            RpcMethod::ApplyTaskControlOperations
        );
    }
}
