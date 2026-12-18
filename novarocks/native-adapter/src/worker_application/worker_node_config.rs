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

//! Resolve the role's real admission geometry for the sole Worker
//! Node. This leaf constructs no clock, host, executor or completion owner.

use crate::rpc_server::RpcIngressConfig;
use novarocks_worker::{
    METRIC_PUBLISH_MIN_INTERVAL, NodeControlConfig, NodeGeometry, NodeGeometryError,
    NodeGeometryInputs, NodeParticipationCoreConfig, NodeWorkers, TaskPreparationLimits,
    control_runtime_policy::{ControlRuntimePolicy, IngressPositionLimits, PolicyError},
};
use std::{fmt, num::NonZeroUsize};

#[derive(Debug)]
pub(super) enum WorkerNodeConfigError {
    Policy(PolicyError),
    Geometry(NodeGeometryError),
    Invalid(&'static str),
}
impl fmt::Display for WorkerNodeConfigError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Policy(error) => write!(f, "resolve Worker request policy: {error}"),
            Self::Geometry(error) => write!(f, "resolve Worker Node geometry: {error}"),
            Self::Invalid(message) => f.write_str(message),
        }
    }
}

/// Pure configuration only. Application composition moves these fields into
/// NodeBootstrapConfig alongside its original identity/clock/host ports.
/// No placeholder bootstrap or second production owner is manufactured here.
pub(super) struct ResolvedWorkerNodeConfig {
    pub control: NodeControlConfig,
    pub participation: NodeParticipationCoreConfig,
    pub geometry: NodeGeometry,
    pub workers: NodeWorkers,
}

impl ResolvedWorkerNodeConfig {
    /// Thread counts are explicit, validated NonZero inputs from application
    /// composition. Each physical pool remains independent even when counts
    /// happen to be equal; queue sizes are derived by the original Node owner.
    pub(super) fn try_new(
        rpc_ingress: RpcIngressConfig,
        client_timeout: std::time::Duration,
        info_max_age: std::time::Duration,
        preparation: TaskPreparationLimits,
        workers: NodeWorkers,
    ) -> Result<Self, WorkerNodeConfigError> {
        if workers.preparation.get() != preparation.workers() {
            return Err(WorkerNodeConfigError::Invalid(
                "Node preparation workers differ from the configured preparation owner",
            ));
        }
        let root_holders = NonZeroUsize::new(
            usize::try_from(novarocks_worker::root_result_channel::ROOT_LIVE_SEND_HOLDERS)
                .map_err(|_| {
                    WorkerNodeConfigError::Invalid("Root holder geometry does not fit the target")
                })?,
        )
        .ok_or(WorkerNodeConfigError::Invalid(
            "Root holder geometry must be positive",
        ))?;
        let policy = ControlRuntimePolicy::try_new(IngressPositionLimits {
            ordinary_running: rpc_ingress.ordinary_running,
            ordinary_waiting: rpc_ingress.ordinary_waiting,
            root_read_holders: root_holders.get(),
        })
        .map_err(WorkerNodeConfigError::Policy)?;
        let geometry = NodeGeometry::try_new(NodeGeometryInputs {
            policy,
            rpc_root_data_holders: root_holders,
        })
        .map_err(WorkerNodeConfigError::Geometry)?;
        let control = NodeControlConfig { info_max_age };
        let participation = NodeParticipationCoreConfig {
            client_timeout,
            info_max_age,
            metric_publish_interval: METRIC_PUBLISH_MIN_INTERVAL,
        };
        Ok(Self {
            control,
            participation,
            geometry,
            workers,
        })
    }
}
