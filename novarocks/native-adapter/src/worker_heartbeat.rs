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

//! RPC wire adapter for one Backend process heartbeat.
//!
//! Worker owns drain and admission-epoch facts. This adapter validates the
//! RPC request and projects those facts into the generated heartbeat DTO;
//! it does not decide membership or task admission.

use std::sync::Arc;

use novarocks_execution_contract::WorkerProcessDescriptor;
use novarocks_proto::novarocks as proto;
use novarocks_types::WorkerProcessId as DomainWorkerProcessId;
use novarocks_worker::{WorkerAdmissionEpochAuthority, WorkerDrainState, WorkerServingState};

/// The RPC response adapter for one immutable Backend process identity.
#[derive(Clone)]
pub struct WorkerHeartbeatResponder {
    process_id: DomainWorkerProcessId,
    descriptor: WorkerProcessDescriptor,
    drain: Arc<WorkerDrainState>,
    admission_epoch: Arc<dyn WorkerAdmissionEpochAuthority>,
}

impl WorkerHeartbeatResponder {
    pub fn new(
        descriptor: WorkerProcessDescriptor,
        drain: Arc<WorkerDrainState>,
        admission_epoch: Arc<dyn WorkerAdmissionEpochAuthority>,
    ) -> Self {
        let process_id = descriptor.process_id();
        Self {
            process_id,
            descriptor,
            drain,
            admission_epoch,
        }
    }

    pub const fn process_id(&self) -> DomainWorkerProcessId {
        self.process_id
    }

    pub(crate) fn descriptor(&self) -> &WorkerProcessDescriptor {
        &self.descriptor
    }

    pub fn respond(
        &self,
        _request: proto::HeartbeatRequest,
    ) -> Result<proto::HeartbeatResponse, tonic::Status> {
        let reported_state = reported_state(self.drain.snapshot())?;
        let num_cores = std::thread::available_parallelism()
            .map(|count| count.get() as u32)
            .unwrap_or(1);
        Ok(proto::HeartbeatResponse {
            num_cores,
            descriptor: Some(
                novarocks_proto_codec::membership::WorkerProcessDescriptor::from_contract(
                    self.descriptor.clone(),
                )
                .as_proto()
                .clone(),
            ),
            reported_state: reported_state as i32,
            admission_epoch_capability: Some(proto::AdmissionEpochCapability {
                value: self
                    .admission_epoch
                    .admission_epoch_capability()
                    .to_bytes()
                    .to_vec(),
            }),
        })
    }
}

fn reported_state(state: WorkerServingState) -> Result<proto::WorkerReportedState, tonic::Status> {
    match state {
        WorkerServingState::Running => Ok(proto::WorkerReportedState::Running),
        WorkerServingState::Draining | WorkerServingState::StoppingBeforeReady => {
            Ok(proto::WorkerReportedState::Draining)
        }
        WorkerServingState::Starting => Err(tonic::Status::unavailable(
            "the Worker has not completed startup",
        )),
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::WorkerHeartbeatResponder;
    use novarocks_execution_contract::{RuntimeEndpoint, WorkerProcessDescriptor};
    use novarocks_proto::novarocks as proto;
    use novarocks_types::WorkerProcessId;
    use novarocks_worker::{
        AdmissionEpochCapability, WorkerAdmissionEpochAuthority, WorkerDrainState,
    };

    struct Epoch(AdmissionEpochCapability);

    impl WorkerAdmissionEpochAuthority for Epoch {
        fn admission_epoch_capability(&self) -> AdmissionEpochCapability {
            self.0
        }
    }

    fn responder(drain: Arc<WorkerDrainState>) -> (WorkerHeartbeatResponder, WorkerProcessId) {
        let process_id = WorkerProcessId::new_v7();
        let descriptor = WorkerProcessDescriptor::try_new(
            process_id,
            RuntimeEndpoint::new("be-0.internal", 9090).expect("endpoint"),
            RuntimeEndpoint::new("be-control.test.invalid", 19061).expect("control endpoint"),
            "warehouse-a",
            "build-identity",
            novarocks_execution_contract::membership::NodeVersion::try_new("novarocks-test")
                .unwrap(),
            4096,
            Some(novarocks_execution_contract::InstallationNodeId::try_new("worker-west").unwrap()),
        )
        .expect("descriptor");
        let epoch = AdmissionEpochCapability::try_from_bytes([9; 16]).expect("epoch");
        (
            WorkerHeartbeatResponder::new(descriptor, drain, Arc::new(Epoch(epoch))),
            process_id,
        )
    }

    #[test]
    fn projects_worker_facts_into_a_running_heartbeat() {
        let (responder, process_id) = responder(Arc::new(WorkerDrainState::new()));

        let response = responder
            .respond(proto::HeartbeatRequest {})
            .expect("heartbeat");

        assert!(response.num_cores >= 1);
        let descriptor = novarocks_proto_codec::membership::WorkerProcessDescriptor::parse(
            response.descriptor.unwrap(),
        )
        .unwrap()
        .to_contract()
        .unwrap();
        assert_eq!(descriptor.process_id(), process_id);
        assert_eq!(descriptor.node_id().unwrap().as_str(), "worker-west");
        assert_eq!(
            response.reported_state,
            proto::WorkerReportedState::Running as i32
        );
        assert_eq!(
            response
                .admission_epoch_capability
                .expect("admission epoch")
                .value,
            vec![9; 16]
        );
    }

    #[test]
    fn heartbeat_projects_only_a_published_running_or_draining_worker() {
        use novarocks_worker::WorkerServingState;

        let starting = super::reported_state(WorkerServingState::Starting)
            .expect_err("an exact heartbeat cannot attest startup before publication");
        assert_eq!(starting.code(), tonic::Code::Unavailable);
        for state in [
            WorkerServingState::Draining,
            WorkerServingState::StoppingBeforeReady,
        ] {
            assert_eq!(
                super::reported_state(state).unwrap(),
                proto::WorkerReportedState::Draining
            );
        }
    }
}
