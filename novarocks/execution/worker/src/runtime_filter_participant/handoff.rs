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

//! A pre-authorized System test holds a complete Task result before local
//! adoption or transfer. No registry, progress or transport lock is held.
use super::*;
use crate::runtime_filter::domain::MembershipHandoff;
use crate::test_controls::RpcTestControls;
use novarocks_dev_controls::QueryLifecycleFaultKind as Fault;
use novarocks_execution::runtime_filter::{
    RuntimeFilterProducerFailure, membership::MembershipCollector,
};
use std::sync::OnceLock;

#[derive(Default)]
pub(super) struct HandoffControl {
    controls: OnceLock<(QueryExecutionId, Arc<RpcTestControls>)>,
    held: OnceLock<(RuntimeFilterChannelId, QueryExecutionId)>,
}

impl RuntimeFilterParticipant {
    pub(crate) fn install_membership_controls(&self, controls: Arc<RpcTestControls>) {
        assert!(
            self.outbound
                .observation
                .test_controls
                .set((self.execution_id, Arc::downgrade(&controls)))
                .is_ok()
        );
        assert!(
            self.outbound
                .handoff
                .controls
                .set((self.execution_id, controls))
                .is_ok()
        );
    }
}

impl HandoffControl {
    pub(super) fn before(
        &self,
        outbound: &BackendParticipantOutbound,
        channel: RuntimeFilterChannelId,
        task: UniqueId,
        members: &mut MembershipCollector,
    ) -> Result<MembershipHandoff, RuntimeFilterContractViolation> {
        let Some((execution, controls)) = self.controls.get() else {
            return Ok(MembershipHandoff::Deliver);
        };
        let install = &outbound.install.channels()[&channel];
        let policy = install
            .membership_collection()
            .expect("ordinary membership");
        if !policy.broadcast && !policy.remote_aggregator {
            return Ok(MembershipHandoff::Deliver);
        }
        for action in [
            Fault::MembershipHold,
            Fault::MembershipRange,
            Fault::MembershipAll,
            Fault::MembershipUnavailable,
            Fault::MembershipLoss,
        ] {
            let Some(scope) = controls
                .claim_receiver(action, *execution)
                .map_err(outbound_violation)?
            else {
                continue;
            };
            let publisher = install.coordinator_feedback_publication().is_some();
            let maximum = members
                .test_integer_maximum()
                .map_or_else(|| "none".to_string(), |key| key.to_string());
            let query = execution.query_id();
            let cancellation = scope.cancellation();
            self.held.set((channel, *execution)).map_err(|_| {
                outbound_violation("multiple membership handoffs selected on the same worker")
            })?;
            scope.record_hit().map_err(outbound_violation)?;
            tracing::info!(execution_id=%format_args!("{}:{}:{}",query.high(),query.low(),execution.attempt_id().get()),
               channel=channel.get(),task=%format_args!("{}:{}",task.high(),task.low()), participant=outbound.install.local_participant_id(),
               publisher,maximum=%maximum,action=%action.as_str(),"{}",novarocks_observation_markers::RF_MEMBERSHIP_HELD);
            while cancellation.is_active() && !scope.action_ended().map_err(outbound_violation)? {
                std::thread::sleep(std::time::Duration::from_millis(2));
            }
            if !cancellation.is_active() && !scope.action_ended().map_err(outbound_violation)? {
                return Err(outbound_violation("membership handoff grant cancelled"));
            }
            match action {
                Fault::MembershipRange if publisher => members.test_use_range(),
                Fault::MembershipAll if publisher => members.test_use_all(),
                Fault::MembershipUnavailable
                    if publisher || (policy.remote_aggregator && maximum == "500") =>
                {
                    if policy.remote_aggregator {
                        outbound.forward_producer_failure(
                            channel,
                            install.producer().unwrap().contract().binding_id(),
                            task,
                            RuntimeFilterProducerFailure::UpstreamUnavailable,
                        )?;
                    }
                    return Ok(MembershipHandoff::Fail);
                }
                Fault::MembershipLoss if policy.remote_aggregator && maximum == "500" => {
                    return Ok(MembershipHandoff::Lose);
                }
                _ => {}
            }
            break;
        }
        Ok(MembershipHandoff::Deliver)
    }

    pub(super) fn received(
        &self,
        install: &BackendParticipantInstall,
        envelope: &WorkerRuntimeFilterEnvelope,
        route: BackendRpcDeliveryRouteIdentity,
    ) {
        let Some((channel, execution)) = self.held.get() else {
            return;
        };
        if *channel != envelope.channel_id() {
            return;
        }
        let Ok(edge) =
            install
                .routing()
                .authorize_delivery(*channel, route.route_edge_id(), envelope.kind())
        else {
            return;
        };
        let query = execution.query_id();
        tracing::info!(execution_id=%format_args!("{}:{}:{}",query.high(),query.low(),execution.attempt_id().get()),
            channel=channel.get(),source=edge.source().participant_id(),kind=?envelope.kind(),"{}",novarocks_observation_markers::RF_MEMBERSHIP_RECEIVED);
    }
}
