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

//! Recover the original query owners without reissuing business work.

use super::*;
use novarocks_execution_types::root_lifetime::RootReadConvergence;
use novarocks_logical_execution::{
    effect::{BackendEffect, GovernanceEffect},
    input::{BackendFact, GovernanceFact},
};
use novarocks_query::coordination::executor::{
    GovernanceObligationState, GovernanceOwnerState, LogicalExecutors,
};

pub(super) fn fail(owners: &LogicalExecutors, error: QueryExecutionError) {
    if let Some(memory) = &owners.memory {
        memory.supervised();
    }
    owners.backend.record_owner_failure(error.clone());
    owners.consumer.begin_supervised_failure(error.clone());
    owners.relay.begin_supervised_failure(error);
    owners.cancel.stop();
    drain_requests(owners);
}

pub(super) fn drain_requests(owners: &LogicalExecutors) {
    while owners.consumer.fail_one_supervised_request()
        || owners.relay.fail_one_supervised_request()
    {}
}

fn applied(fact: BackendFact) -> Result {
    match fact {
        BackendFact::Applied => Ok(()),
        BackendFact::Failed { failure, .. } | BackendFact::RunFailed { failure, .. } => {
            Err(failure.error)
        }
        _ => Err(infrastructure("unexpected backend cleanup response")),
    }
}
async fn govern(owners: &LogicalExecutors, effect: GovernanceEffect) -> Result {
    if let GovernanceFact::Failed(error) = owners.governance.execute(effect).await {
        return Err(error);
    }
    Ok(())
}

/// The control side closes nodes and continues collecting actual joins while
/// this data job waits for activation, a blocked read seal or resource release.
pub(super) async fn recover(
    owners: LogicalExecutors,
    cut: MonotonicInstant,
    end: MonotonicInstant,
    remote: oneshot::Receiver<bool>,
) -> Result {
    let backend = &owners.backend;
    backend.close_registry_ingress_after_owner_failure().await?;
    backend.adopt_pending_activation_for_cleanup().await?;
    let inventory = backend.cleanup_inventory()?;
    if let Some(row) = inventory.active
        && let Some(root) = row.read_root
        && !row.read_sealed
    {
        let mut read = RootReadConvergence::new(root);
        applied(
            backend
                .execute(BackendEffect::SealRootRead {
                    activation: row.activation,
                    sealed: read.seal_terminated(),
                })
                .await,
        )?;
    }
    let mut positive = remote
        .await
        .map_err(|_| infrastructure("node cleanup did not report"))?;
    if let Some(row) = owners.governance.cleanup_inventory() {
        let activation = row.activation;
        match row.state {
            GovernanceObligationState::Held => {
                let effect = if positive {
                    GovernanceEffect::ResolveObligation { activation }
                } else {
                    GovernanceEffect::EndRemoteTracking { activation }
                };
                govern(&owners, effect).await?;
            }
            GovernanceObligationState::Resolved => positive = true,
            GovernanceObligationState::RemoteTrackingEnded => positive = false,
            GovernanceObligationState::Absent => {}
            GovernanceObligationState::Registering | GovernanceObligationState::Settling => {
                return Err(infrastructure("governance action did not return"));
            }
        }
    }
    if let Some(row) = inventory.active {
        let activation = row.activation;
        if !row.resources_exited {
            applied(
                backend
                    .execute(BackendEffect::RecordTerminalCut {
                        activation,
                        cut,
                        remote_deadline: end,
                    })
                    .await,
            )?;
            let effect = if positive {
                BackendEffect::FinishResources { activation }
            } else {
                BackendEffect::AbandonResources { activation }
            };
            applied(backend.execute(effect).await)?;
        }
        if row.adopted && !row.dormant_retired {
            backend
                .retire_adopted_dormant_for_cleanup(activation)
                .await?;
        }
    } else if let Some(row) = inventory.preparation
        && row.dormant
    {
        backend
            .converge_dormant_for_owner_failure(row.execution)
            .await?;
    }
    Ok(())
}

pub(super) async fn finish(owners: LogicalExecutors) -> Result {
    applied(
        owners
            .backend
            .execute(BackendEffect::RetirePreparation)
            .await,
    )?;
    owners.backend.close_original_body_for_cleanup().await?;
    if owners.governance.stage_held() {
        govern(&owners, GovernanceEffect::ReleaseExecutionStage).await?;
    }
    if owners.governance.owner_state() != GovernanceOwnerState::Completed {
        govern(&owners, GovernanceEffect::CompleteWorkOwner).await?;
    }
    Ok(())
}
