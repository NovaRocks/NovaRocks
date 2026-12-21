// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

//! Publication from the original supervisor Work after attempt Core failure.

use super::failure_lifecycle::FailureLifecycle;
use crate::control_runtime::actor::{CoordinatorActor, CoordinatorEffect};
use novarocks_control_runtime::{
    actor_turn::{ActorRegistration, ActorRuntime, ActorTurnError, EffectTicket},
    transaction::ScopeHandle,
};
use novarocks_coordination_types::{AttemptActionId, AttemptActivationIdentity};
use std::{
    num::NonZeroU64,
    sync::{Arc, OnceLock},
};

/// The original registration binds its final endpoints once, before Core Run.
pub(crate) struct FailurePublications {
    registration: ActorRegistration,
    activation: AttemptActivationIdentity,
    ports: OnceLock<Arc<super::port::AttemptPortEndpoints>>,
}
impl FailurePublications {
    pub(crate) fn bind_ports(&self, original: Arc<super::port::AttemptPortEndpoints>) {
        assert!(original.attempt().same_registration(&self.registration));
        assert_eq!(original.activation(), self.activation);
        assert!(
            self.ports.set(original).is_ok(),
            "one original failed-owner port binding"
        );
    }
    #[cfg(test)]
    pub(crate) fn matches(
        &self,
        registration: &ActorRegistration,
        activation: AttemptActivationIdentity,
    ) -> bool {
        self.registration.same_registration(registration) && self.activation == activation
    }
    pub(crate) fn new(
        registration: ActorRegistration,
        activation: AttemptActivationIdentity,
        scope: &ScopeHandle,
    ) -> Self {
        assert!(registration.matches_scope(scope));
        Self {
            registration,
            activation,
            ports: OnceLock::new(),
        }
    }
}

/// Original immutable Source custody transferred with the supervisor ticket.
#[must_use]
pub(crate) struct FailureContext {
    pub(crate) lifecycle: FailureLifecycle,
    pub(crate) publications: Arc<FailurePublications>,
}

#[derive(Debug)]
pub(crate) enum FailurePublicationError {
    Runtime(ActorTurnError),
    Port(super::port::facts::FactPublishRefusal),
}
impl std::fmt::Display for FailurePublicationError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Runtime(error) => write!(
                f,
                "original failed-attempt fact publication was refused: {error}"
            ),
            Self::Port(original) => write!(
                f,
                "original failed-attempt fact publication was refused: {:?}",
                original.error
            ),
        }
    }
}
impl std::error::Error for FailurePublicationError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Runtime(error) => Some(error),
            Self::Port(_) => None,
        }
    }
}

impl FailurePublications {
    pub(crate) fn remote_deadline(&self) -> Option<novarocks_coordination_types::MonotonicInstant> {
        self.ports.get()?.remote_deadline()
    }

    /// The same running failure Work keeps its unique session across actual
    /// credit waits. Root ACKs remain in their original Source jobs; this
    /// failure path never manufactures another Seal or terminal decision.
    pub(crate) async fn publish_original(
        &self,
        runtime: &ActorRuntime<CoordinatorActor>,
        ticket: &EffectTicket<CoordinatorEffect>,
        unresolved_actions: Box<[AttemptActionId]>,
        unknown_node_executions: Box<[novarocks_execution_types::NodeExecutionRef]>,
        reports: Vec<super::failure_lifecycle::CloseReports>,
        finished: tokio::sync::oneshot::Receiver<()>,
    ) -> (
        Result<(), Arc<FailurePublicationError>>,
        Option<Result<(), Arc<super::publication::PublicationError>>>,
    ) {
        let Some(ports) = self.ports.get() else {
            return (
                Err(Arc::new(FailurePublicationError::Runtime(
                    ActorTurnError::PublicationTargetMismatch,
                ))),
                None,
            );
        };
        let mut session = match runtime.claim_failure_publication(ticket) {
            Ok(session) => session,
            Err(error) => return (Err(Arc::new(FailurePublicationError::Runtime(error))), None),
        };
        let message = novarocks_coordination_types::logical_port::AttemptToLogical {
            activation: ports.activation(),
            action: AttemptActionId::new(NonZeroU64::new(ticket.descriptor.id.get()).unwrap()),
            body: novarocks_coordination_types::logical_port::AttemptToLogicalBody::AttemptLost {
                failure: novarocks_coordination_types::ExecutionFailure::from_input(
                    novarocks_attempt::port_projection::owner_failure(),
                ),
                unknown_node_executions,
                unresolved_actions,
            },
        };
        let activation = message.activation;
        let action = message.action;
        if let Err(original) = ports
            .facts
            .publish_supervisor(runtime, &mut session, message)
            .await
        {
            return (Err(Arc::new(FailurePublicationError::Port(original))), None);
        }
        // Loss must be visible immediately. The same paid position then
        // reports decisions independently of slow transport retirement.
        if let Some(end) = reports.iter().map(|r| r.deadline()).max() {
            let _ = tokio::time::timeout_at(end, finished).await;
        }
        let confirmed = reports
            .into_iter()
            .filter_map(|r| r.confirmed().map(|closure| (r.node, closure)))
            .collect();
        let settled=novarocks_coordination_types::logical_port::AttemptToLogical {
            activation,action,
            body:novarocks_coordination_types::logical_port::AttemptToLogicalBody::SupervisorSettled{confirmed},
        };
        let result = ports
            .facts
            .publish_supervisor(runtime, &mut session, settled)
            .await
            .map_err(|original| Arc::new(FailurePublicationError::Port(original)));
        (result, None)
    }
}
