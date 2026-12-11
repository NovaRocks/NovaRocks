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

//! The FE process owns one common actor carrier. P10a adds the real attempt
//! variant; protocol state remains pure and rich objects stay in host Sources.

use super::transport_withdrawal::AttemptEffectEnvelope;
use crate::task_execution::host::adapter::{AttemptActor, AttemptNotice, descriptor};
use crate::task_execution::host::startup::StartupInput;
use novarocks_attempt::{config::DispatchLane, input::AttemptInput, start::PayloadRef};
use novarocks_cluster_types::WorkerProcessId;
use novarocks_control_runtime::{
    actor::{Actor, ActorStep},
    actor_turn::Clock,
};
use novarocks_control_runtime_core::{
    effect::EffectKind,
    identity::{Generation, InputId, ScopeId, Tick},
    mailbox::InputEnvelope,
};
use novarocks_coordination_types::MonotonicClock;
use novarocks_execution_types::ParticipationRef;
use std::{num::NonZeroU64, sync::Arc};

pub(crate) struct CoordinatorClock(pub(crate) Arc<dyn MonotonicClock>);
impl Clock for CoordinatorClock {
    fn now(&self) -> Tick {
        // The runtime's existing ProcessClock uses the same saturating u64-ns
        // representation. Keep the caller's original FE timeline origin.
        Tick(u64::try_from(self.0.now().since_origin().as_nanos()).unwrap_or(u64::MAX))
    }
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum CoordinatorActorKind {
    Attempt,
    Logical,
    #[cfg(test)]
    Test,
}
pub(crate) enum CoordinatorActor {
    Attempt(Box<AttemptActor>),
    Logical(Box<super::logical::adapter::LogicalActor>),
    #[cfg(test)]
    Test(Box<dyn TestActor>),
}
#[derive(Clone, Debug)]
pub(crate) enum CoordinatorInput {
    Timer,
    AttemptStartup(StartupInput),
    AttemptInfrastructureFailed,
    CapacityReleased,
    Membership(super::membership::MembershipUpdate),
    Attempt(Box<AttemptInput>),
    Logical(Box<novarocks_logical_execution::input::LogicalInput>),
    LogicalInfrastructureFailed,
    LogicalHostSettled,
    #[cfg(test)]
    Test(u64),
}
#[derive(Clone, Debug)]
pub(crate) enum CoordinatorEffect {
    // The host peeks and indexes this same immutable effect without cloning
    // a batch's operation list or publication rows.
    Attempt(Arc<AttemptEffectEnvelope>),
    AttemptNotice(Arc<AttemptNotice>),
    AttemptRootControlProcessed(InputId),
    Logical(Arc<super::logical::adapter::LogicalEffectEnvelope>),
    #[allow(
        dead_code,
        reason = "The owner failure action retains the exact failed input and its original scope identity."
    )]
    OwnerFailed {
        scope: ScopeId,
        generation: Generation,
        failed_input: InputEnvelope,
    },
    #[cfg(test)]
    Test {
        value: u64,
    },
}
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub(crate) enum CoordinatorLaneKey {
    Send {
        target: WorkerProcessId,
        lane: DispatchLane,
        control_progress: bool,
    },
    Subscription {
        participation: ParticipationRef,
        generation: NonZeroU64,
    },
    Pump(PayloadRef),
    Publication,
    Logical(CoordinatorLogicalLaneKey),
    #[cfg(test)]
    Test(u64),
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub(crate) enum CoordinatorLogicalLaneKey {
    Attempt(u64, novarocks_execution_types::QueryExecutionId, u64),
    Backend,
    Relay(u64, novarocks_execution_types::QueryExecutionId, u64),
    Consumer,
    Governance,
    Diagnostics,
}
impl From<novarocks_logical_execution::effect::LogicalLane> for CoordinatorLogicalLaneKey {
    fn from(lane: novarocks_logical_execution::effect::LogicalLane) -> Self {
        use novarocks_logical_execution::effect::LogicalLane;
        match lane {
            LogicalLane::Attempt(a) => {
                Self::Attempt(a.actor().get(), a.execution(), a.generation())
            }
            LogicalLane::Backend => Self::Backend,
            LogicalLane::Relay(a) => Self::Relay(a.actor().get(), a.execution(), a.generation()),
            LogicalLane::Consumer => Self::Consumer,
            LogicalLane::Governance => Self::Governance,
            LogicalLane::Diagnostics => Self::Diagnostics,
        }
    }
}
#[cfg(test)]
impl CoordinatorActor {
    pub(crate) fn kind(&self) -> CoordinatorActorKind {
        match self {
            Self::Attempt(_) => CoordinatorActorKind::Attempt,
            Self::Logical(_) => CoordinatorActorKind::Logical,
            #[cfg(test)]
            Self::Test(_) => CoordinatorActorKind::Test,
        }
    }
}
impl Actor for CoordinatorActor {
    type Input = CoordinatorInput;
    type Effect = CoordinatorEffect;
    fn timer_input(_: Tick) -> CoordinatorInput {
        CoordinatorInput::Timer
    }
    fn handle(
        &mut self,
        now: Tick,
        input: InputEnvelope,
        value: CoordinatorInput,
        step: &mut ActorStep<'_, CoordinatorEffect>,
    ) {
        match self {
            Self::Attempt(actor) => actor.handle(now, input, value, step),
            Self::Logical(actor) => actor.handle(now, input, value, step),
            #[cfg(test)]
            Self::Test(actor) => actor.handle(now, input, value, step),
        }
    }
    fn next_deadline(&self) -> Option<Tick> {
        match self {
            Self::Attempt(actor) => actor.next_deadline(),
            Self::Logical(actor) => actor.next_deadline(),
            #[cfg(test)]
            Self::Test(actor) => actor.next_deadline(),
        }
    }
    fn owner_failed(
        scope: ScopeId,
        generation: Generation,
        input: InputEnvelope,
        step: &mut ActorStep<'_, CoordinatorEffect>,
    ) {
        if let Some(work) = step.failure_work() {
            step.effect(
                descriptor(1, work, EffectKind::Cleanup),
                CoordinatorEffect::OwnerFailed {
                    scope,
                    generation,
                    failed_input: input,
                },
            )
            .unwrap();
        }
    }
}
#[cfg(test)]
pub(crate) trait TestActor: Send + 'static {
    fn handle(
        &mut self,
        now: Tick,
        input: InputEnvelope,
        value: CoordinatorInput,
        step: &mut ActorStep<'_, CoordinatorEffect>,
    );
    fn next_deadline(&self) -> Option<Tick> {
        None
    }
}
