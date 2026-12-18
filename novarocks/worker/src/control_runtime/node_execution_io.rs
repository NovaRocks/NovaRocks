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

//! The original Context pays for M, R and their opaque resource holder before
//! any host capture. M and R have independent callback positions; withdrawing
//! a never-issued inventory is different from observing an actual host exit.

use super::{
    actors::WorkerActor,
    reported_work_admission::{dispose_unused_completion, reserve_reported_work},
};
use crate::{control_runtime_policy::StorageNeed, task_completion_set::AdmittedCompletionTransfer};
use novarocks_control_runtime::{
    actor_turn::{ActorRuntime, ActorTurnError, ReservedInputObligation, StandingInputObligation},
    obligation::{ReservationObligation, WorkObligation},
    transaction::{RuntimeError, ScopeHandle},
};
use novarocks_control_runtime_core::{
    identity::{ActorId, Generation},
    mailbox::InputClass,
    scope::WorkKind,
};

pub(crate) const NODE_EXECUTION_IO_COMPLETIONS: usize = 3;
pub(crate) const NODE_EXECUTION_IO_CALLBACKS: usize = 2;
/// One actual Task host capture is retained by the same Context through R/H;
/// physical release/forget borrow it without introducing a new Work or role.
pub(crate) const NODE_EXECUTION_EXECUTION_HOST_CAPTURES: usize = 1;
/// The first Release or Abort closes admission once. Its original callback
/// retains the prepaid capture until the real effect and Context Scope exit.
pub(crate) const NODE_EXECUTION_ADMISSION_CLOSE_CAPTURES: usize = 1;
/// Fixed capture containers, rather than one credit per Arc alias. The holder
/// keeps the actual instance, credential and retained host sources separately
/// from each call's body/report. U has not been included in this inventory.
pub(crate) const NODE_EXECUTION_IO_STORAGE: StorageNeed = StorageNeed {
    inputs: NODE_EXECUTION_IO_CALLBACKS,
    batches: NODE_EXECUTION_IO_CALLBACKS,
    effects: NODE_EXECUTION_IO_CALLBACKS
        * crate::control_runtime::actors::NodeExecutionActor::BATCH_SLOTS,
    work: NODE_EXECUTION_IO_COMPLETIONS,
    completions: NODE_EXECUTION_IO_COMPLETIONS,
    captures: NODE_EXECUTION_IO_COMPLETIONS
        + NODE_EXECUTION_EXECUTION_HOST_CAPTURES
        + NODE_EXECUTION_ADMISSION_CLOSE_CAPTURES,
    cuts: 0,
    replies: 0,
};

#[derive(Debug)]
pub(crate) enum NodeExecutionIoError {
    Runtime(RuntimeError),
    ActorTurn(ActorTurnError),
    AlreadyAdmitted,
}
impl std::fmt::Display for NodeExecutionIoError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Runtime(error) => write!(f, "NodeExecution I/O role operation failed: {error}"),
            Self::ActorTurn(error) => write!(f, "NodeExecution I/O input binding failed: {error}"),
            Self::AlreadyAdmitted => f.write_str("NodeExecution I/O roles were already admitted"),
        }
    }
}
impl std::error::Error for NodeExecutionIoError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Runtime(error) => Some(error),
            Self::ActorTurn(error) => Some(error),
            Self::AlreadyAdmitted => None,
        }
    }
}

/// These are actual original Work/report/input owners. There are no replica
/// counters, inferred physical exits or opaque fields in this pre-capture
/// inventory. Each role binds its own original header, report and capture
/// positions before either a callback or a host source can escape.
pub(crate) struct NodeExecutionIoInventory {
    completion_transfers: Vec<AdmittedCompletionTransfer>,
    inputs: Vec<StandingInputObligation<WorkerActor>>,
    permits: Vec<ReservedInputObligation<WorkerActor>>,
}
/// Single ownership transfer into the actual host-call custodian. The holder
/// has no protocol callback and therefore declares only its host observer;
/// neither M nor R can consume its physical-exit report on behalf of Core.
pub(crate) struct NodeExecutionIoParts {
    pub materialization: AdmittedCompletionTransfer,
    pub release: AdmittedCompletionTransfer,
    pub holder: AdmittedCompletionTransfer,
    pub materialization_input: StandingInputObligation<WorkerActor>,
    pub release_input: StandingInputObligation<WorkerActor>,
}
impl NodeExecutionIoInventory {
    pub(super) fn admit(
        runtime: &ActorRuntime<WorkerActor>,
        actor: ActorId,
        scope: &ScopeHandle,
        payer: &mut ReservationObligation,
        parent: &WorkObligation,
        generation: Generation,
    ) -> Result<Self, NodeExecutionIoError> {
        let mut inventory = Self {
            completion_transfers: Vec::with_capacity(NODE_EXECUTION_IO_COMPLETIONS),
            inputs: Vec::with_capacity(NODE_EXECUTION_IO_CALLBACKS),
            permits: Vec::with_capacity(NODE_EXECUTION_IO_CALLBACKS),
        };
        let result = (|| {
            for (index, kind) in [WorkKind::Business, WorkKind::Cleanup, WorkKind::Cleanup]
                .into_iter()
                .enumerate()
            {
                let callback = usize::from(index < NODE_EXECUTION_IO_CALLBACKS);
                let source_slot_storage = StorageNeed {
                    work: 1,
                    completions: 1,
                    captures: 1 + if callback == 0 {
                        NODE_EXECUTION_EXECUTION_HOST_CAPTURES
                            + NODE_EXECUTION_ADMISSION_CLOSE_CAPTURES
                    } else {
                        0
                    },
                    inputs: callback,
                    batches: callback,
                    effects: callback
                        * crate::control_runtime::actors::NodeExecutionActor::BATCH_SLOTS,
                    cuts: 0,
                    replies: 0,
                }
                .resources()
                .expect("fixed original NodeExecution IO role storage");
                inventory.completion_transfers.push(
                    reserve_reported_work(
                        scope,
                        payer,
                        parent,
                        source_slot_storage,
                        kind,
                        (index < NODE_EXECUTION_IO_CALLBACKS).then_some((scope.id(), generation)),
                    )
                    .map_err(NodeExecutionIoError::Runtime)?,
                );
            }
            for completion_transfer in inventory
                .completion_transfers
                .iter()
                .take(NODE_EXECUTION_IO_CALLBACKS)
            {
                let permit = runtime
                    .reserve_admitted_input(
                        actor,
                        actor,
                        InputClass::Control,
                        &completion_transfer.work,
                    )
                    .map_err(NodeExecutionIoError::ActorTurn)?;
                match permit.into_standing_input() {
                    Ok(input) => inventory.inputs.push(input),
                    Err((error, permit)) => {
                        inventory.permits.push(permit);
                        return Err(NodeExecutionIoError::ActorTurn(error));
                    }
                }
            }
            Ok(())
        })();
        if let Err(error) = result {
            // No source, host instance or job was captured. These exact unused
            // originals can be withdrawn; their real ready Work headers still
            // belong to the common scope reaper. Bound role positions cannot
            // be returned by discarding the still-unused payer remainder.
            inventory.withdraw_unused();
            return Err(error);
        }
        Ok(inventory)
    }

    pub(crate) fn into_parts(self) -> NodeExecutionIoParts {
        let Self {
            completion_transfers,
            inputs,
            permits,
        } = self;
        assert!(
            permits.is_empty(),
            "only complete NodeExecution IO admission transfers"
        );
        let [materialization, release, holder] = completion_transfers
            .try_into()
            .unwrap_or_else(|_| unreachable!("three original NodeExecution IO roles"));
        let [materialization_input, release_input] = inputs
            .try_into()
            .unwrap_or_else(|_| unreachable!("two original NodeExecution IO callbacks"));
        NodeExecutionIoParts {
            materialization,
            release,
            holder,
            materialization_input,
            release_input,
        }
    }

    /// This type has not handed out a call authority or captured any payload.
    /// Issued host jobs will consume a different custody type, which cannot
    /// invoke this unused-only path.
    pub(super) fn withdraw_unused(self) {
        let Self {
            completion_transfers,
            mut inputs,
            permits,
        } = self;
        for completion_transfer in completion_transfers {
            dispose_unused_completion(completion_transfer);
        }
        for input in &mut inputs {
            input
                .close_after_exit()
                .expect("original unused NodeExecution callback");
        }
        for permit in permits {
            permit
                .revoke_unused()
                .expect("original unused NodeExecution input reservation");
        }
    }
}
