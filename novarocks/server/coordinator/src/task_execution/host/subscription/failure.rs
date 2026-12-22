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

//! Original failure custody for one admitted covered subscription generation.

use super::backend_io::FailureKind;
use super::{
    BackendSubscriptionFailure, BackendSubscriptionFailureCustody, ObservationError, StreamKey,
    SubscriptionFailureCustody,
};
use crate::{
    rpc::task_transport::wire::CoveredEventValidationError,
    task_execution::error::{NodeExecutionObservationFailure, TaskExecutionError},
};
use novarocks_attempt::{
    failure::{AttemptFailureSite, HostFailureKind, HostFailureRef, HostProjectedFailure},
    input::{ObservationFailure, ObservationFailureKind},
};
use novarocks_coordination_types::{AttemptActionId, AttemptFailureClass};
use novarocks_query::execution_error::ExecutionFailureInput;
use novarocks_rpc_codec::ProtocolError;
use novarocks_scalar_types::owned_resources::layout::{LayoutResourceError, arc_layout};
use std::{
    alloc::Layout,
    fmt,
    num::NonZeroU64,
    sync::{Arc, Mutex},
};

#[derive(Debug)]
enum SubscriptionError {
    Rpc(BackendSubscriptionFailure),
    Decode(ProtocolError),
    Validate(CoveredEventValidationError),
    Ingress(ObservationError),
}

impl SubscriptionError {
    fn kind(&self) -> ObservationFailureKind {
        use ObservationFailureKind as Kind;
        match self {
            Self::Rpc(original) => original.kind(),
            Self::Validate(CoveredEventValidationError::ProcessMismatch) => Kind::ProcessMismatch,
            Self::Validate(CoveredEventValidationError::QueryMismatch) => Kind::QueryMismatch,
            Self::Decode(_)
            | Self::Validate(CoveredEventValidationError::Protocol(_))
            | Self::Ingress(_) => Kind::ProtocolViolation,
        }
    }

    fn observation_state(&self, kind: ObservationFailureKind) -> NodeExecutionObservationFailure {
        use NodeExecutionObservationFailure::{IdentityViolation, Transport};
        match kind {
            ObservationFailureKind::ProcessMismatch => IdentityViolation("process_mismatch"),
            ObservationFailureKind::QueryMismatch => IdentityViolation("query_mismatch"),
            ObservationFailureKind::ProtocolViolation
                if matches!(
                    self,
                    Self::Rpc(BackendSubscriptionFailure::WrongClient { .. })
                ) =>
            {
                IdentityViolation("process_mismatch")
            }
            ObservationFailureKind::ProtocolViolation | ObservationFailureKind::RpcRejected => {
                Transport("rejected")
            }
            // Core owns the reconnect streak and selects any eventual backend
            // loss. One transport error supplies only its observation evidence.
            ObservationFailureKind::RecoverableTransport { .. } => Transport("resubscribing"),
        }
    }
}

/// Carries the original error, including Rpc opening/reading and codec
/// context, from its generation to the terminal or disposal custodian.
#[derive(Debug)]
pub(crate) struct OriginalSubscriptionFailure {
    key: StreamKey,
    original: SubscriptionError,
    state: NodeExecutionObservationFailure,
}

impl OriginalSubscriptionFailure {
    pub(crate) fn preparation_input(&self) -> ExecutionFailureInput {
        TaskExecutionError::NodeExecutionUnobservable {
            backend: self.key.node_execution.worker_process_id(),
            state: self.state,
        }
        .preparation_input()
    }
}

impl fmt::Display for OriginalSubscriptionFailure {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "Rpc covered subscription generation {} failed",
            self.key.generation
        )
    }
}

impl std::error::Error for OriginalSubscriptionFailure {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match &self.original {
            SubscriptionError::Rpc(
                BackendSubscriptionFailure::ForeignProcess(status)
                | BackendSubscriptionFailure::Open(status)
                | BackendSubscriptionFailure::Read(status),
            ) => Some(status.original()),
            SubscriptionError::Decode(error) => Some(error),
            SubscriptionError::Rpc(BackendSubscriptionFailure::Channel(error)) => Some(error),
            SubscriptionError::Ingress(error) => Some(error),
            SubscriptionError::Rpc(BackendSubscriptionFailure::WrongClient { .. })
            | SubscriptionError::Validate(_) => None,
        }
    }
}

#[expect(
    clippy::large_enum_variant,
    reason = "The subscription work already prepays this exact one-shot failure slot."
)]
enum Slot {
    Unreported,
    Retained(OriginalSubscriptionFailure),
    #[cfg(test)]
    Transferred,
}

/// The original Open effect prepays one fixed slot. The job writes its one
/// terminal error before publishing the compact observation, and the Source
/// keeps the other reference until selection or retirement.
pub(crate) struct SubscriptionFailureRecord {
    key: StreamKey,
    reference: HostFailureRef,
    slot: Mutex<Slot>,
}

impl SubscriptionFailureRecord {
    pub(crate) fn new(open: AttemptActionId, key: StreamKey) -> Arc<Self> {
        Arc::new(Self {
            key,
            reference: HostFailureRef(NonZeroU64::new(open.get()).expect("nonzero Open effect")),
            slot: Mutex::new(Slot::Unreported),
        })
    }

    pub(crate) fn layout() -> Result<Layout, LayoutResourceError> {
        arc_layout(Layout::new::<Self>())
    }

    pub(crate) const fn reference(&self) -> HostFailureRef {
        self.reference
    }

    pub(crate) fn project(&self, reference: HostFailureRef) -> Option<ExecutionFailureInput> {
        if reference != self.reference {
            return None;
        }
        match &*self.slot.lock().unwrap() {
            Slot::Retained(original) => Some(original.preparation_input()),
            _ => None,
        }
    }

    pub(crate) fn is_terminal_candidate(&self) -> bool {
        matches!(&*self.slot.lock().unwrap(), Slot::Retained(original)
            if !matches!(original.original.kind(), ObservationFailureKind::RecoverableTransport { .. }))
    }

    #[cfg(test)]
    pub(crate) fn take(&self, reference: HostFailureRef) -> Option<OriginalSubscriptionFailure> {
        if reference != self.reference {
            return None;
        }
        let mut slot = self.slot.lock().unwrap();
        if !matches!(*slot, Slot::Retained(_)) {
            return None;
        }
        let Slot::Retained(original) = std::mem::replace(&mut *slot, Slot::Transferred) else {
            unreachable!("the original slot is retained");
        };
        Some(original)
    }

    fn retain(&self, key: StreamKey, original: SubscriptionError) -> ObservationFailure {
        assert_eq!(key, self.key, "the Open effect owns exactly this stream");
        let kind = original.kind();
        let state = original.observation_state(kind);
        // Match the existing NodeExecutionUnobservable projection without
        // allocating its safe detail on the I/O job.
        let class = match state {
            NodeExecutionObservationFailure::IdentityViolation(_) => {
                AttemptFailureClass::ContractViolation
            }
            NodeExecutionObservationFailure::Transport(_) => AttemptFailureClass::ExecutionFailure,
            #[cfg(test)]
            NodeExecutionObservationFailure::ConnectionLost => unreachable!("Core owns exhaustion"),
        };
        let mut slot = self.slot.lock().unwrap();
        assert!(
            matches!(*slot, Slot::Unreported),
            "one terminal error per Open effect"
        );
        *slot = Slot::Retained(OriginalSubscriptionFailure {
            key,
            original,
            state,
        });
        ObservationFailure {
            kind,
            cause: HostProjectedFailure {
                original: self.reference,
                kind: HostFailureKind::RpcTransport,
                class,
                site: AttemptFailureSite::NodeExecution(key.node_execution),
            },
        }
    }
}

impl SubscriptionFailureCustody for SubscriptionFailureRecord {
    fn malformed(&self, key: StreamKey, original: ProtocolError) -> ObservationFailure {
        self.retain(key, SubscriptionError::Decode(original))
    }

    fn ingress_rejected(&self, key: StreamKey, original: ObservationError) -> ObservationFailure {
        self.retain(key, SubscriptionError::Ingress(original))
    }

    fn conflicting(
        &self,
        key: StreamKey,
        original: CoveredEventValidationError,
    ) -> ObservationFailure {
        self.retain(key, SubscriptionError::Validate(original))
    }
}

impl BackendSubscriptionFailureCustody for SubscriptionFailureRecord {
    fn retain_backend_failure(
        &self,
        key: StreamKey,
        original: BackendSubscriptionFailure,
    ) -> HostProjectedFailure {
        self.retain(key, SubscriptionError::Rpc(original)).cause
    }
}
