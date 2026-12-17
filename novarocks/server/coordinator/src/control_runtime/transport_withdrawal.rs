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

use novarocks_attempt::effect::{AttemptEffect, EffectBody};
use novarocks_attempt::port_output::AttemptToLogicalBody;
use novarocks_control_runtime::exit_work::HandoffCell;
use novarocks_coordination_types::AttemptActionId;
#[cfg(test)]
mod tests;

use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex, OnceLock, Weak},
};

/// Carries the committed passive effect and, for transport, the one cell
/// that arbitrates withdrawal against the actual executor start.
pub(crate) struct AttemptEffectEnvelope {
    pub(crate) protocol: AttemptEffect,
    handoff: Option<Arc<HandoffCell>>,
    routes: OnceLock<Weak<TransportWithdrawalRoutes>>,
}
impl AttemptEffectEnvelope {
    pub(crate) fn new(protocol: AttemptEffect) -> Arc<Self> {
        let handoff = matches!(
            protocol.body,
            EffectBody::SendBatch { .. } | EffectBody::AdmitQueuedInput { .. }
        )
        .then(|| Arc::new(HandoffCell::new()));
        Arc::new(Self {
            protocol,
            handoff,
            routes: OnceLock::new(),
        })
    }

    pub(crate) fn handoff(&self) -> Option<&Arc<HandoffCell>> {
        self.handoff.as_ref()
    }

    pub(super) fn handoff_for_dispatch(&self, stopped_business: bool) -> Option<Arc<HandoffCell>> {
        let cell = self.handoff()?;
        if stopped_business {
            // The admission or its committed ordinary batch can share the
            // timer input needed to drive Stop. Withdraw the original cell
            // here so that its unused teardown can retire that same input.
            // Control batches are Settlement and never enter this branch.
            cell.withdraw();
        }
        Some(cell.clone())
    }

    pub(crate) fn is_attempt_port(&self) -> bool {
        matches!(
            self.protocol.body,
            EffectBody::Port(_) | EffectBody::EstablishAuthorization { .. }
        )
    }

    /// A ready control operation still has a real result and Join. Neither
    /// is a user of the ordinary transport window.
    pub(crate) fn independent_transport(&self) -> bool {
        match &self.protocol.body {
            EffectBody::SendBatch { batch, .. } => batch.control_progress,
            EffectBody::AdmitQueuedInput { operation, .. } => operation.requires_control_progress(),
            EffectBody::OpenSubscription(_)
            | EffectBody::CloseSubscription { .. }
            | EffectBody::ConfirmReadState { .. }
            | EffectBody::ReadDynamicFilters { .. }
            | EffectBody::CollectDiagnostics { .. }
            | EffectBody::DisposeDiagnosticInfo { .. }
            | EffectBody::StartPump {
                kind: novarocks_attempt::effect::PumpKind::DynamicFilters,
                ..
            }
            | EffectBody::StopPump { .. } => true,
            _ => false,
        }
    }

    pub(crate) fn uses_join_custody(&self) -> bool {
        self.handoff.is_some()
            || self.is_attempt_port()
            || self.is_process_call()
            || self.is_publication_call()
            || self.is_transport_release()
            || self.is_read_confirmation()
            || self.is_subscription_open()
            || self.is_subscription_control()
            || self.is_pump_call()
    }

    /// StopPump names a frozen payload, so the exact bound Source selects
    /// its executor after the host's conservative Join-capacity check.
    pub(crate) fn is_pump_call(&self) -> bool {
        matches!(
            self.protocol.body,
            EffectBody::StartPump { .. }
                | EffectBody::StopPump { .. }
                | EffectBody::PumpSplitProgress { .. }
                | EffectBody::PumpUpdateAdmitted { .. }
                | EffectBody::PumpOperationReleased { .. }
                | EffectBody::PumpOperationSettled { .. }
                | EffectBody::ReadDynamicFilters { .. }
                | EffectBody::AdmitDynamicFilterFeedback { .. }
                | EffectBody::CollectDiagnostics { .. }
                | EffectBody::DisposeDiagnosticInfo { .. }
        )
    }

    pub(crate) fn is_subscription_open(&self) -> bool {
        matches!(self.protocol.body, EffectBody::OpenSubscription(_))
    }

    pub(crate) fn is_subscription_control(&self) -> bool {
        matches!(self.protocol.body, EffectBody::CloseSubscription { .. })
    }

    pub(crate) fn is_read_confirmation(&self) -> bool {
        matches!(self.protocol.body, EffectBody::ConfirmReadState { .. })
    }

    pub(crate) fn is_transport_release(&self) -> bool {
        matches!(
            self.protocol.body,
            EffectBody::ReleaseQueuedInput { .. } | EffectBody::ReleaseCreationPayload { .. }
        )
    }

    pub(crate) fn is_process_call(&self) -> bool {
        matches!(self.protocol.body, EffectBody::ObserveProcess { .. })
    }

    pub(crate) fn is_root_control_reply(&self) -> bool {
        matches!(&self.protocol.body, EffectBody::Port(port)
            if matches!(port.body, AttemptToLogicalBody::SealResult { .. } | AttemptToLogicalBody::TerminalControlResult { .. }))
    }

    pub(crate) fn is_publication_call(&self) -> bool {
        matches!(
            self.protocol.body,
            EffectBody::Publish(_)
                | EffectBody::Port(novarocks_attempt::port_output::AttemptToLogical {
                    body: novarocks_attempt::port_output::AttemptToLogicalBody::RootStatus(_),
                    ..
                })
        ) || self.is_root_control_reply()
    }

    pub(crate) fn retire_handoff(&self) {
        if let Some(routes) = self.routes.get().and_then(Weak::upgrade) {
            let mut originals = routes.originals.lock().unwrap_or_else(|e| e.into_inner());
            if originals
                .get(&self.protocol.id)
                .is_some_and(|original| std::ptr::eq(original.as_ptr(), self))
            {
                originals.remove(&self.protocol.id);
            }
        }
    }
}
impl std::fmt::Debug for AttemptEffectEnvelope {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.protocol.fmt(f)
    }
}
impl Drop for AttemptEffectEnvelope {
    fn drop(&mut self) {
        self.retire_handoff();
    }
}

/// One entry per live original committed transport effect. Runtime metadata
/// retains it while pending; the original Join/result owner retains it after
/// handoff. The index itself owns no captures, permits or operation payloads.
#[derive(Default)]
pub(crate) struct TransportWithdrawalRoutes {
    originals: Mutex<BTreeMap<AttemptActionId, Weak<AttemptEffectEnvelope>>>,
}
impl TransportWithdrawalRoutes {
    pub(crate) fn index(self: &Arc<Self>, original: &Arc<AttemptEffectEnvelope>) {
        if original.handoff.is_none() {
            return;
        }
        let owner = original.routes.get_or_init(|| Arc::downgrade(self));
        assert!(
            owner.ptr_eq(&Arc::downgrade(self)),
            "same original attempt host"
        );
        let mut originals = self.originals.lock().unwrap_or_else(|e| e.into_inner());
        let weak = Arc::downgrade(original);
        let indexed = originals
            .entry(original.protocol.id)
            .or_insert_with(|| weak.clone());
        assert!(
            indexed.ptr_eq(&weak),
            "one original transport effect per id"
        );
    }

    pub(crate) fn withdraw(&self, id: AttemptActionId) {
        let original = self
            .originals
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(&id)
            .and_then(Weak::upgrade);
        if let Some(original) = original {
            original
                .handoff()
                .expect("indexed transport effect")
                .withdraw();
        }
    }
}
