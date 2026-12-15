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

//! Actual process/keyed capacity travels in original reservation partitions.
//! These wrappers contain no usage counter, limit, waiter cap or new Work.

use super::queue_input::SendKey;
use crate::{
    rpc::transport_capacity::{RpcTransportCapacity, TransportCapacityError},
    task_execution::host::custody::TransportJoinRegistration,
};
use novarocks_cluster_types::WorkerProcessId;
use novarocks_control_runtime::{obligation::ReservationObligation, transaction::RuntimeError};
use novarocks_control_runtime_core::{capacity::ReservationResources, identity::ReservationId};
use std::sync::Arc;

#[derive(Debug)]
#[allow(
    dead_code,
    reason = "Capacity refusal retains the original ledger or layout error."
)]
pub(crate) enum CapacityFailure {
    Runtime(RuntimeError),
    Layout(TransportCapacityError),
    WrongOriginalResources,
}
impl From<RuntimeError> for CapacityFailure {
    fn from(value: RuntimeError) -> Self {
        Self::Runtime(value)
    }
}
impl From<TransportCapacityError> for CapacityFailure {
    fn from(value: TransportCapacityError) -> Self {
        Self::Layout(value)
    }
}

/// The Source obtains this partition from its same bound Work before handing
/// metadata/header/report/capture storage to ExitCustody. No fresh admission
/// occurs here. A dropped active partition remains unresolved by the runtime.
struct OriginalQuota {
    parent: ReservationId,
    original: ReservationObligation,
}
impl OriginalQuota {
    fn split(
        original: &mut ReservationObligation,
        expected: &ReservationResources,
    ) -> Result<Self, CapacityFailure> {
        let current = original.resources()?;
        if current.quota != expected.quota || current.keyed != expected.keyed {
            return Err(CapacityFailure::WrongOriginalResources);
        }
        let quota = ReservationResources {
            quota: current.quota,
            keyed: current.keyed,
            owned_slots: Default::default(),
        };
        let parent = original.id();
        let original = original.split_next(&quota)?;
        Ok(Self { parent, original })
    }
    fn refund(&mut self, delta: ReservationResources) -> Result<(), CapacityFailure> {
        self.original
            .release_quota_with_keyed(&delta.quota, delta.keyed.as_ref())?;
        Ok(())
    }
}

pub(crate) struct QueueWindow {
    quota: OriginalQuota,
    layout: RpcTransportCapacity,
    backend: WorkerProcessId,
    items: usize,
    queued_bytes: usize,
}
impl QueueWindow {
    pub(crate) fn split(
        original: &mut ReservationObligation,
        layout: RpcTransportCapacity,
        backend: WorkerProcessId,
        items: usize,
        queued_bytes: usize,
    ) -> Result<Self, CapacityFailure> {
        let expected = layout.queue_resources(backend, items, queued_bytes)?;
        let quota = OriginalQuota::split(original, &expected)?;
        Ok(Self {
            quota,
            layout,
            backend,
            items,
            queued_bytes,
        })
    }
    pub(crate) fn parent_reservation(&self) -> ReservationId {
        self.quota.parent
    }
    pub(super) fn matches_batch(&self, batch: &novarocks_attempt::effect::DispatchBatch) -> bool {
        self.backend == batch.backend
            && !batch.control_progress
            && self.items == batch.operations.len()
            && self.queued_bytes == batch.queued_bytes
    }
    pub(crate) fn mark_in_flight(&mut self) -> Result<(), CapacityFailure> {
        self.quota.refund(
            self.layout
                .in_flight_release(self.backend, self.queued_bytes)?,
        )
    }
    /// Moving this object back to its Source grants no refund or exit fact.
    pub(crate) fn into_original(self) -> ReservationObligation {
        self.quota.original
    }
}

struct UnprovenQuotaReturn {
    _original: ReservationObligation,
}
/// GatedWork destroys this capture on accepted exit AND every unused path.
/// Only its financial object moves back to Source staging. No refund, finish,
/// body/capture exit or Join fact is inferred by this transfer. Source cannot
/// call it final physical return until the same actual Join/reaper cut wins.
pub(crate) struct QueueCustody {
    window: Option<QueueWindow>,
    source: TransportJoinRegistration,
}
impl QueueCustody {
    pub(super) fn try_new(
        window: QueueWindow,
        source: TransportJoinRegistration,
        keys: Arc<[SendKey]>,
    ) -> Result<Self, QueueWindow> {
        if !source.register_send(&window.quota.original, keys) {
            return Err(window);
        }
        Ok(Self {
            window: Some(window),
            source,
        })
    }
    pub(crate) fn parent_reservation(&self) -> ReservationId {
        self.window.as_ref().unwrap().parent_reservation()
    }
    pub(crate) fn matches_send(
        &self,
        source: &TransportJoinRegistration,
        keys: &Arc<[SendKey]>,
    ) -> bool {
        self.source.same_send_owner(source)
            && source.matches_send(
                self.window
                    .as_ref()
                    .expect("original queue custody")
                    .quota
                    .original
                    .id(),
                keys,
            )
    }
    pub(crate) fn mark_in_flight(&mut self) -> Result<(), CapacityFailure> {
        self.window.as_mut().unwrap().mark_in_flight()
    }
}
impl Drop for QueueCustody {
    fn drop(&mut self) {
        if let Some(window) = self.window.take()
            && let Err(original) = self.source.stage_queue(window.into_original())
        {
            std::panic::resume_unwind(Box::new(UnprovenQuotaReturn {
                _original: original,
            }));
        }
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    use crate::rpc::transport_capacity::{
        ORDINARY_QUEUE_BYTES, TARGET_FAMILY, TARGET_ORDINARY_QUEUE_BYTES, TOTAL_BYTES,
    };
    use novarocks_control_runtime::transaction::RuntimeLedger;
    use novarocks_control_runtime_core::{
        identity::Generation,
        scope::{WorkAdmission, WorkKind},
    };
    fn finish(mut original: ReservationObligation) {
        let remaining = original.resources().unwrap();
        original
            .release_quota_with_keyed(&remaining.quota, remaining.keyed.as_ref())
            .unwrap();
        original.finish().unwrap();
    }
    #[test]
    fn queue_partition_keeps_the_original_work_key_and_real_usage_through_return() {
        let layout =
            RpcTransportCapacity::from_transport(novarocks_rpc_codec::TransportBudget::DEFAULT)
                .unwrap();
        let ledger =
            RuntimeLedger::with_keyed_families(layout.process_limits(), layout.keyed_families())
                .unwrap();
        let generation = Generation::new(1).unwrap();
        let scope = ledger.open_scope_next(None, generation).unwrap();
        let backend = novarocks_cluster_types::testkit::worker_process_id();
        let (mut parent, mut metadata) = scope
            .reserve_next(
                generation,
                layout.queue_resources(backend, 1, 512).unwrap(),
                WorkKind::Business,
                WorkAdmission::External,
            )
            .unwrap()
            .bind(WorkKind::Business)
            .unwrap();
        let mut queue = QueueWindow::split(&mut metadata, layout.clone(), backend, 1, 512).unwrap();
        assert!(metadata.resources().unwrap().quota.is_empty());
        assert!(
            metadata
                .resources()
                .unwrap()
                .keyed
                .as_ref()
                .is_none_or(|quota| quota.quota.is_empty())
        );
        queue.mark_in_flight().unwrap();
        assert_eq!(ledger.used(TOTAL_BYTES), 512);
        assert_eq!(ledger.used(ORDINARY_QUEUE_BYTES), 0);
        let keyed = ledger.try_keyed_usage_snapshot().unwrap();
        assert_eq!(keyed.len(), 1);
        assert_eq!(keyed[0].family, TARGET_FAMILY);
        assert_eq!(keyed[0].key, RpcTransportCapacity::backend_key(backend));
        assert_eq!(keyed[0].used.get(TARGET_ORDINARY_QUEUE_BYTES), 0);
        let original_queue = queue.into_original();
        assert_eq!(
            ledger.used(TOTAL_BYTES),
            512,
            "returning original objects does not refund or invent exit"
        );
        parent.start().unwrap();
        parent.body_exited().unwrap();
        parent.captures_exited().unwrap();
        assert!(parent.actual_exit_ready().unwrap());
        finish(original_queue);
        finish(metadata);
        ledger.reap_scope_ready(scope.id(), 8).unwrap();
        scope.close_external().unwrap();
        ledger.remove_scope(scope.id()).unwrap();
        assert!(ledger.is_empty());
    }
}
