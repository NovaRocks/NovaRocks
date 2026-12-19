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

//! Structural observation backing admitted against the original Source Work.

use super::{
    MetadataRetirementRefusal, ObservationBudget, ObservationError, ObservationMetadataLayout,
    ObservationMetadataObligation,
    credits::ObservationCredits,
    host_turn::OrderedObservationHost,
    source::{BoundObservationSource, ObservationMetadataAuthor},
};
use crate::control_runtime::actor::CoordinatorActor;
use novarocks_control_runtime::obligation::{
    ReservationObligation, ReservationRetirementObserver, WorkObligation,
};
use novarocks_control_runtime_core::{
    capacity::{ReservationResources, ResourceVector},
    identity::DimensionId,
};
use novarocks_scalar_types::owned_resources::layout::arc_layout;
use std::{
    alloc::Layout,
    sync::{
        Arc,
        atomic::{AtomicU8, Ordering},
    },
    task::Waker,
};

pub(crate) const OBSERVATION_BACKING_BYTES: DimensionId = DimensionId::new(13).unwrap();

pub(in crate::task_execution::host) fn arc<T>() -> Result<Layout, ObservationError> {
    arc_layout(Layout::new::<T>()).map_err(|_| ObservationError::Budget)
}

pub(in crate::task_execution::host) fn array<T>(len: usize) -> Result<usize, ObservationError> {
    Layout::array::<T>(len)
        .map(|layout| layout.size())
        .map_err(|_| ObservationError::Budget)
}

pub(in crate::task_execution::host) fn sum<const N: usize>(
    parts: [usize; N],
) -> Result<usize, ObservationError> {
    parts
        .into_iter()
        .try_fold(0usize, |total, bytes| total.checked_add(bytes))
        .ok_or(ObservationError::Budget)
}

pub(in crate::task_execution::host) fn tree<K, V>(
    entries: usize,
) -> Result<usize, ObservationError> {
    array::<(K, V)>(entries)
}

pub(crate) struct ObservationBackingQuote {
    layout: ObservationMetadataLayout,
    node_execution_count: usize,
    quota: ResourceVector,
}

impl ObservationBackingQuote {
    pub(crate) fn new(
        budget: ObservationBudget,
        node_execution_count: usize,
    ) -> Result<Self, ObservationError> {
        let layout = ObservationMetadataLayout::for_actor::<CoordinatorActor>(budget)?;
        let bytes = sum([
            layout.writer_bytes()?,
            ObservationCredits::backing_bytes(budget.total_positions, node_execution_count)?,
            BoundObservationSource::backing_bytes(node_execution_count)?,
            OrderedObservationHost::backing_bytes(node_execution_count)?,
            crate::task_execution::host::transport::AttemptSubscriptions::backing_bytes(
                budget.total_positions,
                node_execution_count,
            )?,
            crate::task_execution::host::transport::TransportReleases::backing_bytes()?,
            crate::task_execution::host::failure_residual::FailureResidualReceiveObligation::backing_bytes()?,
            crate::query_execution::backend_execution_adapter::AttemptSourceOriginalsObligation::backing_bytes(),
            arc::<PaidObservationMetadata>()?.size(),
            arc::<BackingCharge>()?.size(),
            Layout::new::<ObservationBackingPin>().size(),
        ])?;
        let quota = ResourceVector::new([(
            OBSERVATION_BACKING_BYTES,
            u64::try_from(bytes).map_err(|_| ObservationError::Budget)?,
        )])
        .map_err(|_| ObservationError::Budget)?;
        Ok(Self {
            layout,
            node_execution_count,
            quota,
        })
    }

    pub(crate) fn quota(&self) -> &ResourceVector {
        &self.quota
    }

    #[cfg(test)]
    pub(crate) fn process_limit(
        budget: ObservationBudget,
        scopes: std::num::NonZeroUsize,
    ) -> Result<ResourceVector, ObservationError> {
        let per_source = Self::new(budget, scopes.get())?;
        let bytes = per_source
            .quota
            .get(OBSERVATION_BACKING_BYTES)
            .checked_mul(u64::try_from(scopes.get()).map_err(|_| ObservationError::Budget)?)
            .ok_or(ObservationError::Budget)?;
        ResourceVector::new([(OBSERVATION_BACKING_BYTES, bytes)])
            .map_err(|_| ObservationError::Budget)
    }
}

const UNPUBLISHED: u8 = 0;
const RETAINED: u8 = 1;
const EXITED: u8 = 2;

struct BackingCharge {
    reservation: ReservationObligation,
    quota: ResourceVector,
    phase: AtomicU8,
    wake: Waker,
}

impl BackingCharge {
    fn mark_exited(&self, expected: u8) {
        self.phase
            .compare_exchange(expected, EXITED, Ordering::AcqRel, Ordering::Acquire)
            .expect("only the original observation owner proves exit");
    }
}

impl Drop for BackingCharge {
    fn drop(&mut self) {
        if *self.phase.get_mut() != EXITED {
            // A lost proof keeps the original reservation unresolved.
            return;
        }
        if let Err(error) = self
            .reservation
            .release_quota(&self.quota)
            .and_then(|()| self.reservation.finish())
        {
            // The active reservation records the unresolved row on Drop.
            tracing::error!(?error, "retire original observation backing");
        } else {
            self.wake.wake_by_ref();
        }
    }
}

/// Keep this after the actual backing in every holder. The last holder
/// releases the one prepaid partition after the explicit Source exit.
#[derive(Clone)]
pub(crate) struct ObservationBackingPin(Arc<BackingCharge>);

impl ObservationBackingPin {
    pub(crate) fn exit(&self) -> ReservationRetirementObserver {
        self.0.reservation.retirement_observer()
    }
}

impl ObservationMetadataObligation for ObservationBackingPin {
    fn backing_pin(&self) -> Option<Self> {
        Some(self.clone())
    }

    fn retire_after_exit(self: Box<Self>) -> Result<(), MetadataRetirementRefusal> {
        self.0.mark_exited(RETAINED);
        Ok(())
    }
}

pub(crate) struct PaidObservationMetadata {
    layout: ObservationMetadataLayout,
    node_execution_count: usize,
    backing: ObservationBackingPin,
}

impl PaidObservationMetadata {
    pub(crate) fn take_from(
        quote: ObservationBackingQuote,
        work: &WorkObligation,
        positions: &mut ReservationObligation,
        progress: Waker,
    ) -> Result<Arc<Self>, ObservationError> {
        if !positions.belongs_to_bound_work(work.scope(), work.id()) {
            return Err(ObservationError::Budget);
        }
        let reservation = positions
            .split_next(&ReservationResources::new(
                quote.quota.clone(),
                Default::default(),
            ))
            .map_err(|error| ObservationError::Runtime(error.into()))?;
        Ok(Arc::new(Self {
            layout: quote.layout,
            node_execution_count: quote.node_execution_count,
            backing: ObservationBackingPin(Arc::new(BackingCharge {
                reservation,
                quota: quote.quota,
                phase: AtomicU8::new(UNPUBLISHED),
                wake: progress,
            })),
        }))
    }

    pub(crate) fn pin(&self) -> ObservationBackingPin {
        self.backing.clone()
    }

    pub(crate) fn retire_unpublished(&self) {
        self.backing.0.mark_exited(UNPUBLISHED);
    }
}

impl ObservationMetadataAuthor for PaidObservationMetadata {
    fn retain(
        &self,
        required: ObservationMetadataLayout,
        node_execution_count: usize,
    ) -> Result<Box<dyn ObservationMetadataObligation>, ObservationError> {
        if self.layout != required || self.node_execution_count != node_execution_count {
            return Err(ObservationError::Budget);
        }
        self.backing
            .0
            .phase
            .compare_exchange(UNPUBLISHED, RETAINED, Ordering::AcqRel, Ordering::Acquire)
            .map_err(|_| ObservationError::Busy)?;
        Ok(Box::new(self.backing.clone()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use novarocks_control_runtime::transaction::RuntimeLedger;
    use novarocks_control_runtime_core::{
        identity::Generation,
        scope::{WorkAdmission, WorkKind},
    };

    #[test]
    fn dropping_the_exit_proof_leaves_the_original_backing_charge_unresolved() {
        let quote = ObservationBackingQuote::new(ObservationBudget::for_task_attempt(), 1).unwrap();
        let bytes = quote.quota().get(OBSERVATION_BACKING_BYTES);
        let layout = quote.layout;
        let ledger = RuntimeLedger::new(quote.quota().clone());
        let generation = Generation::new(1).unwrap();
        let scope = ledger.open_scope_next(None, generation).unwrap();
        let (mut work, mut reservation) = scope
            .reserve_next(
                generation,
                ReservationResources::for_work(quote.quota().clone()),
                WorkKind::Settlement,
                WorkAdmission::External,
            )
            .unwrap()
            .bind(WorkKind::Settlement)
            .unwrap();
        work.start().unwrap();
        let metadata = PaidObservationMetadata::take_from(
            quote,
            &work,
            &mut reservation,
            Waker::noop().clone(),
        )
        .unwrap();
        let proof = metadata.retain(layout, 1).unwrap();
        let alias = proof.backing_pin().unwrap();
        drop((metadata, proof, alias));
        assert_eq!(
            ledger
                .try_capacity_dimensions([OBSERVATION_BACKING_BYTES])
                .unwrap()
                .unwrap()
                .used,
            [bytes]
        );
        work.body_exited().unwrap();
        work.captures_exited().unwrap();
        reservation.finish().unwrap();
        scope.close_external().unwrap();
        assert!(!scope.join_ready().unwrap());
    }
}
