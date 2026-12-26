//! Places one logical execution in a single synchronous job.
//!
//! The job captures one topology snapshot, derives the schedule from it and
//! binds the Task manifest to the same workers. It owns every local material
//! until it returns. When its waiter has left, the materials are released on
//! the job's own thread.
//!
//! Design: ADR-0392 (docs/adr/ADR-0392-wait-for-workers-before-planning-and-own-each-execution-from-acceptance.md).

use novarocks_cluster_types::CoordinatorProcessId;
use novarocks_coordination_types::QueryExecutionError;

use super::execution_task::{backend_prepare_error, contract_error};
use super::original_exit::OriginalBackendPreparation;
use novarocks_coordination::{AttemptSchedule, build_attempt_schedule_with_catalogs};

/// The local preparation body, closed in its declared order wherever it ends.
pub(super) struct PlacementMaterials(OriginalBackendPreparation);

impl PlacementMaterials {
    pub(super) fn new(body: OriginalBackendPreparation) -> Self {
        Self(body)
    }

    pub(super) fn into_body(mut self) -> OriginalBackendPreparation {
        std::mem::take(&mut self.0)
    }
}

impl Drop for PlacementMaterials {
    fn drop(&mut self) {
        if self.0.close().is_err() {
            tracing::warn!("logical execution placement released materials without a proven exit");
        }
    }
}

pub(super) struct Placed {
    pub(super) materials: PlacementMaterials,
    pub(super) schedule: AttemptSchedule,
}

/// Every step uses the snapshot captured by the preparation port.
pub(super) fn place(
    mut materials: PlacementMaterials,
    coordinator: CoordinatorProcessId,
) -> Result<Placed, QueryExecutionError> {
    let OriginalBackendPreparation {
        session, dormant, ..
    } = &mut materials.0;
    let session = session.as_mut().expect("placement owns a bound session");
    session.prepare_pending().map_err(backend_prepare_error)?;
    let prepared = session.accept_pending_in(dormant).map_err(contract_error)?;
    let owner = dormant.as_mut();
    let schedule = build_attempt_schedule_with_catalogs(
        prepared.execution,
        coordinator,
        &prepared.eligible_backends,
        &prepared.scheduling,
        owner.catalog_placement(),
        #[cfg(novarocks_dev_controls)]
        owner.test_preferred_worker_process(prepared.execution),
    )
    .map_err(novarocks_coordination::AttemptScheduleError::into_query_error)?;
    owner
        .bind_schedule(&schedule)
        .map_err(backend_prepare_error)?;
    Ok(Placed {
        materials,
        schedule,
    })
}
