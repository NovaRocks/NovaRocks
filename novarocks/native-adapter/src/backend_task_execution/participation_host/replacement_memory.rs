// SPDX-License-Identifier: Apache-2.0

//! A finite role fixture for real attributed bytes surviving a Work's exit.
//! The retained allocation keeps its allocator attribution footer. This owner
//! takes no QueryContext, Task, Participation or Work lifetime obligation.

use crate::native_query_context::NativeTaskAdmissionError;
use crate::test_controls::{NativeFaultClaim, NativeTestControls};
use novarocks_execution::runtime::query_context::QueryMemoryAccountError;
use novarocks_execution_contract::task_execution::identity::{ParticipationRef, TaskIdentity};
use novarocks_execution_contract::task_execution::status::TaskFailureCategory;
use novarocks_failpoint::{QueryLifecycleFaultKind, observation_marker::REPLACEMENT_QUERY_BACKING};
use novarocks_functions::{KernelDiagnostic, KernelFailure};
use novarocks_memory::{Account, WorkPublicationError, attribution::ATTRIBUTION_TOKEN_BYTES};
use novarocks_worker::HostRejection;
use std::{alloc::Layout, collections::BTreeMap, sync::Mutex};

const MIB: usize = 1024 * 1024;

#[derive(Default)]
pub(super) struct ReplacementMemory(Mutex<BTreeMap<novarocks_types::QueryId, Trial>>);

struct Trial {
    claim: NativeFaultClaim,
    original: ParticipationRef,
    work: u64,
    retained_bytes: usize,
    requested_bytes: usize,
    allocation: Vec<u8>,
}

impl ReplacementMemory {
    pub(super) fn establish(
        &self,
        controls: &NativeTestControls,
        participation: ParticipationRef,
        work: &Account,
    ) -> Result<(), HostRejection> {
        let execution = participation.query_execution_id();
        if execution.attempt_id().get() != 1 {
            return Ok(());
        }
        for (kind, retained, requested) in [
            (QueryLifecycleFaultKind::ReplacementMemorySixtySixty, 60, 60),
            (
                QueryLifecycleFaultKind::ReplacementMemorySeventyFifty,
                70,
                50,
            ),
        ] {
            let Some(claim) = controls
                .claim(kind, execution, participation.backend_process_id(), false)
                .map_err(fixture_error)?
            else {
                continue;
            };
            let retained_bytes = retained * MIB;
            let allocation = allocate(work, retained_bytes)?;
            claim.record_hit().map_err(fixture_error)?;
            record(
                &claim,
                participation,
                work.id().get(),
                retained_bytes,
                "retained",
            );
            let trial = Trial {
                claim,
                original: participation,
                work: work.id().get(),
                retained_bytes,
                requested_bytes: requested * MIB,
                allocation,
            };
            self.0
                .lock()
                .expect("replacement memory role fixture")
                .insert(execution.query_id(), trial);
            break;
        }
        Ok(())
    }

    pub(super) fn prepare_task(
        &self,
        identity: TaskIdentity,
        work: &Account,
        participation: impl FnOnce() -> Option<ParticipationRef>,
    ) -> Result<(), HostRejection> {
        let execution = identity.query_execution_id();
        if execution.attempt_id().get() != 2 {
            return Ok(());
        }
        let mut trials = self.0.lock().expect("replacement memory role fixture");
        let Some(trial) = trials.remove(&execution.query_id()) else {
            return Ok(());
        };
        let participation = participation()
            .ok_or_else(|| fixture_error("replacement memory Task lost its Participation"))?;
        identity
            .verify_participation(participation)
            .map_err(|error| fixture_error(error.to_string()))?;
        // A concurrent Task on this Work must wait for the exact fixture
        // request before it can make its own preparation allocations.
        let result = trial.request(participation, work);
        drop(trials);
        result
    }
}

impl Trial {
    fn request(self, participation: ParticipationRef, work: &Account) -> Result<(), HostRejection> {
        let Self {
            claim,
            original,
            work: original_work,
            retained_bytes,
            requested_bytes,
            allocation,
        } = self;
        if original.frontend_process_id() != participation.frontend_process_id()
            || original.backend_process_id() != participation.backend_process_id()
            || original_work == work.id().get()
            || !claim.cancellation().is_active()
        {
            return Err(fixture_error(
                "replacement memory trial changed its role or Work identity",
            ));
        }
        let mut retained = Some(allocation);
        if claim.action_ended().map_err(fixture_error)? {
            drop(retained.take());
            record(&claim, original, original_work, retained_bytes, "released");
        }
        let result = allocate(work, requested_bytes);
        let event = if result.is_ok() {
            "granted"
        } else {
            "rejected"
        };
        record(
            &claim,
            participation,
            work.id().get(),
            requested_bytes,
            event,
        );
        if let Some(allocation) = retained {
            drop(allocation);
            record(&claim, original, original_work, retained_bytes, "released");
        }
        result.map(drop)
    }
}

fn allocate(work: &Account, bytes: usize) -> Result<Vec<u8>, HostRejection> {
    let payload = bytes - ATTRIBUTION_TOKEN_BYTES;
    let layout = Layout::array::<u8>(payload).expect("bounded replacement allocation layout");
    let mut backing = Vec::new();
    work.run_work_scope(|| {
        work.run_prepaid_allocation(layout, || {
            if backing.try_reserve_exact(payload).is_err() {
                return false;
            }
            backing.resize(payload, 1);
            true
        })
    })
    .and_then(|result| result)
    .map_err(|error| match error {
        WorkPublicationError::Capacity(error) => {
            let cause =
                NativeTaskAdmissionError::MemoryAccount(QueryMemoryAccountError::Capacity(error));
            let category = super::super::execution_host::failure_category(&cause);
            HostRejection::from_domain(category, cause)
        }
        WorkPublicationError::BindingUnavailable => fixture_error(error.to_string()),
    })?;
    if backing.capacity() != payload {
        return Err(fixture_error(
            "replacement memory fixture received an unexpected allocation",
        ));
    }
    Ok(backing)
}

fn fixture_error(detail: impl AsRef<str>) -> HostRejection {
    HostRejection::from_domain(
        TaskFailureCategory::Internal,
        KernelFailure::Internal(KernelDiagnostic::new(detail.as_ref())),
    )
}

fn record(
    claim: &NativeFaultClaim,
    participation: ParticipationRef,
    work: u64,
    bytes: usize,
    event: &str,
) {
    let execution = participation.query_execution_id();
    eprintln!(
        "{REPLACEMENT_QUERY_BACKING} account={work} attempt={} backend={} bytes={bytes} event={event} query_high={} query_low={} token={}",
        execution.attempt_id().get(),
        participation.backend_process_id(),
        execution.query_id().high(),
        execution.query_id().low(),
        claim.token,
    );
}
