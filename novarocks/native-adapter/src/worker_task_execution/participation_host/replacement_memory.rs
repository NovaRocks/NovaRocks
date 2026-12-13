// SPDX-License-Identifier: Apache-2.0

//! Actual backing retained across replacement, with or without its open scope.

use crate::test_controls::{RpcFaultClaim, RpcTestControls};
use novarocks_dev_controls::QueryLifecycleFaultKind;
use novarocks_execution::runtime::{query_memory::QueryMemoryBinding, task::ExecutionFailure};
use novarocks_execution_types::task_execution::identity::{ParticipationRef, TaskIdentity};
use novarocks_execution_types::task_execution::status::TaskFailureCategory;
use novarocks_functions::{KernelDiagnostic, KernelFailure};
use novarocks_memory::{MemoryConsumer, MemoryScope, attribution::ATTRIBUTION_TOKEN_BYTES};
use novarocks_observation_markers::REPLACEMENT_QUERY_BACKING;
use novarocks_worker::HostRejection;
use std::{collections::BTreeMap, sync::Mutex};

const MIB: usize = 1024 * 1024;

#[derive(Default)]
pub(super) struct ReplacementMemory(Mutex<BTreeMap<novarocks_execution_types::QueryId, Trial>>);

struct RetainedBacking {
    _allocation: Vec<u8>,
    _owner: Option<MemoryScope>,
}

struct Trial {
    claim: RpcFaultClaim,
    original: ParticipationRef,
    scope: u64,
    ownership: &'static str,
    retained_bytes: usize,
    requested_bytes: usize,
    backing: RetainedBacking,
}

impl ReplacementMemory {
    pub(super) fn establish(
        &self,
        controls: &RpcTestControls,
        participation: ParticipationRef,
        memory: &QueryMemoryBinding,
    ) -> Result<(), HostRejection> {
        let execution = participation.query_execution_id();
        if execution.attempt_id().get() != 1 {
            return Ok(());
        }
        for (kind, retained, requested, open) in [
            (
                QueryLifecycleFaultKind::ReplacementMemorySixtySixty,
                60,
                60,
                true,
            ),
            (
                QueryLifecycleFaultKind::ReplacementMemorySeventyFifty,
                70,
                50,
                false,
            ),
        ] {
            let Some(claim) = controls
                .claim(kind, execution, participation.worker_process_id(), false)
                .map_err(fixture_error)?
            else {
                continue;
            };
            let scope = memory_scope(memory)?
                .open_peer(MemoryConsumer::Named("ReplacementBacking"))
                .map_err(coverage_failure)?;
            let identity = scope_identity(&scope);
            let retained_bytes = retained * MIB;
            let allocation = allocate(&scope, retained_bytes)?;
            let ownership = if open { "query" } else { "residual" };
            let backing = RetainedBacking {
                _allocation: allocation,
                _owner: open.then_some(scope),
            };
            claim.record_hit().map_err(fixture_error)?;
            record(
                &claim,
                participation,
                identity,
                retained_bytes,
                "retained",
                ownership,
            );
            self.0
                .lock()
                .expect("replacement memory role fixture")
                .insert(
                    execution.query_id(),
                    Trial {
                        claim,
                        original: participation,
                        scope: identity,
                        ownership,
                        retained_bytes,
                        requested_bytes: requested * MIB,
                        backing,
                    },
                );
            break;
        }
        Ok(())
    }

    pub(super) fn prepare_task(
        &self,
        identity: TaskIdentity,
        memory: &QueryMemoryBinding,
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
        let result = trial.request(participation, memory_scope(memory)?);
        drop(trials);
        result
    }
}

impl Trial {
    fn request(
        self,
        participation: ParticipationRef,
        scope: &MemoryScope,
    ) -> Result<(), HostRejection> {
        let Self {
            claim,
            original,
            scope: original_scope,
            ownership,
            retained_bytes,
            requested_bytes,
            backing,
        } = self;
        let identity = scope_identity(scope);
        if original.coordinator_process_id() != participation.coordinator_process_id()
            || original.worker_process_id() != participation.worker_process_id()
            || original_scope == identity
            || !claim.cancellation().is_active()
        {
            return Err(fixture_error(
                "replacement memory trial changed its original identity",
            ));
        }
        let mut backing = Some(backing);
        if claim.action_ended().map_err(fixture_error)? {
            drop(backing.take());
            record(
                &claim,
                original,
                original_scope,
                retained_bytes,
                "released",
                ownership,
            );
        }
        let result = allocate(scope, requested_bytes);
        let event = if result.is_ok() {
            "granted"
        } else {
            "rejected"
        };
        record(
            &claim,
            participation,
            identity,
            requested_bytes,
            event,
            "query",
        );
        if let Some(backing) = backing {
            drop(backing);
            record(
                &claim,
                original,
                original_scope,
                retained_bytes,
                "released",
                ownership,
            );
        }
        result.map(drop)
    }
}

fn scope_identity(scope: &MemoryScope) -> u64 {
    let record = scope.record_ref();
    (u64::from(record.generation) << 32) | u64::from(record.index)
}

fn memory_scope(memory: &QueryMemoryBinding) -> Result<&MemoryScope, HostRejection> {
    memory
        .memory_scope()
        .ok_or_else(|| fixture_error("replacement fixture requires the original memory scope"))
}

fn allocate(scope: &MemoryScope, bytes: usize) -> Result<Vec<u8>, HostRejection> {
    let payload = bytes - ATTRIBUTION_TOKEN_BYTES;
    let mut backing = Vec::new();
    scope
        .run(|| {
            backing
                .try_reserve_exact(payload)
                .map_err(|error| fixture_error(error.to_string()))?;
            backing.resize(payload, 1);
            Ok::<_, HostRejection>(())
        })
        .map_err(coverage_failure)??;
    if backing.capacity() != payload {
        return Err(fixture_error(
            "replacement memory fixture received an unexpected allocation",
        ));
    }
    scope.check_limit().map_err(|exceeded| {
        super::super::execution_host::execution_rejection(ExecutionFailure::task_memory_limit(
            scope, exceeded,
        ))
    })?;
    Ok(backing)
}

fn coverage_failure(cause: novarocks_memory::lane::CoverageError) -> HostRejection {
    super::super::execution_host::execution_rejection(ExecutionFailure::from_domain(
        novarocks_memory_failure::PooledFundingFailure(
            novarocks_memory::PooledFundingError::Coverage(cause),
        ),
    ))
}

fn fixture_error(detail: impl AsRef<str>) -> HostRejection {
    HostRejection::from_domain(
        TaskFailureCategory::Internal,
        KernelFailure::Internal(KernelDiagnostic::new(detail.as_ref())),
    )
}

fn record(
    claim: &RpcFaultClaim,
    participation: ParticipationRef,
    scope: u64,
    bytes: usize,
    event: &str,
    ownership: &str,
) {
    let execution = participation.query_execution_id();
    eprintln!(
        "{REPLACEMENT_QUERY_BACKING} attempt={} backend={} bytes={bytes} event={event} ownership={ownership} query_high={} query_low={} scope={scope} token={}",
        execution.attempt_id().get(),
        participation.worker_process_id(),
        execution.query_id().high(),
        execution.query_id().low(),
        claim.token,
    );
}
