// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

//! Finite pre-dispatch FE metadata; unknown remote object bytes are not held here.
use super::*;
use novarocks_connector_api::connector::read_stack::runtime::ConnectorRewrittenTargetFact;
use novarocks_connector_api::connector::write_stack::{
    ConnectorWriteProductionProof, ConnectorWriterPhysicalContext,
};
use novarocks_coordination::PlanSeal;
use novarocks_execution_types::QueryExecutionId;
use novarocks_query::preparation::artifact::TaskManifestBinding;

use novarocks_query::cancellation::deadlines::StatementContext;
use novarocks_query::statement_error::StatementError;
use std::num::{NonZeroU64, NonZeroUsize};
use std::panic::{AssertUnwindSafe, catch_unwind, resume_unwind};

// Creation membership prefix: query16, attempt8, task key16, target4,
// writer ordinal4. Original plan, stage, task, backend, fragment and node
// follow. No object names or credentials.
const CREATION_PREFIX_BYTES: usize = 48;
const COHORT_BYTES: usize = 96;
#[derive(Clone, Copy, Debug)]
pub(crate) struct WriterIndexLayout {
    bytes: NonZeroUsize,
}
impl WriterIndexLayout {
    /// Derived from the actual immutable manifest, never scope/cache capacity.
    pub(crate) fn from_manifest(
        manifest: &TaskManifestBinding,
    ) -> Result<Option<Self>, ConnectorError> {
        Self::for_occurrences(manifest.writer_cohorts().count())
    }
    fn for_occurrences(count: usize) -> Result<Option<Self>, ConnectorError> {
        let Some(_) = NonZeroU64::new(
            u64::try_from(count)
                .map_err(|_| production_error("writer occurrence count overflow"))?,
        ) else {
            return Ok(None);
        };
        let bytes = count
            .checked_mul(COHORT_BYTES)
            .and_then(NonZeroUsize::new)
            .ok_or_else(|| production_error("writer occurrence metadata overflow"))?;
        Ok(Some(Self { bytes }))
    }
    pub(crate) fn metadata_bytes(self) -> usize {
        self.bytes.get()
    }
    #[cfg(all(test, novarocks_dev_controls))]
    pub(crate) fn occurrences(self) -> u64 {
        (self.bytes.get() / COHORT_BYTES) as u64
    }
}
pub(super) struct Registration {
    pub(super) execution: QueryExecutionId,
    pub(super) plan: PlanSeal,
    _writers: Arc<[u8]>,
}
#[derive(Default)]
pub(super) struct WriteProductionReceiving {
    pub(super) current: Option<Registration>,
    pub(super) received: bool,
}
pub(super) fn production_error(message: &'static str) -> ConnectorError {
    ConnectorError::new(ConnectorErrorKind::InvalidRequest, message)
}
pub(super) fn production_work_error(error: StatementError) -> ConnectorError {
    let kind = match error {
        StatementError::Capacity(_) => ConnectorErrorKind::ResourceExhausted,
        StatementError::Closed | StatementError::Released => ConnectorErrorKind::Cancelled,
        _ => ConnectorErrorKind::InvalidRequest,
    };
    ConnectorError::new(kind, format!("write production responsibility: {error}"))
}

impl ConnectorWriteSession {
    pub(crate) fn register_manifest_productions(
        &self,
        manifest: &TaskManifestBinding,
        scope: &StatementContext,
        rewritten_target: Option<&ConnectorRewrittenTargetFact>,
    ) -> Result<(), ConnectorError> {
        let Some(quote) = WriterIndexLayout::from_manifest(manifest)? else {
            return Ok(());
        };
        let targets = manifest.write_root_targets().ok_or_else(|| {
            production_error("Writer manifest has no original frozen TableFinish targets")
        })?;
        // Register the complete actual cohort before the first writer effect.
        // No per-dependency occurrence quota truncates its responsibility.
        for cohort in manifest.writer_cohorts() {
            let ordinal = cohort.writer().target();
            if !targets.contains(&ordinal)
                || !self
                    .targets()
                    .iter()
                    .any(|target| target.ordinal() == ordinal)
            {
                return Err(production_error(
                    "writer target is outside the original write session",
                ));
            }
        }
        scope.check().map_err(production_work_error)?;
        let mut facts = Some(encode_cohorts(manifest, quote)?);
        self.register_production_ready_in(
            manifest.execution(),
            manifest.plan(),
            targets,
            &mut facts,
            rewritten_target,
        )
    }

    fn register_production_ready_in(
        &self,
        execution: QueryExecutionId,
        plan: PlanSeal,
        targets: &[WriteTargetOrdinal],
        facts: &mut Option<Arc<[u8]>>,
        rewritten_target: Option<&ConnectorRewrittenTargetFact>,
    ) -> Result<(), ConnectorError> {
        let query = super::write_query_identity(execution, plan)?;
        let proof = Arc::new(WriterCreationProof(Arc::clone(facts.as_ref().ok_or_else(
            || production_error("write registration lost the original writer facts"),
        )?)));
        // Serialize with terminal decisions, but release the production lock
        // before invoking the Connector. A panic leaves the original attempt
        // unconfirmed so that cleanup cannot infer an empty inventory.
        let terminal = self.receiving_terminal_guard()?;
        {
            let mut production = self
                .productions
                .lock()
                .map_err(|_| production_error("write production state is poisoned"))?;
            if production.current.is_some() {
                return Err(production_error(
                    "write production registration raced an existing attempt",
                ));
            }
            production.current = Some(Registration {
                execution,
                plan,
                _writers: facts.take().unwrap(),
            });
        }

        let result = match catch_unwind(AssertUnwindSafe(|| {
            self.write_stack_pin.session().begin_write_query(
                self.plan.commit_session(),
                &query,
                targets,
                Some(proof),
                rewritten_target,
            )
        })) {
            Ok(result) => result,
            Err(panic) => {
                // A panic cannot attest that the connector refused this
                // registration. Keep the original and leave the FE
                // terminal guard usable by its actual failure owner.
                drop(terminal);
                resume_unwind(panic)
            }
        };
        if result.is_err() {
            self.productions
                .lock()
                .map_err(|_| production_error("write production state is poisoned"))?
                .current = None;
        }
        result
    }

    pub(super) fn production_never_registered(&self) -> Result<bool, ConnectorError> {
        let state = self
            .productions
            .lock()
            .map_err(|_| production_error("write production state is poisoned"))?;
        Ok(state.current.is_none() && !state.received)
    }
    pub(super) fn production_fully_received(&self) -> Result<bool, ConnectorError> {
        let state = self
            .productions
            .lock()
            .map_err(|_| production_error("write production state is poisoned"))?;
        Ok(state.current.is_none() && state.received)
    }
    pub(super) fn has_unreceived_productions(&self) -> Result<bool, ConnectorError> {
        Ok(self
            .productions
            .lock()
            .map_err(|_| production_error("write production state is poisoned"))?
            .current
            .is_some())
    }
    pub(super) fn require_received_productions(&self) -> Result<(), ConnectorError> {
        if self.has_unreceived_productions()? {
            Err(production_error(
                "write cannot publish an incomplete unreceived production set",
            ))
        } else {
            Ok(())
        }
    }
}
/// Shared with the Connector for membership checks before receiving End.
struct WriterCreationProof(Arc<[u8]>);

impl ConnectorWriteProductionProof for WriterCreationProof {
    fn admits(
        &self,
        target: WriteTargetOrdinal,
        physical: &ConnectorWriterPhysicalContext,
    ) -> Result<bool, ConnectorError> {
        let mut prefix = [0u8; CREATION_PREFIX_BYTES];
        prefix[..16].copy_from_slice(&physical.execution_query_id());
        prefix[16..24].copy_from_slice(&physical.execution_attempt_id().to_be_bytes());
        prefix[24..40].copy_from_slice(&physical.task_key());
        prefix[40..44].copy_from_slice(&target.get().to_be_bytes());
        prefix[44..48].copy_from_slice(&physical.writer_ordinal().to_be_bytes());
        let (cohorts, _) = self.0.as_chunks::<COHORT_BYTES>();
        Ok(cohorts
            .binary_search_by(|cohort| cohort[..CREATION_PREFIX_BYTES].cmp(&prefix))
            .is_ok())
    }
}

fn encode_cohorts(
    manifest: &TaskManifestBinding,
    quote: WriterIndexLayout,
) -> Result<Arc<[u8]>, ConnectorError> {
    encode_occurrences(manifest.writer_cohorts(), quote)
}
fn encode_occurrences(
    cohorts: impl Iterator<Item = novarocks_query::preparation::artifact::BoundWriterCohort>,
    quote: WriterIndexLayout,
) -> Result<Arc<[u8]>, ConnectorError> {
    // Allocate once for the actual manifest occurrences. Fill it
    // before sharing with either owner, then sort in place for binary lookup.
    let mut bytes = Arc::<[u8]>::new_uninit_slice(quote.metadata_bytes());
    let destination = Arc::get_mut(&mut bytes).unwrap();
    let mut offset = 0;
    for cohort in cohorts {
        let mut fact = [0u8; COHORT_BYTES];
        let mut cursor = 0;
        let mut put = |part: &[u8]| {
            fact[cursor..cursor + part.len()].copy_from_slice(part);
            cursor += part.len();
        };
        let PlanSeal::Version(plan) = cohort.plan();
        let task = cohort.task();
        let execution = task.query_execution_id();
        put(&execution.query_id().high().to_be_bytes());
        put(&execution.query_id().low().to_be_bytes());
        put(&execution.attempt_id().get().to_be_bytes());
        put(&cohort.task_key().high().to_be_bytes());
        put(&cohort.task_key().low().to_be_bytes());
        put(&cohort.writer().target().get().to_be_bytes());
        // A checked compiled Task has one root TableWriter.
        put(&0u32.to_be_bytes());
        put(plan.as_bytes());
        put(&task.stage_id().get().to_le_bytes());
        put(&task.task_id().get().to_le_bytes());
        put(&task.worker_process_id().to_bytes());
        put(&cohort.fragment().to_le_bytes());
        put(&cohort.writer().node().get().to_le_bytes());
        if cursor != COHORT_BYTES || offset + COHORT_BYTES > destination.len() {
            return Err(production_error("frozen writer occurrence layout changed"));
        }
        for (target, source) in destination[offset..offset + COHORT_BYTES]
            .iter_mut()
            .zip(fact)
        {
            target.write(source);
        }
        offset += COHORT_BYTES;
    }
    if offset != destination.len() {
        return Err(production_error("frozen writer occurrence count changed"));
    }
    // SAFETY: each byte in the exact slice has been written once above.
    let mut bytes = unsafe { bytes.assume_init() };
    let (cohorts, _) = Arc::get_mut(&mut bytes)
        .unwrap()
        .as_chunks_mut::<COHORT_BYTES>();
    cohorts.sort_unstable_by(|left, right| {
        left[..CREATION_PREFIX_BYTES].cmp(&right[..CREATION_PREFIX_BYTES])
    });
    Ok(bytes)
}

impl novarocks_query::preparation::computation::WriteProduction for super::ConnectorWriteSession {
    fn catalog_properties(&self) -> &novarocks_connector_types::CatalogProperties {
        self.catalog_properties()
    }
    fn register_manifest_productions(
        &self,
        manifest: &TaskManifestBinding,
        scope: &StatementContext,
        rewritten_target: Option<&ConnectorRewrittenTargetFact>,
    ) -> Result<(), ConnectorError> {
        self.register_manifest_productions(manifest, scope, rewritten_target)
    }
}

#[cfg(all(test, novarocks_dev_controls))]
#[path = "write_production/tests.rs"]
mod tests;
