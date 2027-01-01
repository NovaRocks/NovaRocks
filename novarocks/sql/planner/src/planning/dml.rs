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

//! SQL-owned DML syntax and planning entrypoints.
//!
//! Application code may retain connector leases, write fences, and execution
//! lifecycle state, but it must not reach into parser or optimizer internals.
//! This submodule is the deliberately narrow handoff for those DML-specific
//! facts.  Its module hook is installed by the SQL facade integration wave.

pub use crate::analyzer::iceberg_ref::{IcebergRefSuffix, split_ref_suffix};
use crate::column_value_type::ColumnValueType;
pub use crate::planner::distributed::write::ConnectorWriteInputBinding;

mod keyed;
mod source;
pub use source::{InsertIo, begin_insert_io};

/// Hidden columns required by the row mutation producer and sink.
pub use crate::common::row_lineage::{
    ICEBERG_FILE_PATH_COL as ICEBERG_FILE_PATH_COLUMN,
    ICEBERG_LAST_UPDATED_SEQ_COL as ICEBERG_LAST_UPDATED_SEQUENCE_COLUMN,
    ICEBERG_ROW_ID_COL as ICEBERG_ROW_ID_COLUMN,
    ICEBERG_ROW_POS_COL as ICEBERG_ROW_POSITION_COLUMN,
};

/// One application-admitted, immutable statistics observation. It contains no
/// resolver, table handle, lease, or callback, so SQL cannot retry against a
/// newer connector generation while compiling the paired request.
#[derive(Clone, Debug)]
pub enum DmlStatisticsEvidence {
    Available {
        binding: crate::binding::SqlTableBindingId,
        label: String,
        columns: Vec<novarocks_catalog_types::schema::ColumnDef>,
        evidence: novarocks_connector_types::StatisticsEvidence,
    },
    Missing {
        binding: crate::binding::SqlTableBindingId,
        label: String,
        reason: String,
    },
    Fatal {
        binding: crate::binding::SqlTableBindingId,
        label: String,
        failure: DmlStatisticsFailure,
    },
}

/// An admission-time contradiction between connector evidence and the frozen
/// table binding.  These failures are carried into SQL unchanged; SQL never
/// retries a catalog or statistics lookup to replace them.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum DmlStatisticsFailure {
    BindingMissing,
    OwnerMismatch,
    IncarnationMismatch,
    DataVersionMismatch,
    CorruptEvidence(String),
}

/// SQL-owned opaque statistics carrier for one compile request.
#[derive(Clone, Debug)]
pub struct DmlStatisticsSnapshot(pub(crate) crate::optimizer::stats_input::SqlStatisticsSnapshot);

impl Default for DmlStatisticsSnapshot {
    fn default() -> Self {
        Self::empty()
    }
}

impl DmlStatisticsSnapshot {
    /// Construct an intentionally empty snapshot for an already SQL-owned
    /// logical input. Empty means evidence is unavailable, never that a table
    /// has zero rows.
    pub fn empty() -> Self {
        Self(crate::optimizer::stats_input::SqlStatisticsSnapshot::empty())
    }

    /// Seal admission-frozen connector evidence into the compiler's private
    /// statistics representation. The public input is immutable data only;
    /// connector handles, leases, and resolver callbacks cannot cross this
    /// boundary.
    pub fn with_mv_scan_volumes(
        mut self,
        volumes: Vec<crate::planning::mv::SqlMvCostScanVolume>,
    ) -> Result<Self, String> {
        let mut keys = std::collections::HashSet::new();
        if volumes
            .iter()
            .any(|volume| !keys.insert((volume.binding, volume.version)))
        {
            return Err("MV statistics repeats a frozen scan volume".to_string());
        }
        self.0.mv_scan_volumes = volumes;
        Ok(self)
    }

    /// A scan still owns its statistics reference when no consumer needed a
    /// catalog observation. Keep this distinct from a failed observation.
    pub(crate) fn from_completion(
        entries: impl IntoIterator<Item = DmlStatisticsEvidence>,
        unrequested: Vec<(crate::binding::SqlTableBindingId, String)>,
    ) -> Self {
        use crate::optimizer::stats_input::{
            BaseTableStatistics, SqlTableStatisticsEvidence, StatsMissingReason,
        };
        let mut snapshot = Self::from_evidence(entries);
        for (binding, label) in unrequested {
            snapshot.0.insert(
                binding,
                SqlTableStatisticsEvidence {
                    label,
                    statistics: BaseTableStatistics::missing(StatsMissingReason::NotRequested),
                },
            );
        }
        snapshot
    }

    pub fn from_evidence(entries: impl IntoIterator<Item = DmlStatisticsEvidence>) -> Self {
        use crate::optimizer::stats_input::{
            BaseTableStatistics, SqlTableStatisticsEvidence, StatsMissingReason,
        };

        let mut snapshot = crate::optimizer::stats_input::SqlStatisticsSnapshot::empty();
        for entry in entries {
            match entry {
                DmlStatisticsEvidence::Available {
                    binding,
                    label,
                    columns,
                    evidence,
                } => snapshot.insert(
                    binding,
                    SqlTableStatisticsEvidence {
                        label,
                        statistics: evidence_to_base_statistics(&evidence, &columns),
                    },
                ),
                DmlStatisticsEvidence::Missing {
                    binding,
                    label,
                    reason,
                } => snapshot.insert(
                    binding,
                    SqlTableStatisticsEvidence {
                        label,
                        statistics: BaseTableStatistics::missing(
                            StatsMissingReason::CatalogLoadError(reason),
                        ),
                    },
                ),
                DmlStatisticsEvidence::Fatal {
                    binding, failure, ..
                } => snapshot.insert_fatal(binding, match_failure(failure)),
            }
        }
        Self(snapshot)
    }
}

fn match_failure(
    failure: DmlStatisticsFailure,
) -> crate::optimizer::stats_input::SqlStatisticsFatalError {
    use crate::optimizer::stats_input::SqlStatisticsFatalError;

    match failure {
        DmlStatisticsFailure::BindingMissing => SqlStatisticsFatalError::BindingMissing,
        DmlStatisticsFailure::OwnerMismatch => SqlStatisticsFatalError::OwnerMismatch,
        DmlStatisticsFailure::IncarnationMismatch => SqlStatisticsFatalError::IncarnationMismatch,
        DmlStatisticsFailure::DataVersionMismatch => SqlStatisticsFatalError::DataVersionMismatch,
        DmlStatisticsFailure::CorruptEvidence(message) => {
            SqlStatisticsFatalError::CorruptEvidence(message)
        }
    }
}

/// Maps one connector answer into optimizer input, metric by metric.
///
/// Nothing here can discard the whole answer. Every available metric is
/// admitted, and its numeric nature becomes a confidence rather than a veto: a
/// value that bounds the truth, or estimates it in both directions, is still
/// better input than the missing-stats fallback. What it must never do is claim
/// to be exact.
///
/// Design: ADR-0388 (docs/adr/ADR-0388-reuse-each-columns-nearest-ndv-sketch.md)
pub(super) fn evidence_to_base_statistics(
    evidence: &novarocks_connector_types::StatisticsEvidence,
    columns: &[novarocks_catalog_types::schema::ColumnDef],
) -> crate::optimizer::stats_input::BaseTableStatistics {
    use super::statistics_bounds::MetricScale;
    use crate::optimizer::statistics::Confidence;
    use crate::optimizer::stats_input::{
        BaseColumnStatistics, BaseTableStatistics, StatValue, StatsMissingReason, StatsSource,
    };
    use novarocks_connector_types::{
        StatisticsMetric, StatisticsMetricObservation, StatisticsMetricSource,
        StatisticsMetricState, StatisticsMetricValue, StatisticsNumericNature,
    };

    fn metric_source(source: &StatisticsMetricSource) -> StatsSource {
        match source {
            StatisticsMetricSource::ConnectorArtifact => StatsSource::IcebergPuffin,
            StatisticsMetricSource::CurrentManifest => StatsSource::IcebergManifest,
            StatisticsMetricSource::VisibleRowScan | StatisticsMetricSource::Connector(_) => {
                StatsSource::ConnectorEstimate
            }
        }
    }

    /// Only an exact value earns `Exact`. Bounds and sketch estimates are real
    /// but inexact, which is precisely what `Estimated` means here.
    fn metric_confidence(observation: &StatisticsMetricObservation) -> Confidence {
        match observation.numeric_nature() {
            StatisticsNumericNature::Exact => Confidence::Exact,
            StatisticsNumericNature::UpperBound
            | StatisticsNumericNature::LowerBound
            | StatisticsNumericNature::TwoSidedApproximate => Confidence::Estimated,
        }
    }

    // Admission is per metric, so a missing one never affects its neighbours.
    let admitted = |metric: StatisticsMetric| -> Option<&StatisticsMetricObservation> {
        match evidence.metrics().get(&metric) {
            Some(StatisticsMetricState::Available(observation)) => Some(observation),
            _ => None,
        }
    };
    let metric_u64 = |observation: Option<&StatisticsMetricObservation>| match observation
        .map(StatisticsMetricObservation::value)
    {
        Some(StatisticsMetricValue::U64(value)) => Some(*value),
        Some(StatisticsMetricValue::I64(value)) => u64::try_from(*value).ok(),
        Some(StatisticsMetricValue::F64(value))
            if value.is_finite() && *value >= 0.0 && *value <= u64::MAX as f64 =>
        {
            Some(*value as u64)
        }
        _ => None,
    };
    // The table-level source label reports where the row count came from; each
    // column value still carries its own confidence below.
    let row_count_observation = admitted(StatisticsMetric::RowCount);
    let source = row_count_observation
        .map(|observation| metric_source(observation.source()))
        .unwrap_or(StatsSource::ConnectorEstimate);

    let row_count = metric_u64(row_count_observation);
    let row_count_stat = match (row_count, row_count_observation) {
        (Some(value), Some(observation)) => StatValue::known(
            value,
            metric_confidence(observation),
            metric_source(observation.source()),
        ),
        _ => StatValue::missing(StatsMissingReason::ColumnNotReported("row_count".into())),
    };
    let mut base_columns = std::collections::HashMap::new();
    for column in columns {
        let name = column.name.to_ascii_lowercase();
        let key = std::sync::Arc::<str>::from(column.name.as_str());
        let missing = || StatsMissingReason::ColumnNotReported(name.clone());
        // A derived value is only as trustworthy as its weakest input, so the
        // nulls fraction takes the lower confidence of the two counts it
        // divides.
        let null_count_observation = admitted(StatisticsMetric::NullCount {
            column: std::sync::Arc::clone(&key),
        });
        let null_count = metric_u64(null_count_observation);
        let nulls_fraction = match (null_count, null_count_observation, row_count) {
            (Some(nulls), Some(observation), Some(rows)) if rows > 0 => StatValue::known(
                nulls as f64 / rows as f64,
                metric_confidence(observation).min(row_count_stat.confidence()),
                metric_source(observation.source()),
            ),
            (Some(0), Some(observation), Some(0)) => StatValue::known(
                0.0,
                metric_confidence(observation).min(row_count_stat.confidence()),
                metric_source(observation.source()),
            ),
            _ => StatValue::missing(missing()),
        };
        let bounds = MetricScale::bounds(column);
        let column_stat = |metric: StatisticsMetric| {
            let scale = match &metric {
                StatisticsMetric::Minimum { .. } | StatisticsMetric::Maximum { .. } => bounds,
                _ => Some(MetricScale::Numeric),
            };
            let Some(observation) = admitted(metric) else {
                return StatValue::missing(missing());
            };
            match scale.and_then(|scale| scale.coordinate(observation.value())) {
                Some(value) => StatValue::known(
                    value,
                    metric_confidence(observation),
                    metric_source(observation.source()),
                ),
                None => StatValue::missing(missing()),
            }
        };
        base_columns.insert(
            name.clone(),
            BaseColumnStatistics {
                nulls_fraction,
                average_row_size: column_stat(StatisticsMetric::AverageSize {
                    column: std::sync::Arc::clone(&key),
                }),
                min_value: column_stat(StatisticsMetric::Minimum {
                    column: std::sync::Arc::clone(&key),
                }),
                max_value: column_stat(StatisticsMetric::Maximum {
                    column: std::sync::Arc::clone(&key),
                }),
                // A Theta NDV is approximate by construction, which is what
                // `Estimated` is for — it is not a reason to withhold the only
                // distinct-count evidence the table has. It may come from an
                // older snapshot than the queried one; an outdated count still
                // estimates better than none.
                ndv: column_stat(StatisticsMetric::ThetaNdv {
                    column: std::sync::Arc::clone(&key),
                }),
            },
        );
    }
    BaseTableStatistics {
        row_count: row_count_stat,
        columns: base_columns,
        source,
    }
}

/// The SQL-visible kind of terminal row-mutation writer.  This maps one
/// connector-signed Arrow input shape to its immutable SQL write contract.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum DmlWriteSinkMode {
    Data,
    RowLineageData,
    PositionDeletes,
    DeletionVectors,
    EqualityDeletes,
}

impl From<DmlWriteSinkMode> for crate::planner::distributed::write::contract::SqlWriteSinkMode {
    fn from(value: DmlWriteSinkMode) -> Self {
        match value {
            DmlWriteSinkMode::Data => Self::Data,
            DmlWriteSinkMode::RowLineageData => Self::RowLineageData,
            DmlWriteSinkMode::PositionDeletes => Self::PositionDeletes,
            DmlWriteSinkMode::DeletionVectors => Self::DeletionVectors,
            DmlWriteSinkMode::EqualityDeletes => Self::EqualityDeletes,
        }
    }
}

/// One connector-signed input field retained in a SQL terminal contract.
#[derive(Clone, Debug, PartialEq)]
pub struct DmlWriteTargetField {
    pub storage_type: Option<novarocks_scalar_types::FunctionValueType>,
    pub token: novarocks_connector_types::ConnectorWriteFieldToken,
    pub column: novarocks_catalog_types::schema::ColumnDef,
    pub is_hidden: bool,
}

/// Immutable SQL facts for an already admitted write target.  The binding is
/// only an opaque request-local token; no connector table or writer handle can
/// cross into this value.
#[derive(Clone, Debug, PartialEq)]
pub struct DmlWriteTarget {
    pub binding: crate::binding::SqlTableBindingId,
    pub catalog: String,
    pub namespace: String,
    pub table: String,
    pub fields: Vec<DmlWriteTargetField>,
}

/// Opaque SQL terminal write contract.  Application code can construct it
/// from its admitted binding facts but cannot inspect or mutate the private
/// planner contract afterwards.
#[derive(Clone, Debug)]
pub struct DmlWritePlanInput(crate::planner::distributed::write::contract::SqlWritePlanInput);

/// One connector-sealed write target admitted for final plan completion.
pub struct DmlFinalizedWriteTarget {
    pub ordinal: novarocks_connector_types::WriteTargetOrdinal,
    pub handle: std::sync::Arc<novarocks_connector_types::ConnectorEncodedPayload>,
}

/// Value-only completion input keyed by the exact target ordinal.
pub struct DmlFinalizedWriteTargetSet(
    pub(crate) crate::planner::distributed::write::contract::FinalizedWriteTargetSet,
);

impl DmlFinalizedWriteTargetSet {
    pub fn try_new(
        targets: impl IntoIterator<Item = DmlFinalizedWriteTarget>,
    ) -> Result<Self, String> {
        Ok(Self(
            crate::planner::distributed::write::contract::FinalizedWriteTargetSet::try_new(
                targets
                    .into_iter()
                    .map(|target| (target.ordinal, target.handle)),
            )?,
        ))
    }

    pub fn target_count(&self) -> usize {
        self.0.len()
    }
}

/// Closed connector-read fact set consumed exactly once by final lowering.
pub struct DmlFinalizedConnectorReadSet(crate::compiler::FinalizedConnectorReadSet);

impl DmlFinalizedConnectorReadSet {
    pub fn try_new(
        reads: impl IntoIterator<Item = crate::compiler::ConnectorReadFact>,
    ) -> Result<Self, String> {
        crate::compiler::FinalizedConnectorReadSet::try_from_facts(reads)
            .map(Self)
            .map_err(|error| error.to_string())
    }

    pub fn empty() -> Self {
        Self(
            crate::compiler::FinalizedConnectorReadSet::try_from_facts([])
                .expect("an empty finalized connector-read set is valid"),
        )
    }

    fn into_optional(self) -> Option<crate::compiler::FinalizedConnectorReadSet> {
        (!self.0.is_empty()).then_some(self.0)
    }
}

/// Frozen inputs shared by every SQL-owned final write-plan constructor.
/// Neither value may be inferred from process state or live topology.
pub struct DmlFinalPlanContext {
    version: novarocks_physical_plan::PlanVersionId,
    dop_domain: novarocks_physical_plan::PipelineDopRequest,
    connector_reads: DmlFinalizedConnectorReadSet,
}

impl DmlFinalPlanContext {
    pub fn new(
        version: novarocks_physical_plan::PlanVersionId,
        dop_domain: novarocks_physical_plan::PipelineDopRequest,
        connector_reads: DmlFinalizedConnectorReadSet,
    ) -> Self {
        Self {
            version,
            dop_domain,
            connector_reads,
        }
    }

    fn into_parts(
        self,
    ) -> (
        novarocks_physical_plan::PlanVersionId,
        novarocks_physical_plan::PipelineDopDomain,
        Option<crate::compiler::FinalizedConnectorReadSet>,
    ) {
        (
            self.version,
            self.dop_domain.domain,
            self.connector_reads.into_optional(),
        )
    }
}

/// Complete immutable application contribution for one final write plan.
/// Static connector reads and write handles are consumed together so no SQL
/// write constructor can publish a plan before either contract is closed.
pub struct DmlFinalWritePlanContext {
    plan: DmlFinalPlanContext,
    targets: DmlFinalizedWriteTargetSet,
}

impl DmlFinalWritePlanContext {
    pub fn new(plan: DmlFinalPlanContext, targets: DmlFinalizedWriteTargetSet) -> Self {
        Self { plan, targets }
    }

    fn into_parts(self) -> (DmlFinalPlanContext, DmlFinalizedWriteTargetSet) {
        (self.plan, self.targets)
    }
}

impl DmlWritePlanInput {
    pub(crate) fn require_input_drain(mut self) -> Self {
        self.0.input_completion = novarocks_physical_plan::FragmentInputCompletion::MustDrain;
        self
    }

    /// Carry the Connector route's original placement preference into planning.
    pub fn with_write_layout(
        mut self,
        layout: novarocks_connector_api::connector::write_stack::ConnectorWriteLayoutPreference,
    ) -> Self {
        self.0.write_layout = layout;
        self
    }

    /// Project every signed field of an ordinal root writer into its own
    /// ordinary source-assignment occurrence. Explicit output selections are
    /// already authored typed inputs; their per-field W/T normalization still
    /// belongs to each selected writer occurrence.
    pub fn root_write_assignments(
        &self,
        control: &crate::compiler::SqlCompileControl,
    ) -> Result<
        Option<std::sync::Arc<crate::compiler::SqlWriteAssignments>>,
        crate::compiler::SqlCompileError,
    > {
        use crate::compiler::{SqlCompileError, SqlWriteAssignmentSite, SqlWriteAssignments};
        if matches!(&self.0.input, ConnectorWriteInputBinding::OutputOrdinals(_)) {
            return Ok(None);
        }
        let mut sites = Vec::new();
        sites
            .try_reserve_exact(self.0.contract.target.fields.len())
            .map_err(|cause| {
                SqlCompileError::CompilationSource(
                    novarocks_failure_types::SharedFailureCause::new(
                        novarocks_functions::allocation_failure::AllocationRefusal::new(
                            "root write assignment sites",
                            cause,
                        ),
                    ),
                )
            })?;
        for (ordinal, field) in self.0.contract.target.fields.iter().enumerate() {
            let input = field.column.declared_value_type_observed::<crate::planner::distributed::build::ContractLoweringError>(|| {
                novarocks_scalar_types::PureCompileControl::checkpoint(control, novarocks_scalar_types::CompilePhase::Validate, 1).map_err(Into::into)
            }).map_err(final_lowering_error)?;
            sites.push(SqlWriteAssignmentSite::try_new(
                ordinal,
                input,
                field.storage_type.clone(),
                control,
            )?);
        }
        Ok(Some(std::sync::Arc::new(SqlWriteAssignments::try_new(
            sites.into_boxed_slice(),
            control,
        )?)))
    }
    /// Original signed field facts, borrowed without recovering a Connector
    /// declaration from the source expression or an Arrow carrier.
    pub fn write_field_declarations(
        &self,
    ) -> impl Iterator<
        Item = (
            &str,
            &novarocks_catalog_types::schema::ColumnDef,
            Option<&novarocks_scalar_types::FunctionValueType>,
        ),
    > {
        self.0.contract.target.fields.iter().map(|field| {
            (
                field.column.name.as_str(),
                &field.column,
                field.storage_type.as_ref(),
            )
        })
    }

    /// Bind this final shard writer to the Connector's exact raw contribution group.
    pub fn with_position_materialization(
        mut self,
        group: novarocks_connector_api::connector::write_stack::ConnectorMutationContributionGroup,
    ) -> Self {
        self.0.position_materialization = Some(std::sync::Arc::new(group));
        self
    }

    /// What the connector calls each field this target accepts, by the token it
    /// issued for it.
    ///
    /// The plan names a written field by its token, because a name is the
    /// connector's and a plan restating it is a second place for it to be
    /// wrong. The connector matches its own schema by name, so the pairing is
    /// read back here -- from the same contract the plan's tokens come from,
    /// rather than from a second description of the same target.
    pub fn accepted_field_names(&self) -> Vec<([u8; 32], Box<str>)> {
        self.0
            .contract
            .target
            .fields
            .iter()
            .map(|field| {
                (
                    field.token.to_bytes(),
                    Box::<str>::from(field.column.name.as_str()),
                )
            })
            .collect()
    }

    pub fn try_new(
        mode: DmlWriteSinkMode,
        target: DmlWriteTarget,
        input_columns: Vec<novarocks_catalog_types::schema::ColumnDef>,
        input: ConnectorWriteInputBinding,
    ) -> Result<Self, String> {
        use crate::planner::distributed::write::contract::{
            SqlWriteSinkContract, SqlWriteSinkTargetContract, SqlWriteTargetField,
        };
        use crate::planner::table::SqlTableIdentity;

        let target = SqlWriteSinkTargetContract::try_new(
            target.binding,
            SqlTableIdentity {
                catalog: target.catalog,
                namespace: target.namespace,
                table: target.table,
            },
            target
                .fields
                .into_iter()
                .map(|field| SqlWriteTargetField {
                    storage_type: field.storage_type,
                    token: field.token,
                    column: field.column,
                    is_hidden: field.is_hidden,
                })
                .collect(),
        )?;
        Ok(Self(
            crate::planner::distributed::write::contract::SqlWritePlanInput {
                input_completion: novarocks_physical_plan::FragmentInputCompletion::MayShortCircuit,
                contract: SqlWriteSinkContract::try_new(mode.into(), target, input_columns)?,
                position_materialization: None,
                write_layout:
                    novarocks_connector_api::connector::write_stack::ConnectorWriteLayoutPreference::None,
                input,
                finish_count_mode: novarocks_physical_plan::FinishCountMode::WriterReported,
                root_output_exprs: None,
            },
        ))
    }
}

fn final_lowering_error(
    error: crate::planner::distributed::build::ContractLoweringError,
) -> crate::compiler::SqlCompileError {
    error.into()
}

fn final_plan_publication_error(
    error: crate::planner::distributed::build::SqlPublicationError,
) -> crate::compiler::SqlCompileError {
    match error {
        crate::planner::distributed::build::SqlPublicationError::Construction(error) => {
            final_plan_construction_error(error)
        }
        crate::planner::distributed::build::SqlPublicationError::Support(error) => {
            error.into_compile_error()
        }
    }
}

fn final_plan_construction_error(
    error: novarocks_physical_plan::PlanConstructionError,
) -> crate::compiler::SqlCompileError {
    match error {
        novarocks_physical_plan::PlanConstructionError::Constants(
            novarocks_physical_plan::ConstantReferenceError::Control(error),
        ) => error.into(),
        other => crate::compiler::SqlCompileError::Compilation(other.to_string()),
    }
}

/// Build the final write contract for one already-frozen connector source.
///
/// The source reads exactly one connector-frozen cohort, so the occurrence the
/// plan addresses that scan by is the one occurrence the finalized read set
/// accounts for. Taking it from anywhere else would let the plan name a read
/// nothing was frozen for.
#[expect(
    clippy::too_many_arguments,
    reason = "This public FE-to-SQL boundary receives separately frozen write facts and policies; changing its signature requires a coordinated caller migration outside the P06 ownership boundary."
)]
pub fn build_final_frozen_connector_write_plan(
    source: crate::planning::query_execution::FrozenConnectorScanPlan,
    sink: DmlWritePlanInput,
    write_target_ordinal: novarocks_connector_types::WriteTargetOrdinal,
    statistics: &[novarocks_connector_api::connector::StatisticsRequiredAggregation],
    functions: std::sync::Arc<dyn crate::compiler::SqlFunctionCatalog>,
    sealed_functions: std::sync::Arc<novarocks_functions::PureEngineFunctionCatalog>,
    settings: &crate::compiler::SessionOptimizerSettings,
    final_write: DmlFinalWritePlanContext,
    decimal_overflow_policy: novarocks_scalar_types::DecimalOverflowPolicy,
    constant_policy: novarocks_functions::ConstantValidation,
    control: &crate::compiler::SqlCompileControl,
) -> Result<crate::compiler::SqlAuthoredPhysicalPlan, crate::compiler::SqlCompileError> {
    let functions = crate::compiler::admit_owned_function_catalog(functions, &sealed_functions);
    let scan_occurrence = final_write
        .plan
        .connector_reads
        .0
        .single_occurrence()
        .map_err(|error| error.to_string())?;
    let physical = source
        .finalize_connector_read_occurrence(scan_occurrence)
        .map_err(|error| format!("finalize frozen connector scan occurrence: {error}"))?;
    // This input is one connector-frozen rewrite group, not one independent
    // writer per scan split. Gather its rows through the existing exchange so
    // one streaming writer can coalesce files while retaining normal backpressure.
    // Scan placement remains ScanWork and can use every admitted backend.
    let output_columns = physical.output_columns.clone();
    let physical = crate::planner::physical::PhysicalPlanNode {
        kind: crate::planner::physical::PhysicalPlanKind::Redistribute(
            crate::planner::physical::RedistributeNode {
                mode: crate::planner::physical::RedistributeMode::Gather,
                partition_exprs: Vec::new(),
                output_columns: output_columns.clone(),
            },
        ),
        stats: physical.stats.clone(),
        children: vec![physical],
        output_columns,
        probe_runtime_filters: Vec::new(),
    };
    // A group has one streaming writer. This is the algorithm's physical
    // layout, not a resource quota or a claim about cluster membership.
    let mut final_write = final_write;
    final_write.plan.dop_domain.domain = novarocks_physical_plan::PipelineDopDomain {
        min: 1,
        max: 1,
        requires_power_of_two: false,
    };
    let target_schema =
        crate::planner::distributed::write::sink::target_schema_from_sql_write_plan_input(
            &sink.0, control,
        )?;
    let auxiliary = crate::planner::distributed::write::auxiliary::plan_writer_statistics(
        &[
            crate::planner::distributed::write::auxiliary::WriterStatisticsTargetInput {
                target: write_target_ordinal,
                input_schema: target_schema.as_ref(),
                input_columns: &sink.0.contract.input_columns,
                requirements: statistics,
            },
        ],
        functions.as_ref(),
        decimal_overflow_policy,
        constant_policy,
        control,
    )?;
    complete_connector_write_plan(
        physical,
        sink.0,
        write_target_ordinal,
        &auxiliary,
        settings,
        final_write,
        functions,
        sealed_functions,
        constant_policy,
        control,
    )
}

/// One write, optimized and waiting for the reads it states.
///
/// A write is not driven need-by-need the way a statement is: the owner that
/// sealed its target compiles it itself. It still performs ordinary connector
/// reads, and the plan addresses each scan by the occurrence that read will be
/// accounted for under, so the two halves are separated here -- the needs
/// leave, the facts come back, and the plan is lowered against them.
pub struct DmlWriteCompletion {
    pipeline_dop: novarocks_physical_plan::PipelineDopRequest,
    constant_policy: novarocks_functions::ConstantValidation,
    functions: std::sync::Arc<dyn crate::compiler::SqlFunctionCatalog>,
    sealed_functions: std::sync::Arc<novarocks_functions::PureEngineFunctionCatalog>,
    physical: crate::planner::physical::PhysicalPlanNode,
    system_needs: Box<[crate::compiler::SystemTableSnapshotNeed]>,
    sink: DmlWritePlanInput,
    write_target_ordinal: novarocks_connector_types::WriteTargetOrdinal,
    auxiliary: crate::planner::distributed::write::auxiliary::WriterAuxiliaryPlan,
    policy_applied: bool,
}

/// Optimize one admitted write and state the connector reads it performs.
pub fn begin_final_connector_write_plan(
    request: crate::compiler::SqlOptimizeRequest<'_>,
    sink: DmlWritePlanInput,
    write_target_ordinal: novarocks_connector_types::WriteTargetOrdinal,
    statistics: &[novarocks_connector_api::connector::StatisticsRequiredAggregation],
    settings: &crate::compiler::SessionOptimizerSettings,
    decimal_overflow_policy: novarocks_scalar_types::DecimalOverflowPolicy,
    pipeline_dop: novarocks_physical_plan::PipelineDopRequest,
) -> Result<
    (
        DmlWriteCompletion,
        Box<[crate::compiler::ConnectorReadNeed]>,
    ),
    crate::compiler::SqlCompileError,
> {
    let constant_policy = request.constant_policy();
    let control = request.control().clone();
    let (compiled, physical) = source::optimize(request, &control)?;
    let target_schema =
        crate::planner::distributed::write::sink::target_schema_from_sql_write_plan_input(
            &sink.0, &control,
        )?;
    let auxiliary = crate::planner::distributed::write::auxiliary::plan_writer_statistics(
        &[
            crate::planner::distributed::write::auxiliary::WriterStatisticsTargetInput {
                target: write_target_ordinal,
                input_schema: target_schema.as_ref(),
                input_columns: &sink.0.contract.input_columns,
                requirements: statistics,
            },
        ],
        compiled.function_catalog.as_ref(),
        decimal_overflow_policy,
        constant_policy,
        &control,
    )?;
    let source::Reads {
        physical,
        needs,
        system_needs,
    } = source::prepare_reads(
        physical,
        compiled.function_catalog.as_ref(),
        settings,
        pipeline_dop,
        true,
        &control,
    )?;
    Ok((
        DmlWriteCompletion {
            pipeline_dop,
            constant_policy,
            functions: compiled.function_catalog,
            sealed_functions: compiled.sealed_functions,
            physical,
            system_needs,
            sink,
            write_target_ordinal,
            auxiliary,
            policy_applied: compiled.policy_applied,
        },
        needs,
    ))
}

impl DmlWriteCompletion {
    pub fn system_table_needs(&self) -> &[crate::compiler::SystemTableSnapshotNeed] {
        &self.system_needs
    }
    /// Install this optimized producer's own system snapshots without repeating
    /// optimization, runtime-filter placement or connector occurrence allocation.
    pub fn install_system_tables(
        &mut self,
        facts: Box<[crate::compiler::SystemTableSnapshotFact]>,
        control: &crate::compiler::SqlCompileControl,
    ) -> Result<(), crate::compiler::SqlCompileError> {
        crate::compiler::install_system_table_snapshots(
            &mut self.physical,
            &self.system_needs,
            facts,
            control,
        )
    }

    /// Lower this write against the reads its scans were frozen with.
    pub fn finish(
        self,
        version: novarocks_physical_plan::PlanVersionId,
        reads: DmlFinalizedConnectorReadSet,
        targets: DmlFinalizedWriteTargetSet,
        control: &crate::compiler::SqlCompileControl,
    ) -> Result<crate::compiler::SqlAuthoredPhysicalPlan, crate::compiler::SqlCompileError> {
        let draft = crate::planner::distributed::build::lower_final_physical_write_plan(
            &self.physical,
            version,
            self.pipeline_dop.domain,
            crate::planner::distributed::build::FinalWriteLowering {
                reads: reads.into_optional(),
                write: self.sink.0,
                write_target_ordinal: self.write_target_ordinal,
                auxiliary: &self.auxiliary,
                targets: targets.0,
            },
            self.functions,
            self.sealed_functions,
            self.constant_policy,
            control,
        )
        .map_err(final_lowering_error)?;
        draft
            .with_policy_applied(self.policy_applied)
            .finish_with_dependency_observer_observed(control)
            .map_err(final_plan_publication_error)
    }
}

/// Compile an admitted write to the staged final physical contract.
pub fn compile_final_connector_write_plan(
    request: crate::compiler::SqlOptimizeRequest<'_>,
    sink: DmlWritePlanInput,
    write_target_ordinal: novarocks_connector_types::WriteTargetOrdinal,
    statistics: &[novarocks_connector_api::connector::StatisticsRequiredAggregation],
    settings: &crate::compiler::SessionOptimizerSettings,
    final_write: DmlFinalWritePlanContext,
    decimal_overflow_policy: novarocks_scalar_types::DecimalOverflowPolicy,
) -> Result<crate::compiler::SqlAuthoredPhysicalPlan, crate::compiler::SqlCompileError> {
    let constant_policy = request.constant_policy();
    let control = request.control().clone();
    let compiled = crate::compiler::SqlCompiler::optimize(request)?
        .into_optimized_output()
        .map_err(|_| "connector write intent did not produce optimized SQL facts".to_string())?;
    let physical =
        crate::planner::optimizer_bridge::to_physical_plan(&compiled.optimized_tree, &control)?;
    let target_schema =
        crate::planner::distributed::write::sink::target_schema_from_sql_write_plan_input(
            &sink.0, &control,
        )?;
    let auxiliary = crate::planner::distributed::write::auxiliary::plan_writer_statistics(
        &[
            crate::planner::distributed::write::auxiliary::WriterStatisticsTargetInput {
                target: write_target_ordinal,
                input_schema: target_schema.as_ref(),
                input_columns: &sink.0.contract.input_columns,
                requirements: statistics,
            },
        ],
        compiled.function_catalog.as_ref(),
        decimal_overflow_policy,
        constant_policy,
        &control,
    )?;
    complete_connector_write_plan(
        physical,
        sink.0,
        write_target_ordinal,
        &auxiliary,
        settings,
        final_write,
        compiled.function_catalog,
        compiled.sealed_functions,
        constant_policy,
        &control,
    )
}

fn complete_connector_write_plan(
    mut physical: crate::planner::physical::PhysicalPlanNode,
    sink: crate::planner::distributed::write::contract::SqlWritePlanInput,
    write_target_ordinal: novarocks_connector_types::WriteTargetOrdinal,
    auxiliary: &crate::planner::distributed::write::auxiliary::WriterAuxiliaryPlan,
    settings: &crate::compiler::SessionOptimizerSettings,
    final_write: DmlFinalWritePlanContext,
    functions: std::sync::Arc<dyn crate::compiler::SqlFunctionCatalog>,
    sealed_functions: std::sync::Arc<novarocks_functions::PureEngineFunctionCatalog>,
    constant_policy: novarocks_functions::ConstantValidation,
    control: &crate::compiler::SqlCompileControl,
) -> Result<crate::compiler::SqlAuthoredPhysicalPlan, crate::compiler::SqlCompileError> {
    crate::planner::physical::plan_local_windows(
        &mut physical,
        final_write.plan.dop_domain.requested,
        final_write.plan.dop_domain.domain,
        control,
    )?;
    crate::planner::physical::runtime_filter_placement::place_runtime_filters_for_compiled(
        &mut physical,
        settings,
        &crate::analysis::scalar_effects::ScalarEffectQuery {
            functions: Some(functions.as_ref()),
            control,
        },
        control,
    )?;
    let (final_context, finalized_targets) = final_write.into_parts();
    let (version, dop_domain, reads) = final_context.into_parts();
    let draft = crate::planner::distributed::build::lower_final_physical_write_plan(
        &physical,
        version,
        dop_domain,
        crate::planner::distributed::build::FinalWriteLowering {
            reads,
            write: sink,
            write_target_ordinal,
            auxiliary,
            targets: finalized_targets.0,
        },
        functions,
        sealed_functions,
        constant_policy,
        control,
    )
    .map_err(final_lowering_error)?;
    draft
        .finish_with_dependency_observer_observed(control)
        .map_err(final_plan_publication_error)
}

/// SQL-owned, immutable CTAS source artifact. Its optimizer graph never
/// leaves this module; application code may inspect only the source schema,
/// stable capture fingerprint, and sealed write plan derived from it.
#[derive(Clone, Debug)]
pub struct DmlCtasSourcePlan {
    constant_policy: novarocks_functions::ConstantValidation,
    semantic_settings: crate::sql_mode::SqlSemanticSettings,
    private_output_domain: bool,
    output_domains: Box<[novarocks_physical_plan::ResultValueDomain]>,
    output_names: Box<[String]>,
    optimized: crate::optimizer::OptimizedOperatorNode,
    function_catalog: std::sync::Arc<dyn crate::compiler::SqlFunctionCatalog>,
    sealed_functions: std::sync::Arc<novarocks_functions::PureEngineFunctionCatalog>,
    policy_applied: bool,
}

/// One source output field exposed to CTAS target admission.
#[derive(Clone, Debug, PartialEq)]
pub struct DmlSourceColumn {
    pub domain: novarocks_physical_plan::ResultValueDomain,
    pub name: String,
    pub value_type: novarocks_scalar_types::FunctionValueType,
}

impl DmlSourceColumn {
    /// Bind values requiring conversion to the staged writer declaration.
    pub fn uses_connector_write_projection(&self) -> bool {
        fn needs_projection(value: &novarocks_scalar_types::ValueTypeRef) -> bool {
            matches!(
                value.kind(),
                novarocks_scalar_types::ValueKind::Scalar(
                    arrow::datatypes::DataType::Int8 | arrow::datatypes::DataType::Int16
                )
            ) || value.temporal().is_some()
                || value.kind().ordinary_byte_execution_layout().is_some()
                || (0..value.child_count())
                    .any(|index| value.child_type_at(index).is_some_and(needs_projection))
        }
        needs_projection(self.value_type.value_type())
    }

    /// Persistence uses the complete SQL declaration, including every child domain.
    pub fn has_private_persistence_domain(&self) -> bool {
        crate::planning::mv::has_private_persistence_domain(self.value_type.value_type())
    }
}

impl DmlCtasSourcePlan {
    /// Complete declared private domains survive even when Arrow fields omit markers.
    pub fn has_private_output_domain(&self) -> bool {
        self.private_output_domain
    }

    pub fn output_columns(&self) -> Vec<DmlSourceColumn> {
        self.optimized
            .output_columns
            .iter()
            .zip(self.output_domains.iter().copied())
            .zip(self.output_names.iter())
            .map(|((column, domain), name)| DmlSourceColumn {
                domain,
                name: name.clone(),
                value_type: column.value_type.clone(),
            })
            .collect()
    }
}

/// Compile one CTAS source into an opaque SQL artifact. The source must be
/// optimized, but no distributed sink is selected until the application has
/// completed target admission.
pub fn compile_ctas_source(
    mut request: crate::compiler::SqlOptimizeRequest<'_>,
    aliases: Option<&[String]>,
    with_data: bool,
) -> Result<DmlCtasSourcePlan, crate::compiler::SqlCompileError> {
    let output_names = request.prepare_ctas(aliases, with_data)?.into_boxed_slice();
    let constant_policy = request.constant_policy();
    let semantic_settings = request.semantic_settings().clone();
    let compiled = crate::compiler::SqlCompiler::optimize(request)?
        .into_optimized_output()
        .map_err(|_| "CTAS source did not produce optimized SQL facts".to_string())?;
    if output_names.len() != compiled.optimized_tree.output_columns.len() {
        return Err(crate::compiler::SqlCompileError::Compilation(
            "CTAS output definition width changed during optimization".into(),
        ));
    }
    let output_domains = compiled
        .root_semantics
        .domains(&compiled.optimized_tree.output_columns)?
        .into_boxed_slice();
    let private_output_domain = compiled.root_semantics.has_private_persistence_domain();
    Ok(DmlCtasSourcePlan {
        constant_policy,
        semantic_settings,
        private_output_domain,
        output_domains,
        output_names,
        optimized: compiled.optimized_tree,
        function_catalog: compiled.function_catalog,
        sealed_functions: compiled.sealed_functions,
        policy_applied: compiled.policy_applied,
    })
}

/// Attach the admitted CTAS sink, then state the source reads before lowering
/// the completed writer graph.
pub fn begin_final_ctas_connector_write_plan(
    source: &DmlCtasSourcePlan,
    mut sink: DmlWritePlanInput,
    write_target_ordinal: novarocks_connector_types::WriteTargetOrdinal,
    statistics: &[novarocks_connector_api::connector::StatisticsRequiredAggregation],
    settings: &crate::compiler::SessionOptimizerSettings,
    decimal_overflow_policy: novarocks_scalar_types::DecimalOverflowPolicy,
    control: &crate::compiler::SqlCompileControl,
    pipeline_dop: novarocks_physical_plan::PipelineDopRequest,
) -> Result<
    (
        DmlWriteCompletion,
        Box<[crate::compiler::ConnectorReadNeed]>,
    ),
    crate::compiler::SqlCompileError,
> {
    bind_ctas_write_projection(source, &mut sink.0, control)?;
    let mut physical =
        crate::planner::optimizer_bridge::to_physical_plan(&source.optimized, control)?;
    let target_schema =
        crate::planner::distributed::write::sink::target_schema_from_sql_write_plan_input(
            &sink.0, control,
        )?;
    let auxiliary = crate::planner::distributed::write::auxiliary::plan_writer_statistics(
        &[
            crate::planner::distributed::write::auxiliary::WriterStatisticsTargetInput {
                target: write_target_ordinal,
                input_schema: target_schema.as_ref(),
                input_columns: &sink.0.contract.input_columns,
                requirements: statistics,
            },
        ],
        source.function_catalog.as_ref(),
        decimal_overflow_policy,
        source.constant_policy,
        control,
    )?;
    let effects = crate::analysis::scalar_effects::ScalarEffectQuery {
        functions: Some(source.function_catalog.as_ref()),
        control,
    };
    crate::planner::physical::plan_local_windows(
        &mut physical,
        pipeline_dop.requested,
        pipeline_dop.domain,
        control,
    )?;
    crate::planner::physical::runtime_filter_placement::place_runtime_filters_for_compiled(
        &mut physical,
        settings,
        &effects,
        control,
    )?;
    let (physical, needs, system_needs) =
        crate::compiler::collect_connector_inputs(physical, 0, settings, true, &effects)?;
    Ok((
        DmlWriteCompletion {
            pipeline_dop,
            constant_policy: source.constant_policy,
            functions: source.function_catalog.clone(),
            sealed_functions: source.sealed_functions.clone(),
            physical,
            system_needs,
            sink,
            write_target_ordinal,
            auxiliary,
            policy_applied: source.policy_applied,
        },
        needs,
    ))
}

fn bind_ctas_write_projection(
    source: &DmlCtasSourcePlan,
    sink: &mut crate::planner::distributed::write::contract::SqlWritePlanInput,
    control: &crate::compiler::SqlCompileControl,
) -> Result<(), crate::compiler::SqlCompileError> {
    use crate::analysis::{ExprKind, TypedExpr};
    use crate::analyzer::write_assignment;
    use crate::compiler::SqlCompileError;
    let output = &source.optimized.output_columns;
    let fields = &sink.contract.target.fields;
    let inputs = &sink.contract.input_columns;
    if !matches!(sink.input, ConnectorWriteInputBinding::RootOutputByOrdinal)
        || output.len() != inputs.len()
        || fields.len() != inputs.len()
    {
        return Err(SqlCompileError::InvalidRequest(
            "CTAS source width or input order differs from the admitted writer".into(),
        ));
    }
    let mut project = Vec::with_capacity(output.len());
    let mut requires_conversion = false;
    for (ordinal, ((column, input), field)) in output.iter().zip(inputs).zip(fields).enumerate() {
        let site = write_assignment::write_assignment_site_for_column(
            ordinal,
            input,
            field.storage_type.clone(),
            control,
        )?;
        let expression = TypedExpr {
            kind: ExprKind::ColumnRef {
                column_id: column.column_id,
                qualifier: None,
                column: column.name.clone(),
            },
            value_type: column.value_type.clone(),
        };
        let value = write_assignment::bind_write_assignment_value(
            expression,
            &site,
            novarocks_sql_parser::SYNTHETIC,
            source.function_catalog.as_ref(),
            &source.semantic_settings,
            source.constant_policy,
            control,
        )?;
        requires_conversion |= !matches!(value.kind, ExprKind::ColumnRef { .. });
        project.push(value);
    }
    sink.root_output_exprs = requires_conversion.then_some(project);
    Ok(())
}

/// Connector route facts that SQL binds to a change-stream producer. Exact
/// producer-output occurrences are frozen upstream; neither SQL nor the
/// application reconstructs identity from display names.
#[derive(Clone, Debug)]
pub struct DmlChangeStreamRoute {
    pub route_id: novarocks_connector_types::ConnectorWriteRouteId,
    /// The begin session's dense, query-local ordinal for the logical write
    /// target this branch feeds. It is the branch's whole identity: nothing
    /// downstream recovers a cohort, an operation, or a placement from it.
    pub write_target_ordinal: novarocks_connector_types::WriteTargetOrdinal,
    pub accepted_effects: Vec<novarocks_connector_types::ConnectorRowMutationEffect>,
    /// Connector-signed bindings from target-field token to the exact producer
    /// output occurrence. SQL validates these ordinals against the completed
    /// producer; it never recovers them from display names.
    pub input_ordinals: Vec<novarocks_connector_api::connector::ConnectorMutationRouteInput>,
    pub requirements:
        novarocks_connector_api::connector::write_stack::ConnectorWriteRouteRequirements,

    pub sink: DmlWritePlanInput,
}

/// Connector-selected ordinary aggregate requirements for exactly one routed
/// change-stream write target. The target key is explicit so SQL can prove
/// that the requirements cover the same closed target set as the router.
#[derive(Clone, Debug)]
pub struct DmlChangeStreamStatisticsTarget {
    pub write_target_ordinal: novarocks_connector_types::WriteTargetOrdinal,
    pub requirements: Vec<novarocks_connector_api::connector::StatisticsRequiredAggregation>,
}

/// SQL-only specification of a generated row-mutation producer.
// Design: ADR-0453 (docs/adr/ADR-0453-bind-iceberg-row-changes-to-the-target-version.md)
/// Exact match SELECT occurrences. Aliases are for display only.
#[derive(Clone, Debug)]
pub struct DmlMatchLayout {
    pub file: usize,
    pub position: usize,
    pub row_id: Option<usize>,
    pub file_metadata: Option<[usize; 2]>,
    pub action: Option<usize>,
    /// Indexed by the bound target ordinal, in writer order.
    pub columns: Vec<DmlMatchColumn>,
}

#[derive(Clone, Debug)]
pub struct DmlMatchColumn {
    pub before: usize,
    pub update: Option<usize>,
    pub insert: Option<usize>,
}

/// One WHEN, in authored order. Slots are (target ordinal, match output ordinal).
#[derive(Clone, Debug)]
pub struct DmlMergeClause {
    pub effect: novarocks_connector_types::ConnectorRowMutationEffect,
    pub values: Vec<(usize, usize)>,
}

#[derive(Clone, Debug)]
pub enum DmlChangeStreamKind {
    /// One row per selected clause. The first `keys` child slots carry
    /// original locator values, even when a new key is assigned.
    Keyed {
        layout: DmlMatchLayout,
        target_columns: Vec<novarocks_catalog_types::schema::ColumnDef>,
        keys: usize,
        clauses: Vec<DmlMergeClause>,
    },
    Delete {
        position_input: [usize; 4],
    },
    Update {
        layout: DmlMatchLayout,
        target_columns: Vec<novarocks_catalog_types::schema::ColumnDef>,
    },
    Merge {
        layout: DmlMatchLayout,
        target_columns: Vec<novarocks_catalog_types::schema::ColumnDef>,
        clauses: Vec<DmlMergeClause>,
        primary: Option<usize>,
    },
}

/// Optional duplicate-match assertion installed immediately before change
/// event expansion.  It is a pure SQL physical constraint; lifecycle and
/// connector fencing remain application-owned.
#[derive(Clone, Debug)]
pub struct DmlPreExpandKeyedAssert {
    /// Partition by this prefix of the full uniqueness key.
    pub partition_key_count: Option<usize>,
    pub declared_violation: Option<novarocks_failure_types::FailureReason>,
    /// Exact output occurrence in the ChangeEventExpand child.
    /// None explicitly preserves the existing all-row assertion.
    /// Some names an already materialized Boolean; SQL never reevaluates it.
    pub applicability_output_ordinal: Option<usize>,
    /// Ordered pairs of exact child output ordinal and diagnostic key label.
    pub key_columns: Vec<(usize, String)>,
    pub message_prefix: String,
}

/// A request that consumes one immutable compile input and a fully admitted,
/// connector-signed SQL write route set.
pub struct DmlChangeStreamCompileRequest<'a> {
    pub optimize_request: crate::compiler::SqlOptimizeRequest<'a>,
    pub kind: DmlChangeStreamKind,
    pub routes: Vec<DmlChangeStreamRoute>,
    pub statistics_targets: Vec<DmlChangeStreamStatisticsTarget>,
    pub pre_expand_keyed_assert: Option<DmlPreExpandKeyedAssert>,
    pub shape: DmlWritePlanShape,
}

/// Staged final-plan request, kept separate from the current production
/// carrier so callers cannot select a partial migration at runtime.
pub struct DmlFinalChangeStreamCompileRequest<'a> {
    pub optimize_request: crate::compiler::SqlOptimizeRequest<'a>,
    pub kind: DmlChangeStreamKind,
    pub routes: Vec<DmlChangeStreamRoute>,
    pub statistics_targets: Vec<DmlChangeStreamStatisticsTarget>,
    pub pre_expand_keyed_assert: Option<DmlPreExpandKeyedAssert>,
    pub shape: DmlWritePlanShape,
    pub final_write: DmlFinalWritePlanContext,
}

pub(crate) struct DmlFinalChangeStreamSealContext {
    pub(crate) input_completion: novarocks_physical_plan::FragmentInputCompletion,
    pub(crate) pre_expand_keyed_assert: Option<DmlPreExpandKeyedAssert>,
    pub(crate) shape: DmlWritePlanShape,
    pub(crate) final_write: DmlFinalWritePlanContext,
}

/// Which terminal shape a sealed write plan should take.
///
/// Both exist only while callers move from the terminal-sink form to the NCP-6
/// dataflow form one at a time. A caller states it explicitly rather than
/// inheriting a default, because the two shapes need different coordinator and
/// backend handling and a silently wrong default would surface as a runtime
/// failure rather than a compile error.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum DmlWritePlanShape {
    /// The writer is an ordinary node whose rows gather into one Root finish
    /// fragment ending in the ordinary result sink.
    #[default]
    Dataflow,
}

/// Optimizer policy for generated mutation change streams.  This stays in the
/// SQL facade so callers do not reproduce a physical-plan safety rule.
pub fn dml_change_stream_optimizer_settings() -> crate::optimizer::options::SessionOptimizerSettings
{
    // A generated mutation plan carries before/after rows over independent
    // branches. A query runtime filter can describe only one branch, so it
    // must not suppress locator rows required by a DELETE route.
    // ContentApply authors its own target demand after the complete weighted
    // input. That filter is placed during lowering from its admitted fields.
    crate::optimizer::options::SessionOptimizerSettings {
        enable_global_runtime_filter: Some(false),
        ..Default::default()
    }
}

/// Staged final change-stream contract and its typed writer destinations.
pub struct DmlFinalChangeStreamPlan {
    physical_plan: crate::compiler::SqlAuthoredPhysicalPlan,
    writer_routes: Vec<DmlFinalChangeStreamWriterRoute>,
}

/// An optimized change stream whose connector reads have been stated but not
/// frozen. The application supplies their exact facts before lowering.
pub struct DmlChangeStreamCompletion {
    pipeline_dop: novarocks_physical_plan::PipelineDopRequest,
    required_repair_scope:
        Option<crate::planner::physical::required_repair_scope::RetainedRepairScope>,
    input_completion: novarocks_physical_plan::FragmentInputCompletion,
    constant_policy: novarocks_functions::ConstantValidation,
    functions: std::sync::Arc<dyn crate::compiler::SqlFunctionCatalog>,
    sealed_functions: std::sync::Arc<novarocks_functions::PureEngineFunctionCatalog>,
    physical: crate::planner::physical::PhysicalPlanNode,
    dag: crate::planner::distributed::write::change_stream::ChangeStreamWriteDagSpec,
    auxiliary: crate::planner::distributed::write::auxiliary::WriterAuxiliaryPlan,
    policy_applied: bool,
}

impl DmlChangeStreamCompletion {
    /// Whether a row filter or column mask took part in the statement. It
    /// counts as applied until the owner of the analysis says so.
    pub(crate) fn with_policy_applied(mut self, applied: bool) -> Self {
        self.policy_applied = applied;
        self
    }

    pub fn finish(
        self,
        version: novarocks_physical_plan::PlanVersionId,
        reads: DmlFinalizedConnectorReadSet,
        finalized_targets: DmlFinalizedWriteTargetSet,
        control: &crate::compiler::SqlCompileControl,
    ) -> Result<DmlFinalChangeStreamPlan, crate::compiler::SqlCompileError> {
        let dop_domain = self.pipeline_dop.domain;
        let reads = reads.into_optional();
        let draft =
            crate::planner::distributed::build::lower_final_change_stream_write_plan_with_scope(
                &self.physical,
                version,
                dop_domain,
                crate::planner::distributed::build::FinalChangeStreamWriteLowering {
                    reads,
                    dag: self.dag,
                    input_completion: self.input_completion,
                    auxiliary: &self.auxiliary,
                    targets: finalized_targets.0,
                },
                self.required_repair_scope,
                self.functions,
                self.sealed_functions,
                self.constant_policy,
                control,
            )
            .map_err(final_lowering_error)?;
        let physical_plan = draft
            .with_policy_applied(self.policy_applied)
            .finish_with_dependency_observer_observed(control)
            .map_err(final_plan_publication_error)?;
        let writer_routes = completed_change_stream_writer_routes(physical_plan.plan())?;
        Ok(DmlFinalChangeStreamPlan {
            physical_plan,
            writer_routes,
        })
    }
}

#[expect(
    clippy::too_many_arguments,
    reason = "This transition consumes separately frozen producer, route, statistics, and policy facts; a wrapper would hide their distinct owners."
)]
pub(crate) fn begin_final_change_stream_producer_with_effect_ordinal(
    producer: crate::optimizer::OptimizedOperatorNode,
    routes: Vec<DmlChangeStreamRoute>,
    statistics_targets: Vec<DmlChangeStreamStatisticsTarget>,
    effect_output_ordinal: usize,
    functions: std::sync::Arc<dyn crate::compiler::SqlFunctionCatalog>,
    sealed_functions: std::sync::Arc<novarocks_functions::PureEngineFunctionCatalog>,
    pre_expand_keyed_assert: Option<DmlPreExpandKeyedAssert>,
    shape: DmlWritePlanShape,
    input_completion: novarocks_physical_plan::FragmentInputCompletion,
    decimal_overflow_policy: novarocks_scalar_types::DecimalOverflowPolicy,
    constant_policy: novarocks_functions::ConstantValidation,
    control: &crate::compiler::SqlCompileControl,
    pipeline_dop: novarocks_physical_plan::PipelineDopRequest,
) -> Result<
    (
        DmlChangeStreamCompletion,
        Box<[crate::compiler::ConnectorReadNeed]>,
    ),
    crate::compiler::SqlCompileError,
> {
    begin_final_change_stream_producer_with_scope(
        producer,
        routes,
        statistics_targets,
        effect_output_ordinal,
        functions,
        sealed_functions,
        pre_expand_keyed_assert,
        shape,
        input_completion,
        decimal_overflow_policy,
        constant_policy,
        None,
        control,
        pipeline_dop,
    )
}

#[expect(
    clippy::too_many_arguments,
    reason = "A scoped producer adds its checked placement to the original write inputs."
)]
pub(crate) fn begin_final_change_stream_producer_with_scope(
    producer: crate::optimizer::OptimizedOperatorNode,
    routes: Vec<DmlChangeStreamRoute>,
    statistics_targets: Vec<DmlChangeStreamStatisticsTarget>,
    effect_output_ordinal: usize,
    functions: std::sync::Arc<dyn crate::compiler::SqlFunctionCatalog>,
    sealed_functions: std::sync::Arc<novarocks_functions::PureEngineFunctionCatalog>,
    pre_expand_keyed_assert: Option<DmlPreExpandKeyedAssert>,
    shape: DmlWritePlanShape,
    input_completion: novarocks_physical_plan::FragmentInputCompletion,
    decimal_overflow_policy: novarocks_scalar_types::DecimalOverflowPolicy,
    constant_policy: novarocks_functions::ConstantValidation,
    required_repair_scope: Option<
        crate::planner::physical::required_repair_scope::RequiredRepairScope,
    >,
    control: &crate::compiler::SqlCompileControl,
    pipeline_dop: novarocks_physical_plan::PipelineDopRequest,
) -> Result<
    (
        DmlChangeStreamCompletion,
        Box<[crate::compiler::ConnectorReadNeed]>,
    ),
    crate::compiler::SqlCompileError,
> {
    let functions = crate::compiler::admit_owned_function_catalog(functions, &sealed_functions);
    let crate::optimizer::operator::Operator::PhysicalChangeEventExpand(expand) = &producer.op
    else {
        return Err("change-stream producer root must be the ChangeEventExpand"
            .to_string()
            .into());
    };
    let effect_output = producer
        .output_columns
        .get(effect_output_ordinal)
        .ok_or_else(|| "change-stream effect output ordinal is out of bounds".to_string())?;
    if effect_output.column_id != expand.effect_column_id {
        return Err(
            "change-stream effect output ordinal does not identify the ChangeEventExpand effect"
                .to_string()
                .into(),
        );
    }
    let auxiliary = plan_change_stream_writer_statistics(
        &routes,
        statistics_targets,
        functions.as_ref(),
        decimal_overflow_policy,
        constant_policy,
        control,
    )?;
    let mut dag = bind_route_layout(&producer.output_columns, routes, effect_output_ordinal)?;
    dag.old_row_selection = expand.old_row_selection;
    let mut physical = crate::planner::optimizer_bridge::to_physical_plan(&producer, control)?;
    if let Some(scope) = &required_repair_scope {
        scope.prepare_singleton(&mut physical, control)?;
    }
    let settings = dml_change_stream_optimizer_settings();
    match shape {
        DmlWritePlanShape::Dataflow => {}
    }
    if let Some(assertion) = pre_expand_keyed_assert {
        crate::planner::pipeline::insert_pre_expand_keyed_assert(
            &mut physical,
            &crate::planner::physical::PreExpandKeyedAssertSpec {
                partition_key_count: assertion.partition_key_count,
                applicability_output_ordinal: assertion.applicability_output_ordinal,
                declared_violation: assertion.declared_violation,
                key_columns: assertion.key_columns,
                message_prefix: assertion.message_prefix,
            },
        )?;
    }
    let effects = crate::analysis::scalar_effects::ScalarEffectQuery {
        functions: Some(functions.as_ref()),
        control,
    };
    crate::planner::physical::plan_local_windows(
        &mut physical,
        pipeline_dop.requested,
        pipeline_dop.domain,
        control,
    )?;
    crate::planner::physical::runtime_filter_placement::place_runtime_filters_for_compiled(
        &mut physical,
        &settings,
        &effects,
        control,
    )?;
    let (physical, needs) =
        crate::compiler::collect_connector_needs(physical, 0, &settings, &effects)?;
    let required_repair_scope = required_repair_scope
        .as_ref()
        .map(|claim| claim.validate(&physical, control))
        .transpose()?
        .map(|scope| scope.retain());
    Ok((
        DmlChangeStreamCompletion {
            pipeline_dop,
            required_repair_scope,
            input_completion,
            constant_policy,
            functions,
            sealed_functions,
            physical,
            dag,
            auxiliary,
            policy_applied: true,
        },
        needs,
    ))
}

#[derive(Clone, Debug)]
pub struct DmlFinalChangeStreamWriterRoute {
    pub route_id: novarocks_connector_types::ConnectorWriteRouteId,
    pub write_target_ordinal: novarocks_connector_types::WriteTargetOrdinal,
    pub accepted_effects: Vec<novarocks_connector_types::ConnectorRowMutationEffect>,
    pub writer_fragment_id: novarocks_physical_plan::FragmentId,
}

impl DmlFinalChangeStreamPlan {
    pub fn physical_plan(&self) -> &novarocks_physical_plan::PhysicalPlan {
        self.physical_plan.plan()
    }

    pub fn into_parts(
        self,
    ) -> (
        crate::compiler::SqlAuthoredPhysicalPlan,
        Vec<DmlFinalChangeStreamWriterRoute>,
    ) {
        (self.physical_plan, self.writer_routes)
    }
}

fn build_dml_change_events(
    kind: DmlChangeStreamKind,
    tree: crate::optimizer::OptimizedOperatorNode,
    control: &crate::compiler::SqlCompileControl,
    functions: &dyn crate::compiler::SqlFunctionCatalog,
    keyed_assert: &mut Option<DmlPreExpandKeyedAssert>,
) -> Result<crate::optimizer::OptimizedOperatorNode, crate::compiler::SqlCompileError> {
    let producer = match kind {
        DmlChangeStreamKind::Keyed {
            layout,
            target_columns,
            keys,
            clauses,
        } => {
            let (producer, applicability) = keyed::expand(
                tree,
                &target_columns,
                keys,
                clauses,
                control,
                layout,
                functions,
            )?;
            if let Some(ordinal) = applicability {
                let assertion = keyed_assert
                    .as_mut()
                    .ok_or("Keyed MERGE requires a duplicate-match assertion")?;
                assertion.applicability_output_ordinal = Some(ordinal);
            }
            producer
        }
        DmlChangeStreamKind::Delete { position_input } => {
            if keyed_assert.is_some() {
                return Err("plain DELETE does not accept a matched-row assertion".into());
            }
            build_delete_change_event_expand(tree, position_input, control)?
        }
        DmlChangeStreamKind::Update {
            layout,
            target_columns,
        } => build_update_change_event_expand(tree, &target_columns, control, layout)?,
        DmlChangeStreamKind::Merge {
            layout,
            target_columns,
            clauses,
            primary,
        } => {
            let (producer, applicability_ordinal) = build_merge_change_event_expand(
                tree,
                &target_columns,
                clauses,
                primary,
                control,
                layout,
                functions,
            )?;
            if let Some(assertion) = keyed_assert {
                assertion.applicability_output_ordinal = Some(applicability_ordinal);
            }
            producer
        }
    };
    Ok(producer)
}

/// Optimize a generated change stream and state every connector read before
/// its writer graph is lowered against the frozen connector facts.
pub fn begin_final_dml_change_stream(
    request: DmlChangeStreamCompileRequest<'_>,
    decimal_overflow_policy: novarocks_scalar_types::DecimalOverflowPolicy,
    pipeline_dop: novarocks_physical_plan::PipelineDopRequest,
) -> Result<
    (
        DmlChangeStreamCompletion,
        Box<[crate::compiler::ConnectorReadNeed]>,
    ),
    crate::compiler::SqlCompileError,
> {
    let constant_policy = request.optimize_request.constant_policy();
    let control = request.optimize_request.control().clone();
    let compiled = crate::compiler::SqlCompiler::optimize(request.optimize_request)?
        .into_optimized_output()
        .map_err(|_| "change-stream intent did not produce an optimized SQL plan".to_string())?;
    let mut keyed_assert = request.pre_expand_keyed_assert;
    let mut producer = build_dml_change_events(
        request.kind,
        compiled.optimized_tree,
        &control,
        compiled.function_catalog.as_ref(),
        &mut keyed_assert,
    )?;
    attach_change_write_inputs(&mut producer, &request.routes, &control)?;
    let effect_output_ordinal = producer
        .output_columns
        .len()
        .checked_sub(1)
        .ok_or_else(|| "change-stream producer has no effect output occurrence".to_string())?;
    let (completion, needs) = begin_final_change_stream_producer_with_effect_ordinal(
        producer,
        request.routes,
        request.statistics_targets,
        effect_output_ordinal,
        compiled.function_catalog,
        compiled.sealed_functions,
        keyed_assert,
        request.shape,
        novarocks_physical_plan::FragmentInputCompletion::MayShortCircuit,
        decimal_overflow_policy,
        constant_policy,
        &control,
        pipeline_dop,
    )?;
    Ok((
        completion.with_policy_applied(compiled.policy_applied),
        needs,
    ))
}

/// Compile a generated change stream into the staged final physical contract.
pub fn compile_final_dml_change_stream(
    request: DmlFinalChangeStreamCompileRequest<'_>,
    decimal_overflow_policy: novarocks_scalar_types::DecimalOverflowPolicy,
) -> Result<DmlFinalChangeStreamPlan, crate::compiler::SqlCompileError> {
    let constant_policy = request.optimize_request.constant_policy();
    let control = request.optimize_request.control().clone();
    let compiled = crate::compiler::SqlCompiler::optimize(request.optimize_request)?
        .into_optimized_output()
        .map_err(|_| "change-stream intent did not produce an optimized SQL plan".to_string())?;
    let mut keyed_assert = request.pre_expand_keyed_assert;
    let producer = build_dml_change_events(
        request.kind,
        compiled.optimized_tree,
        &control,
        compiled.function_catalog.as_ref(),
        &mut keyed_assert,
    )?;
    seal_final_change_stream_producer(
        producer,
        request.routes,
        request.statistics_targets,
        compiled.function_catalog,
        compiled.sealed_functions,
        DmlFinalChangeStreamSealContext {
            pre_expand_keyed_assert: keyed_assert,
            input_completion: novarocks_physical_plan::FragmentInputCompletion::MayShortCircuit,
            shape: request.shape,
            final_write: request.final_write,
        },
        decimal_overflow_policy,
        constant_policy,
        &control,
    )
}

pub(crate) fn seal_final_change_stream_producer(
    mut producer: crate::optimizer::OptimizedOperatorNode,
    routes: Vec<DmlChangeStreamRoute>,
    statistics_targets: Vec<DmlChangeStreamStatisticsTarget>,
    functions: std::sync::Arc<dyn crate::compiler::SqlFunctionCatalog>,
    sealed_functions: std::sync::Arc<novarocks_functions::PureEngineFunctionCatalog>,
    context: DmlFinalChangeStreamSealContext,
    decimal_overflow_policy: novarocks_scalar_types::DecimalOverflowPolicy,
    constant_policy: novarocks_functions::ConstantValidation,
    control: &crate::compiler::SqlCompileControl,
) -> Result<DmlFinalChangeStreamPlan, crate::compiler::SqlCompileError> {
    attach_change_write_inputs(&mut producer, &routes, control)?;
    let crate::optimizer::operator::Operator::PhysicalChangeEventExpand(expand) = &producer.op
    else {
        return Err("change-stream producer root must be the ChangeEventExpand"
            .to_string()
            .into());
    };
    let effect_output_ordinal = producer
        .output_columns
        .len()
        .checked_sub(1)
        .ok_or_else(|| "change-stream producer has no effect output occurrence".to_string())?;
    if producer.output_columns[effect_output_ordinal].column_id != expand.effect_column_id {
        return Err(
            "change-stream producer effect must be its final ordered output occurrence"
                .to_string()
                .into(),
        );
    }
    seal_final_change_stream_producer_with_effect_ordinal(
        producer,
        routes,
        statistics_targets,
        effect_output_ordinal,
        functions,
        sealed_functions,
        context,
        decimal_overflow_policy,
        constant_policy,
        control,
    )
}

pub(crate) fn seal_final_change_stream_producer_with_effect_ordinal(
    producer: crate::optimizer::OptimizedOperatorNode,
    routes: Vec<DmlChangeStreamRoute>,
    statistics_targets: Vec<DmlChangeStreamStatisticsTarget>,
    effect_output_ordinal: usize,
    functions: std::sync::Arc<dyn crate::compiler::SqlFunctionCatalog>,
    sealed_functions: std::sync::Arc<novarocks_functions::PureEngineFunctionCatalog>,
    context: DmlFinalChangeStreamSealContext,
    decimal_overflow_policy: novarocks_scalar_types::DecimalOverflowPolicy,
    constant_policy: novarocks_functions::ConstantValidation,
    control: &crate::compiler::SqlCompileControl,
) -> Result<DmlFinalChangeStreamPlan, crate::compiler::SqlCompileError> {
    let functions = crate::compiler::admit_owned_function_catalog(functions, &sealed_functions);
    let crate::optimizer::operator::Operator::PhysicalChangeEventExpand(expand) = &producer.op
    else {
        return Err("change-stream producer root must be the ChangeEventExpand"
            .to_string()
            .into());
    };
    let effect_output = producer
        .output_columns
        .get(effect_output_ordinal)
        .ok_or_else(|| "change-stream effect output ordinal is out of bounds".to_string())?;
    if effect_output.column_id != expand.effect_column_id {
        return Err(
            "change-stream effect output ordinal does not identify the ChangeEventExpand effect"
                .to_string()
                .into(),
        );
    }
    let auxiliary = plan_change_stream_writer_statistics(
        &routes,
        statistics_targets,
        functions.as_ref(),
        decimal_overflow_policy,
        constant_policy,
        control,
    )?;
    let mut dag = bind_route_layout(&producer.output_columns, routes, effect_output_ordinal)?;
    dag.old_row_selection = expand.old_row_selection;
    let keyed_assert = context.pre_expand_keyed_assert.map(|assertion| {
        crate::planner::physical::PreExpandKeyedAssertSpec {
            partition_key_count: assertion.partition_key_count,
            applicability_output_ordinal: assertion.applicability_output_ordinal,
            declared_violation: assertion.declared_violation,
            key_columns: assertion.key_columns,
            message_prefix: assertion.message_prefix,
        }
    });
    let mut physical = crate::planner::optimizer_bridge::to_physical_plan(&producer, control)?;
    let settings = dml_change_stream_optimizer_settings();
    match context.shape {
        DmlWritePlanShape::Dataflow => {}
    }
    if let Some(keyed_assert) = keyed_assert {
        crate::planner::pipeline::insert_pre_expand_keyed_assert(&mut physical, &keyed_assert)?;
    }
    crate::planner::physical::plan_local_windows(
        &mut physical,
        context.final_write.plan.dop_domain.requested,
        context.final_write.plan.dop_domain.domain,
        control,
    )?;
    crate::planner::physical::runtime_filter_placement::place_runtime_filters_for_compiled(
        &mut physical,
        &settings,
        &crate::analysis::scalar_effects::ScalarEffectQuery {
            functions: Some(functions.as_ref()),
            control,
        },
        control,
    )?;
    let (final_context, finalized_targets) = context.final_write.into_parts();
    let (version, dop_domain, reads) = final_context.into_parts();
    let draft = crate::planner::distributed::build::lower_final_change_stream_write_plan(
        &physical,
        version,
        dop_domain,
        crate::planner::distributed::build::FinalChangeStreamWriteLowering {
            reads,
            dag,
            input_completion: context.input_completion,
            auxiliary: &auxiliary,
            targets: finalized_targets.0,
        },
        functions,
        sealed_functions,
        constant_policy,
        control,
    )
    .map_err(final_lowering_error)?;
    let physical_plan = draft
        .finish_with_dependency_observer_observed(control)
        .map_err(final_plan_publication_error)?;
    let writer_routes = completed_change_stream_writer_routes(physical_plan.plan())?;
    Ok(DmlFinalChangeStreamPlan {
        physical_plan,
        writer_routes,
    })
}

pub(crate) fn completed_change_stream_writer_routes(
    plan: &novarocks_physical_plan::PhysicalPlan,
) -> Result<Vec<DmlFinalChangeStreamWriterRoute>, String> {
    use novarocks_physical_plan::{FragmentSink, NodeKind, OutputRole};

    let mut routers = plan.fragments().values().filter_map(|fragment| {
        let FragmentSink::Router { routes, .. } = fragment.sink() else {
            return None;
        };
        Some(routes)
    });
    let routes = routers
        .next()
        .ok_or_else(|| "completed change-stream plan has no router sink".to_string())?;
    if routers.next().is_some() {
        return Err("completed change-stream plan has multiple router sinks".to_string());
    }
    routes
        .iter()
        .map(|route| {
            let edge = plan.edges().get(&route.edge).ok_or_else(|| {
                format!(
                    "completed change-stream route references absent edge {}",
                    route.edge.get()
                )
            })?;
            let receiver = plan
                .fragments()
                .get(&edge.destination.fragment)
                .ok_or_else(|| {
                    "completed change-stream route has no destination fragment".to_string()
                })?;
            let writer_fragment_id = match &receiver.nodes()[&receiver.root()].kind {
                NodeKind::PositionShard(spec) => {
                    let FragmentSink::Stream { edge } = receiver.sink() else {
                        return Err("position aggregation has no shard stream".into());
                    };
                    let edge = plan.edges().get(edge).ok_or_else(|| {
                        "completed position aggregation has no shard edge".to_string()
                    })?;
                    if edge.role
                        != (OutputRole::PositionShards {
                            group: spec.group,
                            target: route.write_target_ordinal,
                        })
                    {
                        return Err("completed position shard edge differs from its route".into());
                    }
                    edge.destination.fragment
                }
                _ => receiver.id(),
            };
            Ok(DmlFinalChangeStreamWriterRoute {
                route_id: route.route_id,
                write_target_ordinal: route.write_target_ordinal,
                accepted_effects: route.accepted_effects.to_vec(),
                writer_fragment_id,
            })
        })
        .collect()
}

fn plan_change_stream_writer_statistics(
    routes: &[DmlChangeStreamRoute],
    statistics_targets: Vec<DmlChangeStreamStatisticsTarget>,
    functions: &dyn crate::compiler::SqlFunctionCatalog,
    decimal_overflow_policy: novarocks_scalar_types::DecimalOverflowPolicy,
    constant_policy: novarocks_functions::ConstantValidation,
    control: &dyn novarocks_scalar_types::PureCompileControl,
) -> Result<
    crate::planner::distributed::write::auxiliary::WriterAuxiliaryPlan,
    crate::compiler::SqlCompileError,
> {
    use std::collections::{BTreeMap, BTreeSet};

    let mut writers = BTreeMap::<_, &DmlChangeStreamRoute>::new();
    for route in routes {
        if let Some(existing) = writers.insert(route.write_target_ordinal, route)
            && (route.sink.0.position_materialization.is_none()
                || existing.sink.0.position_materialization.is_none()
                || route.sink.0.contract != existing.sink.0.contract)
        {
            return Err(
                "change-stream statistics routes contain a duplicate target ordinal".into(),
            );
        }
    }
    let route_targets = writers.keys().copied().collect::<BTreeSet<_>>();

    let mut requirements_by_target = BTreeMap::new();
    for target in statistics_targets {
        if requirements_by_target
            .insert(target.write_target_ordinal, target.requirements)
            .is_some()
        {
            return Err(format!(
                "change-stream statistics repeat write target {}",
                target.write_target_ordinal.get()
            )
            .into());
        }
    }
    let statistics_target_set = requirements_by_target
        .keys()
        .copied()
        .collect::<BTreeSet<_>>();
    if statistics_target_set != route_targets {
        let missing = route_targets
            .difference(&statistics_target_set)
            .map(|target| target.get())
            .collect::<Vec<_>>();
        let extraneous = statistics_target_set
            .difference(&route_targets)
            .map(|target| target.get())
            .collect::<Vec<_>>();
        return Err(format!(
            "change-stream statistics target membership differs from routes; missing={missing:?}, extraneous={extraneous:?}"
        ).into());
    }

    let target_schemas = writers
        .values()
        .map(|route| {
            crate::planner::distributed::write::sink::target_schema_from_sql_write_plan_input(
                &route.sink.0,
                control,
            )
        })
        .collect::<Result<Vec<_>, _>>()?;
    let inputs = writers
        .values()
        .zip(target_schemas.iter())
        .map(|(route, schema)| {
            let requirements = requirements_by_target
                .get(&route.write_target_ordinal)
                .ok_or_else(|| {
                    format!(
                        "change-stream statistics lost write target {} after membership validation",
                        route.write_target_ordinal.get()
                    )
                })?;
            Ok(
                crate::planner::distributed::write::auxiliary::WriterStatisticsTargetInput {
                    target: route.write_target_ordinal,
                    input_schema: schema.as_ref(),
                    input_columns: &route.sink.0.contract.input_columns,
                    requirements,
                },
            )
        })
        .collect::<Result<Vec<_>, String>>()?;
    crate::planner::distributed::write::auxiliary::plan_writer_statistics(
        &inputs,
        functions,
        decimal_overflow_policy,
        constant_policy,
        control,
    )
}

fn bind_route_layout(
    output_columns: &[crate::analysis::OutputColumn],
    routes: Vec<DmlChangeStreamRoute>,
    effect_output_ordinal: usize,
) -> Result<crate::planner::distributed::write::change_stream::ChangeStreamWriteDagSpec, String> {
    use crate::planner::distributed::write::change_stream::{
        ChangeStreamWriteLayoutRequest, ChangeStreamWriteLayoutRoute,
        bind_change_stream_write_layout,
    };

    let routes = routes
        .into_iter()
        .map(|route| {
            Ok(ChangeStreamWriteLayoutRoute {
                route_id: route.route_id,
                write_target_ordinal: route.write_target_ordinal,
                accepted_effects: route.accepted_effects,
                input_ordinals: route.input_ordinals,
                requirements: route.requirements,

                sink: route.sink.0,
            })
        })
        .collect::<Result<Vec<_>, String>>()?;
    bind_change_stream_write_layout(ChangeStreamWriteLayoutRequest {
        producer_output_columns: output_columns,
        effect_output_ordinal,
        routes,
    })
}

/// The already signed writer route supplies the selected assignment's W/T.
/// Global event slots retain their nullable placeholders independently.
fn attach_change_write_inputs(
    producer: &mut crate::optimizer::OptimizedOperatorNode,
    routes: &[DmlChangeStreamRoute],
    control: &crate::compiler::SqlCompileControl,
) -> Result<(), crate::compiler::SqlCompileError> {
    use crate::planner::distributed::build::ContractLoweringError;
    use novarocks_scalar_types::{CompilePhase, PureCompileControl};
    let mut declarations = std::collections::BTreeMap::new();
    for route in routes {
        if !matches!(
            route.sink.0.contract.mode,
            crate::planner::distributed::write::contract::SqlWriteSinkMode::Data
                | crate::planner::distributed::write::contract::SqlWriteSinkMode::RowLineageData
        ) {
            continue;
        }
        // The signed projection owns each declaration. A user column can
        // have the same spelling as an internal key or clause marker.
        let fields = &route.sink.0.contract.target.fields;
        if fields.len() != route.input_ordinals.len() {
            return Err("change-stream route input width differs from its target".into());
        }
        for (source, field) in route.input_ordinals.iter().zip(fields) {
            let column = producer
                .output_columns
                .get(source.input_ordinal() as usize)
                .ok_or("change-stream writer declaration is outside the producer output")?;
            let input = field
                .column
                .declared_value_type_observed::<ContractLoweringError>(|| {
                    control
                        .checkpoint(CompilePhase::Validate, 1)
                        .map_err(Into::into)
                })
                .map_err(final_lowering_error)?;
            let declaration = novarocks_scalar_types::WriteInputDeclaration {
                input,
                storage: field.storage_type.clone(),
            };
            if let Some(original) = declarations.insert(column.column_id, declaration.clone())
                && original != declaration
            {
                return Err("change-stream routes disagree on their complete write input".into());
            }
        }
    }
    let crate::optimizer::operator::Operator::PhysicalChangeEventExpand(expand) = &mut producer.op
    else {
        return Err("generated change stream lost its original event expansion".into());
    };
    for event in &mut expand.events {
        for assignment in &mut event.assignments {
            if assignment.expr.is_none() {
                continue;
            }
            if let Some(declaration) = declarations.get(&assignment.output_column_id) {
                assignment.write_input = Some(declaration.clone());
            }
        }
    }
    Ok(())
}

fn build_delete_change_event_expand(
    child: crate::optimizer::OptimizedOperatorNode,
    ordinals: [usize; 4],
    control: &dyn novarocks_scalar_types::PureCompileControl,
) -> Result<crate::optimizer::OptimizedOperatorNode, crate::compiler::SqlCompileError> {
    use arrow::datatypes::DataType;
    use novarocks_connector_types::ConnectorRowMutationEffect;

    let mut arena = clone_scalar_arena(&child, "DELETE")?;
    let mut outputs = Vec::with_capacity(5);
    let mut assignments = Vec::with_capacity(4);
    let first = max_physical_column_id(&child) + 1;
    for (index, (ordinal, name)) in ordinals
        .into_iter()
        .zip(["_file", "_pos", "_spec_id", "_partition"])
        .enumerate()
    {
        let source = child
            .output_columns
            .get(ordinal)
            .ok_or("DELETE raw position input is absent")?;
        let ty = source.value_type.data_type();
        let valid = match index {
            0 => ty == &DataType::Utf8 && !source.value_type.nullable(),
            1 => ty == &DataType::Int64 && !source.value_type.nullable(),
            2 => ty == &DataType::Int32 && !source.value_type.nullable(),
            _ => matches!(ty, DataType::Struct(_)) && source.value_type.nullable(),
        };
        if !valid {
            return Err(format!(
                "DELETE raw position input {ordinal} has the wrong type or nullability"
            )
            .into());
        }
        let output = crate::column_id::ColumnId(first + index as u32);
        outputs.push(crate::analysis::OutputColumn {
            column_id: output,
            name: name.to_owned(),
            value_type: source.value_type.clone(),
            is_internal: true,
        });
        assignments.push(crate::optimizer::operator::ChangeEventOutputExpr {
            write_input: None,
            output_column_id: output,
            expr: Some(intern_column(&mut arena, source, control)?),
        });
    }
    let effect = crate::column_id::ColumnId(first + 4);
    outputs.push(crate::analysis::OutputColumn {
        column_id: effect,
        name: crate::common::change_stream::ROW_MUTATION_EFFECT_COLUMN.to_owned(),
        value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int8, false),
        is_internal: true,
    });
    build_change_expand(
        child,
        arena,
        outputs,
        effect,
        vec![crate::optimizer::operator::ChangeEventSpec {
            predicate: None,
            effect: ConnectorRowMutationEffect::Delete,
            assignments,
        }],
    )
    .map_err(crate::compiler::SqlCompileError::Compilation)
}

fn append_old_file_metadata(
    arena: &mut crate::optimizer::scalar::ScalarArena,
    child: &[crate::analysis::OutputColumn],
    outputs: &mut Vec<crate::analysis::OutputColumn>,
    ordinals: Option<[usize; 2]>,
    control: &dyn novarocks_scalar_types::PureCompileControl,
) -> Result<Vec<crate::optimizer::operator::ChangeEventOutputExpr>, crate::compiler::SqlCompileError>
{
    use arrow::datatypes::DataType;
    let Some([spec, partition]) = ordinals else {
        return Ok(Vec::new());
    };
    let effect = outputs
        .pop()
        .ok_or("change stream lost its effect occurrence")?;
    let mut assignments = Vec::with_capacity(2);
    for (index, (ordinal, name)) in [(spec, "_spec_id"), (partition, "_partition")]
        .into_iter()
        .enumerate()
    {
        let source = child
            .get(ordinal)
            .ok_or("change stream lost an old file metadata occurrence")?;
        let ty = source.value_type.data_type();
        if (index == 0 && ty != &DataType::Int32)
            || (index == 1 && !matches!(ty, DataType::Struct(_)))
        {
            return Err("change stream old file metadata has an invalid type".into());
        }
        let output = crate::column_id::ColumnId(effect.column_id.0 + 1 + index as u32);
        outputs.push(crate::analysis::OutputColumn {
            column_id: output,
            name: name.to_owned(),
            value_type: source
                .value_type
                .with_nullable(true)
                .map_err(|error| final_lowering_error(error.into()))?,
            is_internal: true,
        });
        assignments.push(crate::optimizer::operator::ChangeEventOutputExpr {
            write_input: None,
            output_column_id: output,
            expr: Some(intern_column(arena, source, control)?),
        });
    }
    outputs.push(effect);
    Ok(assignments)
}

fn build_update_change_event_expand(
    optimized_tree: crate::optimizer::OptimizedOperatorNode,
    target_columns: &[novarocks_catalog_types::schema::ColumnDef],
    control: &dyn novarocks_scalar_types::PureCompileControl,
    layout: DmlMatchLayout,
) -> Result<crate::optimizer::OptimizedOperatorNode, crate::compiler::SqlCompileError> {
    control.checkpoint(novarocks_scalar_types::CompilePhase::Validate, 0)?;
    let mut arena = clone_scalar_arena(&optimized_tree, "MOR UPDATE")?;
    let child_outputs = optimized_tree.output_columns.clone();
    let file = child_outputs
        .get(layout.file)
        .ok_or("UPDATE lost its file locator")?;
    let distributed = distribute_producer(optimized_tree, file.column_id);
    let (file, pos, targets, lineage, effect) = allocate_change_outputs(
        &distributed,
        target_columns,
        layout.row_id.is_some(),
        control,
    )?;
    let mut assignments = vec![
        output_expr(
            &mut arena,
            &child_outputs,
            layout.file,
            "UPDATE old file",
            file.column_id,
            control,
        )?,
        output_expr(
            &mut arena,
            &child_outputs,
            layout.position,
            "UPDATE old row position",
            pos.column_id,
            control,
        )?,
    ];
    for (ordinal, output) in targets.iter().enumerate() {
        let column = layout
            .columns
            .get(ordinal)
            .ok_or("UPDATE lost a bound target column")?;
        assignments.push(output_expr(
            &mut arena,
            &child_outputs,
            column.update.unwrap_or(column.before),
            "UPDATE value",
            output.column_id,
            control,
        )?);
    }
    if let (Some(source), Some([id, _])) = (layout.row_id, &lineage) {
        assignments.push(output_expr(
            &mut arena,
            &child_outputs,
            source,
            "UPDATE old row id",
            id.column_id,
            control,
        )?);
    }
    // Unassigned sequence outputs are NULL and inherit the actual commit sequence.
    let mut outputs = change_output_columns(&file, &pos, &targets, &lineage, &effect);
    assignments.extend(append_old_file_metadata(
        &mut arena,
        &child_outputs,
        &mut outputs,
        layout.file_metadata,
        control,
    )?);
    build_change_expand(
        distributed,
        arena,
        outputs,
        effect.column_id,
        vec![crate::optimizer::operator::ChangeEventSpec {
            predicate: None,
            effect: novarocks_connector_types::ConnectorRowMutationEffect::Replace,
            assignments,
        }],
    )
    .map_err(crate::compiler::SqlCompileError::Compilation)
}

// Design: ADR-0458 (docs/adr/ADR-0458-route-ordered-merge-actions-by-target-position.md)
fn build_merge_change_event_expand(
    optimized_tree: crate::optimizer::OptimizedOperatorNode,
    target_columns: &[novarocks_catalog_types::schema::ColumnDef],
    clauses: Vec<DmlMergeClause>,
    primary: Option<usize>,
    control: &dyn novarocks_scalar_types::PureCompileControl,
    layout: DmlMatchLayout,
    functions: &dyn crate::compiler::SqlFunctionCatalog,
) -> Result<(crate::optimizer::OptimizedOperatorNode, usize), crate::compiler::SqlCompileError> {
    control.checkpoint(novarocks_scalar_types::CompilePhase::Validate, 0)?;
    let mut arena = clone_scalar_arena(&optimized_tree, "MOR MERGE")?;
    // The selected action is already materialized by the optimized match
    // producer. This projection reads its identity; it never re-evaluates WHEN.
    let (distributed, applicability_ordinal) =
        project_merge_assertion_applicability(optimized_tree, &mut arena, layout.file, control)?;
    let action = layout.action.ok_or("MERGE lost its action occurrence")?;
    let child_outputs = distributed.output_columns.clone();
    let (file, pos, targets, lineage, effect) = allocate_change_outputs(
        &distributed,
        target_columns,
        layout.row_id.is_some(),
        control,
    )?;
    let mut delete_assignments = vec![
        output_expr(
            &mut arena,
            &child_outputs,
            layout.file,
            "MERGE old file",
            file.column_id,
            control,
        )?,
        output_expr(
            &mut arena,
            &child_outputs,
            layout.position,
            "MERGE old row position",
            pos.column_id,
            control,
        )?,
    ];
    let mut outputs = change_output_columns(&file, &pos, &targets, &lineage, &effect);
    let old_file = append_old_file_metadata(
        &mut arena,
        &child_outputs,
        &mut outputs,
        layout.file_metadata,
        control,
    )?;
    delete_assignments.extend(old_file.iter().cloned());
    use novarocks_connector_types::ConnectorRowMutationEffect as Effect;
    let mut send = None;
    if let Some(source) = primary {
        let effect = outputs.pop().ok_or("MERGE lost its effect")?;
        let marker = child_outputs
            .get(source)
            .ok_or("MERGE lost its old row selection")?;
        let id = crate::column_id::ColumnId(
            outputs
                .iter()
                .map(|c| c.column_id.0)
                .chain([effect.column_id.0])
                .max()
                .unwrap()
                .checked_add(1)
                .ok_or("MERGE selection column overflow")?,
        );
        send = Some((
            outputs.len(),
            output_expr(
                &mut arena,
                &child_outputs,
                source,
                "MERGE old row selection",
                id,
                control,
            )?,
        ));
        outputs.push(crate::analysis::OutputColumn {
            column_id: id,
            name: "__nr_send_old".into(),
            is_internal: true,
            value_type: marker
                .value_type
                .with_nullable(true)
                .map_err(|e| final_lowering_error(e.into()))?,
        });
        outputs.push(effect);
    }
    let mut events = Vec::with_capacity(clauses.len());
    for (index, clause) in clauses.into_iter().enumerate() {
        control.checkpoint(novarocks_scalar_types::CompilePhase::Validate, 1)?;
        let mut assignments = if clause.effect == Effect::Insert {
            Vec::new()
        } else {
            delete_assignments.clone()
        };
        if let Some((_, marker)) = &send {
            assignments.push(marker.clone());
        }
        let mut sources = layout.columns.iter().map(|c| c.before).collect::<Vec<_>>();
        for (target, value) in clause.values {
            *sources
                .get_mut(target)
                .ok_or("MERGE lost a target assignment")? = value;
        }
        for (target, output) in targets.iter().enumerate() {
            let ordinal = *sources
                .get(target)
                .ok_or("MERGE lost a bound target column")?;
            assignments.push(output_expr(
                &mut arena,
                &child_outputs,
                ordinal,
                "MERGE target value",
                output.column_id,
                control,
            )?);
        }
        if clause.effect == Effect::Replace
            && let (Some(source), Some([id, _])) = (layout.row_id, &lineage)
        {
            assignments.push(output_expr(
                &mut arena,
                &child_outputs,
                source,
                "MERGE reusable row id",
                id.column_id,
                control,
            )?);
        }
        let ordinal = i64::try_from(index + 1).map_err(|_| "MERGE clause ordinal overflow")?;
        events.push(crate::optimizer::operator::ChangeEventSpec {
            predicate: Some(merge_action_predicate(
                &mut arena,
                &child_outputs,
                action,
                ordinal,
                control,
                functions,
            )?),
            effect: clause.effect,
            assignments,
        });
    }
    if events.is_empty() {
        return Err("MOR MERGE change-stream expand requires at least one event"
            .to_string()
            .into());
    }
    let mut expanded = build_change_expand(distributed, arena, outputs, effect.column_id, events)
        .map_err(crate::compiler::SqlCompileError::Compilation)?;
    let crate::optimizer::operator::Operator::PhysicalChangeEventExpand(op) = &mut expanded.op
    else {
        unreachable!()
    };
    op.old_row_selection = send.map(|(ordinal, _)| ordinal);
    Ok((expanded, applicability_ordinal))
}

/// Mark rows with a target by its non-null locator, independently of WHEN.
/// A left join null-extends the locator only for unmatched source rows.
fn project_merge_assertion_applicability(
    child: crate::optimizer::OptimizedOperatorNode,
    arena: &mut crate::optimizer::scalar::ScalarArena,
    locator_ordinal: usize,
    control: &dyn novarocks_scalar_types::PureCompileControl,
) -> Result<(crate::optimizer::OptimizedOperatorNode, usize), crate::compiler::SqlCompileError> {
    use crate::optimizer::operator::{Operator, ProjectOp, ScalarProjectItem};
    // NoAction rows must reach the keyed assertion. The existing action-specific
    // ChangeEventExpand predicates discard them only after that assertion.
    let mut output_columns = child.output_columns.clone();
    let ordinal = output_columns.len();
    let next_column = max_physical_column_id(&child)
        .checked_add(1)
        .ok_or_else(|| "MERGE applicability column identity space exhausted".to_string())?;
    let mask = crate::analysis::OutputColumn {
        column_id: crate::column_id::ColumnId(next_column),
        name: "__nr_merge_assert_applies".into(),
        value_type: novarocks_scalar_types::FunctionValueType::new(
            arrow::datatypes::DataType::Boolean,
            false,
        ),
        is_internal: true,
    };
    let mut items = output_columns
        .iter()
        .map(|column| {
            Ok(ScalarProjectItem {
                expr: intern_column(arena, column, control)?,
                output_name: column.name.clone(),
                output_column_id: column.column_id,
                expr_display: None,
            })
        })
        .collect::<Result<Vec<_>, crate::compiler::SqlCompileError>>()?;
    let locator = child_expr(
        arena,
        &output_columns,
        locator_ordinal,
        "MERGE target locator",
        control,
    )?;
    let expr = arena.intern_observed(
        crate::optimizer::scalar::ScalarNode::IsNull {
            child: locator,
            negated: true,
        },
        mask.value_type.clone(),
        control,
    )?;
    items.push(ScalarProjectItem {
        expr,
        output_name: mask.name.clone(),
        output_column_id: mask.column_id,
        expr_display: None,
    });
    output_columns.push(mask);
    Ok((
        crate::optimizer::OptimizedOperatorNode {
            op: Operator::PhysicalProject(ProjectOp {
                items,
                output_qualifier: None,
            }),
            stats: child.stats.clone(),
            children: vec![child],
            explain_stats: Default::default(),
            output_columns,
            execution_props: Default::default(),
        },
        ordinal,
    ))
}

fn clone_scalar_arena(
    optimized_tree: &crate::optimizer::OptimizedOperatorNode,
    operation: &str,
) -> Result<crate::optimizer::scalar::ScalarArena, String> {
    optimized_tree
        .execution_props
        .scalar_arena
        .as_deref()
        .cloned()
        .ok_or_else(|| format!("{operation} physical plan is missing scalar arena"))
}

fn distribute_producer(
    optimized_tree: crate::optimizer::OptimizedOperatorNode,
    key: crate::column_id::ColumnId,
) -> crate::optimizer::OptimizedOperatorNode {
    let stats = optimized_tree.stats.clone();
    let output_columns = optimized_tree.output_columns.clone();
    crate::optimizer::OptimizedOperatorNode {
        op: crate::optimizer::operator::Operator::PhysicalDistribution(
            crate::optimizer::operator::PhysicalDistributionOp {
                spec: crate::optimizer::property::DistributionSpec::shuffle_agg([key]),
            },
        ),
        children: vec![optimized_tree],
        stats,
        explain_stats: crate::optimizer::optimized_tree::OptimizerExplainStats::default(),
        output_columns,
        execution_props: crate::optimizer::optimized_tree::PlanExecutionProps::default(),
    }
}

type ChangeOutputs = (
    crate::analysis::OutputColumn,
    crate::analysis::OutputColumn,
    Vec<crate::analysis::OutputColumn>,
    Option<[crate::analysis::OutputColumn; 2]>,
    crate::analysis::OutputColumn,
);

fn nullable_change_value(
    column: &novarocks_catalog_types::schema::ColumnDef,
    control: &dyn novarocks_scalar_types::PureCompileControl,
) -> Result<novarocks_scalar_types::FunctionValueType, crate::compiler::SqlCompileError> {
    // An event can leave a global occurrence unassigned. A selected value
    // still has its complete, independently declared write obligation.
    let declared = column
        .declared_value_type_observed::<crate::planner::distributed::build::ContractLoweringError>(
            || {
                control
                    .checkpoint(novarocks_scalar_types::CompilePhase::Validate, 1)
                    .map_err(Into::into)
            },
        )
        .map_err(final_lowering_error)?;
    declared
        .with_nullable(true)
        .map_err(|err| final_lowering_error(err.into()))
}

fn allocate_change_outputs(
    node: &crate::optimizer::OptimizedOperatorNode,
    target_columns: &[novarocks_catalog_types::schema::ColumnDef],
    has_lineage: bool,
    control: &dyn novarocks_scalar_types::PureCompileControl,
) -> Result<ChangeOutputs, crate::compiler::SqlCompileError> {
    let mut next = max_physical_column_id(node) + 1;
    let mut allocate =
        |name: &str, value_type: novarocks_scalar_types::FunctionValueType, is_internal: bool| {
            let output = crate::analysis::OutputColumn {
                column_id: crate::column_id::ColumnId(next),
                name: name.to_string(),
                value_type,

                is_internal,
            };
            next += 1;
            output
        };
    let file = allocate(
        ICEBERG_FILE_PATH_COLUMN,
        novarocks_scalar_types::FunctionValueType::new(arrow::datatypes::DataType::Utf8, true),
        true,
    );
    let pos = allocate(
        ICEBERG_ROW_POSITION_COLUMN,
        novarocks_scalar_types::FunctionValueType::new(arrow::datatypes::DataType::Int64, true),
        true,
    );
    let targets = target_columns
        .iter()
        .map(|column| {
            let value_type = nullable_change_value(column, control)?;
            Ok(allocate(&column.name, value_type, false))
        })
        .collect::<Result<Vec<_>, crate::compiler::SqlCompileError>>()?;
    let lineage = has_lineage.then(|| {
        [ICEBERG_ROW_ID_COLUMN, ICEBERG_LAST_UPDATED_SEQUENCE_COLUMN].map(|name| {
            allocate(
                name,
                novarocks_scalar_types::FunctionValueType::new(
                    arrow::datatypes::DataType::Int64,
                    true,
                ),
                true,
            )
        })
    });
    let effect = allocate(
        crate::common::change_stream::ROW_MUTATION_EFFECT_COLUMN,
        novarocks_scalar_types::FunctionValueType::new(arrow::datatypes::DataType::Int8, false),
        true,
    );
    Ok((file, pos, targets, lineage, effect))
}

fn change_output_columns(
    file: &crate::analysis::OutputColumn,
    pos: &crate::analysis::OutputColumn,
    targets: &[crate::analysis::OutputColumn],
    lineage: &Option<[crate::analysis::OutputColumn; 2]>,
    effect: &crate::analysis::OutputColumn,
) -> Vec<crate::analysis::OutputColumn> {
    // The order is the connector's signed input shape: a row-lineage input is
    // its data fields -- the target's own columns and the v3 lineage they
    // carry forward -- and then the `_file`/`_pos` row identity. Each branch
    // names its columns by their position in that shape and the router reads
    // this producer at those positions, so emitting the identity first would
    // hand the delete branch a target column where it expects a file path.
    let mut columns = Vec::with_capacity(targets.len() + 6);
    columns.extend_from_slice(targets);
    if let Some(fields) = lineage {
        columns.extend_from_slice(fields);
    }
    columns.push(file.clone());
    columns.push(pos.clone());
    columns.push(effect.clone());
    columns
}

fn output_expr(
    arena: &mut crate::optimizer::scalar::ScalarArena,
    columns: &[crate::analysis::OutputColumn],
    ordinal: usize,
    label: &str,
    output_column_id: crate::column_id::ColumnId,
    control: &dyn novarocks_scalar_types::PureCompileControl,
) -> Result<crate::optimizer::operator::ChangeEventOutputExpr, crate::compiler::SqlCompileError> {
    Ok(crate::optimizer::operator::ChangeEventOutputExpr {
        write_input: None,
        output_column_id,
        expr: Some(child_expr(arena, columns, ordinal, label, control)?),
    })
}

fn intern_column(
    arena: &mut crate::optimizer::scalar::ScalarArena,
    column: &crate::analysis::OutputColumn,
    control: &dyn novarocks_scalar_types::PureCompileControl,
) -> Result<crate::optimizer::scalar::ScalarId, crate::compiler::SqlCompileError> {
    arena.intern_observed(
        crate::optimizer::scalar::ScalarNode::ColumnRef(column.column_id),
        column.value_type.clone(),
        control,
    )
}

fn child_expr(
    arena: &mut crate::optimizer::scalar::ScalarArena,
    columns: &[crate::analysis::OutputColumn],
    ordinal: usize,
    label: &str,
    control: &dyn novarocks_scalar_types::PureCompileControl,
) -> Result<crate::optimizer::scalar::ScalarId, crate::compiler::SqlCompileError> {
    let column = columns
        .get(ordinal)
        .ok_or_else(|| format!("{label} is missing from match output at ordinal {ordinal}"))?;
    intern_column(arena, column, control)
}

fn merge_action_predicate(
    arena: &mut crate::optimizer::scalar::ScalarArena,
    columns: &[crate::analysis::OutputColumn],
    action_ordinal: usize,
    action: i64,
    control: &dyn novarocks_scalar_types::PureCompileControl,
    functions: &dyn crate::compiler::SqlFunctionCatalog,
) -> Result<crate::optimizer::scalar::ScalarId, crate::compiler::SqlCompileError> {
    let action_expr = child_expr(arena, columns, action_ordinal, "MERGE action", control)?;
    let literal = arena.intern_observed(
        crate::optimizer::scalar::ScalarNode::Literal(crate::optimizer::scalar::HashableLiteral(
            crate::analysis::LiteralValue::Int(action),
        )),
        novarocks_scalar_types::FunctionValueType::new(arrow::datatypes::DataType::Int64, false),
        control,
    )?;
    crate::optimizer::scalar::intern_scalar_operator(
        functions,
        arena,
        novarocks_scalar_types::OperatorFunction::Equal,
        [action_expr, literal],
        novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
        control,
    )
}

pub(crate) fn build_change_expand(
    child: crate::optimizer::OptimizedOperatorNode,
    arena: crate::optimizer::scalar::ScalarArena,
    output_columns: Vec<crate::analysis::OutputColumn>,
    effect_column_id: crate::column_id::ColumnId,
    events: Vec<crate::optimizer::operator::ChangeEventSpec>,
) -> Result<crate::optimizer::OptimizedOperatorNode, String> {
    let stats = child.stats.clone();
    let mut root = crate::optimizer::OptimizedOperatorNode {
        op: crate::optimizer::operator::Operator::PhysicalChangeEventExpand(
            crate::optimizer::operator::ChangeEventExpandOp {
                old_row_selection: None,
                events,
                output_columns: output_columns.clone(),
                effect_column_id,
            },
        ),
        children: vec![child],
        stats,
        explain_stats: crate::optimizer::optimized_tree::OptimizerExplainStats::default(),
        output_columns,
        execution_props: crate::optimizer::optimized_tree::PlanExecutionProps::default(),
    };
    crate::optimizer::optimized_tree::attach_scalar_arena(&mut root, std::sync::Arc::new(arena));
    Ok(root)
}

fn max_physical_column_id(node: &crate::optimizer::OptimizedOperatorNode) -> u32 {
    node.output_columns
        .iter()
        .map(|column| column.column_id.0)
        .chain(node.children.iter().map(max_physical_column_id))
        .max()
        .unwrap_or(0)
}

/// Immutable scan facts used by Coordinator's ordinary ANALYZE data plane.
///
/// The relation is named, not synthetic: a collection measures one real table
/// at one exact version, and `version_ordinal` is that version. `schema_id` is
/// the table schema that names `columns`, which can be newer than the schema
/// the version was written with. The binding was admitted by Core from an exact
/// connector lease pinned to the same version, so SQL only turns these facts
/// into a sealed statistics distributed plan.
#[derive(Clone, Debug)]
pub struct StatisticsConnectorScan {
    pub binding: crate::binding::SqlTableBindingId,
    pub catalog: String,
    pub namespace: String,
    pub table: String,
    pub version_ordinal: i64,
    pub schema_id: i32,
    pub columns: Vec<novarocks_connector_types::StatisticsScanColumn>,
}

/// The connector-read occurrence one ANALYZE attempt scans.
///
/// A collection reads exactly one relation, so the occurrence that addresses
/// it is a constant rather than something an allocator has to hand out.
pub const STATISTICS_SCAN_OCCURRENCE: novarocks_physical_plan::ConnectorReadOccurrenceId =
    novarocks_physical_plan::ConnectorReadOccurrenceId::new(0);

/// State what one ANALYZE attempt needs from the connector it measures.
///
/// The projection is the collection's own scan projection in order, and the
/// version is the one the evidence will be stamped with -- the same two facts
/// the plan is built from, so the read that is frozen and the scan that is
/// planned cannot describe different relations.
pub fn statistics_connector_read_need(
    scan: &StatisticsConnectorScan,
) -> Result<crate::compiler::ConnectorReadNeed, String> {
    crate::compiler::ConnectorReadNeed::for_program(
        STATISTICS_SCAN_OCCURRENCE,
        scan.binding,
        crate::compiler::ConnectorReadRelationNeed::Data {
            relation: novarocks_catalog_types::naming::TableIdentity::new(
                &scan.catalog,
                &scan.namespace,
                &scan.table,
            ),
            version: crate::compiler::ConnectorReadVersionNeed::SnapshotInSchema {
                snapshot_id: scan.version_ordinal,
                schema_id: scan.schema_id,
            },
        },
        scan.columns
            .iter()
            .map(|column| (Box::<str>::from(column.name()), column.value_type().clone())),
    )
    .map_err(|error| error.to_string())
}

/// Build the final ANALYZE contract from one exact connector-read occurrence.
///
/// This deliberately constructs the complete physical shape directly. An
/// ANALYZE attempt is not user SQL: the connector says what must be measured,
/// so there is no logical aggregate for the optimizer to discover and no
/// connector-specific sink for the distributed planner to install. The shape
/// is always
///
/// `Scan -> Local Aggregate -> Gather -> Global Aggregate -> Result`
///
/// The final aggregate emits one Binary column per manifest entry. The
/// coordinator keeps the artifact identities in that exact order.
pub fn build_final_statistics_connector_plan(
    scan: StatisticsConnectorScan,
    required: &[novarocks_connector_api::connector::StatisticsRequiredAggregation],
    functions: &dyn crate::compiler::SqlFunctionCatalog,
    sealed_functions: std::sync::Arc<novarocks_functions::PureEngineFunctionCatalog>,
    settings: &crate::compiler::SessionOptimizerSettings,
    final_context: DmlFinalPlanContext,
    decimal_overflow_policy: novarocks_scalar_types::DecimalOverflowPolicy,
    constant_policy: novarocks_functions::ConstantValidation,
    control: &crate::compiler::SqlCompileControl,
) -> Result<crate::compiler::SqlAuthoredPhysicalPlan, crate::compiler::SqlCompileError> {
    if required.is_empty() {
        return Err(
            "empty ANALYZE requirements must bypass distributed planning and execution"
                .to_string()
                .into(),
        );
    }
    // This generated source has no preceding analyzed catalog owner. Capture
    // once before authoring its first binding, and retain that same owner.
    control.check()?;
    let functions = functions.snapshot_with_execution(sealed_functions.clone());
    control.check()?;
    let pipeline_dop = final_context.dop_domain;
    let (version, dop_domain, reads) = final_context.into_parts();
    let reads = reads.ok_or_else(|| {
        "ANALYZE final planning requires exactly one finalized connector read".to_string()
    })?;
    let scan_occurrence = reads
        .single_occurrence()
        .map_err(|error| error.to_string())?;
    let mut physical = build_statistics_connector_physical(
        scan,
        required,
        functions.as_ref(),
        scan_occurrence,
        decimal_overflow_policy,
        constant_policy,
        control,
    )?;
    crate::planner::physical::plan_local_windows(
        &mut physical,
        pipeline_dop.requested,
        pipeline_dop.domain,
        control,
    )?;
    crate::planner::physical::runtime_filter_placement::place_runtime_filters_for_compiled(
        &mut physical,
        settings,
        &crate::analysis::scalar_effects::ScalarEffectQuery {
            functions: Some(functions.as_ref()),
            control,
        },
        control,
    )?;
    let draft = crate::planner::distributed::build::lower_final_physical_plan_with_connector_reads(
        &physical,
        version,
        dop_domain,
        reads,
        functions,
        sealed_functions,
        constant_policy,
        control,
    )
    .map_err(final_lowering_error)?;
    draft
        .finish_with_dependency_observer_observed(control)
        .map_err(final_plan_publication_error)
}

fn build_statistics_connector_physical(
    scan: StatisticsConnectorScan,
    required: &[novarocks_connector_api::connector::StatisticsRequiredAggregation],
    functions: &dyn crate::compiler::SqlFunctionCatalog,
    scan_occurrence: novarocks_physical_plan::ConnectorReadOccurrenceId,
    decimal_overflow_policy: novarocks_scalar_types::DecimalOverflowPolicy,
    constant_policy: novarocks_functions::ConstantValidation,
    control: &dyn novarocks_scalar_types::PureCompileControl,
) -> Result<crate::planner::physical::PhysicalPlanNode, crate::compiler::SqlCompileError> {
    if required.is_empty() {
        return Err(
            "empty ANALYZE requirements must bypass distributed planning and execution"
                .to_string()
                .into(),
        );
    }
    let mut factory = crate::column_id::ColumnRefFactory::new();
    let scan_columns = scan
        .columns
        .iter()
        .map(|column| {
            let column_id =
                factory.create(None, column.name().to_string(), column.value_type().clone());
            crate::analysis::OutputColumn {
                column_id,
                name: column.name().to_string(),
                value_type: column.value_type().clone(),

                is_internal: false,
            }
        })
        .collect::<Vec<_>>();
    let scan_index_by_ordinal = scan
        .columns
        .iter()
        .enumerate()
        .map(|(index, column)| (column.ordinal(), index))
        .collect::<std::collections::BTreeMap<_, _>>();
    if scan_index_by_ordinal.len() != scan.columns.len() {
        return Err("ANALYZE scan contains duplicate connector column ordinals"
            .to_string()
            .into());
    }
    let physical_scan: crate::planner::physical::PhysicalScanNode =
        crate::planner::payload::PlanScanNode {
            database: scan.namespace.clone(),
            table: crate::planner::table::TableDef {
                name: scan.table.clone(),
                columns: scan
                    .columns
                    .iter()
                    .map(|column| {
                        novarocks_catalog_types::schema::ColumnDef::from_value_type(
                            column.name().to_string(),
                            column.value_type().clone(),
                            None,
                        )
                        .map_err(|error| error.to_string())
                    })
                    .collect::<Result<Vec<_>, _>>()?,
                iceberg_row_lineage_metadata_columns: Vec::new(),
                source: crate::planner::table::ScanSource::Sql(
                    crate::planner::table::SqlScanSource::new(
                        scan.binding,
                        crate::planner::table::SqlTableIdentity {
                            catalog: scan.catalog,
                            namespace: scan.namespace,
                            table: scan.table,
                        },
                        // The collection reads the relation as of exactly
                        // the version its evidence is stamped with. Naming
                        // the current version instead would measure rows
                        // the answer does not describe.
                        crate::planner::table::SqlScanKind::Data {
                            version: crate::planner::table::SqlTableVersionSelector::Snapshot(
                                scan.version_ordinal,
                            ),
                        },
                    ),
                ),
            },
            alias: None,
            columns: scan_columns.clone(),
            predicates: Vec::new(),
            required_columns: None,
            mv_rewritten_from: None,
        }
        .into();
    let physical_scan = physical_scan
        .finalize_connector_read_occurrence(scan_occurrence)
        .map_err(|error| format!("finalize ANALYZE scan occurrence: {error}"))?;
    let scan = crate::planner::physical::PhysicalPlanNode {
        kind: crate::planner::physical::PhysicalPlanKind::Scan(physical_scan),
        children: Vec::new(),
        output_columns: scan_columns,
        stats: crate::planner::physical::PhysicalPlanStats {
            row_layout: Vec::new(),
            output_row_count: 0.0,
            output_size_bytes: None,
            rows_known: false,
            row_count_confidence: crate::planner::physical::PlannerConfidence::Fallback,
            column_statistics: std::collections::HashMap::new(),
            cost_estimate: None,
            reorder_cost: None,
            estimate_facts: Default::default(),
        },
        probe_runtime_filters: Vec::new(),
    };
    let mut local_calls = Vec::with_capacity(required.len());
    let mut global_calls = Vec::with_capacity(required.len());
    let mut final_columns = Vec::with_capacity(required.len());
    let mut partial_columns = Vec::with_capacity(required.len());
    for (index, requirement) in required.iter().enumerate() {
        let input = scan
            .output_columns
            .get(
                *scan_index_by_ordinal
                    .get(&requirement.input().ordinal())
                    .ok_or_else(|| {
                        format!(
                            "ANALYZE aggregate input ordinal {} is absent from its pinned scan",
                            requirement.input().ordinal()
                        )
                    })?,
            )
            .ok_or_else(|| {
                format!(
                    "ANALYZE aggregate input `{}` is absent from its pinned scan",
                    requirement.input().name()
                )
            })?;
        if &input.value_type != requirement.input().value_type() {
            return Err(format!(
                "ANALYZE aggregate input `{}` does not match its pinned scan type",
                requirement.input().name()
            )
            .into());
        }
        let args = vec![crate::analysis::TypedExpr {
            kind: crate::analysis::ExprKind::ColumnRef {
                column_id: input.column_id,
                qualifier: None,
                column: input.name.clone(),
            },
            value_type: input.value_type.clone(),
        }];
        let resolved = crate::functions::resolve_sql_aggregate_binding(
            functions,
            requirement.function_name(),
            &args,
            &[],
            true,
            constant_policy,
            control,
        )
        .map_err(|error| match error {
            novarocks_functions::FunctionBindingError::Control(error) => {
                crate::compiler::SqlCompileError::from(error)
            }
            error => crate::compiler::SqlCompileError::Compilation(format!(
                "resolve trusted ANALYZE aggregate `{}` for {:?}: {error}",
                requirement.function_name(),
                requirement.input().data_type()
            )),
        })?;
        let resolved = crate::binding::SqlFunctionBinding::from_plan(
            crate::planning::BINDING_AUTHORITY,
            resolved,
            decimal_overflow_policy,
        );
        let result_type = crate::functions::aggregate_result_type(&resolved);
        if result_type.logical_type() != novarocks_scalar_types::ValueLogicalType::Physical
            || *result_type.data_type() != arrow::datatypes::DataType::Binary
        {
            return Err(
                "ANALYZE aggregate must produce an exact Physical Binary artifact body".into(),
            );
        }
        let partial_output_id = factory.create(
            None,
            format!("analyze_state_{index}"),
            crate::functions::aggregate_selection(&resolved)
                .intermediate_type
                .clone(),
        );
        let final_output_id = factory.create(
            None,
            format!("analyze_body_{index}"),
            crate::functions::aggregate_result_type(&resolved).clone(),
        );
        let output_name = format!("analyze_body_{index}");
        final_columns.push(crate::analysis::OutputColumn {
            column_id: final_output_id,
            name: output_name.clone(),
            value_type: crate::functions::aggregate_result_type(&resolved).clone(),

            is_internal: true,
        });
        partial_columns.push(crate::analysis::OutputColumn {
            column_id: partial_output_id,
            name: format!("analyze_state_{index}"),
            value_type: crate::functions::aggregate_selection(&resolved)
                .intermediate_type
                .clone(),

            is_internal: true,
        });
        let result_type = crate::functions::aggregate_result_type(&resolved).clone();
        // Both phases retain the original logical update source. The merge
        // lowerer selects the materialized state channel independently.
        let source =
            crate::binding::AggregateArgumentSource::logical_update(args, Vec::new(), resolved);
        local_calls.push(crate::planner::payload::AggregateCall {
            name: requirement.function_name().to_string(),
            distinct: false,
            result_type: result_type.clone(),
            source: source.clone(),
            output_column_id: partial_output_id,
        });
        global_calls.push(crate::planner::payload::AggregateCall {
            name: requirement.function_name().to_string(),
            distinct: false,
            result_type,
            source,
            output_column_id: final_output_id,
        });
    }

    let stats = crate::planner::physical::PhysicalPlanStats {
        row_layout: Vec::new(),
        output_row_count: 1.0,
        output_size_bytes: None,
        rows_known: false,
        row_count_confidence: crate::planner::physical::PlannerConfidence::Exact,
        column_statistics: std::collections::HashMap::new(),
        cost_estimate: None,
        reorder_cost: None,
        estimate_facts: Default::default(),
    };
    let local = crate::planner::physical::PhysicalPlanNode {
        kind: crate::planner::physical::PhysicalPlanKind::HashAggregate(Box::new(
            crate::planner::physical::PhysicalHashAggregateNode {
                mode: crate::planner::physical::AggMode::Local,
                group_by: Vec::new(),
                aggregates: local_calls,
                state_inputs: vec![None; required.len()],
                output_layout: crate::planner::physical::AggregateOutputLayout::new(
                    Vec::new(),
                    partial_columns.clone(),
                ),
                output_columns: partial_columns.clone(),
                topn_runtime_filter_builds: Vec::new(),
            },
        )),
        children: vec![scan],
        output_columns: partial_columns.clone(),
        stats: stats.clone(),
        probe_runtime_filters: Vec::new(),
    };
    let state_inputs = partial_columns
        .iter()
        .map(|column| Some(column.column_id))
        .collect();
    let gather = crate::planner::physical::PhysicalPlanNode {
        kind: crate::planner::physical::PhysicalPlanKind::Redistribute(
            crate::planner::physical::RedistributeNode {
                mode: crate::planner::physical::RedistributeMode::Gather,
                partition_exprs: Vec::new(),
                output_columns: partial_columns.clone(),
            },
        ),
        children: vec![local],
        output_columns: partial_columns,
        stats: stats.clone(),
        probe_runtime_filters: Vec::new(),
    };
    let global = crate::planner::physical::PhysicalPlanNode {
        kind: crate::planner::physical::PhysicalPlanKind::HashAggregate(Box::new(
            crate::planner::physical::PhysicalHashAggregateNode {
                mode: crate::planner::physical::AggMode::Global,
                group_by: Vec::new(),
                aggregates: global_calls,
                state_inputs,
                output_layout: crate::planner::physical::AggregateOutputLayout::new(
                    Vec::new(),
                    final_columns.clone(),
                ),
                output_columns: final_columns.clone(),
                topn_runtime_filter_builds: Vec::new(),
            },
        )),
        children: vec![gather],
        output_columns: final_columns,
        stats,
        probe_runtime_filters: Vec::new(),
    };

    Ok(global)
}

#[cfg(test)]
pub(crate) fn statistics_final_context_for_test() -> DmlFinalPlanContext {
    tests::statistics_final_context()
}

#[cfg(test)]
mod tests;
