// SPDX-License-Identifier: Apache-2.0

//! Optimize the assigned source before any writer or fragment is required.

use std::sync::Arc;

use crate::analysis::{TypedExpr, scalar_effects::ScalarEffectQuery};
use crate::compiler::{
    ConnectorReadFact, ConnectorReadNeed, FinalizedConnectorReadSet, IoFacts,
    SessionOptimizerSettings, SqlCompileControl, SqlCompileError, SqlCompiler, SqlFunctionCatalog,
    SqlOptimizeRequest, SqlOptimizedOutput, SystemTableSnapshotNeed, collect_connector_inputs,
};
use crate::planner::physical::{self, PhysicalPlanNode};
use novarocks_physical_plan::PipelineDopRequest;

pub(super) fn optimize(
    request: SqlOptimizeRequest<'_>,
    control: &SqlCompileControl,
) -> Result<(SqlOptimizedOutput, PhysicalPlanNode), SqlCompileError> {
    let compiled = SqlCompiler::optimize(request)?.into_optimized_output()?;
    let physical =
        crate::planner::optimizer_bridge::to_physical_plan(&compiled.optimized_tree, control)?;
    Ok((compiled, physical))
}

pub(super) struct Reads {
    pub physical: PhysicalPlanNode,
    pub needs: Box<[ConnectorReadNeed]>,
    pub system_needs: Box<[SystemTableSnapshotNeed]>,
}

pub(super) fn prepare_reads(
    mut physical: PhysicalPlanNode,
    functions: &dyn SqlFunctionCatalog,
    settings: &SessionOptimizerSettings,
    pipeline_dop: PipelineDopRequest,
    materialize_system_tables: bool,
    control: &SqlCompileControl,
) -> Result<Reads, SqlCompileError> {
    // A filter placed at a scan is part of its connector request.
    let effects = ScalarEffectQuery {
        functions: Some(functions),
        control,
    };
    physical::plan_local_windows(
        &mut physical,
        pipeline_dop.requested,
        pipeline_dop.domain,
        control,
    )?;
    physical::runtime_filter_placement::place_runtime_filters_for_compiled(
        &mut physical,
        settings,
        &effects,
        control,
    )?;
    let (physical, needs, system_needs) = collect_connector_inputs(
        physical,
        0,
        settings.connector_static_predicate_pushdown_enabled(),
        materialize_system_tables,
        &effects,
    )?;
    Ok(Reads {
        physical,
        needs,
        system_needs,
    })
}

/// The selected source waiting for its connector facts. System tables
/// contribute their bound declarations alone to an IO explanation.
pub struct InsertIo {
    physical: PhysicalPlanNode,
    reader_filters: Option<Vec<TypedExpr>>,
    functions: Arc<dyn SqlFunctionCatalog>,
}

pub fn begin_insert_io(
    request: SqlOptimizeRequest<'_>,
    settings: &SessionOptimizerSettings,
    pipeline_dop: PipelineDopRequest,
) -> Result<(InsertIo, Box<[ConnectorReadNeed]>), SqlCompileError> {
    let reader_filters = request.reader_filters();
    let control = request.control().clone();
    let (compiled, physical) = optimize(request, &control)?;
    let reads = prepare_reads(
        physical,
        compiled.function_catalog.as_ref(),
        settings,
        pipeline_dop,
        false,
        &control,
    )?;
    Ok((
        InsertIo {
            physical: reads.physical,
            reader_filters,
            functions: compiled.function_catalog,
        },
        reads.needs,
    ))
}

impl InsertIo {
    pub fn finish(
        self,
        facts: Vec<ConnectorReadFact>,
        control: &SqlCompileControl,
    ) -> Result<IoFacts, SqlCompileError> {
        let effects = ScalarEffectQuery {
            functions: Some(self.functions.as_ref()),
            control,
        };
        IoFacts::collect(
            &self.physical,
            FinalizedConnectorReadSet::try_from_facts(facts)?,
            self.reader_filters.as_deref(),
            &effects,
            control,
        )
    }
}
