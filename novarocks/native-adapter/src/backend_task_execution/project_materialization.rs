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

//! Exact Project compile and original schema births on the same preparation account.

use super::compiled_package::NativeCompiledMetadataLoan;
use super::preparation_memory_control::WorkerPreparationMemoryControl;
use crate::native_type_construction::NativeTypeConstructionError;
#[cfg(test)]
use novarocks_execution::exec::chunk::ChunkSchemaRef;
use novarocks_execution::exec::chunk::original_compiled_schema_metadata_request;
#[cfg(test)]
use novarocks_execution::runtime::preparation_metadata::CompiledSchemaMetadataScope;
use novarocks_execution::runtime::{
    kernel_memory::KernelMemoryJournal,
    preparation_memory::{
        PreparationMemoryJournalLoan, PreparationMemoryRefusal, SynchronousPreparationFailure,
        SynchronousPreparationMemory,
    },
    preparation_metadata::{CompiledSchemaSite, PreparationMetadataFailure},
    query_memory::QueryMemoryBinding,
    task::ExecutionResult,
};
use novarocks_local_compiler::{
    FragmentCompileError, ProjectMetadataFailure, ProjectMetadataOutput, ProjectMetadataScope,
    ProjectOutputRequestFacts,
};
use novarocks_local_program::{LocalProgram, ProgramNodeId, ProgramNodeKind, StaticLayout};
use novarocks_memory::{CapacityError, CoverageReceipt, ShortageReceipt};
use novarocks_physical_plan::NodeId;
use novarocks_physical_plan::PhysicalNode;
use novarocks_plan_codec::{
    host_projection_v2::ProjectionFailure,
    physical_node_v2::NodeProjectionFacts,
    physical_package_v2::{PackageDecodeError, PackageNodeFundingScope},
};
#[cfg(test)]
use novarocks_type_contract::{CompileCheckpoints, CompilePhase};
use novarocks_type_contract::{
    CompleteMetadataRequestFacts, MetadataRequestError, PureCompileControl,
};
use novarocks_worker::PreparationControlLoan;
use std::sync::Arc;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ProjectMetadataPhase {
    Compile(NodeId),
    Prepare(ProgramNodeId),
}
#[derive(Debug, Default)]
pub struct ProjectMetadataJournal {
    pub phase: Option<ProjectMetadataPhase>,
    pub facts: Option<CompleteMetadataRequestFacts>,
    pub workset_bytes: Option<usize>,
    pub pending: Option<CoverageReceipt>,
    pub shortage: Option<ShortageReceipt>,
    pub capacity: Option<CapacityError>,
    pub body: KernelMemoryJournal,
}
impl ProjectMetadataJournal {
    fn start(&mut self, phase: ProjectMetadataPhase) {
        *self = Self {
            phase: Some(phase),
            ..Self::default()
        };
    }
    fn loan(&mut self) -> PreparationMemoryJournalLoan<'_> {
        PreparationMemoryJournalLoan {
            workset_bytes: &mut self.workset_bytes,
            pending: &mut self.pending,
            shortage: &mut self.shortage,
            capacity: &mut self.capacity,
            body: &mut self.body,
        }
    }
}

/// Concrete compiler host; the pure compiler owns its exact request and body.
/// It borrows the original account and control and issues no native provenance.
pub struct ProjectMetadataHost<'a> {
    binding: &'a QueryMemoryBinding,
    preparation: &'a PreparationControlLoan<'a>,
    journal: &'a mut ProjectMetadataJournal,
}
impl<'a> ProjectMetadataHost<'a> {
    pub(crate) fn binding(&self) -> &QueryMemoryBinding {
        self.binding
    }

    pub(super) fn journal(&self) -> &ProjectMetadataJournal {
        self.journal
    }

    pub(crate) fn materialize_runtime_filter_projection<T, E>(
        &self,
        requests: CompleteMetadataRequestFacts,
        body: impl FnOnce() -> Result<T, E>,
    ) -> Result<T, SynchronousPreparationFailure<E>> {
        self.materialize_preparation(
            requests,
            "Runtime-filter projection request bound exceeds funding width",
            body,
        )
    }

    fn materialize_preparation<T, E>(
        &self,
        requests: CompleteMetadataRequestFacts,
        overflow_detail: &'static str,
        body: impl FnOnce() -> Result<T, E>,
    ) -> Result<T, SynchronousPreparationFailure<E>> {
        let control = WorkerPreparationMemoryControl {
            preparation: self.preparation,
        };
        let mut journal = ProjectMetadataJournal::default();
        SynchronousPreparationMemory::new(Some(self.binding), &control, journal.loan()).materialize(
            requests,
            overflow_detail,
            body,
        )
    }

    pub fn new(
        binding: &'a QueryMemoryBinding,
        preparation: &'a PreparationControlLoan<'a>,
        journal: &'a mut ProjectMetadataJournal,
    ) -> Self {
        Self {
            binding,
            preparation,
            journal,
        }
    }

    #[cfg(test)]
    pub(super) fn materialize_with_request<C, B, R>(
        &mut self,
        request: &ProjectOutputRequestFacts,
        body: B,
        qualification: R,
    ) -> Result<ProjectMetadataOutput, ProjectMetadataFailure<PreparationMemoryRefusal, C>>
    where
        C: From<FragmentCompileError>,
        B: FnOnce() -> Result<ProjectMetadataOutput, C>,
        R: FnMut(
            &QueryMemoryBinding,
            usize,
        ) -> novarocks_execution::runtime::kernel_memory::KernelMemoryAdmission,
    {
        self.journal
            .start(ProjectMetadataPhase::Compile(request.node));
        self.journal.facts = Some(request.requests);
        let control = WorkerPreparationMemoryControl {
            preparation: self.preparation,
        };
        SynchronousPreparationMemory::new(Some(self.binding), &control, self.journal.loan())
            .materialize_with_request_for_test(
                request.requests,
                "Project metadata request bound exceeds funding width",
                body,
                qualification,
            )
            .map_err(|error| match error {
                SynchronousPreparationFailure::Body(error) => ProjectMetadataFailure::Body(error),
                SynchronousPreparationFailure::Host(error) => ProjectMetadataFailure::Host(error),
            })
    }
}
impl PackageNodeFundingScope<NativeTypeConstructionError> for ProjectMetadataHost<'_> {
    fn materialize_node(
        &self,
        facts: &NodeProjectionFacts,
        body: &mut dyn FnMut() -> Result<PhysicalNode, PackageDecodeError>,
    ) -> Result<PhysicalNode, ProjectionFailure<PackageDecodeError, NativeTypeConstructionError>>
    {
        let requests = CompleteMetadataRequestFacts {
            allocation_requests_upper_bound: facts.allocation_requests_upper_bound,
            allocation_request_bytes_upper_bound: facts.allocation_request_bytes_upper_bound,
        };
        self.materialize_preparation(
            requests,
            "package node request bound exceeds funding width",
            body,
        )
        .map_err(|failure| match failure {
            SynchronousPreparationFailure::Body(cause) => ProjectionFailure::Codec(cause),
            SynchronousPreparationFailure::Host(cause) => {
                ProjectionFailure::Host(NativeTypeConstructionError::NodeFunding(Box::new(cause)))
            }
        })
    }
}

impl ProjectMetadataScope for ProjectMetadataHost<'_> {
    type HostError = PreparationMemoryRefusal;
    fn materialize<C, B>(
        &mut self,
        request: &ProjectOutputRequestFacts,
        body: B,
    ) -> Result<ProjectMetadataOutput, ProjectMetadataFailure<Self::HostError, C>>
    where
        C: From<FragmentCompileError>,
        B: FnOnce() -> Result<ProjectMetadataOutput, C>,
    {
        self.journal
            .start(ProjectMetadataPhase::Compile(request.node));
        self.journal.facts = Some(request.requests);
        let control = WorkerPreparationMemoryControl {
            preparation: self.preparation,
        };
        SynchronousPreparationMemory::new(Some(self.binding), &control, self.journal.loan())
            .materialize(
                request.requests,
                "Project metadata request bound exceeds funding width",
                body,
            )
            .map_err(|error| match error {
                SynchronousPreparationFailure::Body(error) => ProjectMetadataFailure::Body(error),
                SynchronousPreparationFailure::Host(error) => ProjectMetadataFailure::Host(error),
            })
    }

    fn materialize_unpivot_collection<T, C>(
        &mut self,
        work: &mut novarocks_type_contract::CompileCheckpoints<'_>,
        requests: impl FnOnce(
            &mut novarocks_type_contract::CompileCheckpoints<'_>,
        ) -> Result<CompleteMetadataRequestFacts, C>,
        body: impl FnOnce(&mut novarocks_type_contract::CompileCheckpoints<'_>) -> Result<T, C>,
    ) -> Result<T, ProjectMetadataFailure<Self::HostError, C>>
    where
        C: From<novarocks_type_contract::CompileControlError>,
    {
        let requests = requests(work).map_err(ProjectMetadataFailure::Body)?;
        work.flush()
            .map_err(C::from)
            .map_err(ProjectMetadataFailure::Body)?;
        self.materialize_preparation(
            requests,
            "Unpivot collection request bound exceeds funding width",
            || body(work),
        )
        .map_err(|failure| match failure {
            SynchronousPreparationFailure::Body(original) => ProjectMetadataFailure::Body(original),
            SynchronousPreparationFailure::Host(original) => ProjectMetadataFailure::Host(original),
        })
    }
}

/// Only the sealed native output can lend this exact immutable program.
/// This host never escapes the synchronous original preparation call.
pub(crate) struct CompiledProjectMetadataHost<'a> {
    source: NativeCompiledMetadataLoan<'a>,
    binding: &'a QueryMemoryBinding,
    preparation: &'a PreparationControlLoan<'a>,
    control: &'a dyn PureCompileControl,
    journal: &'a mut ProjectMetadataJournal,
}
impl<'a> CompiledProjectMetadataHost<'a> {
    pub(crate) fn new(
        source: NativeCompiledMetadataLoan<'a>,
        binding: &'a QueryMemoryBinding,
        preparation: &'a PreparationControlLoan<'a>,
        control: &'a dyn PureCompileControl,
        journal: &'a mut ProjectMetadataJournal,
    ) -> Self {
        Self {
            source,
            binding,
            preparation,
            control,
            journal,
        }
    }
    fn source_node(
        &self,
        program: &Arc<LocalProgram>,
        site: CompiledSchemaSite,
        layout: &StaticLayout,
    ) -> Result<ProgramNodeId, MetadataRequestError> {
        let analytic = matches!(site, CompiledSchemaSite::AnalyticOutput(_));
        if !Arc::ptr_eq(program, self.source.program()) {
            return Err(MetadataRequestError::SourceModel(if analytic {
                "Analytic schema program is not its native owner"
            } else {
                "Project schema program is not its native owner"
            }));
        }
        let id = match site {
            CompiledSchemaSite::Project(id) | CompiledSchemaSite::AnalyticOutput(id) => id,
            CompiledSchemaSite::FinalResult => program.graph().root(),
        };
        let node =
            program
                .graph()
                .nodes()
                .get(id.index())
                .ok_or(MetadataRequestError::SourceModel(if analytic {
                    "Analytic schema site has no native node"
                } else {
                    "Project schema site has no native node"
                }))?;
        match site {
            CompiledSchemaSite::Project(_)
                if !matches!(node.kind(), ProgramNodeKind::Project { .. }) =>
            {
                return Err(MetadataRequestError::SourceModel(
                    "Project schema site is not a Project",
                ));
            }
            CompiledSchemaSite::AnalyticOutput(_)
                if !matches!(node.kind(), ProgramNodeKind::Analytic { .. }) =>
            {
                return Err(MetadataRequestError::SourceModel(
                    "Analytic schema site is not an Analytic",
                ));
            }
            CompiledSchemaSite::Project(_)
            | CompiledSchemaSite::AnalyticOutput(_)
            | CompiledSchemaSite::FinalResult => {}
        }
        if !std::ptr::eq(layout, node.output_layout()) {
            return Err(MetadataRequestError::SourceModel(if analytic {
                "Analytic schema layout is not its native output"
            } else {
                "Project schema layout is not its native output"
            }));
        }
        Ok(id)
    }
}
#[cfg(test)]
impl CompiledSchemaMetadataScope for CompiledProjectMetadataHost<'_> {
    fn materialize<B>(
        &mut self,
        program: &Arc<LocalProgram>,
        site: CompiledSchemaSite,
        layout: &StaticLayout,
        body: B,
    ) -> ExecutionResult<ChunkSchemaRef>
    where
        B: FnOnce() -> Result<
            ChunkSchemaRef,
            novarocks_execution::exec::chunk::ChunkConstructionFailure,
        >,
    {
        let node = self
            .source_node(program, site, layout)
            .map_err(PreparationMetadataFailure::Request)?;
        self.journal.start(ProjectMetadataPhase::Prepare(node));
        let route = original_schema_route(layout, self.control)
            .map_err(PreparationMetadataFailure::Request)?;
        if route != OriginalSchemaRoute::NormalPositive {
            tracing::debug!(
                resource_scope = match site {
                    CompiledSchemaSite::AnalyticOutput(_) => "analytic-schema",
                    CompiledSchemaSite::Project(_) | CompiledSchemaSite::FinalResult =>
                        "project-schema",
                },
                ?route,
                funded = false,
                "original schema source route remains open"
            );
            return body().map_err(Into::into);
        }
        let facts = original_compiled_schema_metadata_request(layout, self.control)
            .map_err(PreparationMetadataFailure::SchemaRequest)?;
        self.journal.facts = Some(facts);
        let control = WorkerPreparationMemoryControl {
            preparation: self.preparation,
        };
        SynchronousPreparationMemory::new(Some(self.binding), &control, self.journal.loan())
            .materialize(
                facts,
                match site {
                    CompiledSchemaSite::AnalyticOutput(_) => {
                        "Analytic schema request bound exceeds funding width"
                    }
                    CompiledSchemaSite::Project(_) | CompiledSchemaSite::FinalResult => {
                        "Project schema request bound exceeds funding width"
                    }
                },
                body,
            )
            .map_err(|error| match error {
                SynchronousPreparationFailure::Body(original) => original.into(),
                SynchronousPreparationFailure::Host(error) => {
                    PreparationMetadataFailure::Host(error).into()
                }
            })
    }
}

impl novarocks_execution::runtime::preparation_metadata::CompiledSchemaPreparationScope
    for CompiledProjectMetadataHost<'_>
{
    fn prepare(
        &mut self,
        program: &Arc<LocalProgram>,
        site: CompiledSchemaSite,
        layout: &StaticLayout,
        body: &mut dyn FnMut() -> ExecutionResult<()>,
    ) -> ExecutionResult<()> {
        let node = self
            .source_node(program, site, layout)
            .map_err(PreparationMetadataFailure::Request)?;
        self.journal.start(ProjectMetadataPhase::Prepare(node));
        let facts = original_compiled_schema_metadata_request(layout, self.control)
            .map_err(PreparationMetadataFailure::SchemaRequest)?;
        self.journal.facts = Some(facts);
        let control = WorkerPreparationMemoryControl {
            preparation: self.preparation,
        };
        SynchronousPreparationMemory::new(Some(self.binding), &control, self.journal.loan())
            .materialize(
                facts,
                "typed schema request bound exceeds funding width",
                body,
            )
            .map_err(|error| match error {
                SynchronousPreparationFailure::Body(original) => original,
                SynchronousPreparationFailure::Host(error) => {
                    PreparationMetadataFailure::Host(error).into()
                }
            })
    }
}

#[cfg(test)]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum OriginalSchemaRoute {
    NormalPositive,
    SharedOrigins,
    Foreign,
    Mixed,
}
#[cfg(test)]
fn original_schema_route(
    layout: &StaticLayout,
    control: &dyn PureCompileControl,
) -> Result<OriginalSchemaRoute, MetadataRequestError> {
    if layout.is_typed() {
        return Ok(OriginalSchemaRoute::NormalPositive);
    }
    if layout.field_metadata_origins().is_some() {
        return Ok(OriginalSchemaRoute::SharedOrigins);
    }
    let Some(source) = layout.metadata_materializations() else {
        return Ok(OriginalSchemaRoute::Foreign);
    };
    if !source.schema_owner().lends(layout.schema()) {
        return Err(MetadataRequestError::SourceModel(
            "Project schema owner does not lend its native schema",
        ));
    }
    let mut work = CompileCheckpoints::try_new(control, CompilePhase::LowerProgram)?;
    for field in layout.schema().fields() {
        work.step()?;
        let loan = source.field_loan_observed(field, &mut || {
            work.step().map_err(MetadataRequestError::Control)
        })?;
        if loan.is_none() {
            work.finish()?;
            return Ok(OriginalSchemaRoute::Mixed);
        }
    }
    work.finish()?;
    Ok(OriginalSchemaRoute::NormalPositive)
}

#[cfg(test)]
#[path = "project_materialization_tests.rs"]
mod tests;
