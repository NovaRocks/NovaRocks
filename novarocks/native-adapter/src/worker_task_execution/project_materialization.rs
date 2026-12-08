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

use super::compiled_package::RpcCompiledMetadataLoan;
use super::preparation_memory_control::WorkerPreparationMemoryControl;
#[cfg(test)]
use novarocks_execution::exec::chunk::ChunkSchemaRef;
use novarocks_execution::exec::chunk::original_compiled_schema_metadata_request;
#[cfg(test)]
use novarocks_execution::runtime::preparation_metadata::CompiledSchemaMetadataScope;
use novarocks_execution::runtime::{
    preparation_memory::{
        PreparationMemoryRefusal, SynchronousPreparationFailure, materialize_preparation,
    },
    preparation_metadata::{CompiledSchemaSite, PreparationMetadataFailure},
    task::ExecutionResult,
};
use novarocks_local_compiler::{
    FragmentCompileError, ProjectMetadataFailure, ProjectMetadataOutput, ProjectMetadataScope,
    ProjectOutputRequestFacts,
};
use novarocks_local_program::{LocalProgram, ProgramNodeId, ProgramNodeKind, StaticLayout};
use novarocks_physical_plan::NodeId;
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
}
impl ProjectMetadataJournal {
    fn start(&mut self, phase: ProjectMetadataPhase) {
        *self = Self {
            phase: Some(phase),
            ..Self::default()
        };
    }
}

/// Concrete compiler host; the pure compiler owns its exact request and body.
/// It borrows the original control and issues no RPC provenance.
pub struct ProjectMetadataHost<'a> {
    preparation: &'a PreparationControlLoan<'a>,
    journal: &'a mut ProjectMetadataJournal,
}
impl<'a> ProjectMetadataHost<'a> {
    pub fn new(
        preparation: &'a PreparationControlLoan<'a>,
        journal: &'a mut ProjectMetadataJournal,
    ) -> Self {
        Self {
            preparation,
            journal,
        }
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
        materialize_preparation(&control, body).map_err(|error| match error {
            SynchronousPreparationFailure::Body(error) => ProjectMetadataFailure::Body(error),
            SynchronousPreparationFailure::Host(error) => ProjectMetadataFailure::Host(error),
        })
    }
}

/// Only the sealed RPC output can lend this exact immutable program.
/// This host never escapes the synchronous original preparation call.
pub(crate) struct CompiledProjectMetadataHost<'a> {
    source: RpcCompiledMetadataLoan<'a>,
    preparation: &'a PreparationControlLoan<'a>,
    control: &'a dyn PureCompileControl,
    journal: &'a mut ProjectMetadataJournal,
}
impl<'a> CompiledProjectMetadataHost<'a> {
    pub(crate) fn new(
        source: RpcCompiledMetadataLoan<'a>,
        preparation: &'a PreparationControlLoan<'a>,
        control: &'a dyn PureCompileControl,
        journal: &'a mut ProjectMetadataJournal,
    ) -> Self {
        Self {
            source,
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
                "Analytic schema program is not its owner"
            } else {
                "Project schema program is not its owner"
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
                    "Analytic schema site has no compiled node"
                } else {
                    "Project schema site has no compiled node"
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
                "Analytic schema layout is not its output"
            } else {
                "Project schema layout is not its output"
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
        if route == OriginalSchemaRoute::NormalPositive {
            self.journal.facts = Some(
                original_compiled_schema_metadata_request(layout, self.control)
                    .map_err(PreparationMetadataFailure::SchemaRequest)?,
            );
        }
        let control = WorkerPreparationMemoryControl {
            preparation: self.preparation,
        };
        materialize_preparation(&control, body).map_err(|error| match error {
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
        materialize_preparation(&control, body).map_err(|error| match error {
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
            "Project schema owner does not lend its output schema",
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
