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

//! One dormant declaration, shared by the actual E/F/Q/T factories. Runtime
//! data never retains this declaration or its LocalProgram/plan owners.

use super::super::{
    build_finalize::{FinalizeOptions, JoinBuildFrame},
    build_requirements::{LookupRequirement, MatchFlagRequirement},
    build_state::{NaaValueMode, ProjectionDomains, build_contract},
    join_completion::{JoinParticipants, funded_vec},
};
use super::*;
use crate::exec::{
    hash_table::key_index::{BulkDomain, IndexPurpose, KeyEquality, KeySpec, NullPolicy},
    operators::local_exchange::LocalExchange,
};
use std::sync::OnceLock;

pub(crate) struct CompiledJoinFrame {
    pub(super) program: Arc<LocalProgram>,
    definition: BuildDefinition,
    pub(super) participants: JoinParticipants,
    handoff: Option<Arc<LocalExchange>>,
    value: OnceLock<ExecutionResult<Arc<JoinBuildFrame>>>,
}
enum BuildDefinition {
    Hash(Arc<CompiledHashJoinPlan>),
    PayloadOnly {
        node: ProgramNodeId,
        build: novarocks_local_program::StaticLayout,
        match_bits: bool,
        retain_payload: bool,
    },
}
impl CompiledJoinFrame {
    pub(crate) fn new(
        program: Arc<LocalProgram>,
        plan: Arc<CompiledHashJoinPlan>,
        participants: JoinParticipants,
        handoff: Option<Arc<LocalExchange>>,
    ) -> Self {
        Self {
            program,
            definition: BuildDefinition::Hash(plan),
            participants,
            handoff,
            value: OnceLock::new(),
        }
    }
    pub(crate) fn new_nested_loop(
        program: Arc<LocalProgram>,
        node: ProgramNodeId,
        participants: JoinParticipants,
        handoff: Option<Arc<LocalExchange>>,
    ) -> ExecutionResult<Self> {
        let Some(graph_node) = program.graph().nodes().get(node.index()) else {
            return Err(build_contract("nested-loop build has no original node"));
        };
        let ProgramNodeKind::NestedLoopJoin {
            join_type,
            left_layout,
            right_layout,
            join_scope_layout,
            join_conjunct,
            ..
        } = graph_node.kind()
        else {
            return Err(build_contract(
                "payload-only build requires its original nested-loop node",
            ));
        };
        validate_join_scope(node, left_layout, right_layout, join_scope_layout)?;
        let definition = BuildDefinition::PayloadOnly {
            node,
            build: right_layout.clone(),
            // Mark and null-aware anti only emit probe columns. Without a
            // residual, retained members or the build count suffice.
            retain_payload: join_conjunct.is_some()
                || !matches!(
                    join_type,
                    novarocks_local_program::NestedLoopJoinType::LeftMark
                        | novarocks_local_program::NestedLoopJoinType::NullAwareLeftAnti
                ),
            match_bits: matches!(
                join_type,
                novarocks_local_program::NestedLoopJoinType::RightOuter
                    | novarocks_local_program::NestedLoopJoinType::FullOuter
            ),
        };
        Ok(Self {
            program,
            definition,
            participants,
            handoff,
            value: OnceLock::new(),
        })
    }
    pub(super) fn node(&self) -> ProgramNodeId {
        match &self.definition {
            BuildDefinition::Hash(plan) => plan.node,
            BuildDefinition::PayloadOnly { node, .. } => *node,
        }
    }
    pub(super) fn build_layout(&self) -> &novarocks_local_program::StaticLayout {
        match &self.definition {
            BuildDefinition::Hash(plan) => &plan.build,
            BuildDefinition::PayloadOnly { build, .. } => build,
        }
    }
    pub(super) fn probe_layout(&self) -> ExecutionResult<&novarocks_local_program::StaticLayout> {
        match self.program.graph().nodes()[self.node().index()].kind() {
            ProgramNodeKind::Join { left_layout, .. }
            | ProgramNodeKind::NestedLoopJoin { left_layout, .. } => Ok(left_layout),
            _ => Err(build_contract(
                "join declaration has no original probe layout",
            )),
        }
    }
    pub(super) fn scope_layout(&self) -> ExecutionResult<&novarocks_local_program::StaticLayout> {
        match self.program.graph().nodes()[self.node().index()].kind() {
            ProgramNodeKind::Join {
                join_scope_layout, ..
            }
            | ProgramNodeKind::NestedLoopJoin {
                join_scope_layout, ..
            } => Ok(join_scope_layout),
            _ => Err(build_contract(
                "join declaration has no original scope layout",
            )),
        }
    }
    pub(super) fn output_layout(&self) -> &novarocks_local_program::StaticLayout {
        self.program.graph().nodes()[self.node().index()].output_layout()
    }
    pub(super) fn output_gather(
        &self,
        probe: &crate::exec::chunk::ChunkSchema,
        schemas: &PreparedJoinSchemas,
        owner: &dyn crate::exec::pipeline::operator::InputConstructionOwner,
    ) -> ExecutionResult<super::super::PagedJoinGather> {
        use super::super::PagedJoinGather;
        use novarocks_local_program::{JoinOutputSource, NestedLoopJoinType};

        match self.program.graph().nodes()[self.node().index()].kind() {
            ProgramNodeKind::Join { output_sources, .. } => PagedJoinGather::from_sources(
                schemas.output.clone(),
                probe,
                &schemas.build,
                output_sources.iter().copied(),
                owner,
            ),
            ProgramNodeKind::NestedLoopJoin { join_type, .. } => {
                // Nested loops still publish their canonical layout before
                // the optional compiler-authored selection.
                let build_width = match join_type {
                    NestedLoopJoinType::LeftSemi
                    | NestedLoopJoinType::LeftAnti
                    | NestedLoopJoinType::NullAwareLeftAnti
                    | NestedLoopJoinType::LeftMark => 0,
                    _ => schemas.build.slots().len(),
                };
                let sources = (0..probe.slots().len())
                    .map(JoinOutputSource::Probe)
                    .chain((0..build_width).map(JoinOutputSource::Build))
                    .chain(
                        (*join_type == NestedLoopJoinType::LeftMark)
                            .then_some(JoinOutputSource::Mark),
                    );
                PagedJoinGather::from_sources(
                    schemas.output.clone(),
                    probe,
                    &schemas.build,
                    sources,
                    owner,
                )
            }
            _ => return Err(build_contract("join declaration has no output sources")),
        }
        .map_err(JoinGatherError::into_execution)
    }
    pub(super) fn payload_only(&self) -> bool {
        matches!(self.definition, BuildDefinition::PayloadOnly { .. })
    }
    pub(super) fn requires_payload(&self) -> bool {
        match &self.definition {
            BuildDefinition::Hash(plan) => plan.requirements.requires_row_payload(),
            BuildDefinition::PayloadOnly { retain_payload, .. } => *retain_payload,
        }
    }
    pub(super) fn hash_plan(&self) -> ExecutionResult<&CompiledHashJoinPlan> {
        match &self.definition {
            BuildDefinition::Hash(plan) => Ok(plan),
            BuildDefinition::PayloadOnly { .. } => {
                Err(build_contract("payload-only join has no hash plan"))
            }
        }
    }
    fn match_bits(&self) -> bool {
        match &self.definition {
            BuildDefinition::Hash(plan) => {
                plan.requirements.match_flags == MatchFlagRequirement::Needed
            }
            BuildDefinition::PayloadOnly { match_bits, .. } => *match_bits,
        }
    }
    pub(super) fn prepare(&self, work: &BulkWork<'_>) -> ExecutionResult<Arc<JoinBuildFrame>> {
        self.value
            .get_or_init(|| {
                let domains = self.domains(work)?;
                JoinBuildFrame::new(
                    domains,
                    FinalizeOptions {
                        participants: self.participants,
                        handoff: self.handoff.clone(),
                        match_bits: self.match_bits(),
                    },
                    work,
                )
            })
            .clone()
    }
    #[cfg(test)]
    pub(crate) fn prepared(&self) -> ExecutionResult<Arc<JoinBuildFrame>> {
        self.value
            .get()
            .cloned()
            .ok_or(ConstructionFailure::MissingOwner)?
    }
    pub(super) fn domains(&self, work: &BulkWork<'_>) -> ExecutionResult<ProjectionDomains> {
        if self.payload_only() {
            let member = match self.program.graph().nodes()[self.node().index()].kind() {
                ProgramNodeKind::NestedLoopJoin {
                    member: Some(member),
                    ..
                } => {
                    let ty = root_value_type(&self.program, member.build)?;
                    let equality =
                        if ty.logical_type() == novarocks_scalar_types::ValueLogicalType::Variant {
                            KeyEquality::Variant(NullPolicy::Unmatchable)
                        } else {
                            KeyEquality::SqlGrouping(NullPolicy::Unmatchable)
                        };
                    Some(KeySpec::for_membership(
                        &[ty],
                        &[equality],
                        0,
                        member.member_relation,
                        work.owner,
                        &|| work.control.checkpoint(0).map_err(ExecutionFailure::from),
                    )?)
                }
                _ => None,
            };
            return Ok(ProjectionDomains::NestedLoop { member });
        }
        let plan = self.hash_plan()?;
        let ProgramNodeKind::Join { condition, .. } =
            self.program.graph().nodes()[plan.node.index()].kind()
        else {
            return Err(build_contract(
                "compiled join declaration has no original join node",
            ));
        };
        let mode = |key: &novarocks_local_program::ProgramJoinKey| {
            let nulls = if key.null_safe {
                NullPolicy::Equal
            } else {
                NullPolicy::Unmatchable
            };
            match key.match_relation {
                novarocks_scalar_types::JoinKeyMatch::IeeeFloat => KeyEquality::IeeeFloat,
                novarocks_scalar_types::JoinKeyMatch::Grouping => KeyEquality::SqlGrouping(nulls),
                novarocks_scalar_types::JoinKeyMatch::VariantV1 => KeyEquality::Variant(nulls),
                novarocks_scalar_types::JoinKeyMatch::JsonCanonical => {
                    KeyEquality::SqlGrouping(NullPolicy::Unmatchable)
                }
            }
        };
        let domain = |types: &[FunctionValueType], modes: &[KeyEquality]| {
            let spec = KeySpec::with_equalities(types, modes, work.owner, &|| {
                work.control.checkpoint(0).map_err(ExecutionFailure::from)
            })?;
            BulkDomain::new(&spec, work.owner, work.control)
        };
        let novarocks_local_program::ProgramJoinCondition::NullAwareEqual {
            member_relation, ..
        } = condition
        else {
            let purpose = match plan.requirements.lookup {
                LookupRequirement::Membership => IndexPurpose::PresenceOnly,
                LookupRequirement::RowMatches => IndexPurpose::KeyIds,
                LookupRequirement::NotNeeded => {
                    return Err(build_contract(
                        "compiled keyed join has no lookup requirement",
                    ));
                }
            };
            let mut modes = funded_vec(work.owner, condition.keys().len())?;
            for key in condition.keys() {
                modes.push(mode(key));
            }
            return Ok(ProjectionDomains::Ordinary {
                keys: domain(&plan.build_key_bindings, &modes)?,
                purpose,
            });
        };
        let scope = condition.scope_keys();
        let values = condition.keys();
        let width = scope
            .len()
            .checked_add(values.len())
            .ok_or_else(super::super::join_completion::arithmetic)?;
        let mut types = funded_vec(work.owner, width)?;
        let mut modes = funded_vec(work.owner, width)?;
        let mut columns = funded_vec(work.owner, width)?;
        for (column, key) in scope.iter().enumerate() {
            work.control.checkpoint(1)?;
            let site = key.build;
            types.push(root_value_type(&self.program, site)?);
            modes.push(mode(key));
            columns.push(column);
        }
        for (ty, key) in plan.build_key_bindings.iter().zip(values) {
            work.control.checkpoint(1)?;
            types.push(ty.clone());
            modes.push(mode(key));
        }
        let spec = KeySpec::for_membership(
            &types,
            &modes,
            scope.len(),
            *member_relation,
            work.owner,
            &|| work.control.checkpoint(0).map_err(ExecutionFailure::from),
        )?;
        let pair_check =
            condition.residual_predicate().is_some() || spec.confirm_member().is_some();
        let full = BulkDomain::new(&spec, work.owner, work.control)?;
        let value_mode = NaaValueMode::from_signed_values(
            &plan.probe_key_bindings,
            &plan.build_key_bindings,
            &plan.eq_null_safe,
            pair_check,
            work.control,
        )?;
        if let NaaValueMode::SingleNullable { value } = value_mode {
            for column in 0..values.len() {
                work.control.checkpoint(1)?;
                if column != value {
                    columns.push(scope.len() + column);
                }
            }
        }
        let group = if columns.is_empty() {
            None
        } else {
            let mut group_types = funded_vec(work.owner, columns.len())?;
            let mut group_modes = funded_vec(work.owner, columns.len())?;
            for &column in &columns {
                work.control.checkpoint(1)?;
                group_types.push(types[column].clone());
                group_modes.push(modes[column]);
            }
            Some(domain(&group_types, &group_modes)?)
        };
        Ok(ProjectionDomains::Naa {
            value_mode,
            group,
            full,
            group_full_components: columns,
            value_components: scope.len()..width,
            full_purpose: if pair_check {
                IndexPurpose::KeyIds
            } else {
                IndexPurpose::PresenceOnly
            },
            _storage: work.owner.storage_lifetime(),
        })
    }
}

/// Direct Int64 component data with the real compiled build declaration.
/// Plain Arrow fixture payload is outside the header construction observation.
#[cfg(test)]
pub(crate) fn frame_fixture_chunks(
    program: &LocalProgram,
    factory: &Arc<dyn InputConstructionFactory>,
) -> ExecutionResult<Vec<Chunk>> {
    let layout = program
        .graph()
        .nodes()
        .iter()
        .find_map(|node| match node.kind() {
            ProgramNodeKind::Join { right_layout, .. }
            | ProgramNodeKind::NestedLoopJoin { right_layout, .. } => Some(right_layout),
            _ => None,
        })
        .ok_or_else(|| build_contract("join fixture has no original build layout"))?;
    let schema = factory.create_compiled_chunk_schema(layout)?;
    let mut chunks = Vec::new();
    for _ in 0..2 {
        let owner = factory.begin_typed_construction(&schema)?;
        let columns: Vec<ArrayRef> = vec![
            Arc::new(arrow::array::Int64Array::from(
                (0..300)
                    .map(|i| if i % 13 == 0 { None } else { Some(i % 17) })
                    .collect::<Vec<_>>(),
            )),
            Arc::new(arrow::array::Int64Array::from(
                (0..300).map(Some).collect::<Vec<_>>(),
            )),
        ];
        chunks.push(Chunk::try_new_typed_with_columns_owned_observed::<
            ConstructionFailure,
            _,
        >(
            schema.clone(),
            columns,
            300,
            owner.storage_lifetime(),
            |step| owner.observe(0, &[], step),
        )?);
    }
    Ok(chunks)
}
/// F-source fixture uses the same actual E capture/page author, without claiming
/// expression evaluation or RF lifecycle. Input operator tests exercise those.
#[cfg(test)]
pub(crate) fn frame_fixture_inputs(
    frame: &JoinBuildFrame,
    program: &LocalProgram,
    factory: &Arc<dyn InputConstructionFactory>,
    tracker: &Arc<crate::runtime::layout_probe::LayoutProbe>,
    error: &Arc<RuntimeErrorState>,
) -> ExecutionResult<()> {
    use super::super::{
        build_capture::{EvaluatedJoinKeyPage, EvaluatedKeyProjection, InputRunWriter},
        build_pages::B3RunId,
    };
    let control = RuntimeKernelControl::new(Arc::clone(error));
    let ProjectionDomains::Ordinary { keys, .. } = &frame.domains else {
        return Err(build_contract(
            "direct Int64 fixture requires ordinary keys",
        ));
    };
    for (slot, chunk) in frame_fixture_chunks(program, factory)?
        .into_iter()
        .enumerate()
    {
        let owner = factory.begin_typed_construction(chunk.chunk_schema())?;
        let work = BulkWork {
            owner: owner.as_ref(),
            allocator: AggregateAllocator::new(tracker.clone()),
            host: crate::runtime::tracked_state_allocator::expression_allocation_host(Arc::clone(
                tracker,
            )),
            control: &control,
        };
        let mut writer = InputRunWriter::new(
            &frame.domains,
            B3RunId::from_input_slot(slot, 2)?,
            true,
            &work,
        )?;
        writer.push_evaluated(
            &chunk,
            EvaluatedJoinKeyPage::Ordinary(EvaluatedKeyProjection {
                arrays: &chunk.columns()[..1],
                bindings: keys.spec().types(),
            }),
            &mut ValueConversionContext::default(),
            &work,
        )?;
        frame.inputs.normal_input(slot, writer.seal(&work)?)?;
    }
    Ok(())
}
