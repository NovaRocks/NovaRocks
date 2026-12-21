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

//! Exact branch-local stream projection through compiled input-reading units.

use crate::{assert_rows::reserve_vec, lowering::FragmentCompileError};
use novarocks_local_program::SlotId;
use novarocks_local_program::*;
use novarocks_physical_plan::{
    CteDeliveryMode, CteRootOccurrences, DeliveryRequirement, Distribution, EdgeId, EdgeKind,
    EdgePartitioning, ExchangePayloadContract, FragmentOutputPort, FragmentPackage, FragmentSink,
    OutboundFragmentCut, ValueId,
};
use novarocks_scalar_types::{
    BucketLayoutAlgorithm, CompileCheckpoints, CompileControlError, CompilePhase, EvaluationDemand,
    PartitionHashAlgorithm, PureCompileControl,
};
use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    sync::Arc,
};

pub(crate) struct LoweredStreamSink {
    pub sink: StaticSinkProgram,
    pub requirements: Vec<BindingRequirement>,
}
pub(crate) fn cut_role(payload: &ExchangePayloadContract) -> ProgramOutputRole {
    match payload {
        ExchangePayloadContract::Relational => ProgramOutputRole::Relational,
        ExchangePayloadContract::ConnectorRoute(route) => ProgramOutputRole::ConnectorRoute {
            target: route.write_target_ordinal,
        },
        ExchangePayloadContract::PositionContribution { group, route } => {
            ProgramOutputRole::PositionContribution {
                group: *group,
                target: route.write_target_ordinal,
            }
        }
        ExchangePayloadContract::PositionShards { group, target } => {
            ProgramOutputRole::PositionShards {
                group: *group,
                target: *target,
            }
        }
        ExchangePayloadContract::Summary(summary) => ProgramOutputRole::Summary(summary.kind()),
        ExchangePayloadContract::WriterResults(_) => ProgramOutputRole::WriterResults,
    }
}
pub(crate) fn cut_delivery(
    delivery: novarocks_physical_plan::DeliveryRequirement,
) -> ExchangeDeliveryRequirement {
    match delivery {
        novarocks_physical_plan::DeliveryRequirement::DemandDriven => {
            ExchangeDeliveryRequirement::DemandDriven
        }
        novarocks_physical_plan::DeliveryRequirement::MustDrain => {
            ExchangeDeliveryRequirement::MustDrain
        }
    }
}

enum OutputSelection<'a> {
    Stream(&'a OutboundFragmentCut),
    Multicast(&'a MulticastOutput<'a>),
    Router {
        aliases: &'a BTreeMap<EdgeId, Arc<[SlotId]>>,
    },
}

pub(crate) struct MulticastOutput<'a> {
    cuts: Vec<&'a OutboundFragmentCut>,
    projections: Vec<Vec<usize>>,
    // Partition expressions read the first original occurrence, even if
    // additional aliases were needed for the branch projections.
    ordinals_by_value: BTreeMap<ValueId, Vec<usize>>,
    /// For each appended alias, the original root occurrence it reads.
    pub(crate) alias_sources: Vec<usize>,
    retained_ordinals: Option<Vec<usize>>,
}

/// Physical validation has already proved that both distributions match the
/// import mapping. Admit the supported relational multicast subset here.
pub(crate) fn admit_multicast_cut(
    kind: EdgeKind,
    delivery: DeliveryRequirement,
    port: FragmentOutputPort,
    payload: &ExchangePayloadContract,
    partitioning: &EdgePartitioning,
) -> Result<(), FragmentCompileError> {
    if kind.cte_delivery_mode().is_none()
        || delivery != DeliveryRequirement::DemandDriven
        || port != FragmentOutputPort::Root
        || !matches!(payload, ExchangePayloadContract::Relational)
        || !partitioning.supports_cte_multicast()
    {
        return Err(FragmentCompileError::Invalid(
            "multicast cut requires a partitioned demand-driven relational root output",
        ));
    }
    Ok(())
}

pub(crate) fn plan_multicast_output<'a, H>(
    package: &'a FragmentPackage,
    edges: &[EdgeId],
    mut temporary: Option<&mut dyn novarocks_scalar_types::ValueSchemaCreationScope<H>>,
    work: &mut CompileCheckpoints<'_>,
) -> Result<MulticastOutput<'a>, crate::FragmentCreationError<H>> {
    use crate::creation::{before_tree_insert, before_vec_push, borrow_scope, reserve_vec};

    if edges.is_empty()
        || edges
            .len()
            .checked_add(package.fragment().summaries().len())
            != Some(package.cuts().outbound.len())
    {
        return Err(FragmentCompileError::Invalid("multicast output cut coverage differs").into());
    }
    if edges.len() > MAX_STATIC_SINK_BRANCHES {
        return Err(CompileControlError::ResourceExhausted.into());
    }
    let mut by_edge = BTreeMap::new();
    for cut in package.cuts().outbound.iter() {
        before_tree_insert::<EdgeId, &OutboundFragmentCut, H>(
            by_edge.len(),
            borrow_scope(&mut temporary),
            work,
        )?;
        if by_edge.insert(cut.edge, cut).is_some() {
            return Err(FragmentCompileError::Invalid("duplicate multicast output cut").into());
        }
        work.step()?;
    }
    let fragment = package.fragment();
    let root_values = &fragment.nodes()[&fragment.root()].output.columns;
    let mut ordinals_by_value = BTreeMap::<ValueId, Vec<usize>>::new();
    for (ordinal, &value) in root_values.iter().enumerate() {
        if !ordinals_by_value.contains_key(&value) {
            before_tree_insert::<ValueId, Vec<usize>, H>(
                ordinals_by_value.len(),
                borrow_scope(&mut temporary),
                work,
            )?;
        }
        let ordinals = ordinals_by_value.entry(value).or_default();
        before_vec_push(ordinals, borrow_scope(&mut temporary), work)?;
        ordinals.push(ordinal);
        work.step()?;
    }
    let mut result = MulticastOutput {
        cuts: Vec::new(),
        projections: Vec::new(),
        ordinals_by_value,
        alias_sources: Vec::new(),
        retained_ordinals: None,
    };
    let mut retained = BTreeSet::new();
    let mut has_retained = false;
    reserve_vec(
        &mut result.cuts,
        edges.len(),
        borrow_scope(&mut temporary),
        work,
    )?;
    reserve_vec(
        &mut result.projections,
        edges.len(),
        borrow_scope(&mut temporary),
        work,
    )?;
    for edge in edges {
        let cut = by_edge.remove(edge).ok_or(FragmentCompileError::Invalid(
            "missing or repeated multicast output cut",
        ))?;
        admit_multicast_cut(
            cut.kind,
            cut.delivery,
            cut.source_port,
            &cut.payload,
            &cut.partitioning,
        )?;
        if cut.projection.len() > MAX_STATIC_SINK_COLUMNS {
            return Err(CompileControlError::ResourceExhausted.into());
        }
        let retains = cut.kind.cte_delivery_mode() == Some(CteDeliveryMode::Retained);
        has_retained |= retains;
        let mut used = BTreeMap::<ValueId, usize>::new();
        let mut projection = Vec::new();
        reserve_vec(
            &mut projection,
            cut.projection.len(),
            borrow_scope(&mut temporary),
            work,
        )?;
        for projected in &cut.projection {
            let ordinals = result.ordinals_by_value.get_mut(&projected.value).ok_or(
                FragmentCompileError::Invalid("multicast projected value is outside root"),
            )?;
            if !used.contains_key(&projected.value) {
                before_tree_insert::<ValueId, usize, H>(
                    used.len(),
                    borrow_scope(&mut temporary),
                    work,
                )?;
            }
            let occurrence = used.entry(projected.value).or_default();
            let source =
                CteRootOccurrences::input_ordinal(ordinals, *occurrence, root_values.len()).ok_or(
                    FragmentCompileError::Invalid("multicast output occurrence has no root input"),
                )?;
            if retains && !retained.contains(&source) {
                before_tree_insert::<usize, (), H>(
                    retained.len(),
                    borrow_scope(&mut temporary),
                    work,
                )?;
                retained.insert(source);
            }
            if *occurrence == ordinals.len() {
                let alias_ordinal = root_values
                    .len()
                    .checked_add(result.alias_sources.len())
                    .ok_or(CompileControlError::ResourceExhausted)?;
                if alias_ordinal >= novarocks_scalar_types::MAX_CONTROL_DEFINITIONS {
                    return Err(CompileControlError::ResourceExhausted.into());
                }
                before_vec_push(
                    &mut result.alias_sources,
                    borrow_scope(&mut temporary),
                    work,
                )?;
                result.alias_sources.push(source);
                before_vec_push(ordinals, borrow_scope(&mut temporary), work)?;
                ordinals.push(alias_ordinal);
            }
            projection.push(ordinals[*occurrence]);
            *occurrence += 1;
            work.step()?;
        }
        if retains {
            for value in cut.partitioning.source.value_references().chain(
                cut.partitioning
                    .routing_only
                    .iter()
                    .map(|(source, _)| *source),
            ) {
                let source = result
                    .ordinals_by_value
                    .get(&value)
                    .and_then(|positions| {
                        CteRootOccurrences::input_ordinal(positions, 0, root_values.len())
                    })
                    .ok_or(FragmentCompileError::Invalid(
                        "multicast partition reference is outside root",
                    ))?;
                if !retained.contains(&source) {
                    before_tree_insert::<usize, (), H>(
                        retained.len(),
                        borrow_scope(&mut temporary),
                        work,
                    )?;
                    retained.insert(source);
                }
                work.step()?;
            }
        }
        result.cuts.push(cut);
        result.projections.push(projection);
        work.step()?;
    }
    if has_retained {
        let mut ordinals = Vec::new();
        reserve_vec(
            &mut ordinals,
            retained.len(),
            borrow_scope(&mut temporary),
            work,
        )?;
        for ordinal in retained {
            ordinals.push(ordinal);
            work.step()?;
        }
        result.retained_ordinals = Some(ordinals);
    }
    Ok(result)
}
#[expect(
    clippy::too_many_arguments,
    reason = "Sink routes, immutable expression facts and original creator ports retain separate responsibilities"
)]
pub(crate) fn lower_stream_sink_with_creation<
    H,
    F: novarocks_scalar_types::ValueSchemaCreationFactory<H>,
>(
    package: &FragmentPackage,
    cut: &OutboundFragmentCut,
    root: ProgramNodeId,
    root_layout: &StaticLayout,
    expressions: &mut crate::expressions::LoweredExpressions,
    functions: &novarocks_functions::PureEngineFunctionCatalog,
    policy: novarocks_constant_types::ConstantValidation,
    control: &dyn PureCompileControl,
    creation: &mut novarocks_scalar_types::ValueSchemaCreation<'_, H>,
    temporary: Option<&mut dyn novarocks_scalar_types::ValueSchemaCreationScope<H>>,
    factory: Option<&F>,
) -> Result<LoweredStreamSink, crate::FragmentCreationError<H>> {
    lower_selected(
        package,
        OutputSelection::Stream(cut),
        root,
        root_layout,
        expressions,
        functions,
        policy,
        control,
        creation,
        temporary,
        factory,
    )
}

#[expect(
    clippy::too_many_arguments,
    reason = "Sink routes, immutable expression facts and original creator ports retain separate responsibilities"
)]
pub(crate) fn lower_multicast_sink_with_creation<
    H,
    F: novarocks_scalar_types::ValueSchemaCreationFactory<H>,
>(
    package: &FragmentPackage,
    multicast: &MulticastOutput<'_>,
    root: ProgramNodeId,
    root_layout: &StaticLayout,
    expressions: &mut crate::expressions::LoweredExpressions,
    functions: &novarocks_functions::PureEngineFunctionCatalog,
    policy: novarocks_constant_types::ConstantValidation,
    control: &dyn PureCompileControl,
    creation: &mut novarocks_scalar_types::ValueSchemaCreation<'_, H>,
    temporary: Option<&mut dyn novarocks_scalar_types::ValueSchemaCreationScope<H>>,
    factory: Option<&F>,
) -> Result<LoweredStreamSink, crate::FragmentCreationError<H>> {
    lower_selected(
        package,
        OutputSelection::Multicast(multicast),
        root,
        root_layout,
        expressions,
        functions,
        policy,
        control,
        creation,
        temporary,
        factory,
    )
}
#[expect(
    clippy::too_many_arguments,
    reason = "Sink routes, immutable expression facts and original creator ports retain separate responsibilities"
)]
pub(crate) fn lower_router_sink_with_creation<
    H,
    F: novarocks_scalar_types::ValueSchemaCreationFactory<H>,
>(
    package: &FragmentPackage,
    root: ProgramNodeId,
    root_layout: &StaticLayout,
    expressions: &mut crate::expressions::LoweredExpressions,
    functions: &novarocks_functions::PureEngineFunctionCatalog,
    policy: novarocks_constant_types::ConstantValidation,
    aliases: &BTreeMap<EdgeId, Arc<[SlotId]>>,
    control: &dyn PureCompileControl,
    creation: &mut novarocks_scalar_types::ValueSchemaCreation<'_, H>,
    temporary: Option<&mut dyn novarocks_scalar_types::ValueSchemaCreationScope<H>>,
    factory: Option<&F>,
) -> Result<LoweredStreamSink, crate::FragmentCreationError<H>> {
    lower_selected(
        package,
        OutputSelection::Router { aliases },
        root,
        root_layout,
        expressions,
        functions,
        policy,
        control,
        creation,
        temporary,
        factory,
    )
}
#[expect(
    clippy::too_many_arguments,
    reason = "Sink routes, immutable expression facts and original creator ports retain separate responsibilities"
)]
fn lower_selected<H, F: novarocks_scalar_types::ValueSchemaCreationFactory<H>>(
    package: &FragmentPackage,
    selection: OutputSelection<'_>,
    root: ProgramNodeId,
    root_layout: &StaticLayout,
    expressions: &mut crate::expressions::LoweredExpressions,
    functions: &novarocks_functions::PureEngineFunctionCatalog,
    policy: novarocks_constant_types::ConstantValidation,
    control: &dyn PureCompileControl,
    creation: &mut novarocks_scalar_types::ValueSchemaCreation<'_, H>,
    mut temporary: Option<&mut dyn novarocks_scalar_types::ValueSchemaCreationScope<H>>,
    factory: Option<&F>,
) -> Result<LoweredStreamSink, crate::FragmentCreationError<H>> {
    let mut work = CompileCheckpoints::try_new(control, CompilePhase::LowerProgram)?;
    let result = lower_core(
        package,
        selection,
        root,
        root_layout,
        expressions,
        functions,
        policy,
        &mut work,
        creation,
        crate::creation::borrow_scope(&mut temporary),
        factory,
    );
    crate::creation::finish_attempt(result, work)
}
#[expect(
    clippy::too_many_arguments,
    reason = "Sink routes, immutable expression facts and original creator ports retain separate responsibilities"
)]
fn lower_core<H, F: novarocks_scalar_types::ValueSchemaCreationFactory<H>>(
    package: &FragmentPackage,
    selection: OutputSelection<'_>,
    _root: ProgramNodeId,
    root_layout: &StaticLayout,
    expressions: &mut crate::expressions::LoweredExpressions,
    functions: &novarocks_functions::PureEngineFunctionCatalog,
    policy: novarocks_constant_types::ConstantValidation,
    work: &mut CompileCheckpoints<'_>,
    creation: &mut novarocks_scalar_types::ValueSchemaCreation<'_, H>,
    mut temporary: Option<&mut dyn novarocks_scalar_types::ValueSchemaCreationScope<H>>,
    factory: Option<&F>,
) -> Result<LoweredStreamSink, crate::FragmentCreationError<H>> {
    let fragment = package.fragment();
    let root_values = &fragment
        .nodes()
        .get(&fragment.root())
        .ok_or(FragmentCompileError::Invalid("missing stream root"))?
        .output
        .columns;
    if root_values.len() > root_layout.slots().len() {
        return Err(FragmentCompileError::Invalid("stream root occurrence width differs").into());
    }
    work.flush()?;
    let mut positions = RootPositions {
        values: root_values,
        index: match &selection {
            OutputSelection::Multicast(multicast) => {
                RootIndex::Multicast(&multicast.ordinals_by_value)
            }
            _ => RootIndex::Pending,
        },
    };
    let mut branches = Vec::new();
    let mut requirements = Vec::new();
    let mut router_routes = Vec::new();
    let mut router_cuts = Vec::new();
    let (cuts, router) = match &selection {
        OutputSelection::Stream(cut) => (std::slice::from_ref(cut), None),
        OutputSelection::Multicast(multicast) => (multicast.cuts.as_slice(), None),
        OutputSelection::Router { .. } => {
            let FragmentSink::Router { effect, routes } = fragment.sink() else {
                return Err(FragmentCompileError::Invalid("router sink kind differs").into());
            };
            reserve_vec(&mut router_cuts, routes.len(), work)?;
            let mut by_edge = BTreeMap::new();
            for cut in package.cuts().outbound.iter() {
                if by_edge.insert(cut.edge, cut).is_some() {
                    return Err(FragmentCompileError::Invalid("duplicate router output cut").into());
                }
                work.step()?;
            }
            for edge in routes.iter().map(|route| route.edge) {
                router_cuts.push(
                    by_edge
                        .remove(&edge)
                        .ok_or(FragmentCompileError::Invalid("missing router output cut"))?,
                );
                work.step()?;
            }
            if router_cuts.len().checked_add(fragment.summaries().len())
                != Some(package.cuts().outbound.len())
            {
                return Err(
                    FragmentCompileError::Invalid("router output cut coverage differs").into(),
                );
            }
            (router_cuts.as_slice(), Some((*effect, routes)))
        }
    };
    if cuts.len() > MAX_STATIC_SINK_BRANCHES {
        return Err(CompileControlError::ResourceExhausted.into());
    }
    // Preserve the original combined sink-read bound before creating any unit.
    let mut definitions = 0usize;
    for cut in cuts {
        let count = match &cut.partitioning.source {
            Distribution::ConditionalKey { keys, .. } => keys.len().checked_add(1),
            Distribution::Hash { keys, .. } | Distribution::BucketShuffle { keys, .. } => {
                Some(keys.len())
            }
            _ => Some(0),
        }
        .ok_or(CompileControlError::ResourceExhausted)?;
        definitions = definitions
            .checked_add(count)
            .ok_or(CompileControlError::ResourceExhausted)?;
        work.step()?;
    }
    if definitions > novarocks_expression::MAX_STATIC_EXPRESSIONS {
        return Err(CompileControlError::ResourceExhausted.into());
    }
    if router.is_some() {
        reserve_vec(&mut router_routes, cuts.len(), work)?;
    }
    reserve_vec(&mut branches, cuts.len(), work)?;
    reserve_vec(&mut requirements, cuts.len(), work)?;
    let mut source_columns = Vec::new();
    reserve_vec(&mut source_columns, root_layout.slots().len(), work)?;
    let multicast_aliases = match &selection {
        OutputSelection::Multicast(multicast) => multicast.alias_sources.as_slice(),
        _ => &[],
    };
    for value in root_values
        .iter()
        .copied()
        .chain(router.into_iter().flat_map(|(_, routes)| {
            routes
                .iter()
                .flat_map(|route| route.input_mapping.iter().map(|(_, value)| *value))
        }))
        .chain(
            multicast_aliases
                .iter()
                .map(|&ordinal| root_values[ordinal]),
        )
    {
        let ty = &fragment
            .values()
            .get(&value)
            .ok_or(FragmentCompileError::Invalid(
                "missing sink source column type",
            ))?
            .ty;
        source_columns.push((value, ty.clone_observed(|| work.step())?));
        work.step()?;
    }
    if source_columns.len() != root_layout.slots().len() {
        return Err(FragmentCompileError::Invalid(
            "sink source columns differ from actual runtime layout",
        )
        .into());
    }
    let retained_ordinals = match &selection {
        OutputSelection::Multicast(multicast) => multicast.retained_ordinals.as_deref(),
        _ => None,
    };
    let mut retained_columns = Vec::new();
    let retained_input = if let Some(ordinals) = retained_ordinals {
        let mut slots = Vec::new();
        crate::creation::reserve_vec(
            &mut slots,
            ordinals.len(),
            crate::creation::borrow_scope(&mut temporary),
            work,
        )?;
        crate::creation::reserve_vec(
            &mut retained_columns,
            ordinals.len(),
            crate::creation::borrow_scope(&mut temporary),
            work,
        )?;
        for &ordinal in ordinals {
            slots.push(root_layout.slots()[ordinal]);
            retained_columns.push(source_columns[ordinal].clone());
            work.step()?;
        }
        let layout = if slots.is_empty() {
            crate::typed_layout::TypedLayoutBuilder::new_with_creation(0, work, creation)?
                .finish_with_creation(&slots, work, creation)?
        } else if ordinals.len() == root_layout.slots().len() {
            root_layout.clone()
        } else {
            root_layout.project_by_slots_typed_with_creator(
                &slots,
                creation.storage_lifetime(),
                |layout| {
                    creation
                        .request_layout(layout)
                        .map_err(LayoutCreationFailure::Creator)
                },
                work.control(),
            )?
        };
        Some(StaticRetainedOutput::new(
            retain_static_slice(ordinals, creation, work)?,
            layout,
        ))
    } else {
        None
    };
    for (branch_index, cut) in cuts.iter().enumerate() {
        let branch_id =
            u32::try_from(branch_index).map_err(|_| CompileControlError::ResourceExhausted)?;
        let mut applies = None;
        let (partition_type, keys, routing) = match &cut.partitioning.source {
            Distribution::Singleton | Distribution::Broadcast => (
                DataStreamPartitionType::Unpartitioned,
                &[][..],
                StaticStreamRouting::Ordinary,
            ),
            Distribution::RoundRobin => (
                DataStreamPartitionType::Random,
                &[][..],
                StaticStreamRouting::Ordinary,
            ),
            Distribution::Hash { keys, scheme } => {
                let routing = match scheme.definition.algorithm {
                    algorithm if algorithm.is_ordinary_exchange() => {
                        StaticStreamRouting::OrdinaryHash { algorithm }
                    }
                    PartitionHashAlgorithm::HierarchicalV1 => {
                        StaticStreamRouting::HierarchicalHashV1
                    }
                    _ => {
                        return Err(FragmentCompileError::Invalid(
                            "hash stream has a foreign algorithm",
                        )
                        .into());
                    }
                };
                (
                    DataStreamPartitionType::HashPartitioned,
                    keys.as_ref(),
                    routing,
                )
            }
            Distribution::ConditionalKey {
                keys,
                applies: condition,
                scheme,
            } => {
                if scheme.definition.algorithm != PartitionHashAlgorithm::HierarchicalV1 {
                    return Err(FragmentCompileError::Invalid(
                        "conditional stream has a foreign algorithm",
                    )
                    .into());
                }
                applies = Some(
                    positions
                        .first_ordinal(
                            *condition,
                            crate::creation::borrow_scope(&mut temporary),
                            work,
                        )?
                        .ok_or(FragmentCompileError::Invalid("sink read is outside root"))?,
                );
                (
                    DataStreamPartitionType::HashPartitioned,
                    keys.as_ref(),
                    StaticStreamRouting::Ordinary,
                )
            }
            Distribution::BucketShuffle { keys, scheme } => {
                if scheme.hash != PartitionHashAlgorithm::BucketCrc32V1
                    || scheme.layout != BucketLayoutAlgorithm::DenseZeroBasedV1
                {
                    return Err(
                        FragmentCompileError::Invalid("bucket stream definition differs").into(),
                    );
                }
                (
                    DataStreamPartitionType::BucketShuffleHashPartitioned,
                    keys.as_ref(),
                    StaticStreamRouting::Ordinary,
                )
            }
            Distribution::Unconstrained => {
                return Err(FragmentCompileError::Unsupported {
                    node: None,
                    feature: "unconstrained stream partitioning",
                }
                .into());
            }
        };
        let mode = cut.kind.cte_delivery_mode();
        let retained = if mode == Some(CteDeliveryMode::Retained) {
            Some(
                retained_input
                    .as_ref()
                    .ok_or(FragmentCompileError::Invalid(
                        "retained multicast branch has no retained input layout",
                    ))?,
            )
        } else {
            None
        };
        if partition_type.requires_exprs() && keys.is_empty() {
            return Err(FragmentCompileError::Invalid("keyed stream has no keys").into());
        }
        let mut reads = Vec::new();
        reserve_vec(
            &mut reads,
            keys.len()
                .checked_add(usize::from(applies.is_some()))
                .ok_or(CompileControlError::ResourceExhausted)?,
            work,
        )?;
        if let Some(ordinal) = applies {
            reads.push((ordinal, EvaluationDemand::TruthOnly));
        }
        for value in keys.iter() {
            let ordinal = positions
                .first_ordinal(*value, crate::creation::borrow_scope(&mut temporary), work)?
                .ok_or(FragmentCompileError::Invalid("sink read is outside root"))?;
            let ordinal = if let Some(retained) = retained {
                retained
                    .root_ordinals()
                    .binary_search(&ordinal)
                    .map_err(|_| {
                        FragmentCompileError::Invalid(
                            "multicast partition read missing from retained input",
                        )
                    })?
            } else {
                ordinal
            };
            reads.push((ordinal, EvaluationDemand::Value));
            work.step()?;
        }
        let refs = if reads.is_empty() {
            Vec::new()
        } else {
            crate::union_flow::compile_reads(
                package,
                expressions,
                functions,
                policy,
                retained.map_or(root_layout, StaticRetainedOutput::layout),
                if retained.is_some() {
                    &retained_columns
                } else {
                    &source_columns
                },
                &reads,
                creation,
                crate::creation::borrow_scope(&mut temporary),
                factory,
                work,
            )?
        };
        let (routing, partition_exprs) = match applies {
            Some(_) => {
                let (applies, keys) = refs.split_first().ok_or(FragmentCompileError::Invalid(
                    "conditional sink unit has no applicability root",
                ))?;
                (
                    StaticStreamRouting::ConditionalKeyV1 { applies: *applies },
                    keys.to_vec(),
                )
            }
            None => (routing, refs),
        };
        let (columns, layout) = {
            let mut columns = match &selection {
                OutputSelection::Router { aliases, .. } => aliases
                    .get(&cut.edge)
                    .ok_or(FragmentCompileError::Invalid("missing exact route aliases"))?
                    .to_vec(),
                OutputSelection::Stream(_) => positions.projected_slots(
                    cut,
                    root_layout,
                    crate::creation::borrow_scope(&mut temporary),
                    work,
                )?,
                OutputSelection::Multicast(multicast) => {
                    let projection = &multicast.projections[branch_index];
                    let mut slots = Vec::new();
                    reserve_vec(&mut slots, projection.len(), work)?;
                    for &ordinal in projection {
                        slots.push(*root_layout.slots().get(ordinal).ok_or(
                            FragmentCompileError::Invalid(
                                "multicast projection is outside root layout",
                            ),
                        )?);
                        work.step()?;
                    }
                    slots
                }
            };
            for (source, _) in &cut.partitioning.routing_only {
                let ordinal = positions.routing_ordinal(
                    *source,
                    crate::creation::borrow_scope(&mut temporary),
                    work,
                )?;
                columns.push(root_layout.slots()[ordinal]);
                work.step()?;
            }
            let layout = if columns.is_empty() && matches!(selection, OutputSelection::Multicast(_))
            {
                // The ordinary projection helper treats an empty selection as
                // the original layout. Here the checked cut owns a zero-column relation.
                crate::typed_layout::TypedLayoutBuilder::new_with_creation(0, work, creation)?
                    .finish_with_creation(&columns, work, creation)?
            } else {
                let storage = creation.storage_lifetime();
                root_layout.project_by_slots_typed_with_creator(
                    &columns,
                    storage,
                    |layout| {
                        creation
                            .request_layout(layout)
                            .map_err(novarocks_local_program::LayoutCreationFailure::Creator)
                    },
                    work.control(),
                )?
            };
            (columns, layout)
        };
        let role = cut_role(&cut.payload);
        let delivery = cut_delivery(cut.delivery);
        let branch = StaticStreamBranch::try_new(
            i32::try_from(cut.destination_node.get()).map_err(|_| {
                FragmentCompileError::Invalid("stream destination exceeds routing range")
            })?,
            partition_type,
            partition_exprs,
            columns,
            StaticStreamContract {
                order: match novarocks_physical_plan::ExchangeInputOrder::for_output_role(
                    cut.payload.role(),
                ) {
                    novarocks_physical_plan::ExchangeInputOrder::Unordered => {
                        ExchangeInputOrder::Unordered
                    }
                    novarocks_physical_plan::ExchangeInputOrder::OrderedPerStream => {
                        ExchangeInputOrder::OrderedPerStream
                    }
                },
                role,
                delivery,
                routing,
            },
        )
        .map_err(sink_error)?;
        let branch = if let (Some(mode), OutputSelection::Multicast(multicast)) = (mode, &selection)
        {
            let edge = ExchangeEdgeId::from_physical_ordinal(cut.edge.get()).ok_or(
                FragmentCompileError::Invalid("multicast edge exceeds routing range"),
            )?;
            let input = match mode {
                CteDeliveryMode::Coupled => StaticMulticastInput::Coupled,
                CteDeliveryMode::Retained => {
                    let projection = &multicast.projections[branch_index];
                    let mut sources = Vec::new();
                    crate::creation::reserve_vec(
                        &mut sources,
                        projection.len(),
                        crate::creation::borrow_scope(&mut temporary),
                        work,
                    )?;
                    for &ordinal in projection {
                        let source = if ordinal < root_values.len() {
                            ordinal
                        } else {
                            multicast.alias_sources[ordinal - root_values.len()]
                        };
                        sources.push(root_layout.slots()[source]);
                        work.step()?;
                    }
                    StaticMulticastInput::Retained {
                        output_sources: retain_static_slice(&sources, creation, work)?,
                    }
                }
            };
            branch.with_multicast(edge, input)
        } else {
            branch
        };
        if let Some((_, routes)) = router {
            let route = routes
                .get(branch_index)
                .ok_or(FragmentCompileError::Invalid(
                    "router route ordinal differs",
                ))?;
            router_routes.push(StaticRouterRoute {
                branch: branch_id,
                accepted_effects: Arc::from(route.accepted_effects.to_vec()),
            });
        }
        branches.push(branch);
        requirements.push(BindingRequirement::ExchangeOutput {
            branch: branch_index,
            layout,
            role,
            delivery,
        });
        work.step()?;
    }
    let units = expressions.completed_units(crate::creation::borrow_scope(&mut temporary), work)?;
    let sink = if let Some((effect, _)) = router {
        let ordinal = positions
            .first_ordinal(effect, crate::creation::borrow_scope(&mut temporary), work)?
            .ok_or(FragmentCompileError::Invalid(
                "router effect is outside root",
            ))?;
        StaticSinkProgram::try_change_stream_router(
            branches,
            &units,
            root_layout.slots()[ordinal],
            router_routes,
        )
        .map_err(sink_error)?
    } else if matches!(selection, OutputSelection::Multicast(_)) {
        StaticSinkProgram::try_multicast(branches, retained_input, &units).map_err(sink_error)?
    } else {
        let branch = branches
            .pop()
            .ok_or(FragmentCompileError::Invalid("stream branch is absent"))?;
        StaticSinkProgram::try_data_stream(branch, &units).map_err(sink_error)?
    };
    Ok(LoweredStreamSink { sink, requirements })
}

fn retain_static_slice<T: Copy, H>(
    values: &[T],
    creation: &mut novarocks_scalar_types::ValueSchemaCreation<'_, H>,
    work: &mut CompileCheckpoints<'_>,
) -> Result<Arc<[T]>, crate::FragmentCreationError<H>> {
    use novarocks_scalar_types::owned_resources::layout::{LayoutResourceError, arc_layout};
    let payload = std::alloc::Layout::array::<T>(values.len())
        .map_err(|_| LayoutResourceError::Arithmetic)?;
    crate::creation::request(arc_layout(payload)?, creation, work)?;
    Ok(Arc::from(values))
}

/// One temporary index for every actual read of a root. Multicast has
/// already recorded all occurrences during alias assignment.
enum RootIndex<'a> {
    Pending,
    First(HashMap<ValueId, usize>),
    Multicast(&'a BTreeMap<ValueId, Vec<usize>>),
}

struct RootPositions<'a> {
    values: &'a [ValueId],
    index: RootIndex<'a>,
}

impl RootPositions<'_> {
    fn routing_ordinal<H>(
        &mut self,
        value: ValueId,
        temporary: Option<&mut dyn novarocks_scalar_types::ValueSchemaCreationScope<H>>,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<usize, crate::FragmentCreationError<H>> {
        self.first_ordinal(value, temporary, work)?.ok_or_else(|| {
            FragmentCompileError::Invalid("routing-only value is outside root").into()
        })
    }

    fn first_ordinal<H>(
        &mut self,
        value: ValueId,
        temporary: Option<&mut dyn novarocks_scalar_types::ValueSchemaCreationScope<H>>,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<Option<usize>, crate::FragmentCreationError<H>> {
        work.step()?;
        match &self.index {
            RootIndex::Multicast(all) => {
                return Ok(all
                    .get(&value)
                    .and_then(|positions| positions.first())
                    .copied());
            }
            RootIndex::First(first) => return Ok(first.get(&value).copied()),
            RootIndex::Pending => {}
        }
        if let Some(temporary) = temporary {
            use novarocks_scalar_types::owned_resources::{hashmap, layout::LayoutResourceError};
            let entries = hashmap::fresh_table_layout::<ValueId, usize>(self.values.len())
                .map_err(|error| match error {
                    hashmap::HashMapResourceError::Arithmetic(_) => LayoutResourceError::Arithmetic,
                    hashmap::HashMapResourceError::SourceModel(_) => {
                        LayoutResourceError::SourceModel
                    }
                })?;
            if let Some(layout) = entries.layout {
                crate::creation::request(layout, temporary, work)?;
            }
        }
        let mut first = HashMap::new();
        work.flush()?;
        first
            .try_reserve(self.values.len())
            .map_err(|_| CompileControlError::ResourceExhausted)?;
        work.flush()?;
        for (ordinal, &candidate) in self.values.iter().enumerate() {
            work.step()?;
            first.entry(candidate).or_insert(ordinal);
        }
        let ordinal = first.get(&value).copied();
        self.index = RootIndex::First(first);
        Ok(ordinal)
    }

    fn projected_slots<H>(
        &mut self,
        cut: &OutboundFragmentCut,
        layout: &StaticLayout,
        mut temporary: Option<&mut dyn novarocks_scalar_types::ValueSchemaCreationScope<H>>,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<Vec<SlotId>, crate::FragmentCreationError<H>> {
        let values = self.values;
        let width = cut
            .projection
            .len()
            .checked_add(cut.partitioning.routing_only.len())
            .ok_or(CompileControlError::ResourceExhausted)?;
        let mut positional = width == values.len();
        for (projected, value) in cut.projection.iter().zip(values) {
            positional &= projected.value == *value;
            work.step()?;
        }
        let mut slots = Vec::new();
        reserve_vec(&mut slots, width, work)?;
        let mut seen = BTreeSet::new();
        for (index, projected) in cut.projection.iter().enumerate() {
            let ordinal = if positional {
                index
            } else {
                self.first_ordinal(
                    projected.value,
                    crate::creation::borrow_scope(&mut temporary),
                    work,
                )?
                .ok_or(FragmentCompileError::Invalid(
                    "stream value is outside root",
                ))?
            };
            let slot = layout.slots()[ordinal];
            if !seen.insert(slot) {
                return Err(FragmentCompileError::Unsupported {
                    node: None,
                    feature: "ordinary stream duplicate projection without aliases",
                }
                .into());
            }
            slots.push(slot);
            work.step()?;
        }
        if slots.is_empty() && !values.is_empty() {
            return Err(FragmentCompileError::Unsupported {
                node: None,
                feature: "empty stream projection of a non-empty root",
            }
            .into());
        }
        Ok(slots)
    }
}
fn sink_error(error: StaticSinkError) -> FragmentCompileError {
    FragmentCompileError::Owner {
        phase: "stream sink",
        error: novarocks_failure_types::SharedFailureCause::new(error),
    }
}

/// Lower side outputs independently of the relational sink. The declarations
/// choose their exact author and columns; no writer or sink implies a kind.
pub(crate) fn lower_summary_outputs_with_creation<H>(
    package: &FragmentPackage,
    slots: &novarocks_local_program::PerKind<Arc<[SlotId]>>,
    local_ids: &BTreeMap<novarocks_physical_plan::NodeId, ProgramNodeId>,
    first_branch: usize,
    control: &dyn PureCompileControl,
    creation: &mut novarocks_scalar_types::ValueSchemaCreation<'_, H>,
) -> Result<(Vec<StaticSummaryBranch>, Vec<BindingRequirement>), crate::FragmentCreationError<H>> {
    let mut work = CompileCheckpoints::try_new(control, CompilePhase::LowerProgram)?;
    let result = (|| {
        let mut outputs = Vec::new();
        let mut requirements = Vec::new();
        let fragment = package.fragment();
        reserve_vec(&mut outputs, fragment.summaries().len(), &mut work)?;
        reserve_vec(&mut requirements, fragment.summaries().len(), &mut work)?;
        for summary in fragment.summaries() {
            let mut found = None;
            for cut in package.cuts().outbound.iter() {
                work.step()?;
                if cut.edge == summary.edge && found.replace(cut).is_some() {
                    return Err(
                        FragmentCompileError::Invalid("duplicate summary output cut").into(),
                    );
                }
            }
            let cut = found.ok_or(FragmentCompileError::Invalid(
                "summary output cut is absent",
            ))?;
            if cut.payload.role() != novarocks_physical_plan::OutputRole::Summary(summary.kind()) {
                return Err(
                    FragmentCompileError::Invalid("summary output cut kind differs").into(),
                );
            }
            let slots = slots
                .get(summary.kind())
                .ok_or(FragmentCompileError::Invalid("summary slots are absent"))?;
            let mut typed = crate::typed_layout::TypedLayoutBuilder::new_with_creation(
                summary.columns.values().len(),
                &mut work,
                creation,
            )?;
            for (field, value) in summary.columns.fields() {
                let ty = &fragment
                    .values()
                    .get(&value)
                    .ok_or(FragmentCompileError::Invalid("summary type is absent"))?
                    .ty;
                let name = crate::typed_layout::copy_name_with_creation(
                    field.name(),
                    &mut work,
                    creation,
                )?;
                typed.push_with_creation(ty, name, &mut work, creation)?;
            }
            let layout = typed.finish_with_creation(slots, &mut work, creation)?;
            let author = match summary.author {
                novarocks_physical_plan::SummaryAuthor::RouterSink => {
                    StaticSummaryAuthor::RouterSink
                }
                novarocks_physical_plan::SummaryAuthor::Node(node) => StaticSummaryAuthor::Node(
                    *local_ids
                        .get(&node)
                        .ok_or(FragmentCompileError::Invalid("summary author is absent"))?,
                ),
            };
            let role = ProgramOutputRole::Summary(summary.kind());
            let delivery = cut_delivery(cut.delivery);
            let branch = StaticStreamBranch::try_new(
                i32::try_from(cut.destination_node.get()).map_err(|_| {
                    FragmentCompileError::Invalid("summary destination exceeds routing range")
                })?,
                DataStreamPartitionType::Unpartitioned,
                Vec::new(),
                slots.to_vec(),
                StaticStreamContract {
                    order: novarocks_local_program::ExchangeInputOrder::Unordered,
                    role,
                    delivery,
                    routing: StaticStreamRouting::Ordinary,
                },
            )
            .map_err(sink_error)?;
            let branch_index = first_branch
                .checked_add(outputs.len())
                .ok_or(CompileControlError::ResourceExhausted)?;
            outputs.push(
                StaticSummaryBranch::try_new(summary.kind(), author, branch, layout.clone())
                    .map_err(sink_error)?,
            );
            requirements.push(BindingRequirement::ExchangeOutput {
                branch: branch_index,
                layout,
                role,
                delivery,
            });
            work.step()?;
        }
        Ok((outputs, requirements))
    })();
    crate::creation::finish_attempt(result, work)
}

#[cfg(test)]
mod tests;
