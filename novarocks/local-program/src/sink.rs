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

//! Pure output topology. Destination addresses, transmitters and queues are
//! task-owned bindings; only branch semantics and frozen expressions live here.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::sync::Arc;

use novarocks_execution_contract::{DataStreamPartitionType, ExchangeEdgeId};
use novarocks_type_contract::{
    CompileCheckpoints, CompileControlError, CompilePhase, PureCompileControl,
};
use novarocks_types::SlotId;

use crate::{ProgramRootRef, StaticLayout};
use novarocks_expression::CompiledExprSet;

/// Output semantics survive local compilation independently of destination
/// addresses and provider execution capabilities.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ProgramOutputRole {
    Relational,
    ProviderRoute {
        target: novarocks_connector_contract::WriteTargetOrdinal,
    },
    PositionContribution {
        group: novarocks_connector_contract::ConnectorMutationContributionGroupId,
        target: novarocks_connector_contract::WriteTargetOrdinal,
    },
    PositionShards {
        group: novarocks_connector_contract::ConnectorMutationContributionGroupId,
        target: novarocks_connector_contract::WriteTargetOrdinal,
    },
    Summary(novarocks_result_contract::SummaryKind),
    WriterResults,
}

/// The pure identity of a summary author, independent of its future unit count.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum StaticSummaryAuthor {
    RouterSink,
    Node(crate::ProgramNodeId),
}

#[derive(Clone, Debug)]
pub struct StaticSummaryBranch {
    kind: novarocks_result_contract::SummaryKind,
    author: StaticSummaryAuthor,
    branch: StaticStreamBranch,
    layout: StaticLayout,
}
impl StaticSummaryBranch {
    pub fn try_new(
        kind: novarocks_result_contract::SummaryKind,
        author: StaticSummaryAuthor,
        branch: StaticStreamBranch,
        layout: StaticLayout,
    ) -> Result<Self, StaticSinkError> {
        let value = Self {
            kind,
            author,
            branch,
            layout,
        };
        value.validate_core(&mut || Ok::<(), StaticSinkError>(()))?;
        Ok(value)
    }
    pub const fn kind(&self) -> novarocks_result_contract::SummaryKind {
        self.kind
    }
    pub const fn author(&self) -> StaticSummaryAuthor {
        self.author
    }
    pub const fn branch(&self) -> &StaticStreamBranch {
        &self.branch
    }
    pub const fn layout(&self) -> &StaticLayout {
        &self.layout
    }
    pub(crate) fn validate_core<E: From<StaticSinkError>>(
        &self,
        observe: &mut impl FnMut() -> Result<(), E>,
    ) -> Result<(), E> {
        let valid = self.branch.contract.role == ProgramOutputRole::Summary(self.kind)
            && self.branch.contract.delivery
                == novarocks_execution_contract::ExchangeDeliveryRequirement::MustDrain
            && self.branch.multicast().is_none()
            && self.branch.partition_type == DataStreamPartitionType::Unpartitioned
            && matches!(self.branch.contract.routing, StaticStreamRouting::Ordinary)
            && self.branch.partition_exprs.is_empty()
            && self.branch.limit.is_none()
            && self.branch.output_columns() == self.layout.slots();
        observe()?;
        if !valid {
            return Err(StaticSinkError::InvalidSummaryLayout.into());
        }
        validate_summary_layout_core(self.kind, &self.layout, observe)
    }
}

/// Check only the closed three/four-field contract, borrowing the exact bindings.
/// This inspection grants neither allocation capacity nor author identity.
pub fn validate_summary_layout(
    kind: novarocks_result_contract::SummaryKind,
    layout: &StaticLayout,
) -> Result<(), StaticSinkError> {
    validate_summary_layout_core(kind, layout, &mut || Ok::<(), StaticSinkError>(()))
}

pub(crate) fn validate_summary_layout_core<E: From<StaticSinkError>>(
    kind: novarocks_result_contract::SummaryKind,
    layout: &StaticLayout,
    observe: &mut impl FnMut() -> Result<(), E>,
) -> Result<(), E> {
    use novarocks_result_contract::SummaryWireType;
    let valid = layout.slots().len() == kind.fields().len()
        && layout.schema().fields().len() == kind.fields().len();
    observe()?;
    if !valid {
        return Err(StaticSinkError::InvalidSummaryLayout.into());
    }
    for (ordinal, (actual, expected)) in layout
        .schema()
        .fields()
        .iter()
        .zip(kind.fields())
        .enumerate()
    {
        let ty = match expected.wire_type() {
            SummaryWireType::Int64 => arrow_schema::DataType::Int64,
            SummaryWireType::FixedSizeBinary(width) => {
                arrow_schema::DataType::FixedSizeBinary(i32::from(width))
            }
        };
        let valid = actual.data_type() == &ty && !actual.is_nullable()
            && layout.value_binding_at(ordinal).is_some_and(|binding| {
                !binding.value_type().nullable()
                    && matches!(binding.value_type().kind(), novarocks_type_contract::ValueKind::Scalar(actual) if actual == &ty)
            });
        observe()?;
        if !valid {
            return Err(StaticSinkError::InvalidSummaryLayout.into());
        }
    }
    Ok(())
}

/// Stream routing retains the exact ordinary hash algorithm and the separate
/// hierarchical protocols. Conditional FALSE/NULL rows use round-robin.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum StaticStreamRouting {
    Ordinary,
    OrdinaryHash {
        algorithm: novarocks_type_contract::PartitionHashAlgorithm,
    },
    HierarchicalHashV1,
    ConditionalKeyV1 {
        applies: ProgramRootRef,
    },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct StaticStreamContract {
    pub role: ProgramOutputRole,
    pub delivery: novarocks_execution_contract::ExchangeDeliveryRequirement,
    pub routing: StaticStreamRouting,
}

pub const MAX_STATIC_SINK_BRANCHES: usize = 4_096;
pub const MAX_STATIC_SINK_COLUMNS: usize = 4_096;
pub const MAX_STATIC_SINK_EXPRESSIONS: usize = 4_096;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum StaticSinkError {
    InvalidDestinationNode,
    DuplicateOutputColumn,
    TooManyColumns,
    TooManyExpressions,
    InvalidPartitionExpressions,
    InvalidExpression,
    EmptyBranches,
    TooManyBranches,
    SplitArityMismatch,
    InvalidRouter,
    InvalidSummaryLayout,
    InvalidMulticast,
    InvalidDeliveryRequirement,
}

impl fmt::Display for StaticSinkError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "invalid static sink: {self:?}")
    }
}

impl std::error::Error for StaticSinkError {}

/// Sink shape failures and original request-control failures stay distinct.
/// Validation retains no control capability in the immutable sink.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum SinkCompileError {
    Sink(StaticSinkError),
    Control(CompileControlError),
}
impl From<StaticSinkError> for SinkCompileError {
    fn from(error: StaticSinkError) -> Self {
        Self::Sink(error)
    }
}
impl From<CompileControlError> for SinkCompileError {
    fn from(error: CompileControlError) -> Self {
        Self::Control(error)
    }
}
impl fmt::Display for SinkCompileError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Sink(error) => error.fmt(f),
            Self::Control(error) => error.fmt(f),
        }
    }
}
impl std::error::Error for SinkCompileError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Sink(error) => Some(error),
            Self::Control(error) => Some(error),
        }
    }
}

/// The frozen mode for an exact branch of a relational multicast sink.
#[derive(Clone, Debug)]
pub enum StaticMulticastInput {
    Coupled,
    Retained {
        /// Source slots in wire-output order. An explicit empty list carries
        /// row cardinality. A slot can feed multiple distinct output aliases.
        output_sources: Arc<[SlotId]>,
    },
}

#[derive(Clone, Debug)]
pub struct StaticMulticastBranch {
    edge: ExchangeEdgeId,
    input: StaticMulticastInput,
}

impl StaticMulticastBranch {
    pub const fn edge(&self) -> ExchangeEdgeId {
        self.edge
    }

    pub const fn input(&self) -> &StaticMulticastInput {
        &self.input
    }
}

/// One producer's shared input to all its retained multicast branches.
#[derive(Clone, Debug)]
pub struct StaticRetainedOutput {
    root_ordinals: Arc<[usize]>,
    layout: StaticLayout,
}

impl StaticRetainedOutput {
    pub fn new(root_ordinals: Arc<[usize]>, layout: StaticLayout) -> Self {
        Self {
            root_ordinals,
            layout,
        }
    }

    pub fn root_ordinals(&self) -> &[usize] {
        &self.root_ordinals
    }

    pub fn shared_root_ordinals(&self) -> Arc<[usize]> {
        Arc::clone(&self.root_ordinals)
    }

    pub const fn layout(&self) -> &StaticLayout {
        &self.layout
    }
}

#[derive(Clone, Debug)]
pub struct StaticStreamBranch {
    contract: StaticStreamContract,
    multicast: Option<StaticMulticastBranch>,
    dest_node_id: i32,
    partition_type: DataStreamPartitionType,
    partition_exprs: Arc<[ProgramRootRef]>,
    output_columns: Arc<[SlotId]>,
    limit: Option<i64>,
}

impl StaticStreamBranch {
    pub fn try_new(
        dest_node_id: i32,
        partition_type: DataStreamPartitionType,
        partition_exprs: Vec<ProgramRootRef>,
        output_columns: Vec<SlotId>,
        limit: Option<i64>,
        contract: StaticStreamContract,
    ) -> Result<Self, StaticSinkError> {
        if dest_node_id < 0 {
            return Err(StaticSinkError::InvalidDestinationNode);
        }
        if partition_exprs.len() > MAX_STATIC_SINK_EXPRESSIONS {
            return Err(StaticSinkError::TooManyExpressions);
        }
        if output_columns.len() > MAX_STATIC_SINK_COLUMNS {
            return Err(StaticSinkError::TooManyColumns);
        }
        if !partition_type.requires_exprs() && !partition_exprs.is_empty() {
            return Err(StaticSinkError::InvalidPartitionExpressions);
        }
        if let StaticStreamRouting::OrdinaryHash { algorithm } = contract.routing
            && !matches!(
                algorithm,
                novarocks_type_contract::PartitionHashAlgorithm::NativeExchangeV1
                    | novarocks_type_contract::PartitionHashAlgorithm::NativeExchangeV2
            )
        {
            return Err(StaticSinkError::InvalidPartitionExpressions);
        }
        if !matches!(contract.routing, StaticStreamRouting::Ordinary)
            && (partition_type != DataStreamPartitionType::HashPartitioned
                || partition_exprs.is_empty())
        {
            return Err(StaticSinkError::InvalidPartitionExpressions);
        }
        if contract.delivery == novarocks_execution_contract::ExchangeDeliveryRequirement::MustDrain
            && limit.is_some()
        {
            return Err(StaticSinkError::InvalidPartitionExpressions);
        }
        if contract.role != ProgramOutputRole::Relational
            && contract.delivery
                != novarocks_execution_contract::ExchangeDeliveryRequirement::MustDrain
        {
            return Err(StaticSinkError::InvalidDeliveryRequirement);
        }
        if output_columns
            .iter()
            .copied()
            .collect::<BTreeSet<_>>()
            .len()
            != output_columns.len()
        {
            return Err(StaticSinkError::DuplicateOutputColumn);
        }
        Ok(Self {
            contract,
            multicast: None,
            dest_node_id,
            partition_type,
            partition_exprs: Arc::from(partition_exprs),
            output_columns: Arc::from(output_columns),
            limit,
        })
    }

    pub fn with_multicast(mut self, edge: ExchangeEdgeId, input: StaticMulticastInput) -> Self {
        self.multicast = Some(StaticMulticastBranch { edge, input });
        self
    }

    pub const fn multicast(&self) -> Option<&StaticMulticastBranch> {
        self.multicast.as_ref()
    }

    pub const fn dest_node_id(&self) -> i32 {
        self.dest_node_id
    }
    pub const fn contract(&self) -> StaticStreamContract {
        self.contract
    }
    pub const fn partition_type(&self) -> DataStreamPartitionType {
        self.partition_type
    }
    pub fn partition_exprs(&self) -> &[ProgramRootRef] {
        &self.partition_exprs
    }
    pub fn output_columns(&self) -> &[SlotId] {
        &self.output_columns
    }
    pub const fn limit(&self) -> Option<i64> {
        self.limit
    }
}

/// Frozen provider layout preference, independent of expression compilation.
#[derive(Clone, Debug)]
pub enum ProgramWriteLayoutPreference {
    None,
    ClusterBy(Arc<[SlotId]>),
    PartitionAffinity(Arc<[SlotId]>),
}

#[derive(Clone, Debug)]
pub struct StaticRouterRoute {
    pub branch: u32,
    pub layout: ProgramWriteLayoutPreference,
    pub accepted_effects: Arc<[novarocks_connector_contract::ConnectorRowMutationEffect]>,
}

#[derive(Clone, Debug)]
pub enum StaticSinkProgram {
    Result,
    RootResult(Arc<novarocks_result_contract::RootOutputContract>),
    Noop,
    DataStream {
        branch: StaticStreamBranch,
    },
    MultiCastDataStream {
        branches: Arc<[StaticStreamBranch]>,
        retained: Option<StaticRetainedOutput>,
    },
    ChangeStreamRouter {
        branches: Arc<[StaticStreamBranch]>,
        effect_slot: SlotId,
        routes: Arc<[StaticRouterRoute]>,
    },
    SplitDataStream {
        branches: Arc<[StaticStreamBranch]>,
        split_exprs: Arc<[ProgramRootRef]>,
        fanout: bool,
    },
}

impl StaticSinkProgram {
    pub fn validate(&self, units: &[Arc<CompiledExprSet>]) -> Result<(), StaticSinkError> {
        self.validate_core(units, &mut || Ok::<(), StaticSinkError>(()))
    }

    /// Observe the actual branch/reference validation with the original request
    /// control. Already checked branch construction and Arc ownership do not
    /// establish allocation authorization or cooperative library expansion.
    pub fn validate_for_compile(
        &self,
        units: &[Arc<CompiledExprSet>],
        control: &dyn PureCompileControl,
    ) -> Result<(), SinkCompileError> {
        let mut work = CompileCheckpoints::try_new(control, CompilePhase::LowerProgram)?;
        let result = self.validate_core(units, &mut || {
            work.step().map_err(SinkCompileError::Control)
        });
        if matches!(&result, Err(SinkCompileError::Control(_))) {
            return result;
        }
        work.finish()?;
        result
    }

    pub(crate) fn validate_core<E: From<StaticSinkError>>(
        &self,
        units: &[Arc<CompiledExprSet>],
        observe: &mut impl FnMut() -> Result<(), E>,
    ) -> Result<(), E> {
        match self {
            Self::Result | Self::RootResult(_) | Self::Noop => Ok(()),
            Self::DataStream { branch } => {
                if branch.multicast().is_some() {
                    return Err(StaticSinkError::InvalidMulticast.into());
                }
                validate_branch_core(branch, units, observe)
            }
            Self::MultiCastDataStream { branches, retained } => {
                validate_multicast_core(branches, retained.as_ref(), units, observe)
            }
            Self::ChangeStreamRouter {
                branches, routes, ..
            } => validate_router_core(branches, units, routes, observe),
            Self::SplitDataStream {
                branches,
                split_exprs,
                ..
            } => validate_split_core(branches, split_exprs, units, observe),
        }
    }

    pub fn try_data_stream(
        branch: StaticStreamBranch,
        units: &[Arc<CompiledExprSet>],
    ) -> Result<Self, StaticSinkError> {
        let sink = Self::DataStream { branch };
        sink.validate(units)?;
        Ok(sink)
    }

    pub fn try_multicast(
        branches: Vec<StaticStreamBranch>,
        retained: Option<StaticRetainedOutput>,
        units: &[Arc<CompiledExprSet>],
    ) -> Result<Self, StaticSinkError> {
        validate_multicast_core(&branches, retained.as_ref(), units, &mut || {
            Ok::<(), StaticSinkError>(())
        })?;
        Ok(Self::MultiCastDataStream {
            branches: Arc::from(branches),
            retained,
        })
    }

    pub fn try_split(
        branches: Vec<StaticStreamBranch>,
        split_exprs: Vec<ProgramRootRef>,
        units: &[Arc<CompiledExprSet>],
        fanout: bool,
    ) -> Result<Self, StaticSinkError> {
        validate_split_core(&branches, &split_exprs, units, &mut || {
            Ok::<(), StaticSinkError>(())
        })?;
        Ok(Self::SplitDataStream {
            branches: Arc::from(branches),
            split_exprs: Arc::from(split_exprs),
            fanout,
        })
    }

    pub fn try_change_stream_router(
        branches: Vec<StaticStreamBranch>,
        units: &[Arc<CompiledExprSet>],
        effect_slot: SlotId,
        routes: Vec<StaticRouterRoute>,
    ) -> Result<Self, StaticSinkError> {
        validate_router_core(&branches, units, &routes, &mut || {
            Ok::<(), StaticSinkError>(())
        })?;
        Ok(Self::ChangeStreamRouter {
            branches: Arc::from(branches),
            effect_slot,
            routes: Arc::from(routes),
        })
    }

    pub fn branches(&self) -> &[StaticStreamBranch] {
        match self {
            Self::DataStream { branch, .. } => std::slice::from_ref(branch),
            Self::MultiCastDataStream { branches, .. }
            | Self::SplitDataStream { branches, .. }
            | Self::ChangeStreamRouter { branches, .. } => branches,
            Self::Result | Self::RootResult(_) | Self::Noop => &[],
        }
    }

    pub fn split_exprs(&self) -> &[ProgramRootRef] {
        match self {
            Self::SplitDataStream { split_exprs, .. } => split_exprs,
            _ => &[],
        }
    }

    pub const fn fanout(&self) -> bool {
        matches!(self, Self::SplitDataStream { fanout: true, .. })
    }
}

fn validate_router_core<E: From<StaticSinkError>>(
    branches: &[StaticStreamBranch],
    units: &[Arc<CompiledExprSet>],
    routes: &[StaticRouterRoute],
    observe: &mut impl FnMut() -> Result<(), E>,
) -> Result<(), E> {
    validate_branches_core(branches, units, false, observe)?;
    observe()?;
    if routes.is_empty() || routes.len() != branches.len() {
        return Err(StaticSinkError::InvalidRouter.into());
    }
    let mut covered = BTreeSet::new();
    let mut targets = BTreeMap::new();
    for route in routes {
        let index = usize::try_from(route.branch).map_err(|_| StaticSinkError::InvalidRouter)?;
        let branch = branches.get(index).ok_or(StaticSinkError::InvalidRouter)?;
        let (target, group) = match branch.contract.role {
            ProgramOutputRole::ProviderRoute { target } => (target, None),
            ProgramOutputRole::PositionContribution { group, target }
                if group.to_bytes() != [0; 32] =>
            {
                (target, Some(group))
            }
            _ => return Err(StaticSinkError::InvalidRouter.into()),
        };
        // Position contributions are distinct router branches feeding the
        // same aggregation group and eventual writer target.
        let target_matches = targets
            .insert(target, group)
            .is_none_or(|previous| group.is_some() && previous == group);
        let valid = covered.insert(index)
            && target_matches
            && branch.contract.delivery
                == novarocks_execution_contract::ExchangeDeliveryRequirement::MustDrain
            && !route.accepted_effects.is_empty();
        observe()?;
        if !valid {
            return Err(StaticSinkError::InvalidRouter.into());
        }
        if let ProgramWriteLayoutPreference::ClusterBy(keys)
        | ProgramWriteLayoutPreference::PartitionAffinity(keys) = &route.layout
        {
            if keys.is_empty() {
                return Err(StaticSinkError::InvalidRouter.into());
            }
            let mut seen = BTreeSet::new();
            for key in keys.iter() {
                let mut present = false;
                for column in branch.output_columns() {
                    present |= column == key;
                    observe()?;
                }
                let valid = present && seen.insert(*key);
                observe()?;
                if !valid {
                    return Err(StaticSinkError::InvalidRouter.into());
                }
            }
        }
        let mut effects = BTreeSet::new();
        for effect in route.accepted_effects.iter() {
            let unique = effects.insert(*effect);
            observe()?;
            if !unique {
                return Err(StaticSinkError::InvalidRouter.into());
            }
        }
    }
    // Cardinality plus unique in-range occurrences proves complete coverage.
    if covered.len() != branches.len() {
        return Err(StaticSinkError::InvalidRouter.into());
    }
    Ok(())
}

fn validate_multicast_core<E: From<StaticSinkError>>(
    branches: &[StaticStreamBranch],
    retained: Option<&StaticRetainedOutput>,
    units: &[Arc<CompiledExprSet>],
    observe: &mut impl FnMut() -> Result<(), E>,
) -> Result<(), E> {
    validate_branches_core(branches, units, true, observe)?;
    let mut has_retained = false;
    let mut edges = BTreeSet::new();
    for branch in branches {
        observe()?;
        let multicast = branch
            .multicast()
            .ok_or(StaticSinkError::InvalidMulticast)?;
        if !edges.insert(multicast.edge())
            || branch.contract().role != ProgramOutputRole::Relational
            || branch.contract().delivery
                != novarocks_execution_contract::ExchangeDeliveryRequirement::DemandDriven
        {
            return Err(StaticSinkError::InvalidMulticast.into());
        }
        if let StaticMulticastInput::Retained { output_sources } = multicast.input() {
            let retained = retained.ok_or(StaticSinkError::InvalidMulticast)?;
            if output_sources.len() != branch.output_columns().len() {
                return Err(StaticSinkError::InvalidMulticast.into());
            }
            for &slot in output_sources.iter() {
                observe()?;
                if retained.layout().value_binding(slot).is_none() {
                    return Err(StaticSinkError::InvalidMulticast.into());
                }
            }
            has_retained = true;
        }
    }
    if has_retained != retained.is_some() {
        return Err(StaticSinkError::InvalidMulticast.into());
    }
    Ok(())
}

fn validate_branches_core<E: From<StaticSinkError>>(
    branches: &[StaticStreamBranch],
    units: &[Arc<CompiledExprSet>],
    multicast: bool,
    observe: &mut impl FnMut() -> Result<(), E>,
) -> Result<(), E> {
    let empty = branches.is_empty();
    observe()?;
    if empty {
        return Err(StaticSinkError::EmptyBranches.into());
    }
    let too_many = branches.len() > MAX_STATIC_SINK_BRANCHES;
    observe()?;
    if too_many {
        return Err(StaticSinkError::TooManyBranches.into());
    }
    for branch in branches {
        if branch.multicast().is_some() != multicast {
            return Err(StaticSinkError::InvalidMulticast.into());
        }
        validate_branch_core(branch, units, observe)?;
        // The branch's checked reference walk is now complete.
        observe()?;
    }
    Ok(())
}
fn validate_branch_core<E: From<StaticSinkError>>(
    branch: &StaticStreamBranch,
    units: &[Arc<CompiledExprSet>],
    observe: &mut impl FnMut() -> Result<(), E>,
) -> Result<(), E> {
    if let StaticStreamRouting::ConditionalKeyV1 { applies } = branch.contract.routing {
        let valid = crate::unit_refs::root_type(units, applies)
            .is_some_and(|node| node.data_type() == &arrow_schema::DataType::Boolean)
            && crate::unit_refs::root_has_demand(
                units,
                applies,
                novarocks_type_contract::EvaluationDemand::TruthOnly,
            );
        observe()?;
        if !valid {
            return Err(StaticSinkError::InvalidExpression.into());
        }
    }
    for id in branch.partition_exprs.iter() {
        let valid = crate::unit_refs::root_has_demand(
            units,
            *id,
            novarocks_type_contract::EvaluationDemand::Value,
        ) && crate::unit_refs::root_type(units, *id).is_some_and(|node| {
            use novarocks_type_contract::PartitionHashAlgorithm;
            match branch.contract.routing {
                StaticStreamRouting::Ordinary => true,
                StaticStreamRouting::OrdinaryHash { algorithm } => {
                    algorithm.supports_partition_value_type(node)
                }
                StaticStreamRouting::HierarchicalHashV1
                | StaticStreamRouting::ConditionalKeyV1 { .. } => {
                    PartitionHashAlgorithm::NativeHierarchicalV1.supports_partition_value_type(node)
                }
            }
        });
        observe()?;
        if !valid {
            return Err(StaticSinkError::InvalidExpression.into());
        }
    }
    Ok(())
}
fn validate_split_core<E: From<StaticSinkError>>(
    branches: &[StaticStreamBranch],
    split_exprs: &[ProgramRootRef],
    units: &[Arc<CompiledExprSet>],
    observe: &mut impl FnMut() -> Result<(), E>,
) -> Result<(), E> {
    validate_branches_core(branches, units, false, observe)?;
    let arity_matches = branches.len() == split_exprs.len();
    observe()?;
    if !arity_matches {
        return Err(StaticSinkError::SplitArityMismatch.into());
    }
    for id in split_exprs {
        let valid = crate::unit_refs::root_type(units, *id).is_some();
        observe()?;
        if !valid {
            return Err(StaticSinkError::InvalidExpression.into());
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {

    use arrow_schema::DataType;

    use super::*;
    use novarocks_type_contract::EvaluationDemand;

    fn fixture_units() -> Vec<Arc<CompiledExprSet>> {
        let layout = StaticLayout::try_new(
            Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
                "v",
                DataType::Int64,
                false,
            )])),
            Arc::from([SlotId::new(1)]),
        )
        .unwrap();
        vec![crate::test_support::read_unit(
            &layout,
            &[novarocks_functions::FunctionValueType::new(
                DataType::Int64,
                false,
            )],
            &[(
                novarocks_expression_contract::ValueId::new(1),
                novarocks_functions::FunctionValueType::new(DataType::Int64, false),
            )],
            &[(0, EvaluationDemand::Value)],
        )]
    }

    #[test]
    fn exact_stream_and_split_semantics_share_one_pure_arena() {
        let units = fixture_units();
        let branch = StaticStreamBranch::try_new(
            9,
            DataStreamPartitionType::HashPartitioned,
            vec![crate::test_support::root(0, 0)],
            vec![SlotId::new(1)],
            Some(7),
            crate::StaticStreamContract {
                role: crate::ProgramOutputRole::Relational,
                delivery: novarocks_execution_contract::ExchangeDeliveryRequirement::DemandDriven,
                routing: crate::StaticStreamRouting::Ordinary,
            },
        )
        .unwrap();
        let split = StaticSinkProgram::try_split(
            vec![branch.clone(), branch],
            vec![crate::test_support::root(0, 0); 2],
            &units,
            true,
        )
        .unwrap();
        assert_eq!(split.split_exprs(), &[crate::test_support::root(0, 0); 2]);
        assert_eq!(split.branches().len(), 2);
        assert_eq!(split.branches()[0].limit(), Some(7));
        assert!(split.fanout());
    }

    #[test]
    fn invalid_branch_and_split_fail_before_runtime_binding() {
        let units = fixture_units();
        let duplicate = StaticStreamBranch::try_new(
            9,
            DataStreamPartitionType::Random,
            vec![],
            vec![SlotId::new(1), SlotId::new(1)],
            None,
            crate::StaticStreamContract {
                role: crate::ProgramOutputRole::Relational,
                delivery: novarocks_execution_contract::ExchangeDeliveryRequirement::DemandDriven,
                routing: crate::StaticStreamRouting::Ordinary,
            },
        );
        assert!(matches!(
            duplicate,
            Err(StaticSinkError::DuplicateOutputColumn)
        ));
        let branch = StaticStreamBranch::try_new(
            9,
            DataStreamPartitionType::HashPartitioned,
            vec![crate::test_support::root(0, 0)],
            vec![SlotId::new(1)],
            None,
            crate::StaticStreamContract {
                role: crate::ProgramOutputRole::Relational,
                delivery: novarocks_execution_contract::ExchangeDeliveryRequirement::DemandDriven,
                routing: crate::StaticStreamRouting::Ordinary,
            },
        )
        .unwrap();
        assert!(matches!(
            StaticSinkProgram::try_split(vec![branch.clone()], vec![], &units, false),
            Err(StaticSinkError::SplitArityMismatch)
        ));
        assert!(matches!(
            StaticSinkProgram::try_multicast(vec![], None, &units),
            Err(StaticSinkError::EmptyBranches)
        ));
        assert!(matches!(
            StaticSinkProgram::try_data_stream(
                StaticStreamBranch::try_new(
                    9,
                    DataStreamPartitionType::HashPartitioned,
                    vec![crate::test_support::root(0, 2)],
                    vec![],
                    None,
                    crate::StaticStreamContract {
                        role: crate::ProgramOutputRole::Relational,
                        delivery:
                            novarocks_execution_contract::ExchangeDeliveryRequirement::DemandDriven,
                        routing: crate::StaticStreamRouting::Ordinary
                    }
                )
                .unwrap(),
                &units
            ),
            Err(StaticSinkError::InvalidExpression)
        ));
    }
    struct Control {
        trace: std::sync::Mutex<Vec<u32>>,
        stop: Option<(usize, novarocks_type_contract::CompileControlError)>,
    }
    impl Control {
        fn new(stop: Option<(usize, CompileControlError)>) -> Self {
            Self {
                trace: std::sync::Mutex::new(Vec::new()),
                stop,
            }
        }
        fn trace(&self) -> Vec<u32> {
            self.trace.lock().unwrap().clone()
        }
    }
    impl PureCompileControl for Control {
        fn checkpoint(&self, phase: CompilePhase, units: u32) -> Result<(), CompileControlError> {
            assert_eq!(phase, CompilePhase::LowerProgram);
            assert!(units <= 256);
            let mut trace = self.trace.lock().unwrap();
            let index = trace.len();
            trace.push(units);
            if let Some((at, cause)) = self.stop.clone()
                && at == index
            {
                return Err(cause);
            }
            Ok(())
        }
    }
    fn branch(expressions: Vec<ProgramRootRef>) -> StaticStreamBranch {
        StaticStreamBranch::try_new(
            9,
            DataStreamPartitionType::HashPartitioned,
            expressions,
            Vec::new(),
            None,
            crate::StaticStreamContract {
                role: crate::ProgramOutputRole::Relational,
                delivery: novarocks_execution_contract::ExchangeDeliveryRequirement::DemandDriven,
                routing: crate::StaticStreamRouting::Ordinary,
            },
        )
        .unwrap()
    }
    fn all_causes() -> [CompileControlError; 3] {
        [
            CompileControlError::Cancelled,
            CompileControlError::DeadlineExceeded,
            CompileControlError::ResourceExhausted,
        ]
    }
    fn assert_refusal_at_each_checkpoint(sink: &StaticSinkProgram) -> Vec<u32> {
        let baseline = Control::new(None);
        sink.validate_for_compile(&fixture_units(), &baseline)
            .unwrap();
        let trace = baseline.trace();
        for at in 0..trace.len() {
            for cause in all_causes() {
                let control = Control::new(Some((at, cause.clone())));
                assert_eq!(
                    sink.validate_for_compile(&fixture_units(), &control),
                    Err(SinkCompileError::Control(cause))
                );
                assert_eq!(
                    control.trace(),
                    trace[..=at],
                    "first failure must not recheck control"
                );
            }
        }
        trace
    }

    #[test]
    fn compile_partition_reference_walk_observes_actual_quantum_and_tail() {
        let sink = StaticSinkProgram::try_data_stream(
            branch(vec![crate::test_support::root(0, 0); 320]),
            &fixture_units(),
        )
        .unwrap();
        let trace = assert_refusal_at_each_checkpoint(&sink);
        assert_eq!(trace, [0, 256, 64]);
        sink.validate(&fixture_units()).unwrap();
    }

    #[test]
    fn compile_branch_and_split_walks_use_one_original_control_scope() {
        let sink = StaticSinkProgram::try_split(
            vec![branch(Vec::new()); 320],
            vec![crate::test_support::root(0, 0); 320],
            &fixture_units(),
            true,
        )
        .unwrap();
        let trace = assert_refusal_at_each_checkpoint(&sink);
        // Two branch-count checks, 320 completed branches, one arity check,
        // and 320 actual split-reference checks, without a per-branch reset.
        assert_eq!(trace, [0, 256, 256, 131]);
        assert!(sink.fanout());
        assert!(
            sink.branches()
                .iter()
                .all(|branch| branch.limit().is_none() && branch.output_columns().is_empty())
        );
    }

    #[test]
    fn compile_noop_and_result_keep_empty_success_and_observe_entry_finish() {
        for sink in [StaticSinkProgram::Noop, StaticSinkProgram::Result] {
            sink.validate(&fixture_units()).unwrap();
            assert_eq!(assert_refusal_at_each_checkpoint(&sink), [0, 0]);
            assert!(sink.split_exprs().is_empty());
            assert!(sink.branches().is_empty());
        }
        let sink =
            StaticSinkProgram::try_data_stream(branch(Vec::new()), &fixture_units()).unwrap();
        assert_eq!(assert_refusal_at_each_checkpoint(&sink), [0, 0]);
    }

    #[test]
    fn compile_ordinary_error_tail_keeps_exact_sink_failure_and_control_cause() {
        let cases = [
            (
                StaticSinkProgram::MultiCastDataStream {
                    branches: Arc::from([]),
                    retained: None,
                },
                StaticSinkError::EmptyBranches,
                1,
            ),
            (
                StaticSinkProgram::SplitDataStream {
                    branches: Arc::from([branch(Vec::new())]),
                    split_exprs: Arc::from([]),
                    fanout: false,
                },
                StaticSinkError::SplitArityMismatch,
                4,
            ),
            (
                StaticSinkProgram::DataStream {
                    branch: branch(vec![crate::test_support::root(0, 1)]),
                },
                StaticSinkError::InvalidExpression,
                1,
            ),
        ];
        for (sink, expected, units) in cases {
            assert_eq!(sink.validate(&fixture_units()), Err(expected));
            let control = Control::new(None);
            assert_eq!(
                sink.validate_for_compile(&fixture_units(), &control),
                Err(SinkCompileError::Sink(expected))
            );
            assert_eq!(control.trace(), [0, units]);
            for cause in all_causes() {
                let control = Control::new(Some((1, cause.clone())));
                assert_eq!(
                    sink.validate_for_compile(&fixture_units(), &control),
                    Err(SinkCompileError::Control(cause))
                );
                assert_eq!(control.trace(), [0, units]);
            }
        }
    }

    #[test]
    fn compile_preserves_original_branch_limit_and_shared_arena_contract() {
        let source = fixture_units();
        let branch = StaticStreamBranch::try_new(
            7,
            DataStreamPartitionType::HashPartitioned,
            vec![crate::test_support::root(0, 0)],
            vec![SlotId::new(9), SlotId::new(3)],
            Some(-1),
            crate::StaticStreamContract {
                role: crate::ProgramOutputRole::Relational,
                delivery: novarocks_execution_contract::ExchangeDeliveryRequirement::DemandDriven,
                routing: crate::StaticStreamRouting::Ordinary,
            },
        )
        .unwrap();
        let sink = StaticSinkProgram::try_multicast(
            vec![
                multicast_branch(branch.clone(), 1),
                multicast_branch(branch, 2),
            ],
            None,
            &source,
        )
        .unwrap();
        sink.validate_for_compile(&fixture_units(), &Control::new(None))
            .unwrap();
        sink.validate(&fixture_units()).unwrap();
        assert!(
            sink.branches()
                .iter()
                .flat_map(|branch| branch.partition_exprs())
                .all(|reference| reference.unit == crate::ProgramUnitId::new(0))
        );
        assert_eq!(source.len(), 1);
        assert_eq!(
            sink.branches()[0].output_columns(),
            [SlotId::new(9), SlotId::new(3)]
        );
        assert_eq!(sink.branches()[0].limit(), Some(-1));
        let max = StaticSinkProgram::MultiCastDataStream {
            branches: (1..=MAX_STATIC_SINK_BRANCHES)
                .map(|edge| multicast_branch(branch_empty(), edge as u32))
                .collect(),
            retained: None,
        };
        max.validate_for_compile(&source, &Control::new(None))
            .unwrap();
        let over = StaticSinkProgram::MultiCastDataStream {
            branches: vec![branch_empty(); MAX_STATIC_SINK_BRANCHES + 1].into(),
            retained: None,
        };
        assert_eq!(
            over.validate(&source),
            Err(StaticSinkError::TooManyBranches)
        );
        assert_eq!(
            over.validate_for_compile(&source, &Control::new(None)),
            Err(SinkCompileError::Sink(StaticSinkError::TooManyBranches))
        );
    }
    fn multicast_branch(branch: StaticStreamBranch, edge: u32) -> StaticStreamBranch {
        branch.with_multicast(
            ExchangeEdgeId::new(edge).unwrap(),
            StaticMulticastInput::Coupled,
        )
    }

    fn branch_empty() -> StaticStreamBranch {
        branch(Vec::new())
    }

    #[test]
    fn compile_error_sources_retain_typed_original_owners() {
        use std::error::Error;
        let sink = SinkCompileError::Sink(StaticSinkError::InvalidExpression);
        assert_eq!(
            sink.source().unwrap().downcast_ref::<StaticSinkError>(),
            Some(&StaticSinkError::InvalidExpression)
        );
        let control = SinkCompileError::Control(CompileControlError::DeadlineExceeded);
        assert_eq!(
            control
                .source()
                .unwrap()
                .downcast_ref::<CompileControlError>(),
            Some(&CompileControlError::DeadlineExceeded)
        );
    }
}

#[cfg(test)]
mod router_contract_tests {
    use super::*;
    use arrow_schema::{DataType, Field, Schema};
    use novarocks_connector_contract::{ConnectorRowMutationEffect, WriteTargetOrdinal};
    use novarocks_result_contract::SummaryKind;
    struct Control;
    impl PureCompileControl for Control {
        fn checkpoint(&self, _: CompilePhase, _: u32) -> Result<(), CompileControlError> {
            Ok(())
        }
    }
    fn summary_layout(kind: SummaryKind) -> StaticLayout {
        let fields = kind
            .fields()
            .iter()
            .map(|field| {
                let ty = match field.wire_type() {
                    novarocks_result_contract::SummaryWireType::Int64 => DataType::Int64,
                    novarocks_result_contract::SummaryWireType::FixedSizeBinary(width) => {
                        DataType::FixedSizeBinary(i32::from(width))
                    }
                };
                Field::new(field.name(), ty, false)
            })
            .collect::<Vec<_>>();
        let bindings = fields
            .iter()
            .map(|field| {
                (
                    novarocks_type_contract::FunctionValueType::new(
                        field.data_type().clone(),
                        false,
                    )
                    .typed_binding()
                    .clone(),
                    None,
                )
            })
            .collect();
        StaticLayout::try_new_typed_for_compile(
            Arc::new(Schema::new(fields)),
            (0..kind.fields().len())
                .map(|i| SlotId::new(10 + i as u32))
                .collect(),
            bindings,
            novarocks_type_contract::ValueTypeStorageLifetime::pure(),
            |_| Ok(()),
            &Control,
        )
        .unwrap()
    }
    fn branch(node: i32, columns: Vec<SlotId>, role: ProgramOutputRole) -> StaticStreamBranch {
        StaticStreamBranch::try_new(
            node,
            DataStreamPartitionType::Unpartitioned,
            vec![],
            columns,
            None,
            StaticStreamContract {
                role,
                delivery: novarocks_execution_contract::ExchangeDeliveryRequirement::MustDrain,
                routing: StaticStreamRouting::Ordinary,
            },
        )
        .unwrap()
    }
    fn fixture() -> (
        Vec<StaticStreamBranch>,
        Vec<Arc<CompiledExprSet>>,
        Vec<StaticRouterRoute>,
    ) {
        let branches = vec![branch(
            1,
            vec![SlotId::new(2)],
            ProgramOutputRole::ProviderRoute {
                target: WriteTargetOrdinal::try_new(0).unwrap(),
            },
        )];
        let units: Vec<Arc<CompiledExprSet>> = Vec::new();
        let routes = vec![StaticRouterRoute {
            layout: crate::ProgramWriteLayoutPreference::None,
            branch: 0,
            accepted_effects: Arc::from([ConnectorRowMutationEffect::Insert]),
        }];
        (branches, units, routes)
    }
    #[test]
    fn router_owns_only_provider_branches_and_does_not_imply_a_summary() {
        let (branches, units, routes) = fixture();
        let sink = StaticSinkProgram::try_change_stream_router(
            branches.clone(),
            &units,
            SlotId::new(1),
            routes.clone(),
        )
        .unwrap();
        assert_eq!(sink.branches().len(), 1);
        let mut duplicate = routes;
        duplicate.push(duplicate[0].clone());
        assert!(
            StaticSinkProgram::try_change_stream_router(
                branches,
                &units,
                SlotId::new(1),
                duplicate
            )
            .is_err()
        );
    }
    #[test]
    fn repeated_router_target_requires_the_same_position_contribution_group() {
        use novarocks_connector_contract::ConnectorMutationContributionGroupId;

        let (_, units, mut routes) = fixture();
        routes.push(StaticRouterRoute {
            layout: crate::ProgramWriteLayoutPreference::None,
            branch: 1,
            accepted_effects: Arc::from([ConnectorRowMutationEffect::Delete]),
        });
        let target = WriteTargetOrdinal::try_new(0).unwrap();
        let contribution = |id| ProgramOutputRole::PositionContribution {
            group: ConnectorMutationContributionGroupId::from_bytes([id; 32]),
            target,
        };
        let direct = ProgramOutputRole::ProviderRoute { target };
        for (roles, valid) in [
            ([contribution(1), contribution(1)], true),
            ([contribution(1), contribution(2)], false),
            ([contribution(0), contribution(0)], false),
            ([contribution(1), direct], false),
            ([direct, direct], false),
        ] {
            let branches = roles
                .into_iter()
                .zip([1, 2])
                .map(|(role, node)| branch(node, vec![SlotId::new(2)], role))
                .collect();
            assert_eq!(
                StaticSinkProgram::try_change_stream_router(
                    branches,
                    &units,
                    SlotId::new(1),
                    routes.clone(),
                )
                .is_ok(),
                valid,
                "{roles:?}",
            );
        }
    }
    #[test]
    fn route_layout_hints_only_name_unique_projected_provider_occurrences() {
        for keys in [
            vec![SlotId::new(2)],
            vec![],
            vec![SlotId::new(1)],
            vec![SlotId::new(2); 2],
            vec![SlotId::new(10)],
        ] {
            let valid = keys == vec![SlotId::new(2)];
            let (branches, units, mut routes) = fixture();
            routes[0].layout = ProgramWriteLayoutPreference::ClusterBy(Arc::from(keys));
            assert_eq!(
                StaticSinkProgram::try_change_stream_router(
                    branches,
                    &units,
                    SlotId::new(1),
                    routes
                )
                .is_ok(),
                valid
            );
        }
    }
    #[test]
    fn each_summary_has_its_exact_non_null_typed_layout_and_role() {
        for kind in SummaryKind::ALL {
            let layout = summary_layout(kind);
            let output = branch(2, layout.slots().to_vec(), ProgramOutputRole::Summary(kind));
            StaticSummaryBranch::try_new(
                kind,
                StaticSummaryAuthor::RouterSink,
                output.clone(),
                layout.clone(),
            )
            .unwrap();
            let mut wrong_role = output.clone();
            wrong_role.contract.role = ProgramOutputRole::Relational;
            assert!(
                StaticSummaryBranch::try_new(
                    kind,
                    StaticSummaryAuthor::RouterSink,
                    wrong_role,
                    layout.clone()
                )
                .is_err()
            );
            let mut fields = layout
                .schema()
                .fields()
                .iter()
                .map(|field| field.as_ref().clone())
                .collect::<Vec<_>>();
            fields[0] = fields[0].clone().with_nullable(true);
            let nullable =
                StaticLayout::try_new(Arc::new(Schema::new(fields)), Arc::from(layout.slots()))
                    .unwrap();
            assert!(
                StaticSummaryBranch::try_new(
                    kind,
                    StaticSummaryAuthor::RouterSink,
                    output,
                    nullable
                )
                .is_err()
            );
            let other = if kind == SummaryKind::WriteCounts {
                SummaryKind::DeleteVerification
            } else {
                SummaryKind::WriteCounts
            };
            assert!(validate_summary_layout(other, &layout).is_err());
        }
    }
}

#[cfg(test)]
#[path = "sink/stream_contract_tests.rs"]
mod stream_contract_tests;
