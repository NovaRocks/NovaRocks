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

#[cfg(test)]
use crate::testkit::unit_fixture::DefinitionFixture;
use std::collections::btree_map::Entry;
use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

use arrow_schema::DataType;
use novarocks_scalar_types::SemanticParameters;

use crate::{
    BoundExprSet, BoundExprSetBuilder, Edge, EdgeId, ExprKind, ExprNode, ExprPort, Fragment,
    FragmentId, FragmentParts, FragmentSink, NodeId, NodeKind, OutputPort, PhysicalNode,
    PhysicalPlan, PhysicalPlanParts, PipelineDopDomain, PlanAnnotation, PlanVersionId, ResultPort,
    RootOrdinal, RuntimeFilter, RuntimeFilterId, ValidationErrors, ValueDef, ValueId, ValueOrigin,
    ValueType, validate_fragment_definition, validate_plan,
};

#[cfg(any(test, novarocks_dev_controls))]
pub(crate) mod fixture_constants;
mod nullability_rebind;
mod structure;
pub use nullability_rebind::{NullabilityRebindError, UnpublishedNullabilityEditor};
pub use structure::FragmentStructureError;

/// Mutable construction state. It cannot be encoded or scheduled as a complete
/// plan. A structural definition still requires actual call/property proofs
/// and final package publication; finishing a construction stage is not that
/// publication.
pub struct FragmentBuilder {
    id: FragmentId,
    next_value: u32,
    next_node: Option<u32>,
    values: BTreeMap<ValueId, ValueDef>,
    unit_builders: BTreeMap<NodeId, BoundExprSetBuilder>,
    nodes: BTreeMap<NodeId, PhysicalNode>,
    contains_scan: bool,
    input_completion: crate::FragmentInputCompletion,
    runtime_filters: BTreeSet<RuntimeFilterId>,
    summaries: Box<[crate::SummaryOutput]>,
}

impl FragmentBuilder {
    pub fn new(id: FragmentId) -> Self {
        Self {
            id,
            next_value: 0,
            next_node: Some(0),
            values: BTreeMap::new(),
            unit_builders: BTreeMap::new(),
            nodes: BTreeMap::new(),
            contains_scan: false,
            input_completion: crate::FragmentInputCompletion::MayShortCircuit,
            runtime_filters: BTreeSet::new(),
            summaries: Box::default(),
        }
    }

    /// Install explicit side-output declarations before structural publication.
    /// Full validation checks unique kinds, exact fields and legal authors.
    pub fn set_summaries(&mut self, summaries: Box<[crate::SummaryOutput]>) {
        self.summaries = summaries;
    }

    pub fn set_input_completion(&mut self, input_completion: crate::FragmentInputCompletion) {
        self.input_completion = input_completion;
    }

    pub fn contains_scan(&self) -> bool {
        self.contains_scan
    }

    pub const fn id(&self) -> FragmentId {
        self.id
    }

    /// Open this node's private construction unit. Installed units are immutable.
    pub fn unit(&mut self, node: NodeId) -> Result<&mut BoundExprSetBuilder, BuildError> {
        if self
            .nodes
            .get(&node)
            .is_some_and(|n| n.expressions.is_some())
        {
            return Err(BuildError::UnitState(
                node,
                "node already has an installed unit",
            ));
        }
        Ok(self.unit_builders.entry(node).or_default())
    }

    /// Transfer the original draft to its caller for sealing after final rebind.
    pub fn take_unit_builder(&mut self, node: NodeId) -> Result<BoundExprSetBuilder, BuildError> {
        self.unit_builders
            .remove(&node)
            .ok_or(BuildError::UnitState(node, "node has no expression draft"))
    }

    /// Exact input declarations, in the node's input order. A Scan sees only
    /// its connector outputs, and a row pattern only what it declares.
    pub fn node_ports(&self, node: NodeId) -> Result<Vec<ExprPort>, BuildError> {
        let definition = self
            .nodes
            .get(&node)
            .ok_or(BuildError::UnitState(node, "node is not defined"))?;
        let columns: Vec<Vec<ValueId>> = match &definition.kind {
            NodeKind::Scan {
                connector_outputs, ..
            } => vec![connector_outputs.iter().map(|(_, v)| *v).collect()],
            NodeKind::RowPattern(spec) => {
                vec![spec.port_values(0), spec.port_values(1)]
            }
            _ => definition
                .inputs
                .iter()
                .map(|id| {
                    self.nodes
                        .get(id)
                        .map(|n| n.data_output_columns().to_vec())
                        .ok_or(BuildError::UndefinedInput { node, input: *id })
                })
                .collect::<Result<_, _>>()?,
        };
        columns
            .into_iter()
            .map(|columns| {
                let mut values = Vec::new();
                let mut seen = BTreeSet::new();
                for id in columns {
                    if seen.insert(id) {
                        values.push((
                            id,
                            self.values
                                .get(&id)
                                .ok_or(BuildError::UndefinedValue(id))?
                                .ty
                                .clone(),
                        ));
                    }
                }
                Ok(ExprPort {
                    values: values.into_boxed_slice(),
                })
            })
            .collect()
    }

    pub fn install_unit(
        &mut self,
        node: NodeId,
        unit: std::sync::Arc<BoundExprSet>,
    ) -> Result<(), BuildError> {
        if self.unit_builders.contains_key(&node) {
            return Err(BuildError::UnitState(
                node,
                "take and seal the original draft before installation",
            ));
        }
        let definition = self
            .nodes
            .get_mut(&node)
            .ok_or(BuildError::UnitState(node, "node is not defined"))?;
        if definition.expressions.is_some() {
            return Err(BuildError::UnitState(
                node,
                "node already has an installed unit",
            ));
        }
        definition.expressions = Some(unit);
        Ok(())
    }

    fn ensure_units_finished(&self) -> Result<(), ValidationErrors> {
        if let Some(node) = self.unit_builders.keys().next() {
            let mut errors = crate::validation::ValidationContext::new();
            errors.push(crate::ValidationError::new(
                format!("nodes[{}].expressions", node.get()),
                "expression draft has not been sealed and installed",
            ));
            return Err(ValidationErrors::from_collector(errors));
        }
        Ok(())
    }

    /// One value this fragment has already defined.
    pub fn value(&self, id: ValueId) -> Option<&ValueDef> {
        self.values.get(&id)
    }

    pub fn reserve_node_id(&mut self) -> Result<NodeId, BuildError> {
        let next = self
            .next_node
            .ok_or(BuildError::IdentitySpaceExhausted("node"))?;
        let id = NodeId::new(next);
        self.next_node = next.checked_add(1);
        Ok(id)
    }

    pub fn add_value(&mut self, ty: ValueType, origin: ValueOrigin) -> Result<ValueId, BuildError> {
        let id = ValueId::new(self.next_value);
        self.next_value = self
            .next_value
            .checked_add(1)
            .ok_or(BuildError::IdentitySpaceExhausted("value"))?;
        self.insert_value(ValueDef { id, ty, origin })?;
        Ok(id)
    }

    pub fn insert_value(&mut self, value: ValueDef) -> Result<(), BuildError> {
        let id = value.id;
        let next_value = self.next_value.max(
            id.get()
                .checked_add(1)
                .ok_or(BuildError::IdentitySpaceExhausted("value"))?,
        );
        match self.values.entry(id) {
            Entry::Vacant(entry) => {
                entry.insert(value);
                self.next_value = next_value;
            }
            Entry::Occupied(_) => return Err(BuildError::DuplicateValue(id)),
        }
        Ok(())
    }

    /// Adds a filter over `input`, retaining rows for which every predicate
    /// holds.
    ///
    /// The caller supplies only what it actually decides: which rows to keep.
    /// The output port, the input requirement and the output properties all
    /// follow from the input and the predicates, so building them by hand was
    /// four separate chances to state something the contract then had to catch.
    /// `node` is reserved first because the predicates are owned by it.
    pub fn add_filter(
        &mut self,
        node: NodeId,
        input: NodeId,
        predicates: Box<[RootOrdinal]>,
    ) -> Result<(), BuildError> {
        if predicates.is_empty() {
            return Err(BuildError::FilterWithoutPredicate(node));
        }
        let source = self
            .nodes
            .get(&input)
            .ok_or(BuildError::UndefinedInput { node, input })?;
        let columns = source.output.columns.clone();
        let input_properties = source.output_properties.clone();
        for predicate in &predicates {
            let expression = self.require_owned_expression(node, *predicate)?;
            if *expression.ty.data_type() != DataType::Boolean {
                return Err(BuildError::PredicateIsNotBoolean(*predicate));
            }
        }
        let replica_deterministic = self
            .draft_replica_deterministic(node, predicates.iter().copied(), true)
            .map_err(BuildError::MissingLegacyMetadata)?;
        let output_properties =
            crate::derive_filter_output_properties(&input_properties, replica_deterministic);
        self.insert_node_unchecked(PhysicalNode {
            expressions: None,
            id: node,
            inputs: Box::from([input]),
            required_inputs: Box::from([crate::passthrough_requirement(&input_properties)]),
            output_properties,
            output: OutputPort { node, columns },
            kind: NodeKind::Filter { predicates },
        })
    }

    /// Adds a limit with its explicitly authored counting phase.
    pub fn add_limit(
        &mut self,
        node: NodeId,
        input: NodeId,
        limit: Option<u64>,
        offset: u64,
        phase: crate::LimitPhase,
    ) -> Result<(), BuildError> {
        let source = self
            .nodes
            .get(&input)
            .ok_or(BuildError::UndefinedInput { node, input })?;
        if !phase.admits_counts(limit, offset) {
            return Err(BuildError::InvalidLimitCounts(node));
        }
        let requirement = phase.input_requirement();
        if source.output_properties.row_multiplicity != requirement.row_multiplicity
            || (requirement.distribution == crate::Distribution::Singleton
                && source.output_properties.distribution != crate::Distribution::Singleton)
        {
            return Err(BuildError::InvalidLimitInput(node));
        }
        let columns = source.output.columns.clone();
        let output_properties = phase.output_properties(&source.output_properties);
        self.insert_node_unchecked(PhysicalNode {
            expressions: None,
            id: node,
            inputs: Box::from([input]),
            required_inputs: Box::from([requirement]),
            output_properties,
            output: OutputPort { node, columns },
            kind: NodeKind::Limit {
                limit,
                offset,
                phase,
            },
        })
    }

    /// Adds a cardinality assertion over `input`.
    ///
    /// The assertion counts each logical row once. Per-key checks partition
    /// their input among drivers and cannot promise its input order.
    pub fn add_assert_one_row(
        &mut self,
        node: NodeId,
        input: NodeId,
        spec: crate::RowCountAssertionSpec,
    ) -> Result<(), BuildError> {
        let source = self
            .nodes
            .get(&input)
            .ok_or(BuildError::UndefinedInput { node, input })?;
        if source.output_properties.row_multiplicity != crate::RowMultiplicity::SingleCopy {
            return Err(BuildError::AssertionOverReplicatedRows(node));
        }
        let columns = source.output.columns.clone();
        let mut output_properties = source.output_properties.clone();
        if matches!(spec, crate::RowCountAssertionSpec::PerKeyAtMostOne { .. }) {
            output_properties.local = crate::LocalLayout::Unknown;
            output_properties.ordering = Box::default();
        }
        let required = crate::PhysicalProperties {
            local: crate::LocalLayout::Unknown,
            distribution: output_properties.distribution.clone(),
            row_multiplicity: crate::RowMultiplicity::SingleCopy,
            ordering: Box::default(),
        };
        self.insert_node_unchecked(PhysicalNode {
            expressions: None,
            id: node,
            inputs: Box::from([input]),
            required_inputs: Box::from([required]),
            output_properties,
            output: OutputPort { node, columns },
            kind: NodeKind::AssertOneRow(spec),
        })
    }

    /// Adds a sort over `input`.
    ///
    /// The ordering a sort establishes is not an independent fact to be stated
    /// alongside the sort keys - it *is* the sort keys, read as values. Having
    /// the caller supply both invited them to disagree, so the builder derives
    /// the ordering and only the keys are supplied. A key the statement wrote
    /// as an expression still orders the rows and still leaves nothing for a
    /// reader above to name, so such a sort establishes no ordering at all.
    ///
    /// A global sort needs one single-copy stream. A lane sort takes single-copy
    /// rows wherever they are. An analytic sort leaves the
    /// input layout alone, because it orders within partitions that the layout
    /// already colocates.
    pub fn add_sort(
        &mut self,
        node: NodeId,
        input: NodeId,
        order_by: Box<[crate::SortExpr]>,
        mode: crate::SortMode,
    ) -> Result<(), BuildError> {
        let partition_by: &[crate::SortExpr] = match &mode {
            crate::SortMode::Global | crate::SortMode::Lanes => &[],
            crate::SortMode::Analytic { partition_by, .. }
            | crate::SortMode::PartitionTopN { partition_by, .. } => partition_by,
        };
        // A sort orders by its partition keys and then within them, so it has
        // keys as long as one of the two does: a window with `PARTITION BY`
        // and no `ORDER BY` still needs its partitions grouped.
        if order_by.is_empty() && partition_by.is_empty() {
            return Err(BuildError::OrderingWithoutKeys(node));
        }
        let ordering = self
            .draft_ordering_keys(node, partition_by, &order_by)?
            .into_boxed_slice();
        let (output_properties, required) =
            self.passthrough_ordering_properties(node, input, &mode, ordering)?;
        let source = self.nodes.get(&input).expect("checked above");
        let columns = source.output.columns.clone();
        self.insert_node_unchecked(PhysicalNode {
            expressions: None,
            id: node,
            inputs: Box::from([input]),
            required_inputs: Box::from([required]),
            output_properties,
            output: OutputPort { node, columns },
            kind: NodeKind::Sort { order_by, mode },
        })
    }

    pub fn add_local_exchange(
        &mut self,
        node: NodeId,
        input: NodeId,
        action: crate::LocalExchange,
    ) -> Result<(), BuildError> {
        let source = self
            .nodes
            .get(&input)
            .ok_or(BuildError::UndefinedInput { node, input })?;
        let columns = source.output.columns.clone();
        self.insert_node_unchecked(PhysicalNode {
            expressions: None,
            id: node,
            inputs: Box::from([input]),
            required_inputs: Box::from([source.output_properties.clone()]),
            output_properties: action.output_properties(&source.output_properties),
            output: OutputPort { node, columns },
            kind: NodeKind::LocalExchange(action),
        })
    }

    /// Adds a top-N over `input`.
    ///
    /// Whether one stream is required follows from the phase rather than being
    /// stated beside it: a partial phase runs where the rows already are and
    /// its result is reduced later, while every other phase produces the answer
    /// and so needs one single-copy stream.
    pub fn add_top_n(
        &mut self,
        node: NodeId,
        input: NodeId,
        order_by: Box<[crate::SortExpr]>,
        limit: u64,
        offset: u64,
        phase: crate::TopNPhase,
    ) -> Result<(), BuildError> {
        self.insert_top_n(
            node,
            input,
            order_by,
            (limit, offset),
            phase,
            crate::TopNReduction::Rows,
        )
    }

    /// Adds a top-N that also keeps every row equal to its last counted row.
    pub fn add_top_n_with_ties(
        &mut self,
        node: NodeId,
        input: NodeId,
        order_by: Box<[crate::SortExpr]>,
        limit: u64,
        offset: u64,
        phase: crate::TopNPhase,
    ) -> Result<(), BuildError> {
        self.insert_top_n(
            node,
            input,
            order_by,
            (limit, offset),
            phase,
            crate::TopNReduction::RowsWithTies,
        )
    }

    fn insert_top_n(
        &mut self,
        node: NodeId,
        input: NodeId,
        order_by: Box<[crate::SortExpr]>,
        (limit, offset): (u64, u64),
        phase: crate::TopNPhase,
        reduction: crate::TopNReduction,
    ) -> Result<(), BuildError> {
        let require_singleton = !matches!(phase, crate::TopNPhase::Partial);
        if order_by.is_empty() {
            return Err(BuildError::OrderingWithoutKeys(node));
        }
        let ordering = self
            .draft_ordering_keys(node, &[], &order_by)?
            .into_boxed_slice();
        let mode = if require_singleton {
            crate::SortMode::Global
        } else {
            crate::SortMode::Analytic {
                known_prefix: 0,
                partition_by: Box::default(),
            }
        };
        let (mut output_properties, required) =
            self.passthrough_ordering_properties(node, input, &mode, ordering)?;
        if !require_singleton {
            output_properties.local = crate::partial_top_n_layout(&output_properties.local);
        }
        let source = self.nodes.get(&input).expect("checked above");
        let columns = source.output.columns.clone();
        self.insert_node_unchecked(PhysicalNode {
            expressions: None,
            id: node,
            inputs: Box::from([input]),
            required_inputs: Box::from([required]),
            output_properties,
            output: OutputPort { node, columns },
            kind: NodeKind::TopN {
                reduction,
                order_by,
                limit,
                offset,
                phase,
            },
        })
    }

    /// Adds a projection over `input`.
    ///
    /// `output` stays a caller decision because an output port is an ordered
    /// list of occurrences that may repeat a value, which the expression list
    /// cannot express: each expression defines its value exactly once. What
    /// follows from those two is the input requirement and which of the input's
    /// distribution and ordering survive, so the builder derives both.
    pub fn add_project(
        &mut self,
        node: NodeId,
        input: NodeId,
        expressions: Box<[(RootOrdinal, ValueId)]>,
        output: Box<[ValueId]>,
    ) -> Result<(), BuildError> {
        let source = self
            .nodes
            .get(&input)
            .ok_or(BuildError::UndefinedInput { node, input })?;
        let input_properties = source.output_properties.clone();
        for (expression, value) in &expressions {
            self.require_owned_expression(node, *expression)?;
            if !self.values.contains_key(value) {
                return Err(BuildError::UndefinedValue(*value));
            }
        }
        for value in &output {
            if !self.values.contains_key(value) {
                return Err(BuildError::UndefinedValue(*value));
            }
        }
        let replica_deterministic = self
            .draft_replica_deterministic(
                node,
                expressions.iter().map(|(expression, _)| *expression),
                true,
            )
            .map_err(BuildError::MissingLegacyMetadata)?;
        let output_properties = crate::derive_project_output_properties(
            &input_properties,
            &output,
            replica_deterministic,
        );
        self.insert_node_unchecked(PhysicalNode {
            expressions: None,
            id: node,
            inputs: Box::from([input]),
            required_inputs: Box::from([crate::passthrough_requirement(&input_properties)]),
            output_properties,
            output: OutputPort {
                node,
                columns: output,
            },
            kind: NodeKind::Project { expressions },
        })
    }

    /// Adds an exchange with no SQL ordering.
    pub fn add_exchange_source(
        &mut self,
        node: NodeId,
        edge: EdgeId,
        imports: Box<[(ValueId, ValueId)]>,
        output: Box<[ValueId]>,
        distribution: crate::Distribution,
        row_multiplicity: crate::RowMultiplicity,
    ) -> Result<(), BuildError> {
        self.add_exchange_source_with_ordering(
            node,
            edge,
            imports,
            output,
            distribution,
            row_multiplicity,
            Box::default(),
        )
    }

    /// The receiving keys use imported values in the destination fragment.
    pub fn add_exchange_source_with_ordering(
        &mut self,
        node: NodeId,
        edge: EdgeId,
        imports: Box<[(ValueId, ValueId)]>,
        output: Box<[ValueId]>,
        distribution: crate::Distribution,
        row_multiplicity: crate::RowMultiplicity,
        ordering: Box<[crate::OrderingKey]>,
    ) -> Result<(), BuildError> {
        let imported = imports
            .iter()
            .map(|(_, destination)| *destination)
            .collect::<BTreeSet<_>>();
        for (_, destination) in &imports {
            if !self.values.contains_key(destination) {
                return Err(BuildError::UndefinedValue(*destination));
            }
        }
        for value in &output {
            if !imported.contains(value) {
                return Err(BuildError::ExchangeOutputWasNotImported {
                    node,
                    value: *value,
                });
            }
        }
        self.insert_node_unchecked(PhysicalNode {
            expressions: None,
            id: node,
            inputs: Box::default(),
            required_inputs: Box::default(),
            output_properties: crate::PhysicalProperties {
                local: if ordering.is_empty() {
                    crate::LocalLayout::Unknown
                } else {
                    crate::LocalLayout::Single
                },
                distribution,
                row_multiplicity,
                ordering,
            },
            output: OutputPort {
                node,
                columns: output,
            },
            kind: NodeKind::ExchangeSource { edge, imports },
        })
    }

    /// Adds inline rows.
    ///
    /// Literal rows exist in one place and are not distributed, so the layout
    /// is not a caller decision. Every row must fill the output port exactly:
    /// a short or long row is a column that has no value or no home.
    pub fn add_values(
        &mut self,
        node: NodeId,
        rows: Box<[Box<[RootOrdinal]>]>,
        output: Box<[ValueId]>,
    ) -> Result<(), BuildError> {
        for row in &rows {
            if row.len() != output.len() {
                return Err(BuildError::ValuesRowWidthMismatch {
                    node,
                    expected: output.len(),
                    actual: row.len(),
                });
            }
            for expression in row {
                self.require_owned_expression(node, *expression)?;
            }
        }
        for value in &output {
            if !self.values.contains_key(value) {
                return Err(BuildError::UndefinedValue(*value));
            }
        }
        self.insert_leaf(node, output, NodeKind::Values { rows })
    }

    /// Adds one immutable metadata snapshot at single-copy singleton placement.
    pub fn add_system_relation(
        &mut self,
        node: NodeId,
        output: Box<[ValueId]>,
        output_fields: std::sync::Arc<[arrow_schema::FieldRef]>,
        data: crate::SystemRelationData,
    ) -> Result<(), BuildError> {
        if output.len() != output_fields.len() {
            return Err(BuildError::SystemRelation(
                "system relation output width differs",
            ));
        }
        for (id, field) in output.iter().zip(output_fields.iter()) {
            let value = self.values.get(id).ok_or(BuildError::UndefinedValue(*id))?;
            if value.ty.data_type() != field.data_type()
                || value.ty.nullable() != field.is_nullable()
            {
                return Err(BuildError::SystemRelation(
                    "system relation field differs from its complete output type",
                ));
            }
        }
        data.validate_schema(&output_fields)
            .map_err(BuildError::SystemRelation)?;
        self.insert_leaf(
            node,
            output,
            NodeKind::SystemRelation {
                output_fields,
                data,
            },
        )
    }

    /// Adds a generated integer series.
    pub fn add_generate_series(
        &mut self,
        node: NodeId,
        start: RootOrdinal,
        stop: RootOrdinal,
        step: Option<RootOrdinal>,
        value: ValueId,
    ) -> Result<(), BuildError> {
        for bound in [Some(start), Some(stop), step].into_iter().flatten() {
            self.require_owned_expression(node, bound)?;
        }
        if !self.values.contains_key(&value) {
            return Err(BuildError::UndefinedValue(value));
        }
        self.insert_leaf(
            node,
            Box::from([value]),
            NodeKind::GenerateSeries { start, stop, step },
        )
    }

    /// Adds a grouping-set expansion over `input`.
    ///
    /// Repeat re-emits each input row once per grouping set, so the values it
    /// passes through keep their identity and the values it rewrites do not.
    /// The surviving distribution follows from the values that keep their
    /// identity. Emitting each batch by grouping set can reorder the rows.
    pub fn add_repeat(
        &mut self,
        node: NodeId,
        input: NodeId,
        rollup_keys: Box<[ValueId]>,
        grouping_sets: Box<[Box<[ValueId]>]>,
        grouping_values: Box<[(ValueId, ValueId)]>,
        grouping_outputs: Box<[crate::GroupingOutput]>,
        output: Box<[ValueId]>,
    ) -> Result<(), BuildError> {
        let source = self
            .nodes
            .get(&input)
            .ok_or(BuildError::UndefinedInput { node, input })?;
        let input_properties = source.output_properties.clone();
        let passthrough = source
            .output
            .columns
            .iter()
            .copied()
            .zip(output.iter().copied())
            .filter(|(input_value, output_value)| input_value == output_value)
            .collect::<BTreeMap<_, _>>();
        let mut output_properties =
            crate::remap_properties_through_values(&input_properties, &passthrough);
        output_properties.ordering = Box::default();
        self.insert_node_unchecked(PhysicalNode {
            expressions: None,
            id: node,
            inputs: Box::from([input]),
            required_inputs: Box::from([crate::passthrough_requirement(&input_properties)]),
            output_properties,
            output: OutputPort {
                node,
                columns: output,
            },
            kind: NodeKind::Repeat {
                rollup_keys,
                grouping_sets,
                grouping_values,
                grouping_outputs,
            },
        })
    }

    /// Adds a join of `left` and `right`.
    ///
    /// A join result owns each logical row once, which is why a broadcast-build
    /// join is sound at all: the replicated side is consumed against a
    /// single-copy side that anchors ownership. Both sides replicated has no
    /// anchor, so the result would carry copies the contract then forbids
    /// downstream. Stating `SingleCopy` at the call site let that mistake be
    /// written; deriving it here means the anchor is checked instead.
    ///
    /// A join also establishes no ordering, so none is carried forward.
    pub fn add_join(
        &mut self,
        node: NodeId,
        sides: [NodeId; 2],
        required_inputs: Box<[crate::PhysicalProperties]>,
        output: Box<[ValueId]>,
        distribution: crate::Distribution,
        kind: NodeKind,
    ) -> Result<(), BuildError> {
        debug_assert!(
            matches!(
                kind,
                NodeKind::HashJoin { .. } | NodeKind::NestLoopJoin { .. }
            ),
            "add_join is for join kinds"
        );
        let mut single_copy = false;
        for input in sides {
            let source = self
                .nodes
                .get(&input)
                .ok_or(BuildError::UndefinedInput { node, input })?;
            single_copy |=
                source.output_properties.row_multiplicity == crate::RowMultiplicity::SingleCopy;
        }
        if !single_copy {
            return Err(BuildError::JoinWithoutOwnershipAnchor(node));
        }
        self.insert_node_unchecked(PhysicalNode {
            expressions: None,
            id: node,
            inputs: Box::from(sides),
            required_inputs,
            output_properties: crate::PhysicalProperties {
                local: crate::LocalLayout::Unknown,
                distribution,
                row_multiplicity: crate::RowMultiplicity::SingleCopy,
                ordering: Box::default(),
            },
            output: OutputPort {
                node,
                columns: output,
            },
            kind,
        })
    }

    /// Adds a connector scan.
    ///
    /// A scan's properties are the relation's own: the connector stated what its
    /// read delivers, so restating it on the node is only a chance to disagree
    /// with it.
    pub fn add_scan(
        &mut self,
        node: NodeId,
        kind: NodeKind,
        output: Box<[ValueId]>,
    ) -> Result<(), BuildError> {
        let NodeKind::Scan { relation, .. } = &kind else {
            return Err(BuildError::WrongNodeKindForConstructor {
                node,
                expected: "Scan",
            });
        };
        let output_properties = relation.provided_properties().clone();
        self.insert_node_unchecked(PhysicalNode {
            expressions: None,
            id: node,
            inputs: Box::default(),
            required_inputs: Box::default(),
            output_properties,
            output: OutputPort {
                node,
                columns: output,
            },
            kind,
        })
    }

    /// Adds an operator that consumes every logical row exactly once.
    ///
    /// A complete aggregate, a set operation, a writer and a table finish all
    /// share one requirement the contract states and each call site restated:
    /// they must not see execution copies, because each copy would be counted,
    /// combined or written again. They also establish no ordering. The caller
    /// supplies the layout the operator produces; the rest follows.
    pub fn add_row_consuming(
        &mut self,
        node: NodeId,
        inputs: Box<[NodeId]>,
        required_inputs: RequiredInputs,
        output_distribution: crate::Distribution,
        output: Box<[ValueId]>,
        kind: NodeKind,
    ) -> Result<(), BuildError> {
        let mut derived = Vec::with_capacity(inputs.len());
        for input in &inputs {
            let source = self.nodes.get(input).ok_or(BuildError::UndefinedInput {
                node,
                input: *input,
            })?;
            if source.output_properties.row_multiplicity != crate::RowMultiplicity::SingleCopy {
                return Err(BuildError::ReplicatedRowsConsumedOnce {
                    node,
                    input: *input,
                });
            }
            let distribution = match &required_inputs {
                RequiredInputs::Singleton => crate::Distribution::Singleton,
                RequiredInputs::AsProduced | RequiredInputs::Exact(_) => {
                    source.output_properties.distribution.clone()
                }
            };
            derived.push(crate::PhysicalProperties {
                local: crate::LocalLayout::Unknown,
                distribution,
                row_multiplicity: crate::RowMultiplicity::SingleCopy,
                ordering: Box::default(),
            });
        }
        let required = match required_inputs {
            RequiredInputs::Exact(exact) if exact.len() == inputs.len() => exact.into_vec(),
            RequiredInputs::Exact(exact) => {
                return Err(BuildError::RequirementCountMismatch {
                    node,
                    inputs: inputs.len(),
                    requirements: exact.len(),
                });
            }
            _ => derived,
        };
        self.insert_node_unchecked(PhysicalNode {
            expressions: None,
            id: node,
            inputs,
            required_inputs: required.into_boxed_slice(),
            output_properties: crate::PhysicalProperties {
                local: if matches!(
                    kind,
                    NodeKind::SetOp {
                        kind: crate::SetOperationKind::UnionAll,
                        ..
                    }
                ) {
                    crate::LocalLayout::Single
                } else {
                    crate::LocalLayout::Unknown
                },
                distribution: output_distribution,
                row_multiplicity: crate::RowMultiplicity::SingleCopy,
                ordering: Box::default(),
            },
            output: OutputPort {
                node,
                columns: output,
            },
            kind,
        })
    }

    /// Adds an operator that adds columns to the rows it passes through.
    ///
    /// A window or write layout key preserves layout, multiplicity and
    /// ordering. Both the input requirement and output take those properties
    /// from the input.
    pub fn add_row_widening(
        &mut self,
        node: NodeId,
        input: NodeId,
        output: Box<[ValueId]>,
        kind: NodeKind,
    ) -> Result<(), BuildError> {
        let source = self
            .nodes
            .get(&input)
            .ok_or(BuildError::UndefinedInput { node, input })?;
        let properties = source.output_properties.clone();
        self.insert_node_unchecked(PhysicalNode {
            expressions: None,
            id: node,
            inputs: Box::from([input]),
            required_inputs: Box::from([properties.clone()]),
            output_properties: properties,
            output: OutputPort {
                node,
                columns: output,
            },
            kind,
        })
    }

    /// Adds a row pattern over ordered, colocated partitions. Matches stay
    /// where their partition is but promise no order.
    pub fn add_row_pattern(
        &mut self,
        node: NodeId,
        input: NodeId,
        spec: crate::RowPatternSpec,
    ) -> Result<(), BuildError> {
        let source = self
            .nodes
            .get(&input)
            .ok_or(BuildError::UndefinedInput { node, input })?;
        let required = source.output_properties.clone();
        let columns = source
            .data_output_columns()
            .iter()
            .copied()
            .chain(spec.measure_values())
            .collect();
        self.insert_node_unchecked(PhysicalNode {
            expressions: None,
            id: node,
            inputs: Box::from([input]),
            output_properties: crate::PhysicalProperties {
                ordering: Box::default(),
                ..required.clone()
            },
            required_inputs: Box::from([required]),
            output: OutputPort { node, columns },
            kind: NodeKind::RowPattern(spec),
        })
    }

    /// Adds an operator that rewrites the rows it reads, keeping the values in
    /// `passthrough` and replacing the rest.
    ///
    /// Distribution can refer only to values in `passthrough`. Expansion
    /// emits batches by mapping, so input ordering does not survive.
    /// Passing `None` drops the input distribution.
    pub fn add_row_rewriting(
        &mut self,
        node: NodeId,
        input: NodeId,
        passthrough: Option<&BTreeMap<ValueId, ValueId>>,
        output: Box<[ValueId]>,
        kind: NodeKind,
    ) -> Result<(), BuildError> {
        let source = self
            .nodes
            .get(&input)
            .ok_or(BuildError::UndefinedInput { node, input })?;
        let input_properties = source.output_properties.clone();
        let mut output_properties = match passthrough {
            Some(passthrough) => {
                crate::remap_properties_through_values(&input_properties, passthrough)
            }
            None => crate::PhysicalProperties {
                local: crate::LocalLayout::Unknown,
                distribution: crate::Distribution::Unconstrained,
                row_multiplicity: input_properties.row_multiplicity,
                ordering: Box::default(),
            },
        };
        output_properties.ordering = Box::default();
        self.insert_node_unchecked(PhysicalNode {
            expressions: None,
            id: node,
            inputs: Box::from([input]),
            required_inputs: Box::from([crate::passthrough_requirement(&input_properties)]),
            output_properties,
            output: OutputPort {
                node,
                columns: output,
            },
            kind,
        })
    }

    /// Adds an operator that appends generated rows to each input row while
    /// leaving the input's own rows intact.
    ///
    /// A lateral table function keeps each input row's ordering and copies and
    /// only narrows the layout when the function is not replica-deterministic,
    /// which is a property of the function rather than a caller choice.
    pub fn add_row_expanding(
        &mut self,
        node: NodeId,
        input: NodeId,
        distribution: crate::Distribution,
        output: Box<[ValueId]>,
        kind: NodeKind,
    ) -> Result<(), BuildError> {
        let source = self
            .nodes
            .get(&input)
            .ok_or(BuildError::UndefinedInput { node, input })?;
        let input_properties = source.output_properties.clone();
        self.insert_node_unchecked(PhysicalNode {
            expressions: None,
            id: node,
            inputs: Box::from([input]),
            required_inputs: Box::from([crate::passthrough_requirement(&input_properties)]),
            output_properties: crate::PhysicalProperties {
                local: input_properties.local.clone(),
                distribution,
                row_multiplicity: input_properties.row_multiplicity,
                ordering: input_properties.ordering.clone(),
            },
            output: OutputPort {
                node,
                columns: output,
            },
            kind,
        })
    }

    /// Inserts a node that produces rows without reading any.
    fn insert_leaf(
        &mut self,
        node: NodeId,
        output: Box<[ValueId]>,
        kind: NodeKind,
    ) -> Result<(), BuildError> {
        self.insert_node_unchecked(PhysicalNode {
            expressions: None,
            id: node,
            inputs: Box::default(),
            required_inputs: Box::default(),
            output_properties: crate::PhysicalProperties {
                local: crate::LocalLayout::Single,
                distribution: crate::Distribution::Singleton,
                row_multiplicity: crate::RowMultiplicity::SingleCopy,
                ordering: Box::default(),
            },
            output: OutputPort {
                node,
                columns: output,
            },
            kind,
        })
    }

    fn require_owned_expression(
        &self,
        node: NodeId,
        expression: RootOrdinal,
    ) -> Result<&ExprNode, BuildError> {
        let unit = self
            .unit_builders
            .get(&node)
            .ok_or(BuildError::UndefinedRoot {
                node,
                root: expression,
            })?;
        let root =
            unit.roots()
                .get(expression.get() as usize)
                .ok_or(BuildError::UndefinedRoot {
                    node,
                    root: expression,
                })?;
        unit.definition(root.definition)
            .ok_or(BuildError::UndefinedRoot {
                node,
                root: expression,
            })
    }

    // Unpublished constructor properties retain the original legacy prerequisite.
    // Executable publication separately authenticates every actual occurrence's
    // sealed unit claims; this helper cannot establish that proof.
    fn draft_replica_deterministic(
        &self,
        node: NodeId,
        roots: impl IntoIterator<Item = RootOrdinal>,
        allow_values: bool,
    ) -> Result<bool, crate::MissingLegacyBindingMetadata> {
        let Some(unit) = self.unit_builders.get(&node) else {
            return Ok(false);
        };
        let mut pending = Vec::new();
        for root in roots {
            let Some(root) = unit.roots().get(root.get() as usize) else {
                return Ok(false);
            };
            pending.push(root.definition);
        }
        let mut seen = BTreeSet::new();
        while let Some(id) = pending.pop() {
            if !seen.insert(id) {
                continue;
            }
            let Some(definition) = unit.definition(id) else {
                return Ok(false);
            };
            match &definition.kind {
                kind if !allow_values && kind.input_value().is_some() => return Ok(false),
                ExprKind::FunctionCall { function, .. }
                    if function.require_legacy_metadata()?.volatility
                        != crate::FunctionVolatility::Immutable =>
                {
                    return Ok(false);
                }
                _ => {}
            }
            definition
                .kind
                .expression_references_observed::<std::convert::Infallible>(|id| {
                    pending.push(id);
                    Ok(())
                })
                .unwrap_or_else(|never| match never {});
        }
        Ok(true)
    }

    fn draft_ordering_keys(
        &self,
        node: NodeId,
        partition: &[crate::SortExpr],
        order: &[crate::SortExpr],
    ) -> Result<Vec<crate::OrderingKey>, BuildError> {
        partition
            .iter()
            .chain(order)
            .map(|item| {
                let expression = self.require_owned_expression(node, item.expr)?;
                let value = expression
                    .kind
                    .input_value()
                    .ok_or(BuildError::OrderingRequiresInput(node, item.expr))?;
                Ok(crate::OrderingKey {
                    value,
                    direction: item.direction,
                    null_ordering: item.null_ordering,
                })
            })
            .collect()
    }

    /// Output and input properties for an operator that orders rows it passes
    /// through.
    fn passthrough_ordering_properties(
        &self,
        node: NodeId,
        input: NodeId,
        mode: &crate::SortMode,
        ordering: Box<[crate::OrderingKey]>,
    ) -> Result<(crate::PhysicalProperties, crate::PhysicalProperties), BuildError> {
        let source = self
            .nodes
            .get(&input)
            .ok_or(BuildError::UndefinedInput { node, input })?;
        let input_properties = &source.output_properties;
        if matches!(mode, crate::SortMode::Global) {
            if input_properties.distribution != crate::Distribution::Singleton
                || input_properties.row_multiplicity != crate::RowMultiplicity::SingleCopy
            {
                return Err(BuildError::GlobalOrderOverManyStreams(node));
            }
            return Ok((
                crate::PhysicalProperties {
                    local: crate::LocalLayout::Single,
                    distribution: crate::Distribution::Singleton,
                    row_multiplicity: crate::RowMultiplicity::SingleCopy,
                    ordering,
                },
                crate::PhysicalProperties {
                    local: crate::LocalLayout::Unknown,
                    distribution: crate::Distribution::Singleton,
                    row_multiplicity: crate::RowMultiplicity::SingleCopy,
                    ordering: Box::default(),
                },
            ));
        }
        if matches!(mode, crate::SortMode::Lanes)
            && input_properties.row_multiplicity != crate::RowMultiplicity::SingleCopy
        {
            return Err(BuildError::GlobalOrderOverManyStreams(node));
        }
        let prefix = match mode {
            crate::SortMode::Analytic { known_prefix, .. } => *known_prefix as usize,
            _ => 0,
        };
        let Some(ordered) = ordering.get(..prefix) else {
            return Err(BuildError::InvalidOrderingPrefix(node));
        };
        if !input_properties.ordering.starts_with(ordered) {
            return Err(BuildError::InvalidOrderingPrefix(node));
        }
        let required_order = Box::from(ordered);
        Ok((
            crate::PhysicalProperties {
                local: input_properties.local.clone(),
                distribution: input_properties.distribution.clone(),
                row_multiplicity: input_properties.row_multiplicity,
                ordering,
            },
            crate::PhysicalProperties {
                local: input_properties.local.clone(),
                distribution: input_properties.distribution.clone(),
                row_multiplicity: input_properties.row_multiplicity,
                ordering: required_order,
            },
        ))
    }

    /// Properties a node in this fragment produces.
    ///
    /// Callers that let the builder derive properties still need to read them
    /// back to describe the node to their own caller.
    pub fn node_output_properties(&self, node: NodeId) -> Option<&crate::PhysicalProperties> {
        self.nodes.get(&node).map(|node| &node.output_properties)
    }

    /// Inserts a fully-stated node without deriving or checking anything.
    ///
    /// The planner does not use this: every node family has a constructor that
    /// derives what the caller does not decide and refuses what it cannot mean.
    /// It remains reachable so tests can build the states those constructors
    /// exist to reject, which is the only way to prove they are rejected.
    pub fn insert_node_unchecked(&mut self, node: PhysicalNode) -> Result<(), BuildError> {
        let id = node.id;
        let next_node = self
            .next_node
            .and_then(|next| id.get().checked_add(1).map(|after| next.max(after)));
        match self.nodes.entry(id) {
            Entry::Vacant(entry) => {
                self.contains_scan |= matches!(node.kind, NodeKind::Scan { .. });
                entry.insert(node);
                self.next_node = next_node;
            }
            Entry::Occupied(_) => return Err(BuildError::DuplicateNode(id)),
        }
        Ok(())
    }

    pub fn attach_runtime_filter(&mut self, id: RuntimeFilterId) -> Result<(), BuildError> {
        if !self.runtime_filters.insert(id) {
            return Err(BuildError::DuplicateRuntimeFilter(id));
        }
        Ok(())
    }

    /// Finish a locally valid fragment definition.
    ///
    /// Cross-fragment imports, exchange properties, runtime-filter endpoints,
    /// and upstream provenance remain incomplete until `PlanBuilder::finish`
    /// derives and validates the exact cuts. This result is therefore a plan
    /// construction input, not an executable publication.
    pub fn finish_definition(
        self,
        root: NodeId,
        sink: FragmentSink,
        dop_domain: PipelineDopDomain,
        stage_placement: crate::StagePlacementPolicy,
    ) -> Result<Fragment, ValidationErrors> {
        self.ensure_units_finished()?;
        let (mut parts, runtime_filters) =
            self.into_fragment_parts(root, sink, dop_domain, stage_placement);
        parts.runtime_filters = runtime_filters.into_iter().collect();
        let fragment = Fragment::from(parts);
        validate_fragment_definition(&fragment)?;
        Ok(fragment)
    }

    fn into_fragment_parts(
        self,
        root: NodeId,
        sink: FragmentSink,
        dop_domain: PipelineDopDomain,
        stage_placement: crate::StagePlacementPolicy,
    ) -> (FragmentParts, BTreeSet<RuntimeFilterId>) {
        let parts = FragmentParts {
            id: self.id,
            root,
            values: self.values,
            nodes: self.nodes,
            sink,
            summaries: self.summaries,
            dop_domain,
            stage_placement,
            input_completion: self.input_completion,
            // The author installs the exact ordered references before this
            // unpublished construction input reaches any validator.
            runtime_filters: Box::default(),
            call_requests: crate::FragmentCallRequests::unpublished_empty(self.id),
            calls: crate::FrozenFragmentCalls::unpublished_empty(self.id),
        };
        (parts, self.runtime_filters)
    }
}

pub struct PlanBuilder {
    constants: crate::ConstantPools,
    parameters: SemanticParameters,

    version: PlanVersionId,
    next_edge: u32,
    fragments: BTreeMap<FragmentId, Fragment>,
    edges: BTreeMap<EdgeId, Edge>,
    write_layouts:
        BTreeMap<(FragmentId, NodeId), novarocks_connector_types::ConnectorWriteLayoutRecipeDraft>,
    runtime_filters: BTreeMap<RuntimeFilterId, RuntimeFilter>,
    result_port: Option<ResultPort>,
    annotations: Vec<PlanAnnotation>,
}

impl PlanBuilder {
    pub fn new(version: PlanVersionId) -> Self {
        Self {
            constants: crate::ConstantPools::empty(),
            // An empty table supplies no semantic value or implicit flag.
            parameters: SemanticParameters::default(),

            version,
            next_edge: 0,
            fragments: BTreeMap::new(),
            edges: BTreeMap::new(),
            write_layouts: BTreeMap::new(),
            runtime_filters: BTreeMap::new(),
            result_port: None,
            annotations: Vec::new(),
        }
    }

    pub fn constants(&self) -> &crate::ConstantPools {
        &self.constants
    }

    pub fn with_constant_pools(mut self, constants: crate::ConstantPools) -> Self {
        self.constants = constants;
        self
    }

    pub fn insert_constant_pool(
        &mut self,
        id: crate::ConstantPoolId,
        pool: crate::ConstantPool,
    ) -> Result<(), crate::ConstantReferenceError> {
        self.constants
            .insert(id, pool)
            .map_err(crate::ConstantReferenceError::from)
    }

    /// Install the authored parameter values consumed by exact expression refs.
    pub fn with_semantic_parameters(mut self, parameters: SemanticParameters) -> Self {
        self.parameters = parameters;
        self
    }

    pub fn add_fragment(&mut self, fragment: Fragment) -> Result<(), BuildError> {
        let id = fragment.id();
        match self.fragments.entry(id) {
            Entry::Vacant(entry) => {
                entry.insert(fragment);
            }
            Entry::Occupied(_) => return Err(BuildError::DuplicateFragment(id)),
        }
        Ok(())
    }

    pub fn add_write_layout(
        &mut self,
        fragment: FragmentId,
        node: NodeId,
        draft: novarocks_connector_types::ConnectorWriteLayoutRecipeDraft,
    ) -> Result<(), BuildError> {
        match self.write_layouts.entry((fragment, node)) {
            Entry::Vacant(entry) => {
                entry.insert(draft);
                Ok(())
            }
            Entry::Occupied(_) => Err(BuildError::DuplicateWriteLayout(fragment, node)),
        }
    }

    pub fn reserve_edge_id(&mut self) -> Result<EdgeId, BuildError> {
        let id = EdgeId::new(self.next_edge);
        self.next_edge = self
            .next_edge
            .checked_add(1)
            .ok_or(BuildError::IdentitySpaceExhausted("edge"))?;
        Ok(id)
    }

    pub fn add_edge(&mut self, edge: Edge) -> Result<(), BuildError> {
        let id = edge.id;
        let next_edge = self.next_edge.max(
            id.get()
                .checked_add(1)
                .ok_or(BuildError::IdentitySpaceExhausted("edge"))?,
        );
        match self.edges.entry(id) {
            Entry::Vacant(entry) => {
                entry.insert(edge);
                self.next_edge = next_edge;
            }
            Entry::Occupied(_) => return Err(BuildError::DuplicateEdge(id)),
        }
        Ok(())
    }

    pub fn add_runtime_filter(&mut self, filter: RuntimeFilter) -> Result<(), BuildError> {
        let id = filter.id;
        match self.runtime_filters.entry(id) {
            Entry::Vacant(entry) => {
                entry.insert(filter);
            }
            Entry::Occupied(_) => return Err(BuildError::DuplicateRuntimeFilter(id)),
        }
        Ok(())
    }

    pub fn set_result_port(&mut self, result: ResultPort) -> Result<(), BuildError> {
        if self.result_port.is_some() {
            return Err(BuildError::DuplicateResultPort);
        }
        self.result_port = Some(result);
        Ok(())
    }

    pub fn add_annotation(&mut self, annotation: PlanAnnotation) {
        self.annotations.push(annotation);
    }

    // Design: ADR-0153 (docs/adr/ADR-0153-completed-physical-plan-is-the-static-execution-authority.md)
    pub fn finish_observed(
        self,
        control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<PhysicalPlan, PlanConstructionError> {
        let plan = PhysicalPlan::from(PhysicalPlanParts {
            constants: self.constants,
            parameters: self.parameters,

            version: self.version,
            fragments: self.fragments,
            edges: self.edges,
            write_layouts: self.write_layouts,
            runtime_filters: self.runtime_filters,
            result_port: self.result_port,
            annotations: self.annotations.into_boxed_slice(),
        });
        validate_plan_observed(&plan, control)?;
        Ok(plan)
    }
    pub fn finish(self) -> Result<PhysicalPlan, ValidationErrors> {
        if self.fragments.values().any(|fragment| {
            !fragment.call_requests().entries().is_empty()
                || fragment
                    .nodes()
                    .values()
                    .filter_map(|n| n.expressions.as_ref())
                    .flat_map(|u| u.definitions())
                    .any(|node| matches!(node.kind, crate::ExprKind::FunctionCall { .. }))
                || fragment
                    .nodes()
                    .values()
                    .filter_map(|n| n.expressions.as_ref())
                    .flat_map(|u| u.definitions())
                    .any(|node| matches!(node.kind, crate::ExprKind::Constant(_)))
                || fragment.nodes().values().any(|node| match &node.kind {
                    crate::NodeKind::Aggregate { calls, .. }
                    | crate::NodeKind::RowPattern(crate::RowPatternSpec { calls, .. }) => {
                        !calls.is_empty()
                    }
                    crate::NodeKind::TopN {
                        reduction: crate::TopNReduction::GroupedStates { calls, .. },
                        ..
                    } => !calls.is_empty(),
                    crate::NodeKind::TableWriter { target } => {
                        !target.partial_aggregates.is_empty()
                    }
                    crate::NodeKind::TableFinish(finish) => !finish.final_aggregates.is_empty(),
                    crate::NodeKind::TableFunction { .. } => true,
                    crate::NodeKind::Window(spec)
                    | crate::NodeKind::RowNumber(crate::RowNumberSpec { window: spec, .. }) => {
                        !spec.calls.is_empty()
                    }
                    _ => false,
                })
        }) || !self.constants.entries().is_empty()
        {
            let mut errors = crate::validation::ValidationContext::new();
            errors.push(crate::ValidationError::new(
                "constants",
                "checked constants and original call requests require caller-observed plan publication",
            ));
            return Err(crate::ValidationErrors::from_collector(errors));
        }
        let plan = PhysicalPlan::from(PhysicalPlanParts {
            constants: self.constants,
            parameters: self.parameters,

            version: self.version,
            fragments: self.fragments,
            edges: self.edges,
            write_layouts: self.write_layouts,
            runtime_filters: self.runtime_filters,
            result_port: self.result_port,
            annotations: self.annotations.into_boxed_slice(),
        });
        validate_plan(&plan)?;
        Ok(plan)
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum BuildError {
    MissingLegacyMetadata(crate::MissingLegacyBindingMetadata),
    IdentitySpaceExhausted(&'static str),
    DuplicateFragment(FragmentId),
    DuplicateNode(NodeId),
    DuplicateValue(ValueId),
    UnitState(NodeId, &'static str),
    UndefinedRoot {
        node: NodeId,
        root: RootOrdinal,
    },
    DuplicateEdge(EdgeId),
    DuplicateWriteLayout(FragmentId, NodeId),
    DuplicateRuntimeFilter(RuntimeFilterId),
    DuplicateResultPort,
    /// A node names an input that has not been inserted yet. Fragments are
    /// built bottom up, so this is always an ordering mistake.
    UndefinedInput {
        node: NodeId,
        input: NodeId,
    },
    UndefinedExpression(RootOrdinal),
    UndefinedValue(ValueId),
    PredicateIsNotBoolean(RootOrdinal),
    FilterWithoutPredicate(NodeId),
    /// A global limit was built over rows that are not one single-copy stream,
    /// where "the first N rows" has no single meaning.
    InvalidLimitInput(NodeId),
    InvalidLimitCounts(NodeId),
    /// A cardinality assertion was built over replicated rows, where counting
    /// them counts execution copies rather than logical rows.
    AssertionOverReplicatedRows(NodeId),
    OrderingWithoutKeys(NodeId),
    InvalidOrderingPrefix(NodeId),
    /// A sort key reads a computation rather than a value, so no downstream
    /// operator could rely on the ordering it claims.
    OrderingRequiresInput(NodeId, RootOrdinal),
    /// A global order was built over rows spread across more than one stream,
    /// where "the first N in order" has no single meaning.
    GlobalOrderOverManyStreams(NodeId),
    /// An exchange source offered a value it did not import, which no sender
    /// could have produced.
    ExchangeOutputWasNotImported {
        node: NodeId,
        value: ValueId,
    },
    /// An inline row does not fill the output port, leaving a column with no
    /// value or a value with no column.
    SystemRelation(&'static str),
    ValuesRowWidthMismatch {
        node: NodeId,
        expected: usize,
        actual: usize,
    },
    /// Both join inputs are replicated, so nothing anchors ownership of a
    /// logical row and the result would carry execution copies.
    JoinWithoutOwnershipAnchor(NodeId),
    /// An operator that consumes each logical row once was given replicated
    /// rows, where every execution copy would be counted or written again.
    ReplicatedRowsConsumedOnce {
        node: NodeId,
        input: NodeId,
    },
    WrongNodeKindForConstructor {
        node: NodeId,
        expected: &'static str,
    },
    RequirementCountMismatch {
        node: NodeId,
        inputs: usize,
        requirements: usize,
    },
}

/// What an operator needs of its inputs' layout.
///
/// `Singleton` and `AsProduced` are derived per input, so the caller states an
/// intent rather than a value. `Exact` exists for operators whose requirement
/// depends on a choice the planner made - a join's build side, a set
/// operation's strategy - which the contract cannot re-derive.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum RequiredInputs {
    /// All rows on one lane.
    Singleton,
    /// Whatever each input already produces, unchanged.
    AsProduced,
    /// Exactly these, one per input.
    Exact(Box<[crate::PhysicalProperties]>),
}

impl fmt::Display for BuildError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::MissingLegacyMetadata(error) => error.fmt(formatter),
            Self::IdentitySpaceExhausted(kind) => {
                write!(formatter, "{kind} identity space exhausted")
            }
            Self::DuplicateFragment(id) => write!(formatter, "duplicate fragment {}", id.get()),
            Self::DuplicateNode(id) => write!(formatter, "duplicate node {}", id.get()),
            Self::DuplicateValue(id) => write!(formatter, "duplicate value {}", id.get()),
            Self::UnitState(node, message) => write!(formatter, "node {}: {message}", node.get()),
            Self::UndefinedRoot { node, root } => write!(
                formatter,
                "node {} has no expression root {}",
                node.get(),
                root.get()
            ),
            Self::DuplicateEdge(id) => write!(formatter, "duplicate edge {}", id.get()),
            Self::DuplicateWriteLayout(fragment, node) => write!(
                formatter,
                "duplicate write layout recipe at fragment {} node {}",
                fragment.get(),
                node.get(),
            ),
            Self::DuplicateRuntimeFilter(id) => {
                write!(formatter, "duplicate runtime filter {}", id.get())
            }
            Self::UndefinedInput { node, input } => write!(
                formatter,
                "node {} names undefined input {}",
                node.get(),
                input.get()
            ),
            Self::UndefinedExpression(id) => {
                write!(formatter, "expression {} is not defined", id.get())
            }
            Self::UndefinedValue(id) => write!(formatter, "value {} is not defined", id.get()),
            Self::PredicateIsNotBoolean(id) => {
                write!(
                    formatter,
                    "predicate expression {} is not boolean",
                    id.get()
                )
            }
            Self::FilterWithoutPredicate(id) => {
                write!(formatter, "filter node {} has no predicate", id.get())
            }
            Self::InvalidLimitInput(id) => write!(
                formatter,
                "limit node {} input does not satisfy its phase requirements",
                id.get()
            ),
            Self::InvalidLimitCounts(id) => write!(
                formatter,
                "limit node {} has invalid row counts for its phase",
                id.get()
            ),
            Self::AssertionOverReplicatedRows(id) => write!(
                formatter,
                "assertion node {} cannot count replicated rows",
                id.get()
            ),
            Self::InvalidOrderingPrefix(id) => {
                write!(
                    formatter,
                    "sort {} lacks its declared input prefix",
                    id.get()
                )
            }
            Self::OrderingWithoutKeys(id) => {
                write!(formatter, "ordering node {} has no sort key", id.get())
            }
            Self::OrderingRequiresInput(node, root) => write!(
                formatter,
                "ordering node {} requires a direct input at root {}",
                node.get(),
                root.get()
            ),
            Self::GlobalOrderOverManyStreams(id) => write!(
                formatter,
                "node {} requires one single-copy singleton input for a global order",
                id.get()
            ),
            Self::ExchangeOutputWasNotImported { node, value } => write!(
                formatter,
                "exchange source {} offers value {} without importing it",
                node.get(),
                value.get()
            ),
            Self::SystemRelation(message) => formatter.write_str(message),
            Self::ValuesRowWidthMismatch {
                node,
                expected,
                actual,
            } => write!(
                formatter,
                "values node {} has a row of {actual} expressions for {expected} columns",
                node.get()
            ),
            Self::JoinWithoutOwnershipAnchor(id) => write!(
                formatter,
                "join {} has no single-copy input to anchor row ownership",
                id.get()
            ),
            Self::ReplicatedRowsConsumedOnce { node, input } => write!(
                formatter,
                "node {} consumes each row once but input {} is replicated",
                node.get(),
                input.get()
            ),
            Self::WrongNodeKindForConstructor { node, expected } => write!(
                formatter,
                "node {} was built with the {expected} constructor for another kind",
                node.get()
            ),
            Self::RequirementCountMismatch {
                node,
                inputs,
                requirements,
            } => write!(
                formatter,
                "node {} has {inputs} inputs but {requirements} input requirements",
                node.get()
            ),
            Self::DuplicateResultPort => formatter.write_str("result port is already set"),
        }
    }
}

impl std::error::Error for BuildError {}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum PlanConstructionError {
    Calls(crate::FrozenCallError),
    Requests(crate::CallRequestError),
    Constants(crate::ConstantReferenceError),
    Structure(crate::ValidationErrors),
}
impl From<crate::FrozenCallError> for PlanConstructionError {
    fn from(error: crate::FrozenCallError) -> Self {
        match error {
            crate::FrozenCallError::Control(cause) => {
                Self::Constants(crate::ConstantReferenceError::Control(cause))
            }
            other => Self::Calls(other),
        }
    }
}
impl From<crate::CallRequestError> for PlanConstructionError {
    fn from(error: crate::CallRequestError) -> Self {
        match error {
            crate::CallRequestError::Control(cause) => {
                Self::Constants(crate::ConstantReferenceError::Control(cause))
            }
            other => Self::Requests(other),
        }
    }
}
impl From<crate::ConstantReferenceError> for PlanConstructionError {
    fn from(error: crate::ConstantReferenceError) -> Self {
        Self::Constants(error)
    }
}
impl From<crate::ValidationErrors> for PlanConstructionError {
    fn from(error: crate::ValidationErrors) -> Self {
        Self::Structure(error)
    }
}
impl fmt::Display for PlanConstructionError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Calls(error) => error.fmt(formatter),
            Self::Requests(error) => error.fmt(formatter),
            Self::Constants(error) => error.fmt(formatter),
            Self::Structure(error) => error.fmt(formatter),
        }
    }
}
impl std::error::Error for PlanConstructionError {}

/// Publish/consume a complete source using the caller's original observation.
/// The unobserved structural validator alone does not admit checked sources.
pub fn validate_plan_observed(
    plan: &PhysicalPlan,
    control: &dyn novarocks_scalar_types::PureCompileControl,
) -> Result<(), PlanConstructionError> {
    for fragment in plan.fragments().values() {
        fragment.calls().validate_fragment(fragment, control)?;
        fragment
            .call_requests()
            .validate_fragment(fragment, control)
            .map_err(PlanConstructionError::from)?;
    }
    crate::constants::validate_plan_constants_observed(plan, control)?;
    // The shared wait graph observes bounded work using this original scope.
    // Other structural passes retain their opaque legacy boundary; neither
    // observation nor the plan's shape grants scratch allocation capacity.
    let mut work = novarocks_scalar_types::CompileCheckpoints::try_new(
        control,
        novarocks_scalar_types::CompilePhase::Validate,
    )
    .map_err(crate::ConstantReferenceError::from)?;
    let result = crate::validation::validate_plan_structure_in(
        plan,
        crate::validation::CallValidation::AlreadyObserved,
        &mut work,
    );
    if result.is_ok() {
        work.step().map_err(crate::ConstantReferenceError::from)?;
    }
    work.finish_result(result, |cause| {
        crate::ConstantReferenceError::from(cause).into()
    })
}

impl From<novarocks_constant_types::ConstantTableError> for PlanConstructionError {
    fn from(error: novarocks_constant_types::ConstantTableError) -> Self {
        Self::from(crate::ConstantReferenceError::from(error))
    }
}

#[cfg(test)]
mod tests;
