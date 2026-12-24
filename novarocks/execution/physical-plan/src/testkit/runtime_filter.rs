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

//! Share scan endpoints and equality witnesses across filter, binding and package checks.

use crate::testkit::plan::{
    connector_binding, dop, encoded, fragment_runtime_filters, hash_properties, metadata_relation,
    singleton, ty, unconstrained, version,
};
use crate::testkit::unit_fixture::DefinitionFixture;
use crate::*;
use arrow_schema::DataType;
use novarocks_connector_types::ConnectorCodecCategory;
use novarocks_expression_types::ExprKind;

pub fn coverage(
    witnesses: impl IntoIterator<Item = RuntimeFilterWitnessId>,
    all_of: bool,
) -> RuntimeFilterCoverage {
    let witnesses = witnesses.into_iter().collect::<Vec<_>>();
    let mut nodes = witnesses
        .iter()
        .copied()
        .map(RuntimeFilterCoverageNode::Witness)
        .collect::<Vec<_>>();
    let children = (0..u32::try_from(witnesses.len()).unwrap()).collect::<Vec<_>>();
    nodes.push(if all_of {
        RuntimeFilterCoverageNode::AllOf {
            children: children.into_boxed_slice(),
        }
    } else {
        RuntimeFilterCoverageNode::AnyOf {
            children: children.into_boxed_slice(),
        }
    });
    RuntimeFilterCoverage {
        root: u32::try_from(nodes.len() - 1).unwrap(),
        nodes: nodes.into_boxed_slice(),
    }
}

pub fn append_literal(
    builder: &mut FragmentBuilder,
    nullable: bool,
    fixture_constants: &mut crate::testkit::constant_fixture::ConstantFixture,
) -> (NodeId, ValueId) {
    append_literal_with_distribution(
        builder,
        nullable,
        Distribution::Singleton,
        fixture_constants,
    )
}

pub fn append_literal_with_distribution(
    builder: &mut FragmentBuilder,
    nullable: bool,
    distribution: Distribution,
    fixture_constants: &mut crate::testkit::constant_fixture::ConstantFixture,
) -> (NodeId, ValueId) {
    let row_multiplicity = if distribution == Distribution::Broadcast {
        RowMultiplicity::Replicated
    } else {
        RowMultiplicity::SingleCopy
    };
    let node = builder.reserve_node_id().unwrap();
    let value_type = ty(DataType::Int64, nullable);
    let expression = builder
        .define(
            node,
            value_type.clone(),
            if nullable {
                fixture_constants.null(&value_type)
            } else {
                fixture_constants.i64(11, &value_type)
            },
        )
        .unwrap();
    let expression = builder.root_definition(
        node,
        expression,
        novarocks_scalar_types::EvaluationDemand::Value,
        novarocks_expression_types::RootScope::AllPorts,
    );
    let value = builder
        .add_value(
            value_type,
            ValueOrigin::NodeOutput {
                node,
                output_ordinal: 0,
            },
        )
        .unwrap();
    builder
        .insert_node_unchecked(PhysicalNode {
            expressions: None,
            id: node,
            inputs: Box::default(),
            required_inputs: Box::default(),
            output_properties: PhysicalProperties {
                distribution,
                row_multiplicity,
                ordering: Box::default(),
            },
            output: OutputPort {
                node,
                columns: Box::from([value]),
            },
            kind: NodeKind::Values {
                rows: Box::from([Box::from([expression])]),
            },
        })
        .unwrap();
    crate::testkit::unit_fixture::seal_pure_unit(builder, node);
    (node, value)
}

pub fn scan_filter(
    through_filter: bool,
    through_project: bool,
    through_inner_join: bool,
    second_connector_field: bool,
    fixture_constants: &mut crate::testkit::constant_fixture::ConstantFixture,
) -> (Fragment, RuntimeFilter, Option<ValueId>) {
    let fragment_id = FragmentId::new(101);
    let binding = connector_binding();
    let first_column = ConnectorColumnReference {
        column_payload: encoded(&binding, ConnectorCodecCategory::ReadColumn, 41),
    };
    let second_column = ConnectorColumnReference {
        column_payload: encoded(&binding, ConnectorCodecCategory::ReadColumn, 42),
    };
    let mut relation = metadata_relation(&binding, first_column.clone());
    if second_connector_field {
        let schema = Box::from([
            RelationField {
                column: first_column.clone(),
                ty: ty(DataType::Int64, false),
            },
            RelationField {
                column: second_column.clone(),
                ty: ty(DataType::Int64, false),
            },
        ]);
        match &mut relation {
            Relation::Data(relation) => relation.schema = schema,
            Relation::Metadata(relation) => relation.schema = schema,
        }
    }

    let mut builder = FragmentBuilder::new(fragment_id);
    let scan = builder.reserve_node_id().unwrap();
    let connector_outputs = relation
        .schema()
        .iter()
        .map(|field| {
            let value = builder
                .add_value(
                    field.ty.clone(),
                    ValueOrigin::ConnectorField {
                        scan_node: scan,
                        field: field.column.clone(),
                    },
                )
                .unwrap();
            (field.column.clone(), value)
        })
        .collect::<Vec<_>>();
    let scan_values = connector_outputs
        .iter()
        .map(|(_, value)| *value)
        .collect::<Vec<_>>();
    builder
        .insert_node_unchecked(PhysicalNode {
            expressions: None,
            id: scan,
            inputs: Box::default(),
            required_inputs: Box::default(),
            output_properties: unconstrained(),
            output: OutputPort {
                node: scan,
                columns: scan_values.clone().into_boxed_slice(),
            },
            kind: NodeKind::Scan {
                occurrence: ConnectorReadOccurrenceId::new(0),
                relation: Box::new(relation),
                connector_outputs: connector_outputs.into_boxed_slice(),
                residuals: Box::default(),
            },
        })
        .unwrap();

    let project_input = if through_filter {
        let filter = builder.reserve_node_id().unwrap();
        let predicate = builder
            .define(
                filter,
                (ty(DataType::Boolean, false)).clone(),
                fixture_constants.boolean(true, &(ty(DataType::Boolean, false))),
            )
            .unwrap();
        let predicate = builder.root_definition(
            filter,
            predicate,
            novarocks_scalar_types::EvaluationDemand::TruthOnly,
            novarocks_expression_types::RootScope::Port(0),
        );
        builder
            .insert_node_unchecked(PhysicalNode {
                expressions: None,
                id: filter,
                inputs: Box::from([scan]),
                required_inputs: Box::from([unconstrained()]),
                output_properties: unconstrained(),
                output: OutputPort {
                    node: filter,
                    columns: scan_values.clone().into_boxed_slice(),
                },
                kind: NodeKind::Filter {
                    predicates: Box::from([predicate]),
                },
            })
            .unwrap();
        filter
    } else {
        scan
    };

    let (mut probe_node, probe_value) = if through_project {
        let project = builder.reserve_node_id().unwrap();
        let identity = builder
            .define(
                project,
                ty(DataType::Int64, false),
                ExprKind::input(scan_values[0]),
            )
            .unwrap();
        let identity = builder.root_definition(
            project,
            identity,
            novarocks_scalar_types::EvaluationDemand::Value,
            novarocks_expression_types::RootScope::Port(0),
        );
        let identity_repeat = builder.root_definition(
            project,
            builder.construction_unit(project).unwrap().roots()[identity.get() as usize].definition,
            novarocks_scalar_types::EvaluationDemand::Value,
            novarocks_expression_types::RootScope::Port(0),
        );
        let projected = builder
            .add_value(
                ty(DataType::Int64, false),
                ValueOrigin::Expr {
                    node: project,
                    root: identity,
                },
            )
            .unwrap();
        let other_expression = builder
            .define(
                project,
                (ty(DataType::Int64, false)).clone(),
                fixture_constants.i64(7, &(ty(DataType::Int64, false))),
            )
            .unwrap();
        let other_expression = builder.root_definition(
            project,
            other_expression,
            novarocks_scalar_types::EvaluationDemand::Value,
            novarocks_expression_types::RootScope::Port(0),
        );
        let other = builder
            .add_value(
                ty(DataType::Int64, false),
                ValueOrigin::Expr {
                    node: project,
                    root: other_expression,
                },
            )
            .unwrap();
        builder
            .insert_node_unchecked(PhysicalNode {
                expressions: None,
                id: project,
                inputs: Box::from([project_input]),
                required_inputs: Box::from([unconstrained()]),
                output_properties: unconstrained(),
                output: OutputPort {
                    node: project,
                    columns: Box::from([projected, projected, other]),
                },
                kind: NodeKind::Project {
                    expressions: Box::from([
                        (identity, projected),
                        (identity_repeat, projected),
                        (other_expression, other),
                    ]),
                },
            })
            .unwrap();
        (project, projected)
    } else {
        (project_input, scan_values[0])
    };

    if through_inner_join {
        let (equivalent, equivalent_value) = append_literal_with_distribution(
            &mut builder,
            false,
            Distribution::Broadcast,
            fixture_constants,
        );
        let inner_join = builder.reserve_node_id().unwrap();
        let left_key = builder
            .define(
                inner_join,
                ty(DataType::Int64, false),
                ExprKind::input(probe_value),
            )
            .unwrap();
        let left_key = builder.root_definition(
            inner_join,
            left_key,
            novarocks_scalar_types::EvaluationDemand::Value,
            novarocks_expression_types::RootScope::Port(0),
        );
        let right_key = builder
            .define(
                inner_join,
                ty(DataType::Int64, false),
                ExprKind::input(equivalent_value),
            )
            .unwrap();
        let right_key = builder.root_definition(
            inner_join,
            right_key,
            novarocks_scalar_types::EvaluationDemand::Value,
            novarocks_expression_types::RootScope::Port(1),
        );
        builder
            .insert_node_unchecked(PhysicalNode {
                expressions: None,
                id: inner_join,
                inputs: Box::from([probe_node, equivalent]),
                required_inputs: Box::from([
                    unconstrained(),
                    PhysicalProperties {
                        distribution: Distribution::Broadcast,
                        row_multiplicity: RowMultiplicity::Replicated,
                        ordering: Box::default(),
                    },
                ]),
                output_properties: unconstrained(),
                output: OutputPort {
                    node: inner_join,
                    columns: Box::from([probe_value, equivalent_value]),
                },
                kind: NodeKind::HashJoin {
                    kind: JoinKind::Inner,
                    condition: crate::HashJoinCondition::Ordinary {
                        keys: Box::from([JoinKey {
                            left: left_key,
                            right: right_key,
                            null_safe: false,
                            match_relation: novarocks_scalar_types::JoinKeyMatch::Grouping,
                        }]),
                        residual: None,
                    },
                    build_side: JoinSide::Right,
                    distribution: JoinDistribution::BroadcastBuild,
                    null_extended: Box::default(),
                },
            })
            .unwrap();
        probe_node = inner_join;
    }

    let (build, build_value) = append_literal_with_distribution(
        &mut builder,
        false,
        Distribution::Broadcast,
        fixture_constants,
    );
    let join = builder.reserve_node_id().unwrap();
    let probe_key = builder
        .define(
            join,
            ty(DataType::Int64, false),
            ExprKind::input(probe_value),
        )
        .unwrap();
    let probe_key = builder.root_definition(
        join,
        probe_key,
        novarocks_scalar_types::EvaluationDemand::Value,
        novarocks_expression_types::RootScope::Port(0),
    );
    let build_key = builder
        .define(
            join,
            ty(DataType::Int64, false),
            ExprKind::input(build_value),
        )
        .unwrap();
    let build_key = builder.root_definition(
        join,
        build_key,
        novarocks_scalar_types::EvaluationDemand::Value,
        novarocks_expression_types::RootScope::Port(1),
    );
    builder
        .insert_node_unchecked(PhysicalNode {
            expressions: None,
            id: join,
            inputs: Box::from([probe_node, build]),
            required_inputs: Box::from([
                unconstrained(),
                PhysicalProperties {
                    distribution: Distribution::Broadcast,
                    row_multiplicity: RowMultiplicity::Replicated,
                    ordering: Box::default(),
                },
            ]),
            output_properties: unconstrained(),
            output: OutputPort {
                node: join,
                columns: Box::from([probe_value, build_value]),
            },
            kind: NodeKind::HashJoin {
                kind: JoinKind::Inner,
                build_side: JoinSide::Right,
                condition: crate::HashJoinCondition::Ordinary {
                    keys: Box::from([JoinKey {
                        left: probe_key,
                        right: build_key,
                        null_safe: false,
                        match_relation: novarocks_scalar_types::JoinKeyMatch::Grouping,
                    }]),
                    residual: None,
                },
                distribution: JoinDistribution::BroadcastBuild,
                null_extended: Box::default(),
            },
        })
        .unwrap();
    let filter_id = RuntimeFilterId::new(101);
    builder.attach_runtime_filter(filter_id).unwrap();
    let fragment = builder
        .finish_fixture_definition(
            join,
            FragmentSink::Noop,
            dop(),
            crate::StagePlacementPolicy::Singleton,
        )
        .unwrap();
    let witness = RuntimeFilterWitnessId::new(101);
    let equality = RuntimeFilterEqualityWitnessId::new(101);
    let filter = RuntimeFilter {
        id: filter_id,
        kind: RuntimeFilterKind::InList,
        domain: RuntimeFilterDomain::Membership {
            ty: ty(DataType::Int64, false),
            null_semantics: RuntimeFilterNullSemantics::NeverMatches,
        },
        lifecycle: RuntimeFilterLifecycle::CompleteOnce,
        reduction: RuntimeFilterReduction::SetUnion,
        availability_coverage: coverage([witness], false),
        terminal_coverage: coverage([witness], false),
        equality_witnesses: Box::from([RuntimeFilterEqualityWitness {
            id: equality,
            fragment: fragment_id,
            join,
            key_ordinal: 0,
            domain_side: JoinSide::Right,
        }]),
        producers: Box::from([RuntimeFilterProducer {
            witness,
            endpoint: RuntimeFilterEndpoint {
                fragment: fragment_id,
                node: join,
                values: Box::from([build_value]),
            },
            apply_point: RuntimeFilterApplyPoint::NodeInput { input_ordinal: 1 },
            contribution_kinds: Box::from([
                RuntimeFilterContributionKind::ValueDomainDelta,
                RuntimeFilterContributionKind::ProducerClosed,
            ]),
            completion: RuntimeFilterCompletion::ProducerClosed,
            progress: RuntimeFilterProducerProgress {
                build_edges: Box::default(),
                non_build_edges: Box::default(),
            },
            target: RuntimeFilterProducerTarget::JoinBuildKey { equality },
        }]),
        consumers: Box::from([RuntimeFilterConsumer {
            endpoint: RuntimeFilterEndpoint {
                fragment: fragment_id,
                node: scan,
                values: Box::from([scan_values[0]]),
            },
            apply_point: RuntimeFilterApplyPoint::ScanSource,
            capabilities: Box::from([
                RuntimeFilterArtifactCapability::Membership,
                RuntimeFilterArtifactCapability::EmptyDomain,
            ]),
            activation: RuntimeFilterConsumerActivation::StartUnfilteredThenApplyComplete {
                late_apply: LateApplyGranularity::Batch,
            },
            target: RuntimeFilterConsumerTarget::ScanField { equality },
        }]),
        policy: RuntimeFilterPolicy {
            max_contribution_bytes: 1024,
            max_artifact_bytes: 1024,
            deadline_ms: 100,
            max_retries: 1,
        },
    };
    (fragment, filter, scan_values.get(1).copied())
}

/// The scan filter of a partitioned join. Each join input runs in a fragment
/// of its own and arrives over a hash exchange.
pub fn cross_fragment_scan_filter_plan(
    fixture_constants: &mut crate::testkit::constant_fixture::ConstantFixture,
) -> (PhysicalPlan, FragmentId, FragmentId) {
    let (original, mut filter, _) = scan_filter(true, true, false, false, fixture_constants);
    let destination_id = original.id();
    let probe_id = FragmentId::new(900);
    let mut join = original.nodes()[&original.root()].clone();
    let NodeKind::HashJoin {
        condition,
        distribution,
        ..
    } = &mut join.kind
    else {
        unreachable!("the scan filter's root is its hash join")
    };
    *distribution = JoinDistribution::Partitioned;
    let key = &condition.keys()[0];
    let keys = [key.left, key.right]
        .map(|root| crate::join_key_source_value(&original, original.root(), root).unwrap());
    join.required_inputs = keys.map(hash_properties).into();
    join.output_properties = hash_properties(keys[0]);

    let mut plan = PlanBuilder::new(version());
    let mut destination = FragmentBuilder::new(destination_id);
    let mut moved = std::collections::BTreeSet::new();
    for ((&input, fragment_id), key) in join
        .inputs
        .iter()
        .zip([probe_id, FragmentId::new(901)])
        .zip(keys)
    {
        let edge_id = EdgeId::new(fragment_id.get());
        let mut nodes = std::collections::BTreeSet::new();
        let mut pending = vec![input];
        while let Some(id) = pending.pop() {
            if nodes.insert(id) {
                pending.extend(original.nodes()[&id].inputs.iter().copied());
            }
        }
        let output = original.nodes()[&input].output.columns.clone();
        let mut source = FragmentBuilder::new(fragment_id);
        for value in original.values().values() {
            let owner = match value.origin {
                ValueOrigin::ConnectorField { scan_node, .. } => scan_node,
                ValueOrigin::Expr { node, .. } | ValueOrigin::NodeOutput { node, .. } => node,
                _ => continue,
            };
            if !nodes.contains(&owner) {
                continue;
            }
            moved.insert(value.id);
            source.insert_value(value.clone()).unwrap();
            if output.contains(&value.id) {
                let mut imported = value.clone();
                imported.origin = ValueOrigin::ExchangeImport {
                    edge: edge_id,
                    source_value: value.id,
                };
                destination.insert_value(imported).unwrap();
            }
        }
        for id in &nodes {
            let mut node = original.nodes()[id].clone();
            if matches!(node.kind, NodeKind::Values { .. }) {
                // One copy of the rows, instead of one on every worker.
                node.output_properties = singleton();
            }
            source.insert_node_unchecked(node).unwrap();
        }
        if fragment_id == probe_id {
            source.attach_runtime_filter(filter.id).unwrap();
        }
        let source = source
            .finish_fixture_definition(
                input,
                FragmentSink::Stream { edge: edge_id },
                dop(),
                crate::StagePlacementPolicy::Singleton,
            )
            .unwrap();
        plan.add_fragment(source).unwrap();
        let partitioned = hash_properties(key);
        destination
            .insert_node_unchecked(PhysicalNode {
                expressions: None,
                id: input,
                inputs: Box::default(),
                required_inputs: Box::default(),
                output_properties: partitioned.clone(),
                output: OutputPort {
                    node: input,
                    columns: output.clone(),
                },
                kind: NodeKind::ExchangeSource {
                    edge: edge_id,
                    imports: output.iter().map(|value| (*value, *value)).collect(),
                },
            })
            .unwrap();
        plan.add_edge(Edge {
            role: crate::OutputRole::Relational,
            delivery: crate::DeliveryRequirement::DemandDriven,
            id: edge_id,
            kind: EdgeKind::Stream,
            source: EdgeSource {
                port: crate::FragmentOutputPort::Root,
                fragment: fragment_id,
                projection: output.clone(),
            },
            destination: EdgeDestination {
                fragment: destination_id,
                node: input,
                receive_mapping: output.iter().map(|value| (*value, *value)).collect(),
            },
            partitioning: EdgePartitioning {
                source: partitioned.distribution.clone(),
                source_multiplicity: partitioned.row_multiplicity,
                destination: partitioned.distribution,
                destination_multiplicity: partitioned.row_multiplicity,
                routing_only: Box::default(),
            },
        })
        .unwrap();
    }
    for value in original.values().values() {
        if !moved.contains(&value.id) {
            destination.insert_value(value.clone()).unwrap();
        }
    }
    destination.insert_node_unchecked(join).unwrap();
    destination.attach_runtime_filter(filter.id).unwrap();
    let destination = destination
        .finish_fixture_definition(
            original.root(),
            original.sink().clone(),
            dop(),
            crate::StagePlacementPolicy::Singleton,
        )
        .unwrap();
    plan.add_fragment(destination).unwrap();

    filter.consumers[0].endpoint.fragment = probe_id;
    filter.producers[0].progress.build_edges = Box::from([EdgeId::new(901)]);
    filter.producers[0].progress.non_build_edges = Box::from([EdgeId::new(900)]);
    filter.availability_coverage = coverage([filter.producers[0].witness], true);
    filter.terminal_coverage = filter.availability_coverage.clone();
    plan.add_runtime_filter(filter).unwrap();
    (
        crate::testkit::constant_fixture::publish_plan(plan, fixture_constants).unwrap(),
        probe_id,
        destination_id,
    )
}

pub fn local_runtime_filter_cuts(fragment: &Fragment, filter: &RuntimeFilter) -> FragmentCuts {
    FragmentCuts {
        inbound: Box::default(),
        outbound: Box::default(),
        runtime_filters: fragment_runtime_filters(fragment.id(), std::slice::from_ref(filter)),
    }
}

fn append_topn(builder: &mut FragmentBuilder, input: NodeId, scan_value: ValueId) -> NodeId {
    let topn = builder.reserve_node_id().unwrap();
    let order_key = builder
        .define(
            topn,
            ty(DataType::Int64, false),
            ExprKind::input(scan_value),
        )
        .unwrap();
    let order_key = builder.root_definition(
        topn,
        order_key,
        novarocks_scalar_types::EvaluationDemand::Value,
        novarocks_expression_types::RootScope::Port(0),
    );
    builder
        .insert_node_unchecked(PhysicalNode {
            expressions: None,
            id: topn,
            inputs: Box::from([input]),
            required_inputs: Box::from([singleton()]),
            output_properties: PhysicalProperties {
                distribution: Distribution::Singleton,
                row_multiplicity: RowMultiplicity::SingleCopy,
                ordering: Box::from([OrderingKey {
                    value: scan_value,
                    direction: SortDirection::Ascending,
                    null_ordering: NullOrdering::Last,
                }]),
            },
            output: OutputPort {
                node: topn,
                columns: Box::from([scan_value]),
            },
            kind: NodeKind::TopN {
                reduction: crate::TopNReduction::Rows,
                order_by: Box::from([SortExpr {
                    expr: order_key,
                    direction: SortDirection::Ascending,
                    null_ordering: NullOrdering::Last,
                }]),
                limit: 5,
                offset: 0,
                phase: TopNPhase::Single,
            },
        })
        .unwrap();
    topn
}

pub fn aggregate_topn_filter() -> (Fragment, RuntimeFilter) {
    aggregate_topn_filter_fixture(false)
}

/// A second TopN has the same order and limit, but is not the direct parent.
pub fn indirect_aggregate_topn_filter() -> (Fragment, RuntimeFilter) {
    aggregate_topn_filter_fixture(true)
}

fn aggregate_topn_filter_fixture(indirect: bool) -> (Fragment, RuntimeFilter) {
    let fragment_id = FragmentId::new(105);
    let binding = connector_binding();
    let column = ConnectorColumnReference {
        column_payload: encoded(&binding, ConnectorCodecCategory::ReadColumn, 51),
    };
    let mut relation = metadata_relation(&binding, column.clone());
    match &mut relation {
        Relation::Data(relation) => relation.provided_properties = singleton(),
        Relation::Metadata(relation) => relation.provided_properties = singleton(),
    }
    let mut builder = FragmentBuilder::new(fragment_id);
    let scan = builder.reserve_node_id().unwrap();
    let scan_value = builder
        .add_value(
            ty(DataType::Int64, false),
            ValueOrigin::ConnectorField {
                scan_node: scan,
                field: column.clone(),
            },
        )
        .unwrap();
    builder
        .insert_node_unchecked(PhysicalNode {
            expressions: None,
            id: scan,
            inputs: Box::default(),
            required_inputs: Box::default(),
            output_properties: singleton(),
            output: OutputPort {
                node: scan,
                columns: Box::from([scan_value]),
            },
            kind: NodeKind::Scan {
                occurrence: ConnectorReadOccurrenceId::new(0),
                relation: Box::new(relation),
                connector_outputs: Box::from([(column, scan_value)]),
                residuals: Box::default(),
            },
        })
        .unwrap();
    let aggregate = builder.reserve_node_id().unwrap();
    let group_key = builder
        .define(
            aggregate,
            ty(DataType::Int64, false),
            ExprKind::input(scan_value),
        )
        .unwrap();
    let group_key = builder.root_definition(
        aggregate,
        group_key,
        novarocks_scalar_types::EvaluationDemand::Value,
        novarocks_expression_types::RootScope::Port(0),
    );
    builder
        .insert_node_unchecked(PhysicalNode {
            expressions: None,
            id: aggregate,
            inputs: Box::from([scan]),
            required_inputs: Box::from([singleton()]),
            output_properties: singleton(),
            output: OutputPort {
                node: aggregate,
                columns: Box::from([scan_value]),
            },
            kind: NodeKind::Aggregate {
                group_by: Box::from([(group_key, scan_value)]),
                calls: Box::default(),
                grouping: crate::AggregateGrouping::Complete,
            },
        })
        .unwrap();
    let input = if indirect {
        append_topn(&mut builder, aggregate, scan_value)
    } else {
        aggregate
    };
    let topn = append_topn(&mut builder, input, scan_value);
    let filter_id = RuntimeFilterId::new(105);
    builder.attach_runtime_filter(filter_id).unwrap();
    let fragment = builder
        .finish_fixture_definition(
            topn,
            FragmentSink::Noop,
            dop(),
            crate::StagePlacementPolicy::Singleton,
        )
        .unwrap();
    let witness = RuntimeFilterWitnessId::new(105);
    let filter = RuntimeFilter {
        id: filter_id,
        kind: RuntimeFilterKind::MinMax,
        domain: RuntimeFilterDomain::Ordered {
            key: RuntimeFilterOrderKey {
                ty: ty(DataType::Int64, false),
                direction: SortDirection::Ascending,
                null_ordering: NullOrdering::Last,
            },
            inclusive: true,
            comparator: OrderedComparisonAlgorithm::ScalarOrderV1,
        },
        lifecycle: RuntimeFilterLifecycle::MonotonicUpdates,
        reduction: RuntimeFilterReduction::TightenOrderedBound,
        availability_coverage: coverage([witness], true),
        terminal_coverage: coverage([witness], true),
        equality_witnesses: Box::default(),
        producers: Box::from([RuntimeFilterProducer {
            witness,
            endpoint: RuntimeFilterEndpoint {
                fragment: fragment_id,
                node: aggregate,
                values: Box::from([scan_value]),
            },
            apply_point: RuntimeFilterApplyPoint::NodeInput { input_ordinal: 0 },
            contribution_kinds: Box::from([
                RuntimeFilterContributionKind::OrderedBoundUpdate,
                RuntimeFilterContributionKind::ProducerClosed,
            ]),
            completion: RuntimeFilterCompletion::ProducerClosed,
            progress: RuntimeFilterProducerProgress {
                build_edges: Box::default(),
                non_build_edges: Box::default(),
            },
            target: RuntimeFilterProducerTarget::AggregateTopNKey {
                group_key_ordinal: 0,
                topn,
                phase: TopNPhase::Single,
                order_key_ordinal: 0,
                limit: 5,
                offset: 0,
                direction: SortDirection::Ascending,
                null_ordering: NullOrdering::Last,
            },
        }]),
        consumers: Box::from([RuntimeFilterConsumer {
            endpoint: RuntimeFilterEndpoint {
                fragment: fragment_id,
                node: scan,
                values: Box::from([scan_value]),
            },
            apply_point: RuntimeFilterApplyPoint::ScanSource,
            capabilities: Box::from([RuntimeFilterArtifactCapability::OrderedRange]),
            activation: RuntimeFilterConsumerActivation::NonBlockingLive {
                late_apply: LateApplyGranularity::Batch,
            },
            target: RuntimeFilterConsumerTarget::AggregateTopNScanField { producer: witness },
        }]),
        policy: RuntimeFilterPolicy {
            max_contribution_bytes: 1024,
            max_artifact_bytes: 1024,
            deadline_ms: 100,
            max_retries: 1,
        },
    };
    (fragment, filter)
}
