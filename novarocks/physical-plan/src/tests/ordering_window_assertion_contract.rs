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

use super::*;
#[cfg(test)]
use crate::tests::unit_fixture::DefinitionFixture;

#[derive(Clone, Copy)]
enum SourceDistribution {
    Singleton,
    Hash(u8),
    Broadcast,
}

#[derive(Clone, Copy)]
enum SortFixtureMode {
    Global,
    Analytic,
    PartitionTopN(u64),
}

fn ordering(value: ValueId, null_ordering: NullOrdering) -> OrderingKey {
    OrderingKey {
        value,
        direction: SortDirection::Ascending,
        null_ordering,
    }
}

fn sort_expr(expression: crate::RootOrdinal, null_ordering: NullOrdering) -> SortExpr {
    SortExpr {
        expr: expression,
        direction: SortDirection::Ascending,
        null_ordering,
    }
}

fn distribution(kind: SourceDistribution, key: ValueId) -> Distribution {
    match kind {
        SourceDistribution::Singleton => Distribution::Singleton,
        SourceDistribution::Hash(seed) => Distribution::Hash {
            keys: Box::from([key]),
            scheme: hash_scheme(seed),
        },
        SourceDistribution::Broadcast => Distribution::Broadcast,
    }
}

fn append_exchange_source(
    builder: &mut FragmentBuilder,
    fragment_seed: u32,
    distribution_kind: SourceDistribution,
    ordered: bool,
) -> (NodeId, ValueId, ValueId, PhysicalProperties) {
    let node = builder.reserve_node_id().unwrap();
    let edge = EdgeId::new(fragment_seed);
    let source_key = ValueId::new(fragment_seed + 10_000);
    let source_order = ValueId::new(fragment_seed + 20_000);
    let key = builder
        .add_value(
            ty(DataType::Int64, false),
            ValueOrigin::ExchangeImport {
                edge,
                source_value: source_key,
            },
        )
        .unwrap();
    let order = builder
        .add_value(
            ty(DataType::Int64, false),
            ValueOrigin::ExchangeImport {
                edge,
                source_value: source_order,
            },
        )
        .unwrap();
    let distribution = distribution(distribution_kind, key);
    let properties = PhysicalProperties {
        row_multiplicity: if distribution == Distribution::Broadcast {
            RowMultiplicity::Replicated
        } else {
            RowMultiplicity::SingleCopy
        },
        distribution,
        ordering: if ordered {
            Box::from([
                ordering(key, NullOrdering::First),
                ordering(order, NullOrdering::Last),
            ])
        } else {
            Box::default()
        },
    };
    builder
        .insert_node_unchecked(PhysicalNode {
            expressions: None,
            id: node,
            inputs: Box::default(),
            required_inputs: Box::default(),
            output_properties: properties.clone(),
            output: OutputPort {
                node,
                columns: Box::from([key, order]),
            },
            kind: NodeKind::ExchangeSource {
                edge,
                imports: Box::from([(source_key, key), (source_order, order)]),
            },
        })
        .unwrap();
    (node, key, order, properties)
}

fn finish_sort(
    distribution_kind: SourceDistribution,
    fixture_mode: SortFixtureMode,
) -> Result<Fragment, ValidationErrors> {
    let mut builder = FragmentBuilder::new(FragmentId::new(401));
    let (source, key, order, input_properties) =
        append_exchange_source(&mut builder, 401, distribution_kind, false);
    let node = builder.reserve_node_id().unwrap();
    let order_expression = builder
        .define(node, ty(DataType::Int64, false), ExprKind::input(order))
        .unwrap();
    let order_expression = builder.root_definition(
        node,
        order_expression,
        novarocks_type_contract::EvaluationDemand::Value,
        crate::RootScope::Port(0),
    );
    let order_by: Box<[SortExpr]> = Box::from([sort_expr(order_expression, NullOrdering::Last)]);
    let mode = match fixture_mode {
        SortFixtureMode::Global => SortMode::Global,
        SortFixtureMode::Analytic | SortFixtureMode::PartitionTopN(_) => {
            let partition_expression = builder
                .define(node, ty(DataType::Int64, false), ExprKind::input(key))
                .unwrap();
            let partition_expression = builder.root_definition(
                node,
                partition_expression,
                novarocks_type_contract::EvaluationDemand::Value,
                crate::RootScope::Port(0),
            );
            let partition_by = Box::from([sort_expr(partition_expression, NullOrdering::First)]);
            match fixture_mode {
                SortFixtureMode::Analytic => SortMode::Analytic { partition_by },
                SortFixtureMode::PartitionTopN(limit) => SortMode::PartitionTopN {
                    partition_by,
                    limit,
                    kind: PartitionTopNType::RowNumber,
                },
                SortFixtureMode::Global => unreachable!(),
            }
        }
    };
    let output_ordering = match fixture_mode {
        SortFixtureMode::Global => Box::from([ordering(order, NullOrdering::Last)]),
        SortFixtureMode::Analytic | SortFixtureMode::PartitionTopN(_) => Box::from([
            ordering(key, NullOrdering::First),
            ordering(order, NullOrdering::Last),
        ]),
    };
    builder
        .insert_node_unchecked(PhysicalNode {
            expressions: None,
            id: node,
            inputs: Box::from([source]),
            required_inputs: Box::from([input_properties.clone()]),
            output_properties: PhysicalProperties {
                distribution: input_properties.distribution,
                row_multiplicity: RowMultiplicity::SingleCopy,
                ordering: output_ordering,
            },
            output: OutputPort {
                node,
                columns: Box::from([key, order]),
            },
            kind: NodeKind::Sort { order_by, mode },
        })
        .unwrap();
    builder.finish_fixture_definition(
        node,
        FragmentSink::Noop,
        dop(),
        crate::StagePlacementPolicy::Singleton,
    )
}

fn finish_topn(
    distribution_kind: SourceDistribution,
    phase: TopNPhase,
) -> Result<Fragment, ValidationErrors> {
    let mut builder = FragmentBuilder::new(FragmentId::new(402));
    let (source, key, order, input_properties) =
        append_exchange_source(&mut builder, 402, distribution_kind, false);
    let node = builder.reserve_node_id().unwrap();
    let order_expression = builder
        .define(node, ty(DataType::Int64, false), ExprKind::input(order))
        .unwrap();
    let order_expression = builder.root_definition(
        node,
        order_expression,
        novarocks_type_contract::EvaluationDemand::Value,
        crate::RootScope::Port(0),
    );
    builder
        .insert_node_unchecked(PhysicalNode {
            expressions: None,
            id: node,
            inputs: Box::from([source]),
            required_inputs: Box::from([input_properties.clone()]),
            output_properties: PhysicalProperties {
                distribution: input_properties.distribution,
                row_multiplicity: RowMultiplicity::SingleCopy,
                ordering: Box::from([ordering(order, NullOrdering::Last)]),
            },
            output: OutputPort {
                node,
                columns: Box::from([key, order]),
            },
            kind: NodeKind::TopN {
                reduction: crate::TopNReduction::Rows,
                order_by: Box::from([sort_expr(order_expression, NullOrdering::Last)]),
                limit: 10,
                offset: 0,
                phase,
            },
        })
        .unwrap();
    builder.finish_fixture_definition(
        node,
        FragmentSink::Noop,
        dop(),
        crate::StagePlacementPolicy::Singleton,
    )
}

fn finish_topn_reduction(
    partial_sequence: TopNSequenceId,
    final_sequence: Option<TopNSequenceId>,
    partial_limit: u64,
    partial_offset: u64,
    final_limit: u64,
    final_offset: u64,
    fixture_constants: &mut crate::tests::constant_fixture::ConstantFixture,
) -> Result<PhysicalPlan, String> {
    let source_fragment = FragmentId::new(410);
    let partial_fragment = FragmentId::new(411);
    let final_fragment = FragmentId::new(412);
    let partial_edge = EdgeId::new(410);
    let final_edge = EdgeId::new(411);
    let (source, source_value) = literal_fragment(
        source_fragment,
        FragmentSink::Stream { edge: partial_edge },
        false,
        fixture_constants,
    );

    let mut partial_builder = FragmentBuilder::new(partial_fragment);
    let partial_source = partial_builder.reserve_node_id().unwrap();
    let partial_value = partial_builder
        .add_value(
            ty(DataType::Int64, false),
            ValueOrigin::ExchangeImport {
                edge: partial_edge,
                source_value,
            },
        )
        .unwrap();
    let partial_distribution = Distribution::Hash {
        keys: Box::from([partial_value]),
        scheme: hash_scheme(81),
    };
    partial_builder
        .insert_node_unchecked(PhysicalNode {
            expressions: None,
            id: partial_source,
            inputs: Box::default(),
            required_inputs: Box::default(),
            output_properties: PhysicalProperties {
                distribution: partial_distribution.clone(),
                row_multiplicity: RowMultiplicity::SingleCopy,
                ordering: Box::default(),
            },
            output: OutputPort {
                node: partial_source,
                columns: Box::from([partial_value]),
            },
            kind: NodeKind::ExchangeSource {
                edge: partial_edge,
                imports: Box::from([(source_value, partial_value)]),
            },
        })
        .unwrap();
    let partial_topn = partial_builder.reserve_node_id().unwrap();
    let partial_order = partial_builder
        .define(
            partial_topn,
            ty(DataType::Int64, false),
            ExprKind::input(partial_value),
        )
        .unwrap();
    let partial_order = partial_builder.root_definition(
        partial_topn,
        partial_order,
        novarocks_type_contract::EvaluationDemand::Value,
        crate::RootScope::Port(0),
    );
    partial_builder
        .insert_node_unchecked(PhysicalNode {
            expressions: None,
            id: partial_topn,
            inputs: Box::from([partial_source]),
            required_inputs: Box::from([PhysicalProperties {
                distribution: partial_distribution.clone(),
                row_multiplicity: RowMultiplicity::SingleCopy,
                ordering: Box::default(),
            }]),
            output_properties: PhysicalProperties {
                distribution: partial_distribution.clone(),
                row_multiplicity: RowMultiplicity::SingleCopy,
                ordering: Box::from([ordering(partial_value, NullOrdering::Last)]),
            },
            output: OutputPort {
                node: partial_topn,
                columns: Box::from([partial_value]),
            },
            kind: NodeKind::TopN {
                reduction: crate::TopNReduction::Rows,
                order_by: Box::from([sort_expr(partial_order, NullOrdering::Last)]),
                limit: partial_limit,
                offset: partial_offset,
                phase: TopNPhase::Partial {
                    sequence: partial_sequence,
                },
            },
        })
        .unwrap();
    let partial = partial_builder
        .finish_fixture_definition(
            partial_topn,
            FragmentSink::Stream { edge: final_edge },
            dop(),
            crate::StagePlacementPolicy::Singleton,
        )
        .map_err(|error| error.to_string())?;

    let mut final_builder = FragmentBuilder::new(final_fragment);
    let final_source = final_builder.reserve_node_id().unwrap();
    let final_value = final_builder
        .add_value(
            ty(DataType::Int64, false),
            ValueOrigin::ExchangeImport {
                edge: final_edge,
                source_value: partial_value,
            },
        )
        .unwrap();
    final_builder
        .insert_node_unchecked(PhysicalNode {
            expressions: None,
            id: final_source,
            inputs: Box::default(),
            required_inputs: Box::default(),
            output_properties: PhysicalProperties {
                distribution: Distribution::Singleton,
                row_multiplicity: RowMultiplicity::SingleCopy,
                ordering: Box::default(),
            },
            output: OutputPort {
                node: final_source,
                columns: Box::from([final_value]),
            },
            kind: NodeKind::ExchangeSource {
                edge: final_edge,
                imports: Box::from([(partial_value, final_value)]),
            },
        })
        .unwrap();
    let final_topn = final_builder.reserve_node_id().unwrap();
    let final_order = final_builder
        .define(
            final_topn,
            ty(DataType::Int64, false),
            ExprKind::input(final_value),
        )
        .unwrap();
    let final_order = final_builder.root_definition(
        final_topn,
        final_order,
        novarocks_type_contract::EvaluationDemand::Value,
        crate::RootScope::Port(0),
    );
    final_builder
        .insert_node_unchecked(PhysicalNode {
            expressions: None,
            id: final_topn,
            inputs: Box::from([final_source]),
            required_inputs: Box::from([PhysicalProperties {
                distribution: Distribution::Singleton,
                row_multiplicity: RowMultiplicity::SingleCopy,
                ordering: Box::default(),
            }]),
            output_properties: PhysicalProperties {
                distribution: Distribution::Singleton,
                row_multiplicity: RowMultiplicity::SingleCopy,
                ordering: Box::from([ordering(final_value, NullOrdering::Last)]),
            },
            output: OutputPort {
                node: final_topn,
                columns: Box::from([final_value]),
            },
            kind: NodeKind::TopN {
                reduction: crate::TopNReduction::Rows,
                order_by: Box::from([sort_expr(final_order, NullOrdering::Last)]),
                limit: final_limit,
                offset: final_offset,
                phase: final_sequence
                    .map_or(TopNPhase::Single, |sequence| TopNPhase::Final { sequence }),
            },
        })
        .unwrap();
    let final_stage = final_builder
        .finish_fixture_definition(
            final_topn,
            FragmentSink::Noop,
            dop(),
            crate::StagePlacementPolicy::Singleton,
        )
        .map_err(|error| error.to_string())?;

    let mut plan = PlanBuilder::new(version());
    plan.add_fragment(source).unwrap();
    plan.add_fragment(partial).unwrap();
    plan.add_fragment(final_stage).unwrap();
    plan.add_edge(Edge {
        role: crate::OutputRole::Relational,
        delivery: crate::DeliveryRequirement::DemandDriven,
        id: partial_edge,
        kind: EdgeKind::Stream,
        source: EdgeSource {
            port: crate::FragmentOutputPort::Root,
            fragment: source_fragment,
            projection: Box::from([source_value]),
        },
        destination: EdgeDestination {
            fragment: partial_fragment,
            node: partial_source,
            receive_mapping: Box::from([(source_value, partial_value)]),
        },
        partitioning: EdgePartitioning {
            source: Distribution::Hash {
                keys: Box::from([source_value]),
                scheme: hash_scheme(81),
            },
            source_multiplicity: RowMultiplicity::SingleCopy,
            destination: partial_distribution,
            destination_multiplicity: RowMultiplicity::SingleCopy,
            routing_only: Box::default(),
        },
    })
    .unwrap();
    plan.add_edge(Edge {
        role: crate::OutputRole::Relational,
        delivery: crate::DeliveryRequirement::DemandDriven,
        id: final_edge,
        kind: EdgeKind::Stream,
        source: EdgeSource {
            port: crate::FragmentOutputPort::Root,
            fragment: partial_fragment,
            projection: Box::from([partial_value]),
        },
        destination: EdgeDestination {
            fragment: final_fragment,
            node: final_source,
            receive_mapping: Box::from([(partial_value, final_value)]),
        },
        partitioning: EdgePartitioning {
            source: Distribution::Singleton,
            source_multiplicity: RowMultiplicity::SingleCopy,
            destination: Distribution::Singleton,
            destination_multiplicity: RowMultiplicity::SingleCopy,
            routing_only: Box::default(),
        },
    })
    .unwrap();
    crate::tests::constant_fixture::publish_plan(plan, fixture_constants)
        .map_err(|error| error.to_string())
}

fn add_fixture_rows_topn(
    builder: &mut FragmentBuilder,
    input: NodeId,
    values: &[ValueId],
    limit: u64,
    phase: TopNPhase,
) -> NodeId {
    let node = builder.reserve_node_id().unwrap();
    let ordering = values
        .iter()
        .map(|value| {
            let definition = builder
                .define(node, ty(DataType::Int64, false), ExprKind::input(*value))
                .unwrap();
            let root = builder.root_definition(
                node,
                definition,
                novarocks_type_contract::EvaluationDemand::Value,
                crate::RootScope::Port(0),
            );
            sort_expr(root, NullOrdering::Last)
        })
        .collect();
    builder
        .add_top_n(node, input, ordering, limit, 0, phase)
        .unwrap();
    node
}

fn add_fixture_complete_grouping(
    builder: &mut FragmentBuilder,
    input: NodeId,
    keys: &[ValueId],
) -> NodeId {
    let node = builder.reserve_node_id().unwrap();
    let group_by = keys
        .iter()
        .map(|&key| {
            let definition = builder
                .define(node, ty(DataType::Int64, false), ExprKind::input(key))
                .unwrap();
            let root = builder.root_definition(
                node,
                definition,
                novarocks_type_contract::EvaluationDemand::Value,
                crate::RootScope::Port(0),
            );
            (root, key)
        })
        .collect();
    builder
        .insert_node_unchecked(PhysicalNode {
            expressions: None,
            id: node,
            inputs: Box::from([input]),
            required_inputs: Box::from([singleton()]),
            output_properties: singleton(),
            output: OutputPort {
                node,
                columns: keys.into(),
            },
            kind: NodeKind::Aggregate {
                group_by,
                calls: Box::default(),
                grouping: crate::AggregateGrouping::Complete,
            },
        })
        .unwrap();
    node
}

fn topn_grouped_rows_through_aliases(duplicate: bool) -> Result<PhysicalPlan, ValidationErrors> {
    let mut builder = FragmentBuilder::new(FragmentId::new(916));
    let mut constants = crate::tests::constant_fixture::ConstantFixture::new();
    let values = builder.reserve_node_id().unwrap();
    let value_type = ty(DataType::Int64, false);
    let keys = [0, 1].map(|output_ordinal| {
        builder
            .add_value(
                value_type.clone(),
                ValueOrigin::NodeOutput {
                    node: values,
                    output_ordinal,
                },
            )
            .unwrap()
    });
    // These (g0, g1) groups are distinct. When both aliases project g0, a
    // limit of two can retain only (1, 1) and discard the group (2, 2).
    let rows = [[1, 1], [1, 2], [2, 1]]
        .into_iter()
        .map(|row| {
            row.into_iter()
                .map(|value| {
                    let definition = builder
                        .define(
                            values,
                            value_type.clone(),
                            constants.i64(value, &value_type),
                        )
                        .unwrap();
                    builder.root_definition(
                        values,
                        definition,
                        novarocks_type_contract::EvaluationDemand::Value,
                        crate::RootScope::AllPorts,
                    )
                })
                .collect()
        })
        .collect();
    builder.add_values(values, rows, Box::from(keys)).unwrap();
    let complete = add_fixture_complete_grouping(&mut builder, values, &keys);
    let project = builder.reserve_node_id().unwrap();
    let projections = [keys[0], keys[usize::from(!duplicate)]].map(|input| {
        let definition = builder
            .define(project, value_type.clone(), ExprKind::input(input))
            .unwrap();
        let root = builder.root_definition(
            project,
            definition,
            novarocks_type_contract::EvaluationDemand::Value,
            crate::RootScope::Port(0),
        );
        let output = builder
            .add_value(
                value_type.clone(),
                ValueOrigin::Expr {
                    node: project,
                    root,
                },
            )
            .unwrap();
        (root, output)
    });
    let aliases = projections.map(|(_, output)| output);
    builder
        .add_project(
            project,
            complete,
            Box::from(projections),
            Box::from(aliases),
        )
        .unwrap();
    let sequence = TopNSequenceId::new(916);
    let partial = add_fixture_rows_topn(
        &mut builder,
        project,
        &aliases,
        2,
        TopNPhase::Partial { sequence },
    );
    let complete = add_fixture_complete_grouping(&mut builder, partial, &aliases);
    let final_node = add_fixture_rows_topn(
        &mut builder,
        complete,
        &aliases,
        2,
        TopNPhase::Final { sequence },
    );
    let fragment = builder.finish_fixture_definition(
        final_node,
        FragmentSink::Noop,
        dop(),
        crate::StagePlacementPolicy::Singleton,
    )?;
    let mut plan = PlanBuilder::new(version());
    plan.add_fragment(fragment).unwrap();
    crate::tests::constant_fixture::publish_plan(plan, &constants)
}

#[test]
fn topn_grouped_rows_requires_every_complete_key_after_project_aliases() {
    let exact = topn_grouped_rows_through_aliases(false).unwrap();
    crate::validate_plan(&exact).unwrap();
    let missing = topn_grouped_rows_through_aliases(true).unwrap_err();
    assert_eq!(missing.errors().len(), 1, "{missing}");
    assert_eq!(
        missing.errors()[0].message(),
        "TopN partial paths do not reduce exactly into their matching final"
    );
}

#[derive(Clone, Copy)]
enum TopNFixtureMappings {
    Identical,
    IndependentSwaps,
    IndependentSwapsAfterFirst,
}

fn topn_reconverging_orderings(
    layers: usize,
    mappings: TopNFixtureMappings,
    lower_limit: Option<u64>,
) -> Result<PhysicalPlan, ValidationErrors> {
    let singleton = singleton();
    let sequence = TopNSequenceId::new(912);
    let mut builder = FragmentBuilder::new(FragmentId::new(912));
    let mut input = builder.reserve_node_id().unwrap();
    let mut values = (0..2 * layers)
        .map(|ordinal| {
            builder
                .add_value(
                    ty(DataType::Int64, false),
                    ValueOrigin::NodeOutput {
                        node: input,
                        output_ordinal: u32::try_from(ordinal).unwrap(),
                    },
                )
                .unwrap()
        })
        .collect::<Box<[_]>>();
    builder
        .add_values(input, Box::default(), values.clone())
        .unwrap();
    if let Some(limit) = lower_limit {
        input = add_fixture_rows_topn(
            &mut builder,
            input,
            &values,
            limit,
            TopNPhase::Partial { sequence },
        );
    }
    for layer in 0..layers {
        let node = builder.reserve_node_id().unwrap();
        let outputs = (0..values.len())
            .map(|ordinal| {
                builder
                    .add_value(
                        ty(DataType::Int64, false),
                        ValueOrigin::NodeOutput {
                            node,
                            output_ordinal: u32::try_from(ordinal).unwrap(),
                        },
                    )
                    .unwrap()
            })
            .collect::<Box<[_]>>();
        let mut permuted = values.clone();
        if matches!(mappings, TopNFixtureMappings::IndependentSwaps)
            || layer > 0 && matches!(mappings, TopNFixtureMappings::IndependentSwapsAfterFirst)
        {
            permuted.swap(2 * layer, 2 * layer + 1);
        }
        builder
            .insert_node_unchecked(PhysicalNode {
                expressions: None,
                id: node,
                inputs: Box::from([input, input]),
                required_inputs: Box::from([singleton.clone(), singleton.clone()]),
                output_properties: singleton.clone(),
                output: OutputPort {
                    node,
                    columns: outputs.clone(),
                },
                kind: NodeKind::SetOp {
                    kind: SetOperationKind::UnionAll,
                    input_mappings: Box::from([permuted, values]),
                },
            })
            .unwrap();
        input = node;
        values = outputs;
    }
    for phase in [
        TopNPhase::Partial { sequence },
        TopNPhase::Final { sequence },
    ] {
        input = add_fixture_rows_topn(&mut builder, input, &values, 10, phase);
    }
    let fragment = builder.finish_fixture_definition(
        input,
        FragmentSink::Noop,
        dop(),
        crate::StagePlacementPolicy::Singleton,
    )?;
    let mut plan = PlanBuilder::new(version());
    plan.add_fragment(fragment).unwrap();
    plan.finish()
}

#[test]
fn topn_reduction_stops_at_a_discharged_ordinary_partial() {
    for layers in [2, 4, 6, 16] {
        // At 16 layers the input DAG describes 65,536 distinct keys of width
        // 32. The trace below the terminal partial is irrelevant in both the
        // independent permutation and repeated mapping cases.
        topn_reconverging_orderings(layers, TopNFixtureMappings::IndependentSwaps, None).unwrap();
        topn_reconverging_orderings(
            layers,
            TopNFixtureMappings::IndependentSwapsAfterFirst,
            None,
        )
        .unwrap();
    }
}

#[test]
fn topn_reduction_keeps_proving_a_lower_declared_partial() {
    topn_reconverging_orderings(16, TopNFixtureMappings::Identical, Some(10)).unwrap();

    // A correct route cannot hide a conflicting relevant input. Identical
    // reconvergence cannot cover a member with the wrong row budget.
    for (layers, mappings, limit) in [
        (2, TopNFixtureMappings::IndependentSwaps, 10),
        (2, TopNFixtureMappings::IndependentSwapsAfterFirst, 10),
        (16, TopNFixtureMappings::IndependentSwaps, 10),
        (2, TopNFixtureMappings::Identical, 9),
    ] {
        let error = topn_reconverging_orderings(layers, mappings, Some(limit)).unwrap_err();
        assert!(
            error
                .to_string()
                .contains("TopN partial paths do not reduce exactly"),
            "{error}"
        );
    }
}

#[derive(Clone, Copy)]
enum TopNFixtureBranch {
    UnrelatedLimitDiamond,
    RelevantUnmappedLimit,
    SplitKey,
    OmittedMember,
}

fn topn_with_side_branch(branch: TopNFixtureBranch) -> Result<PhysicalPlan, ValidationErrors> {
    let sequence = TopNSequenceId::new(913);
    let phase = TopNPhase::Partial { sequence };
    let mut builder = FragmentBuilder::new(FragmentId::new(913));
    let add_output = |builder: &mut FragmentBuilder, node, width| -> Box<[ValueId]> {
        (0..width)
            .map(|output_ordinal| {
                builder
                    .add_value(
                        ty(DataType::Int64, false),
                        ValueOrigin::NodeOutput {
                            node,
                            output_ordinal,
                        },
                    )
                    .unwrap()
            })
            .collect()
    };
    let add_values = |builder: &mut FragmentBuilder, width| {
        let node = builder.reserve_node_id().unwrap();
        let values = add_output(builder, node, width);
        builder
            .add_values(node, Box::default(), values.clone())
            .unwrap();
        (node, values)
    };
    let add_union =
        |builder: &mut FragmentBuilder, inputs: [NodeId; 2], mappings: [Box<[ValueId]>; 2]| {
            let node = builder.reserve_node_id().unwrap();
            let outputs = add_output(builder, node, 2);
            builder
                .insert_node_unchecked(PhysicalNode {
                    expressions: None,
                    id: node,
                    inputs: Box::new(inputs),
                    required_inputs: Box::from([singleton(), singleton()]),
                    output_properties: singleton(),
                    output: OutputPort {
                        node,
                        columns: outputs.clone(),
                    },
                    kind: NodeKind::SetOp {
                        kind: SetOperationKind::UnionAll,
                        input_mappings: Box::new(mappings),
                    },
                })
                .unwrap();
            (node, outputs)
        };
    let add_limit = |builder: &mut FragmentBuilder, source| {
        let limit = builder.reserve_node_id().unwrap();
        builder.add_limit(limit, source, Some(7), 0).unwrap();
        limit
    };
    let (values_node, values) = add_values(&mut builder, 4);
    let key = [values[0], values[3]];
    let lower_input = if matches!(branch, TopNFixtureBranch::UnrelatedLimitDiamond) {
        add_fixture_rows_topn(&mut builder, values_node, &key, 10, phase)
    } else {
        values_node
    };
    let lower = add_fixture_rows_topn(&mut builder, lower_input, &key, 10, phase);
    let (side, side_key, main, main_key) = match branch {
        TopNFixtureBranch::UnrelatedLimitDiamond => {
            let (side, side_values) = add_values(&mut builder, 2);
            let limit = add_limit(&mut builder, side);
            let (diamond, outputs) = add_union(
                &mut builder,
                [limit, limit],
                [side_values.clone(), side_values],
            );
            (diamond, outputs, lower, Box::from(key))
        }
        TopNFixtureBranch::RelevantUnmappedLimit => {
            let limit = add_limit(&mut builder, lower);
            let (diamond, outputs) = add_union(
                &mut builder,
                [limit, limit],
                [Box::from(key), Box::from(key)],
            );
            (diamond, outputs, lower, Box::from(key))
        }
        TopNFixtureBranch::SplitKey => (
            lower,
            Box::from([values[0], values[2]]),
            lower,
            Box::from([values[1], values[3]]),
        ),
        TopNFixtureBranch::OmittedMember => {
            // Another branch is consumed by the root below, without passing
            // through the Final that claims coverage of this sequence.
            (values_node, Box::from(key), values_node, Box::from(key))
        }
    };
    let (union, outputs) = add_union(&mut builder, [side, main], [side_key, main_key]);
    let upper = add_fixture_rows_topn(&mut builder, union, &outputs, 10, phase);
    let final_node = add_fixture_rows_topn(
        &mut builder,
        upper,
        &outputs,
        10,
        TopNPhase::Final { sequence },
    );
    let root = if matches!(branch, TopNFixtureBranch::OmittedMember) {
        add_union(&mut builder, [final_node, lower], [outputs, Box::from(key)]).0
    } else {
        final_node
    };
    let fragment = builder.finish_fixture_definition(
        root,
        FragmentSink::Noop,
        dop(),
        crate::StagePlacementPolicy::Singleton,
    )?;
    let mut plan = PlanBuilder::new(version());
    plan.add_fragment(fragment).unwrap();
    plan.finish()
}

#[test]
fn topn_reduction_requires_each_related_input_to_map_the_complete_key() {
    topn_with_side_branch(TopNFixtureBranch::UnrelatedLimitDiamond).unwrap();
    for branch in [
        TopNFixtureBranch::RelevantUnmappedLimit,
        TopNFixtureBranch::SplitKey,
        TopNFixtureBranch::OmittedMember,
    ] {
        let error = topn_with_side_branch(branch).unwrap_err();
        assert!(
            error
                .to_string()
                .contains("TopN partial paths do not reduce exactly"),
            "{error}",
        );
    }
}

#[test]
fn topn_reduction_ordinary_single_and_multilevel_paths_do_not_spend_grouped_fuel() {
    let mut fixture_constants = crate::tests::constant_fixture::ConstantFixture::new();
    let sequence = TopNSequenceId::new(1);
    let split = finish_topn_reduction(
        sequence,
        Some(sequence),
        15,
        0,
        10,
        5,
        &mut fixture_constants,
    )
    .unwrap();
    let multilevel =
        topn_reconverging_orderings(4, TopNFixtureMappings::Identical, Some(10)).unwrap();
    let limits = PlanLimits {
        plan_semantic_trace_work: 1,
        ..PlanLimits::FROZEN
    };
    for plan in [&split, &multilevel] {
        validate_plan_with_limits(plan, limits).unwrap();
    }
}

#[test]
fn topn_reduction_keeps_original_control_at_the_last_proof_items() {
    use novarocks_type_contract::owned_resources::layout::LayoutResourceError;
    use novarocks_type_contract::{
        CompileCheckpoints, CompileControlError, CompilePhase, PureCompileControl,
    };
    use std::sync::Mutex;

    struct Control {
        calls: Mutex<Vec<u32>>,
        refusal: Option<(usize, CompileControlError)>,
    }

    impl PureCompileControl for Control {
        fn checkpoint(&self, phase: CompilePhase, units: u32) -> Result<(), CompileControlError> {
            assert_eq!(phase, CompilePhase::Validate);
            let mut calls = self.calls.lock().unwrap();
            let ordinal = calls.len();
            calls.push(units);
            if let Some((at, cause)) = &self.refusal
                && *at == ordinal
            {
                return Err(cause.clone());
            }
            Ok(())
        }
    }

    let plan = topn_reconverging_orderings(4, TopNFixtureMappings::Identical, Some(10)).unwrap();
    let run = |control: &Control| {
        let mut work = CompileCheckpoints::try_new(control, CompilePhase::Validate)?;
        let mut errors = crate::validation::ValidationContext::new();
        crate::validation::validate_topn_reductions_in(&plan, &mut errors, &mut work)?;
        assert!(errors.is_empty());
        Ok::<_, CompileControlError>(())
    };
    let witness = Control {
        calls: Mutex::default(),
        refusal: None,
    };
    run(&witness).unwrap();
    let last_nonempty = witness
        .calls
        .into_inner()
        .unwrap()
        .iter()
        .rposition(|units| *units != 0)
        .unwrap();
    assert!(last_nonempty > 3);
    for cause in [
        CompileControlError::Cancelled,
        CompileControlError::DeadlineExceeded,
        CompileControlError::from_domain(LayoutResourceError::SourceModel),
    ] {
        let control = Control {
            calls: Mutex::default(),
            refusal: Some((last_nonempty, cause.clone())),
        };
        assert_eq!(run(&control).unwrap_err(), cause);
        assert_eq!(control.calls.into_inner().unwrap().len(), last_nonempty + 1);
        run(&Control {
            calls: Mutex::default(),
            refusal: None,
        })
        .unwrap();
    }
}

fn window_function() -> BoundFunction {
    BoundFunction {
        legacy_metadata: Some(crate::LegacyBindingMetadata {
            semantic_parameters: Box::default(),
            volatility: FunctionVolatility::Immutable,
            argument_evaluation: FunctionArgumentEvaluation::Eager,
            failure_behavior: FunctionFailureBehavior::Propagate,
            intrinsic_row_error:
                novarocks_type_contract::FunctionIntrinsicRowError::NotRowEvaluated,
        }),
        function_id: FunctionId::try_new("builtin/row_number/v1").unwrap(),
        overload: FunctionOverloadId::try_new("row-number-empty").unwrap(),
        kind: FunctionKind::Window,
        argument_types: novarocks_type_contract::TypedFactSlice::from_pure_boxed(Box::default()),
        result_type: ty(DataType::Int64, false),
    }
}

#[derive(Clone, Copy)]
enum WindowFixtureLayout {
    Exact,
    MissingOrdering,
    StrongerOrdering,
    HashKeySubset,
    Singleton,
}

fn finish_window(
    build_frame: impl FnOnce(&mut crate::tests::constant_fixture::ConstantFixture) -> WindowFrame,
    layout: WindowFixtureLayout,
) -> Result<(Fragment, ConstantPools), ValidationErrors> {
    let mut fixture_constants = crate::tests::constant_fixture::ConstantFixture::new();
    let mut builder = FragmentBuilder::new(FragmentId::new(403));
    let distribution_kind = match layout {
        WindowFixtureLayout::Singleton => SourceDistribution::Singleton,
        WindowFixtureLayout::Exact
        | WindowFixtureLayout::MissingOrdering
        | WindowFixtureLayout::StrongerOrdering
        | WindowFixtureLayout::HashKeySubset => SourceDistribution::Hash(73),
    };
    // Complete the real pending-call construction from a valid ordered
    // source; inject only MissingOrdering's original fault at the full gate.
    let child_is_ordered = true;
    let (source, key, order, _) =
        append_exchange_source(&mut builder, 403, distribution_kind, child_is_ordered);
    let node = builder.reserve_node_id().unwrap();
    let partition_expression = builder
        .define(node, ty(DataType::Int64, false), ExprKind::input(key))
        .unwrap();
    let partition_expression = builder.root_definition(
        node,
        partition_expression,
        novarocks_type_contract::EvaluationDemand::Value,
        crate::RootScope::Port(0),
    );
    let order_expression = (!matches!(layout, WindowFixtureLayout::StrongerOrdering)).then(|| {
        let definition = builder
            .define(node, ty(DataType::Int64, false), ExprKind::input(order))
            .unwrap();
        builder.root_definition(
            node,
            definition,
            novarocks_type_contract::EvaluationDemand::Value,
            crate::RootScope::Port(0),
        )
    });
    let frame = build_frame(&mut fixture_constants);
    let output = builder
        .add_value(
            ty(DataType::Int64, false),
            ValueOrigin::NodeOutput {
                node,
                output_ordinal: 2,
            },
        )
        .unwrap();
    let output_columns = vec![key, order, output];
    let calls = Box::from([crate::WindowCallSpec {
        binding: window_function(),
        distinct: false,
        arguments: Box::default(),
        order_by: Box::default(),
        frame: Some(frame),
        ignore_nulls: false,
        aggregate_binding: None,
        output,
    }]);
    let partition_by = if matches!(layout, WindowFixtureLayout::HashKeySubset) {
        Box::from([
            sort_expr(partition_expression, NullOrdering::First),
            sort_expr(order_expression.unwrap(), NullOrdering::Last),
        ])
    } else {
        Box::from([sort_expr(partition_expression, NullOrdering::First)])
    };
    let order_by = if matches!(
        layout,
        WindowFixtureLayout::StrongerOrdering | WindowFixtureLayout::HashKeySubset
    ) {
        Box::default()
    } else {
        Box::from([sort_expr(order_expression.unwrap(), NullOrdering::Last)])
    };
    let input_properties = PhysicalProperties {
        distribution: distribution(distribution_kind, key),
        row_multiplicity: RowMultiplicity::SingleCopy,
        ordering: if child_is_ordered {
            Box::from([
                ordering(key, NullOrdering::First),
                ordering(order, NullOrdering::Last),
            ])
        } else {
            Box::default()
        },
    };
    let required_properties = PhysicalProperties {
        distribution: input_properties.distribution.clone(),
        row_multiplicity: RowMultiplicity::SingleCopy,
        ordering: if matches!(layout, WindowFixtureLayout::StrongerOrdering) {
            Box::from([ordering(key, NullOrdering::First)])
        } else {
            Box::from([
                ordering(key, NullOrdering::First),
                ordering(order, NullOrdering::Last),
            ])
        },
    };
    builder
        .insert_node_unchecked(PhysicalNode {
            expressions: None,
            id: node,
            inputs: Box::from([source]),
            required_inputs: Box::from([required_properties]),
            output_properties: input_properties,
            output: OutputPort {
                node,
                columns: output_columns.into_boxed_slice(),
            },
            kind: NodeKind::Window(WindowSpec {
                partition_by,
                order_by,
                calls,
            }),
        })
        .unwrap();
    crate::tests::unit_fixture::seal_pure_unit(&mut builder, node);
    let fragment = builder
        .finish_structure(
            node,
            FragmentSink::Noop,
            dop(),
            PlanLimits::FROZEN,
            &WindowConstantControl,
            crate::StagePlacementPolicy::Singleton,
        )
        .map_err(|error| match error {
            crate::FragmentStructureError::Structure(errors) => errors,
            other => panic!("fixed window structure fixture failed: {other}"),
        })?;
    let fragment = super::original_call_requests::with_original_relational_requests(
        fragment,
        &WindowConstantControl,
    );
    use novarocks_type_contract::{
        ArgumentControl, CallEffects, CallProofScope, FunctionInstanceState, FunctionNullBehavior,
        ObservableEffects, RelationCallId, RelationEffectContext,
    };
    let context = RelationEffectContext::call(RelationCallId::new(0));
    let mut fragment = fragment
        .with_calls_observed(
            vec![crate::FrozenPhysicalCall {
                site: crate::PhysicalCallSite::Window { node, call: 0 },
                context,
                materialized_writer_input: None,
                decimal_overflow_policy: novarocks_type_contract::DecimalOverflowPolicy::OutputNull,
                effects: CallEffects {
                    value_stability: FunctionVolatility::Immutable,
                    own_row_error: FunctionIntrinsicRowError::NotRowEvaluated,
                    failure_behavior: FunctionFailureBehavior::Propagate,
                    null_behavior: FunctionNullBehavior::CalledOnNull,
                    argument_control: ArgumentControl::Window,
                    instance_state: FunctionInstanceState::WindowPartition,
                    observable_effects: ObservableEffects::NONE,
                    environment: Box::default(),
                    proof_scope: CallProofScope::Relation(context.identity),
                },
            }],
            &WindowConstantControl,
        )
        .expect("fixture authored its exact Window relation claim");
    if matches!(layout, WindowFixtureLayout::MissingOrdering) {
        let mut parts = fragment.into_parts();
        parts
            .nodes
            .get_mut(&source)
            .unwrap()
            .output_properties
            .ordering = Box::default();
        parts
            .nodes
            .get_mut(&node)
            .unwrap()
            .output_properties
            .ordering = Box::default();
        fragment = parts.into();
    }
    crate::validate_fragment_definition(&fragment)?;
    let pools = fixture_constants.into_pools();
    if let Err(error) = crate::constants::validate_fragment_constants_observed(
        &fragment,
        &pools,
        true,
        &WindowConstantControl,
    ) {
        let mut errors = crate::validation::ValidationContext::new();
        errors.push(ValidationError::new("window.constants", error.to_string()));
        return Err(ValidationErrors::from_collector(errors));
    }
    Ok((fragment, pools))
}
struct WindowConstantControl;
impl novarocks_type_contract::PureCompileControl for WindowConstantControl {
    fn checkpoint(
        &self,
        _: novarocks_type_contract::CompilePhase,
        _: u32,
    ) -> Result<(), novarocks_type_contract::CompileControlError> {
        Ok(())
    }
}

fn finish_assertion(
    distribution_kind: SourceDistribution,
    assertion: impl FnOnce(ValueId, ValueId) -> RowCountAssertionSpec,
) -> Result<Fragment, ValidationErrors> {
    let mut builder = FragmentBuilder::new(FragmentId::new(404));
    let (source, key, order, properties) =
        append_exchange_source(&mut builder, 404, distribution_kind, false);
    let node = builder.reserve_node_id().unwrap();
    builder
        .insert_node_unchecked(PhysicalNode {
            expressions: None,
            id: node,
            inputs: Box::from([source]),
            required_inputs: Box::from([properties.clone()]),
            output_properties: properties,
            output: OutputPort {
                node,
                columns: Box::from([key, order]),
            },
            kind: NodeKind::AssertOneRow(assertion(key, order)),
        })
        .unwrap();
    builder.finish_fixture_definition(
        node,
        FragmentSink::Noop,
        dop(),
        crate::StagePlacementPolicy::Singleton,
    )
}

fn contains_error<T: std::fmt::Debug>(result: Result<T, ValidationErrors>, expected: &str) -> bool {
    result
        .expect_err("fixture must be rejected")
        .to_string()
        .contains(expected)
}

#[test]
fn sort_modes_close_global_analytic_and_partition_topn_contracts() {
    finish_sort(SourceDistribution::Singleton, SortFixtureMode::Global).unwrap();
    finish_sort(SourceDistribution::Hash(71), SortFixtureMode::Analytic).unwrap();
    finish_sort(
        SourceDistribution::Hash(72),
        SortFixtureMode::PartitionTopN(10),
    )
    .unwrap();
    assert!(contains_error(
        finish_sort(SourceDistribution::Hash(71), SortFixtureMode::Global),
        "sort mode lacks its exact input and output distribution contract"
    ));
    assert!(contains_error(
        finish_sort(
            SourceDistribution::Hash(72),
            SortFixtureMode::PartitionTopN(0),
        ),
        "partition TopN sort requires a non-zero limit"
    ));
}

#[test]
fn topn_phase_contract_separates_global_and_partial_completion() {
    let mut fixture_constants = crate::tests::constant_fixture::ConstantFixture::new();
    finish_topn(SourceDistribution::Singleton, TopNPhase::Single).unwrap();
    let sequence = TopNSequenceId::new(1);
    finish_topn_reduction(
        sequence,
        Some(sequence),
        15,
        0,
        10,
        5,
        &mut fixture_constants,
    )
    .unwrap();

    assert!(contains_error(
        finish_topn(SourceDistribution::Hash(74), TopNPhase::Final { sequence }),
        "TopN phase lacks its exact distribution contract"
    ));
    finish_topn(
        SourceDistribution::Singleton,
        TopNPhase::Partial { sequence },
    )
    .unwrap();

    let orphan =
        finish_topn_reduction(sequence, None, 10, 0, 10, 0, &mut fixture_constants).unwrap_err();
    assert!(orphan.contains("TopN sequence must have exactly one final node"));

    let mismatch = finish_topn_reduction(
        sequence,
        Some(TopNSequenceId::new(2)),
        10,
        0,
        10,
        0,
        &mut fixture_constants,
    )
    .unwrap_err();
    assert!(mismatch.contains("TopN sequence must have exactly one final node"));

    let partial_offset = finish_topn_reduction(
        sequence,
        Some(sequence),
        15,
        1,
        10,
        5,
        &mut fixture_constants,
    )
    .unwrap_err();
    assert!(
        partial_offset.contains("partial TopN cannot apply an offset before global completion")
    );

    let undersized_partial = finish_topn_reduction(
        sequence,
        Some(sequence),
        10,
        0,
        10,
        5,
        &mut fixture_constants,
    )
    .unwrap_err();
    assert!(
        undersized_partial
            .contains("TopN partial paths do not reduce exactly into their matching final")
    );
}

#[test]
fn window_owns_one_partition_order_and_preserves_frame_exclusion() {
    let frame = WindowFrame {
        units: WindowFrameUnits::Groups,
        start: WindowBound::CurrentRow,
        end: WindowBound::UnboundedFollowing,
        exclusion: WindowFrameExclusion::Ties,
    };
    let (fragment, _pools) = finish_window(|_| frame, WindowFixtureLayout::Exact).unwrap();
    let NodeKind::Window(spec) = &fragment.nodes()[&fragment.root()].kind else {
        panic!("expected window root");
    };
    let frame = spec.calls[0].frame.as_ref().expect("window frame");
    assert_eq!(frame.exclusion, WindowFrameExclusion::Ties);

    assert!(contains_error(
        finish_window(
            |_| WindowFrame {
                units: WindowFrameUnits::Rows,
                start: WindowBound::CurrentRow,
                end: WindowBound::UnboundedFollowing,
                exclusion: WindowFrameExclusion::NoOthers,
            },
            WindowFixtureLayout::MissingOrdering,
        ),
        "window child and output properties differ from its exact partition ordering"
    ));
    assert!(contains_error(
        finish_window(
            |_| WindowFrame {
                units: WindowFrameUnits::Range,
                start: WindowBound::UnboundedFollowing,
                end: WindowBound::UnboundedFollowing,
                exclusion: WindowFrameExclusion::Group,
            },
            WindowFixtureLayout::Exact,
        ),
        "window frame start follows its end"
    ));

    for (start_offset, end_offset, preceding) in [(5, 10, true), (10, 5, false)] {
        let result = finish_window(
            |fixture_constants| {
                let ExprKind::Constant(start) =
                    fixture_constants.u64(start_offset, &ty(DataType::UInt64, false))
                else {
                    unreachable!("checked constant fixture returns its exact reference")
                };
                let ExprKind::Constant(end) =
                    fixture_constants.u64(end_offset, &ty(DataType::UInt64, false))
                else {
                    unreachable!("checked constant fixture returns its exact reference")
                };
                if preceding {
                    WindowFrame {
                        units: WindowFrameUnits::Rows,
                        start: WindowBound::Preceding(start),
                        end: WindowBound::Preceding(end),
                        exclusion: WindowFrameExclusion::NoOthers,
                    }
                } else {
                    WindowFrame {
                        units: WindowFrameUnits::Rows,
                        start: WindowBound::Following(start),
                        end: WindowBound::Following(end),
                        exclusion: WindowFrameExclusion::NoOthers,
                    }
                }
            },
            WindowFixtureLayout::Exact,
        );
        assert!(contains_error(
            result,
            "window frame start follows its end after comparing exact constant offsets"
        ));
    }

    assert!(contains_error(
        finish_window(
            |fixture_constants| {
                let ExprKind::Constant(offset) =
                    fixture_constants.i64(1, &ty(DataType::Int64, false))
                else {
                    unreachable!("checked constant fixture returns its exact reference")
                };
                WindowFrame {
                    units: WindowFrameUnits::Range,
                    start: WindowBound::Preceding(offset),
                    end: WindowBound::CurrentRow,
                    exclusion: WindowFrameExclusion::NoOthers,
                }
            },
            WindowFixtureLayout::Exact,
        ),
        "RANGE window offsets require typed order-key arithmetic not represented by contract revision 1"
    ));
}

#[test]
fn window_accepts_singleton_coarser_hash_and_stronger_ordering() {
    let frame = |_: &mut crate::tests::constant_fixture::ConstantFixture| WindowFrame {
        units: WindowFrameUnits::Rows,
        start: WindowBound::UnboundedPreceding,
        end: WindowBound::CurrentRow,
        exclusion: WindowFrameExclusion::NoOthers,
    };
    finish_window(frame, WindowFixtureLayout::Singleton).unwrap();
    finish_window(frame, WindowFixtureLayout::HashKeySubset).unwrap();
    finish_window(frame, WindowFixtureLayout::StrongerOrdering).unwrap();
}

#[test]
fn assertion_modes_require_global_or_colocated_distribution() {
    finish_assertion(SourceDistribution::Singleton, |_, _| {
        RowCountAssertionSpec::Global {
            subject: "scalar subquery".into(),
            desired_rows: 1,
            comparison: RowCountAssertion::Le,
        }
    })
    .unwrap();
    finish_assertion(SourceDistribution::Hash(75), |key, _| {
        RowCountAssertionSpec::PerKeyAtMostOne {
            declared_violation: None,
            applicability: crate::AssertionApplicability::AllRows,
            keys: Box::from([key]),
            labels: Box::from([Box::<str>::from("account_id")]),
            message: "duplicate mutation match".into(),
        }
    })
    .unwrap();

    finish_assertion(SourceDistribution::Singleton, |key, _| {
        RowCountAssertionSpec::PerKeyAtMostOne {
            declared_violation: None,
            applicability: crate::AssertionApplicability::AllRows,
            keys: Box::from([key]),
            labels: Box::from([Box::<str>::from("account_id")]),
            message: "duplicate mutation match".into(),
        }
    })
    .unwrap();
    finish_assertion(SourceDistribution::Hash(75), |key, order| {
        RowCountAssertionSpec::PerKeyAtMostOne {
            declared_violation: None,
            applicability: crate::AssertionApplicability::AllRows,
            keys: Box::from([key, order]),
            labels: Box::from([Box::<str>::from("account_id"), Box::<str>::from("event_id")]),
            message: "duplicate mutation match".into(),
        }
    })
    .unwrap();
    assert!(contains_error(
        finish_assertion(SourceDistribution::Hash(75), |_, _| {
            RowCountAssertionSpec::Global {
                subject: "scalar subquery".into(),
                desired_rows: 1,
                comparison: RowCountAssertion::Le,
            }
        }),
        "row-count assertion lacks its exact distribution contract"
    ));
    assert!(contains_error(
        finish_assertion(SourceDistribution::Hash(75), |_, _| {
            RowCountAssertionSpec::PerKeyAtMostOne {
                declared_violation: None,
                applicability: crate::AssertionApplicability::AllRows,
                keys: Box::default(),
                labels: Box::default(),
                message: "duplicate mutation match".into(),
            }
        }),
        "matching non-empty keys and labels"
    ));
}

#[test]
fn table_function_preserves_ordering_prefix_and_drops_volatile_broadcast() {
    let fragment = finish_table_function(SourceDistribution::Hash(76), false, false);
    let node = fragment.root();
    let key = fragment.nodes()[&node].output.columns[0];
    assert_eq!(
        fragment.nodes()[&node].output_properties.ordering.as_ref(),
        &[ordering(key, NullOrdering::First)]
    );

    let fragment = finish_table_function(SourceDistribution::Broadcast, false, true);
    assert_eq!(
        fragment.nodes()[&fragment.root()].output_properties,
        PhysicalProperties {
            distribution: Distribution::Unconstrained,
            row_multiplicity: RowMultiplicity::Replicated,
            ordering: Box::default(),
        }
    );

    let error = finish_table_function_with_sink(
        SourceDistribution::Broadcast,
        false,
        true,
        FragmentSink::Result,
    )
    .unwrap_err()
    .to_string();
    assert!(error.contains("result sink requires single-copy row ownership"));
}

fn finish_table_function(
    distribution_kind: SourceDistribution,
    passthrough_order: bool,
    volatile: bool,
) -> Fragment {
    finish_table_function_with_sink(
        distribution_kind,
        passthrough_order,
        volatile,
        FragmentSink::Noop,
    )
    .unwrap()
}

fn finish_table_function_with_sink(
    distribution_kind: SourceDistribution,
    passthrough_order: bool,
    volatile: bool,
    sink: FragmentSink,
) -> Result<Fragment, ValidationErrors> {
    let mut builder = FragmentBuilder::new(FragmentId::new(405));
    let source_ordered = matches!(distribution_kind, SourceDistribution::Hash(_));
    let (source, key, order, properties) =
        append_exchange_source(&mut builder, 405, distribution_kind, source_ordered);
    let node = builder.reserve_node_id().unwrap();
    let output_ordinal = if passthrough_order { 2 } else { 1 };
    let result = builder
        .add_value(
            ty(DataType::Int64, false),
            ValueOrigin::NodeOutput {
                node,
                output_ordinal,
            },
        )
        .unwrap();
    let outputs: Box<[TableFunctionOutput]> = if passthrough_order {
        Box::from([
            TableFunctionOutput::PassThrough(key),
            TableFunctionOutput::PassThrough(order),
            TableFunctionOutput::FunctionResult {
                result_ordinal: 0,
                value: result,
            },
        ])
    } else {
        Box::from([
            TableFunctionOutput::PassThrough(key),
            TableFunctionOutput::FunctionResult {
                result_ordinal: 0,
                value: result,
            },
        ])
    };
    let output_properties = match distribution_kind {
        SourceDistribution::Hash(_) => PhysicalProperties {
            distribution: properties.distribution.clone(),
            row_multiplicity: RowMultiplicity::SingleCopy,
            ordering: Box::from([ordering(key, NullOrdering::First)]),
        },
        SourceDistribution::Broadcast if volatile => PhysicalProperties {
            distribution: Distribution::Unconstrained,
            row_multiplicity: RowMultiplicity::Replicated,
            ordering: Box::default(),
        },
        SourceDistribution::Broadcast | SourceDistribution::Singleton => properties.clone(),
    };
    builder
        .insert_node_unchecked(PhysicalNode {
            expressions: None,
            id: node,
            inputs: Box::from([source]),
            required_inputs: Box::from([properties]),
            output_properties,
            output: OutputPort {
                node,
                columns: outputs.iter().map(|output| output.value()).collect(),
            },
            kind: NodeKind::TableFunction {
                function: BoundTableFunction {
                    legacy_metadata: Some(crate::LegacyBindingMetadata {
                        semantic_parameters: Box::default(),
                        volatility: if volatile {
                            FunctionVolatility::Volatile
                        } else {
                            FunctionVolatility::Immutable
                        },
                        argument_evaluation: FunctionArgumentEvaluation::Eager,
                        failure_behavior: FunctionFailureBehavior::Propagate,
                        intrinsic_row_error:
                            novarocks_type_contract::FunctionIntrinsicRowError::NoRowError,
                    }),
                    function_id: FunctionId::try_new("builtin/generate_one/v1").unwrap(),
                    overload: FunctionOverloadId::try_new("empty-to-i64").unwrap(),
                    argument_types: novarocks_type_contract::TypedFactSlice::from_pure_boxed(
                        Box::default(),
                    ),
                    result_types: novarocks_type_contract::TypedFactSlice::from_pure_boxed(
                        Box::from([ty(DataType::Int64, false)]),
                    ),
                },
                arguments: Box::default(),
                outputs,
                left_outer: false,
            },
        })
        .unwrap();
    let fragment = builder.finish_fixture_structure(
        node,
        sink,
        dop(),
        crate::StagePlacementPolicy::Singleton,
    )?;
    let fragment = super::original_call_requests::with_original_relational_requests(
        fragment,
        &WindowConstantControl,
    );
    use novarocks_type_contract::{
        ArgumentControl, CallEffects, CallProofScope, FunctionInstanceState, FunctionNullBehavior,
        ObservableEffects, RelationCallId, RelationEffectContext,
    };
    let context = RelationEffectContext::call(RelationCallId::new(0));
    // The fixed fixture's input, not binding metadata inspection, authors FX.
    let effects = CallEffects {
        value_stability: if volatile {
            FunctionVolatility::Volatile
        } else {
            FunctionVolatility::Immutable
        },
        own_row_error: FunctionIntrinsicRowError::NoRowError,
        failure_behavior: FunctionFailureBehavior::Propagate,
        null_behavior: FunctionNullBehavior::CalledOnNull,
        argument_control: ArgumentControl::Table,
        instance_state: FunctionInstanceState::TableInstance,
        observable_effects: ObservableEffects::NONE,
        environment: Box::default(),
        proof_scope: CallProofScope::Relation(context.identity),
    };
    let fragment = fragment
        .with_calls_observed(
            vec![crate::FrozenPhysicalCall {
                site: crate::PhysicalCallSite::Table { node },
                context,
                materialized_writer_input: None,
                effects,
                decimal_overflow_policy: novarocks_type_contract::DecimalOverflowPolicy::OutputNull,
            }],
            &WindowConstantControl,
        )
        .expect("fixture authored its exact Table relation claim");
    crate::validate_fragment_definition(&fragment)?;
    Ok(fragment)
}
