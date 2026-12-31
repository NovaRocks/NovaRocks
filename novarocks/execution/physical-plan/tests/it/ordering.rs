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

use arrow_schema::DataType;
use novarocks_expression_types::ExprKind;
use novarocks_physical_plan::testkit::ordered_window::*;
use novarocks_physical_plan::testkit::ordering::{
    SourceDistribution, append_exchange_source, contains_error, ordering, sort_expr,
};
use novarocks_physical_plan::testkit::plan::{dop, hash_scheme, literal_fragment, ty, version};
use novarocks_physical_plan::testkit::unit_fixture::DefinitionFixture;
use novarocks_physical_plan::*;

#[derive(Clone, Copy)]
enum SortFixtureMode {
    Global,
    Analytic,
    PartitionTopN(u64),
}

fn finish_sort(
    distribution_kind: SourceDistribution,
    fixture_mode: SortFixtureMode,
) -> Result<Fragment, ValidationErrors> {
    let mut builder = FragmentBuilder::new(FragmentId::new(401));
    let (source, key, order, input_properties) =
        novarocks_physical_plan::testkit::ordering::append_exchange_source_with_layout(
            &mut builder,
            401,
            distribution_kind,
            false,
            |key| match fixture_mode {
                SortFixtureMode::Global => LocalLayout::Unknown,
                _ => LocalLayout::Hash(Box::from([key])),
            },
        );
    let node = builder.reserve_node_id().unwrap();
    let order_expression = builder
        .define(node, ty(DataType::Int64, false), ExprKind::input(order))
        .unwrap();
    let order_expression = builder.root_definition(
        node,
        order_expression,
        novarocks_scalar_types::EvaluationDemand::Value,
        novarocks_expression_types::RootScope::Port(0),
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
                novarocks_scalar_types::EvaluationDemand::Value,
                novarocks_expression_types::RootScope::Port(0),
            );
            let partition_by = Box::from([sort_expr(partition_expression, NullOrdering::First)]);
            match fixture_mode {
                SortFixtureMode::Analytic => SortMode::Analytic {
                    partition_by,
                    known_prefix: 0,
                },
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
                local: if matches!(fixture_mode, SortFixtureMode::Global) {
                    LocalLayout::Single
                } else {
                    input_properties.local.clone()
                },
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
        PipelineDopDomain { min: 2, ..dop() },
        novarocks_physical_plan::StagePlacementPolicy::Singleton,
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
        novarocks_scalar_types::EvaluationDemand::Value,
        novarocks_expression_types::RootScope::Port(0),
    );
    builder
        .insert_node_unchecked(PhysicalNode {
            expressions: None,
            id: node,
            inputs: Box::from([source]),
            required_inputs: Box::from([input_properties.clone()]),
            output_properties: PhysicalProperties {
                local: if phase == TopNPhase::Partial {
                    LocalLayout::Unknown
                } else {
                    LocalLayout::Single
                },
                distribution: input_properties.distribution,
                row_multiplicity: RowMultiplicity::SingleCopy,
                ordering: Box::from([ordering(order, NullOrdering::Last)]),
            },
            output: OutputPort {
                node,
                columns: Box::from([key, order]),
            },
            kind: NodeKind::TopN {
                reduction: novarocks_physical_plan::TopNReduction::Rows,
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
        novarocks_physical_plan::StagePlacementPolicy::Singleton,
    )
}

fn finish_topn_reduction(
    partial_limit: u64,
    partial_offset: u64,
    final_limit: u64,
    final_offset: u64,
    fixture_constants: &mut novarocks_physical_plan::testkit::constant_fixture::ConstantFixture,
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
                local: novarocks_physical_plan::LocalLayout::Unknown,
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
        novarocks_scalar_types::EvaluationDemand::Value,
        novarocks_expression_types::RootScope::Port(0),
    );
    partial_builder
        .insert_node_unchecked(PhysicalNode {
            expressions: None,
            id: partial_topn,
            inputs: Box::from([partial_source]),
            required_inputs: Box::from([PhysicalProperties {
                local: novarocks_physical_plan::LocalLayout::Unknown,
                distribution: partial_distribution.clone(),
                row_multiplicity: RowMultiplicity::SingleCopy,
                ordering: Box::default(),
            }]),
            output_properties: PhysicalProperties {
                local: novarocks_physical_plan::LocalLayout::Unknown,
                distribution: partial_distribution.clone(),
                row_multiplicity: RowMultiplicity::SingleCopy,
                ordering: Box::from([ordering(partial_value, NullOrdering::Last)]),
            },
            output: OutputPort {
                node: partial_topn,
                columns: Box::from([partial_value]),
            },
            kind: NodeKind::TopN {
                reduction: novarocks_physical_plan::TopNReduction::Rows,
                order_by: Box::from([sort_expr(partial_order, NullOrdering::Last)]),
                limit: partial_limit,
                offset: partial_offset,
                phase: TopNPhase::Partial,
            },
        })
        .unwrap();
    let partial = partial_builder
        .finish_fixture_definition(
            partial_topn,
            FragmentSink::Stream { edge: final_edge },
            dop(),
            novarocks_physical_plan::StagePlacementPolicy::Singleton,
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
                local: novarocks_physical_plan::LocalLayout::Unknown,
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
        novarocks_scalar_types::EvaluationDemand::Value,
        novarocks_expression_types::RootScope::Port(0),
    );
    final_builder
        .insert_node_unchecked(PhysicalNode {
            expressions: None,
            id: final_topn,
            inputs: Box::from([final_source]),
            required_inputs: Box::from([PhysicalProperties {
                local: novarocks_physical_plan::LocalLayout::Unknown,
                distribution: Distribution::Singleton,
                row_multiplicity: RowMultiplicity::SingleCopy,
                ordering: Box::default(),
            }]),
            output_properties: PhysicalProperties {
                local: novarocks_physical_plan::LocalLayout::Single,
                distribution: Distribution::Singleton,
                row_multiplicity: RowMultiplicity::SingleCopy,
                ordering: Box::from([ordering(final_value, NullOrdering::Last)]),
            },
            output: OutputPort {
                node: final_topn,
                columns: Box::from([final_value]),
            },
            kind: NodeKind::TopN {
                reduction: novarocks_physical_plan::TopNReduction::Rows,
                order_by: Box::from([sort_expr(final_order, NullOrdering::Last)]),
                limit: final_limit,
                offset: final_offset,
                phase: TopNPhase::Final,
            },
        })
        .unwrap();
    let final_stage = final_builder
        .finish_fixture_definition(
            final_topn,
            FragmentSink::Noop,
            dop(),
            novarocks_physical_plan::StagePlacementPolicy::Singleton,
        )
        .map_err(|error| error.to_string())?;

    let mut plan = PlanBuilder::new(version());
    plan.add_fragment(source).unwrap();
    plan.add_fragment(partial).unwrap();
    plan.add_fragment(final_stage).unwrap();
    plan.add_edge(Edge {
        merge_keys: None,
        role: novarocks_physical_plan::OutputRole::Relational,
        delivery: novarocks_physical_plan::DeliveryRequirement::DemandDriven,
        id: partial_edge,
        kind: EdgeKind::Stream,
        source: EdgeSource {
            port: novarocks_physical_plan::FragmentOutputPort::Root,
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
        merge_keys: None,
        role: novarocks_physical_plan::OutputRole::Relational,
        delivery: novarocks_physical_plan::DeliveryRequirement::DemandDriven,
        id: final_edge,
        kind: EdgeKind::Stream,
        source: EdgeSource {
            port: novarocks_physical_plan::FragmentOutputPort::Root,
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
    novarocks_physical_plan::testkit::constant_fixture::publish_plan(plan, fixture_constants)
        .map_err(|error| error.to_string())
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
        novarocks_physical_plan::StagePlacementPolicy::Singleton,
    )
}

#[test]
fn sort_modes_close_global_analytic_and_partition_topn_contracts() {
    let global = finish_sort(SourceDistribution::Singleton, SortFixtureMode::Global).unwrap();
    assert_eq!(
        global.nodes()[&global.root()]
            .output_properties
            .order_scope(),
        Some(OrderScope::InstanceStream)
    );
    let analytic = finish_sort(SourceDistribution::Hash(71), SortFixtureMode::Analytic).unwrap();
    assert_eq!(
        analytic.nodes()[&analytic.root()]
            .output_properties
            .order_scope(),
        Some(OrderScope::PartitionLanes)
    );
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

/// `ExchangeSource -> Sort(Lanes) -> MergeLanes`, sorted by the second column.
fn finish_lane_merge(
    source: SourceDistribution,
    hashed: bool,
    change: impl FnOnce(&mut LocalExchange),
) -> Result<Fragment, ValidationErrors> {
    let mut builder = FragmentBuilder::new(FragmentId::new(405));
    let (input, _, order, _) =
        novarocks_physical_plan::testkit::ordering::append_exchange_source_with_layout(
            &mut builder,
            405,
            source,
            false,
            |key| match hashed {
                true => LocalLayout::Hash(Box::from([key])),
                false => LocalLayout::Unknown,
            },
        );
    let sort = builder.reserve_node_id().unwrap();
    let expression = builder
        .define(sort, ty(DataType::Int64, false), ExprKind::input(order))
        .unwrap();
    let expression = builder.root_definition(
        sort,
        expression,
        novarocks_scalar_types::EvaluationDemand::Value,
        novarocks_expression_types::RootScope::Port(0),
    );
    builder
        .add_sort(
            sort,
            input,
            Box::from([sort_expr(expression, NullOrdering::Last)]),
            SortMode::Lanes,
        )
        .unwrap();
    let mut action = LocalExchange::MergeLanes {
        keys: Box::from([ordering(order, NullOrdering::Last)]),
        limit: None,
    };
    change(&mut action);
    let merge = builder.reserve_node_id().unwrap();
    builder.add_local_exchange(merge, sort, action).unwrap();
    builder.finish_fixture_definition(
        merge,
        FragmentSink::Noop,
        dop(),
        novarocks_physical_plan::StagePlacementPolicy::Singleton,
    )
}

#[test]
fn lane_sort_keeps_its_layout_and_only_a_merge_makes_one_ordered_stream() {
    for (source, hashed, scope) in [
        (SourceDistribution::Singleton, false, OrderScope::Lanes),
        (
            SourceDistribution::Hash(73),
            true,
            OrderScope::PartitionLanes,
        ),
    ] {
        let fragment = finish_lane_merge(source, hashed, |_| {}).unwrap();
        let merge = &fragment.nodes()[&fragment.root()];
        let sort = &fragment.nodes()[&merge.inputs[0]];
        let input = &fragment.nodes()[&sort.inputs[0]].output_properties;
        assert_eq!(sort.output_properties.order_scope(), Some(scope));
        assert_eq!(sort.output_properties.local, input.local);
        assert_eq!(sort.output_properties.distribution, input.distribution);
        assert_eq!(
            merge.output_properties.order_scope(),
            Some(OrderScope::InstanceStream)
        );
        assert_eq!(merge.output_properties.distribution, input.distribution);
        assert_eq!(
            merge.output_properties.ordering,
            sort.output_properties.ordering
        );
    }
}

#[test]
fn a_lane_merge_refuses_an_order_its_lanes_do_not_have() {
    for change in [
        (|action: &mut LocalExchange| {
            if let LocalExchange::MergeLanes { keys, .. } = action {
                keys[0].direction = SortDirection::Descending;
            }
        }) as fn(&mut LocalExchange),
        |action| {
            if let LocalExchange::MergeLanes { keys, .. } = action {
                *keys = Box::default();
            }
        },
    ] {
        assert!(finish_lane_merge(SourceDistribution::Singleton, false, change).is_err());
    }
}

#[test]
fn spreading_batches_drops_the_order_of_one_stream() {
    let input = PhysicalProperties {
        local: LocalLayout::Single,
        distribution: Distribution::Singleton,
        row_multiplicity: RowMultiplicity::SingleCopy,
        ordering: Box::from([ordering(ValueId::new(1), NullOrdering::Last)]),
    };
    let output = LocalExchange::BatchesToLanes.output_properties(&input);
    assert_eq!(output.local, LocalLayout::Unknown);
    assert_eq!(output.distribution, input.distribution);
    assert!(output.ordering.is_empty());
}

#[test]
fn topn_phase_contract_separates_global_and_partial_completion() {
    let mut fixture_constants =
        novarocks_physical_plan::testkit::constant_fixture::ConstantFixture::new();
    finish_topn(SourceDistribution::Singleton, TopNPhase::Single).unwrap();
    finish_topn_reduction(15, 0, 10, 5, &mut fixture_constants).unwrap();
    assert!(contains_error(
        finish_topn(SourceDistribution::Hash(74), TopNPhase::Final),
        "TopN phase lacks its exact distribution contract"
    ));
    finish_topn(SourceDistribution::Singleton, TopNPhase::Partial).unwrap();
    let partial_offset = finish_topn_reduction(15, 1, 10, 5, &mut fixture_constants).unwrap_err();
    assert!(
        partial_offset.contains("partial TopN cannot apply an offset before global completion")
    );
    let overflow =
        finish_topn_reduction(u64::MAX, 0, u64::MAX, 1, &mut fixture_constants).unwrap_err();
    assert!(
        overflow.contains("TopN limit and offset overflow the row-count domain"),
        "{overflow}"
    );
}

#[test]
fn grouped_topn_consumes_a_direct_state_and_emits_a_new_intermediate() {
    use novarocks_physical_plan::testkit::aggregate::{GroupedTopNFixture, grouped_topn_structure};
    let large_int = ValueType::try_with_logical_type(
        DataType::FixedSizeBinary(16),
        false,
        novarocks_scalar_types::ValueLogicalType::LargeInt,
    )
    .unwrap();
    for key in [
        ty(DataType::Int64, false),
        large_int,
        ty(DataType::Utf8, true),
    ] {
        let fragment = grouped_topn_structure(key, GroupedTopNFixture::Valid).unwrap();
        let topn = &fragment.nodes()[&fragment.root()];
        let NodeKind::TopN {
            phase: TopNPhase::Partial,
            reduction:
                TopNReduction::GroupedStates {
                    calls, group_by, ..
                },
            ..
        } = &topn.kind
        else {
            panic!("expected grouped partial TopN")
        };
        let producer = &fragment.nodes()[&topn.inputs[0]];
        let NodeKind::Aggregate {
            calls: inputs,
            group_by: keys,
            ..
        } = &producer.kind
        else {
            panic!("expected direct aggregate")
        };
        assert_eq!(group_by[0].1, keys[0].1);
        assert_eq!(inputs[0].binding.phase, AggregatePhase::Partial);
        assert_eq!(calls[0].binding.phase, AggregatePhase::Intermediate);
        assert_eq!(
            fragment
                .root_expression(topn.id, calls[0].arguments[0])
                .unwrap()
                .kind
                .input_value(),
            Some(inputs[0].output)
        );
        assert_ne!(calls[0].id, inputs[0].id);
        assert_ne!(calls[0].output, inputs[0].output);
    }
}

#[test]
fn grouped_topn_requires_complete_keys_and_one_merge_per_state_input() {
    use novarocks_physical_plan::testkit::aggregate::{
        GroupedTopNFixture as Case, grouped_topn_structure,
    };
    for (case, reason) in [
        (Case::MissingState, "merge every input state channel"),
        (Case::RepeatedPort, "merge every input state channel"),
        (Case::ReusedState, "state input must be direct"),
        (Case::DuplicateState, "state input must be direct"),
        (Case::RankState, "order must cover every complete key"),
        (Case::WrongPhase, "must merge exact intermediate states"),
        (Case::Distinct, "must merge exact intermediate states"),
        (Case::Offset, "partial phase and zero offset"),
    ] {
        let error = grouped_topn_structure(ty(DataType::Int64, false), case).unwrap_err();
        assert!(
            error
                .errors()
                .iter()
                .any(|item| item.message().contains(reason)),
            "{case:?}: {error}"
        );
    }
    for key in [DataType::Float64, DataType::FixedSizeBinary(16)] {
        assert!(contains_error(
            grouped_topn_structure(ty(key, false), Case::Valid),
            "grouped TopN key lacks exact direct grouping"
        ));
    }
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
            applicability: novarocks_physical_plan::AssertionApplicability::AllRows,
            keys: Box::from([key]),
            labels: Box::from([Box::<str>::from("account_id")]),
            message: "duplicate mutation match".into(),
        }
    })
    .unwrap();

    finish_assertion(SourceDistribution::Singleton, |key, _| {
        RowCountAssertionSpec::PerKeyAtMostOne {
            declared_violation: None,
            applicability: novarocks_physical_plan::AssertionApplicability::AllRows,
            keys: Box::from([key]),
            labels: Box::from([Box::<str>::from("account_id")]),
            message: "duplicate mutation match".into(),
        }
    })
    .unwrap();
    finish_assertion(SourceDistribution::Hash(75), |key, order| {
        RowCountAssertionSpec::PerKeyAtMostOne {
            declared_violation: None,
            applicability: novarocks_physical_plan::AssertionApplicability::AllRows,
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
                applicability: novarocks_physical_plan::AssertionApplicability::AllRows,
                keys: Box::default(),
                labels: Box::default(),
                message: "duplicate mutation match".into(),
            }
        }),
        "matching non-empty keys and labels"
    ));
}

fn limit_pair_fixture(
    bound: u64,
    final_count: u64,
    final_offset: u64,
    filter_between: bool,
    delivery: DeliveryRequirement,
) -> (
    Fragment,
    Fragment,
    Edge,
    novarocks_physical_plan::testkit::constant_fixture::ConstantFixture,
) {
    let mut constants = novarocks_physical_plan::testkit::constant_fixture::ConstantFixture::new();
    let mut producer = FragmentBuilder::new(FragmentId::new(1));
    let values = producer.reserve_node_id().unwrap();
    let ty = ty(DataType::Boolean, false);
    let value = producer
        .add_value(
            ty.clone(),
            ValueOrigin::NodeOutput {
                node: values,
                output_ordinal: 0,
            },
        )
        .unwrap();
    let rows = [false, true].map(|row| -> Box<[novarocks_expression_types::RootOrdinal]> {
        let expression = producer
            .define(values, ty.clone(), constants.boolean(row, &ty))
            .unwrap();
        Box::from([producer.root_definition(
            values,
            expression,
            novarocks_scalar_types::EvaluationDemand::Value,
            novarocks_expression_types::RootScope::AllPorts,
        )])
    });
    producer
        .add_values(values, Box::new(rows), Box::from([value]))
        .unwrap();
    novarocks_physical_plan::testkit::unit_fixture::seal_pure_unit(&mut producer, values);
    let partial = producer.reserve_node_id().unwrap();
    let edge = EdgeId::new(1);
    producer
        .add_limit(
            partial,
            values,
            Some(bound),
            0,
            LimitPhase::Partial {
                sequence: LimitSequenceId::new(0),
            },
        )
        .unwrap();
    let producer = producer
        .finish_fixture_definition(
            partial,
            FragmentSink::Stream { edge },
            dop(),
            StagePlacementPolicy::Singleton,
        )
        .unwrap();

    let mut consumer = FragmentBuilder::new(FragmentId::new(2));
    let receiver = consumer.reserve_node_id().unwrap();
    let import = consumer
        .add_value(
            ty.clone(),
            ValueOrigin::ExchangeImport {
                edge,
                source_value: value,
            },
        )
        .unwrap();
    consumer
        .add_exchange_source(
            receiver,
            edge,
            Box::from([(value, import)]),
            Box::from([import]),
            Distribution::Singleton,
            RowMultiplicity::SingleCopy,
        )
        .unwrap();
    // WHERE v over [false,true] must still see the second row. Moving it to
    // the receiving side of a partial that admits only the first row is invalid.
    let input = if filter_between {
        let filter = consumer.reserve_node_id().unwrap();
        let expression = consumer
            .define(filter, ty, ExprKind::input(import))
            .unwrap();
        let predicate = consumer.root_definition(
            filter,
            expression,
            novarocks_scalar_types::EvaluationDemand::TruthOnly,
            novarocks_expression_types::RootScope::Port(0),
        );
        consumer
            .add_filter(filter, receiver, Box::from([predicate]))
            .unwrap();
        novarocks_physical_plan::testkit::unit_fixture::seal_pure_unit(&mut consumer, filter);
        filter
    } else {
        receiver
    };
    let final_node = consumer.reserve_node_id().unwrap();
    consumer
        .add_limit(
            final_node,
            input,
            Some(final_count),
            final_offset,
            LimitPhase::Final {
                sequence: LimitSequenceId::new(0),
            },
        )
        .unwrap();
    let consumer = consumer
        .finish_fixture_definition(
            final_node,
            FragmentSink::Noop,
            dop(),
            StagePlacementPolicy::Singleton,
        )
        .unwrap();
    let gather = Edge {
        merge_keys: None,
        id: edge,
        role: OutputRole::Relational,
        delivery,
        kind: EdgeKind::Stream,
        source: EdgeSource {
            fragment: producer.id(),
            port: FragmentOutputPort::Root,
            projection: Box::from([value]),
        },
        destination: EdgeDestination {
            fragment: consumer.id(),
            node: receiver,
            receive_mapping: Box::from([(value, import)]),
        },
        partitioning: EdgePartitioning {
            source: Distribution::Singleton,
            destination: Distribution::Singleton,
            source_multiplicity: RowMultiplicity::SingleCopy,
            destination_multiplicity: RowMultiplicity::SingleCopy,
            routing_only: Box::default(),
        },
    };
    (producer, consumer, gather, constants)
}

fn publish_limit_fixture(
    producer: Fragment,
    consumer: Fragment,
    gather: Edge,
    constants: &mut novarocks_physical_plan::testkit::constant_fixture::ConstantFixture,
) -> Result<PhysicalPlan, String> {
    let mut plan = PlanBuilder::new(version());
    plan.add_fragment(producer).unwrap();
    plan.add_fragment(consumer).unwrap();
    plan.add_edge(gather).unwrap();
    novarocks_physical_plan::testkit::constant_fixture::publish_plan(plan, constants)
        .map_err(|error| error.to_string())
}

#[test]
fn limit_pair_checks_exact_gather_in_both_the_complete_plan_and_local_cuts() {
    let (producer, consumer, gather, mut constants) =
        limit_pair_fixture(15, 10, 5, false, DeliveryRequirement::DemandDriven);
    let plan =
        publish_limit_fixture(producer.clone(), consumer.clone(), gather, &mut constants).unwrap();
    let mut producer_cuts = fragment_cuts(&plan, producer.id()).unwrap();
    let mut consumer_cuts = fragment_cuts(&plan, consumer.id()).unwrap();
    validate_fragment(&producer, &producer_cuts).unwrap();
    validate_fragment(&consumer, &consumer_cuts).unwrap();

    producer_cuts.outbound[0].delivery = DeliveryRequirement::MustDrain;
    consumer_cuts.inbound[0].delivery = DeliveryRequirement::MustDrain;
    assert!(
        validate_fragment(&producer, &producer_cuts)
            .unwrap_err()
            .to_string()
            .contains("partial limit")
    );
    assert!(
        validate_fragment(&consumer, &consumer_cuts)
            .unwrap_err()
            .to_string()
            .contains("final limit")
    );
    producer_cuts.outbound[0].delivery = DeliveryRequirement::DemandDriven;
    consumer_cuts.inbound[0].delivery = DeliveryRequirement::DemandDriven;
    producer_cuts.outbound[0].kind = EdgeKind::CteMulticast(CteDeliveryMode::Coupled);
    assert!(
        validate_fragment(&producer, &producer_cuts)
            .unwrap_err()
            .to_string()
            .contains("partial limit")
    );

    let (_, filtered, _, _) = limit_pair_fixture(1, 1, 0, true, DeliveryRequirement::DemandDriven);
    assert!(
        validate_fragment(&filtered, &consumer_cuts)
            .unwrap_err()
            .to_string()
            .contains("final limit must directly")
    );

    for (filter, delivery, expected) in [
        (
            true,
            DeliveryRequirement::DemandDriven,
            "final limit must directly",
        ),
        (false, DeliveryRequirement::MustDrain, "demand-driven"),
    ] {
        let (source, receiver, edge, mut constants) = limit_pair_fixture(1, 1, 0, filter, delivery);
        let error = publish_limit_fixture(source, receiver, edge, &mut constants).unwrap_err();
        assert!(error.contains(expected), "{error}");
    }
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
    assert_eq!(
        fragment.nodes()[&fragment.root()]
            .output_properties
            .order_scope(),
        Some(OrderScope::PartitionLanes)
    );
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
}

#[test]
fn window_accepts_singleton_coarser_hash_and_stronger_ordering() {
    let frame =
        |_: &mut dyn FnMut(FrameInput) -> novarocks_expression_types::RootOrdinal| WindowFrame {
            units: WindowFrameUnits::Rows,
            start: WindowBound::UnboundedPreceding,
            end: WindowBound::CurrentRow,
            exclusion: WindowFrameExclusion::NoOthers,
        };
    let (singleton, _) = finish_window(frame, WindowFixtureLayout::Singleton).unwrap();
    assert_eq!(
        singleton.nodes()[&singleton.root()]
            .output_properties
            .order_scope(),
        Some(OrderScope::PartitionLanes)
    );
    assert!(contains_error(
        finish_window(frame, WindowFixtureLayout::MissingSuffix),
        "window child and output properties differ from its exact partition ordering"
    ));
    assert!(contains_error(
        finish_window(frame, WindowFixtureLayout::Unrelated),
        "window partition lacks its exact input and output distribution contract"
    ));
    let (subset, _) = finish_window(frame, WindowFixtureLayout::HashKeySubset).unwrap();
    let node = &subset.nodes()[&subset.root()];
    assert_eq!(
        node.output_properties.local.keys(),
        &[node.output_properties.ordering[0].value]
    );
    assert_eq!(node.output_properties.ordering.len(), 2);
    finish_window(frame, WindowFixtureLayout::StrongerOrdering).unwrap();
}

#[test]
fn merging_gather_checks_both_key_domains_and_each_independent_cut() {
    use novarocks_physical_plan::testkit::ordering::merging_plan;
    let max = i64::MAX as u64;
    for (offset, counts) in [(Some(0), Some((max, max))), (None, None)] {
        let plan = merging_plan(offset, counts, |_| {}).unwrap();
        let edge = &plan.edges()[&EdgeId::new(1)];
        let keys = edge.merge_keys.as_ref().unwrap();
        let source = &plan.fragments()[&edge.source.fragment];
        let dest = &plan.fragments()[&edge.destination.fragment];
        let mut sent = fragment_cuts(&plan, source.id()).unwrap();
        let mut received = fragment_cuts(&plan, dest.id()).unwrap();
        assert_eq!(sent.outbound[0].merge_keys, keys.source);
        assert_eq!(received.inbound[0].merge_keys, keys.destination);
        assert_ne!(keys.source[0].value, keys.destination[0].value);
        assert_eq!(
            dest.nodes()[&dest.root()].output_properties.ordering,
            keys.destination
        );
        validate_fragment(source, &sent).unwrap();
        validate_fragment(dest, &received).unwrap();
        sent.outbound[0].merge_keys[0].null_ordering = NullOrdering::First;
        assert!(validate_fragment(source, &sent).is_err());
        received.inbound[0].order = ExchangeInputOrder::Unordered;
        assert!(validate_fragment(dest, &received).is_err());
        received.inbound[0].order = ExchangeInputOrder::MergeSorted;
        received.inbound[0].merge_keys = Box::default();
        assert!(validate_fragment(dest, &received).is_err());
    }
    for change in 0..6 {
        assert!(
            merging_plan(Some(0), Some((2, 1)), |edge| {
                let keys = edge.merge_keys.as_mut().unwrap();
                match change {
                    0 => keys.destination[1].direction = SortDirection::Ascending,
                    1 => keys.source[0].null_ordering = NullOrdering::First,
                    2 => keys.destination[0].value = keys.destination[1].value,
                    3 => keys.source = keys.source[..1].to_vec().into(),
                    4 => edge.delivery = DeliveryRequirement::MustDrain,
                    _ => edge.merge_keys = None,
                }
            })
            .is_err()
        );
    }
    assert!(merging_plan(Some(1), Some((2, 1)), |_| {}).is_err());
}

#[test]
fn ordered_final_refuses_zero_and_overflow_before_publication() {
    let mut builder = FragmentBuilder::new(FragmentId::new(1));
    let (input, _, _, _) =
        append_exchange_source(&mut builder, 1, SourceDistribution::Singleton, false);
    for (limit, offset) in [(Some(0), 0), (None, 3), (Some(u64::MAX), 1)] {
        let id = builder.reserve_node_id().unwrap();
        assert!(matches!(
            builder.add_limit(id, input, limit, offset, LimitPhase::OrderedFinal),
            Err(BuildError::InvalidLimitCounts(_))
        ));
    }
}

#[test]
fn ordered_inputs_cannot_be_relayed_or_shared_by_a_final_limit() {
    use novarocks_physical_plan::testkit::ordering::merging_plan;
    let plan = merging_plan(None, None, |_| {}).unwrap();
    let edge = &plan.edges()[&EdgeId::new(1)];
    let destination = edge.destination.fragment;
    let mut cuts = fragment_cuts(&plan, destination).unwrap();
    let incoming = &cuts.inbound[0];
    let source = incoming.destination_node;
    let build = || {
        let mut receiver = FragmentBuilder::new(destination);
        let mut seen = std::collections::BTreeSet::new();
        for import in &incoming.imports {
            if seen.insert(import.destination) {
                let value = receiver
                    .add_value(
                        import.source.ty.clone(),
                        ValueOrigin::ExchangeImport {
                            edge: incoming.edge,
                            source_value: import.source.value,
                        },
                    )
                    .unwrap();
                assert_eq!(value, import.destination);
            }
        }
        receiver
            .add_exchange_source_with_ordering(
                source,
                incoming.edge,
                edge.destination.receive_mapping.clone(),
                incoming.imports.iter().map(|i| i.destination).collect(),
                Distribution::Singleton,
                RowMultiplicity::SingleCopy,
                incoming.merge_keys.clone(),
            )
            .unwrap();
        receiver
    };
    let mut shared = build();
    let limits = [NodeId::new(10), NodeId::new(11)];
    for node in limits {
        shared
            .add_limit(node, source, Some(1), 0, LimitPhase::OrderedFinal)
            .unwrap();
    }
    let root = NodeId::new(12);
    shared
        .add_row_consuming(
            root,
            Box::new(limits),
            RequiredInputs::Singleton,
            Distribution::Singleton,
            Box::default(),
            NodeKind::SetOp {
                kind: SetOperationKind::UnionAll,
                input_mappings: Box::new([Box::default(), Box::default()]),
            },
        )
        .unwrap();
    let shared = shared
        .finish_definition(
            root,
            FragmentSink::Noop,
            dop(),
            StagePlacementPolicy::Singleton,
        )
        .unwrap();
    let error = validate_fragment(&shared, &cuts).unwrap_err().to_string();
    assert!(error.contains("exclusive consumption"), "{error}");

    // A previously merged input has the right key order but never absorbs
    // its upstream before sending. It cannot serve as a new merge producer.
    let outbound = EdgeId::new(2);
    let relay = build()
        .finish_definition(
            source,
            FragmentSink::Stream { edge: outbound },
            dop(),
            StagePlacementPolicy::Singleton,
        )
        .unwrap();
    let projected: Vec<_> = incoming
        .imports
        .iter()
        .map(|i| CutValue {
            value: i.destination,
            ty: i.source.ty.clone(),
        })
        .collect();
    cuts.outbound = Box::new([OutboundFragmentCut {
        edge: outbound,
        kind: EdgeKind::Stream,
        destination_fragment: FragmentId::new(3),
        destination_node: NodeId::new(0),
        order: incoming.order,
        merge_keys: incoming.merge_keys.clone(),
        delivery: incoming.delivery,
        partitioning: incoming.partitioning.clone(),
        source_port: incoming.source_port,
        payload: incoming.payload.clone(),
        destination_imports: projected
            .iter()
            .cloned()
            .map(|source| CutImport {
                destination: source.value,
                source,
            })
            .collect(),
        projection: projected.into_boxed_slice(),
    }]);
    let error = validate_fragment(&relay, &cuts).unwrap_err().to_string();
    assert!(error.contains("producer contract"), "{error}");
}
