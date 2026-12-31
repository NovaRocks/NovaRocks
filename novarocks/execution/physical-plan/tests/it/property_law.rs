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
use novarocks_expression_types::{ExprKind, RootScope};
use novarocks_physical_plan::*;
use novarocks_scalar_types::{
    CompileCheckpoints, CompileControlError, CompilePhase, EvaluationDemand, JoinKeyMatch,
    PureCompileControl,
};
use std::{collections::BTreeMap, sync::Arc};

struct Control;

impl PureCompileControl for Control {
    fn checkpoint(&self, _: CompilePhase, _: u32) -> Result<(), CompileControlError> {
        Ok(())
    }
}

fn value(builder: &mut FragmentBuilder, node: NodeId, ordinal: u32) -> ValueId {
    builder
        .add_value(
            ValueType::new(DataType::Int64, false),
            ValueOrigin::NodeOutput {
                node,
                output_ordinal: ordinal,
            },
        )
        .unwrap()
}

fn install_unit(builder: &mut FragmentBuilder, node: NodeId) {
    let ports = builder.node_ports(node).unwrap();
    let unit = builder.take_unit_builder(node).unwrap();
    let mut work = CompileCheckpoints::try_new(&Control, CompilePhase::Validate).unwrap();
    let unit = unit
        .seal(ports, &mut work)
        .unwrap()
        .finish(BTreeMap::new(), &mut work)
        .unwrap();
    builder.install_unit(node, Arc::new(unit)).unwrap();
    work.finish().unwrap();
}

#[test]
fn sort_requires_an_input_value_even_on_a_single_stream_or_partial_topn() {
    let mut builder = FragmentBuilder::new(FragmentId::new(1));
    let rows = builder.reserve_node_id().unwrap();
    let key = value(&mut builder, rows, 0);
    builder
        .add_values(rows, Box::default(), Box::new([key]))
        .unwrap();
    let sort = builder.reserve_node_id().unwrap();
    let unit = builder.unit(sort).unwrap();
    let read = unit
        .add(
            None,
            ValueType::new(DataType::Int64, false),
            ExprKind::input(key),
        )
        .unwrap();
    let computed = unit
        .add(
            None,
            ValueType::new(DataType::Boolean, false),
            ExprKind::IsNull {
                negated: false,
                expr: read,
            },
        )
        .unwrap();
    let root = unit
        .root(computed, EvaluationDemand::Value, RootScope::Port(0))
        .unwrap();
    let ordering = Box::new([SortExpr {
        expr: root,
        direction: SortDirection::Ascending,
        null_ordering: NullOrdering::Last,
    }]);
    assert!(matches!(
        builder.add_top_n(sort, rows, ordering.clone(), 1, 0, TopNPhase::Partial),
        Err(BuildError::OrderingRequiresInput(id, r)) if id == sort && r == root
    ));
    let result = builder.add_sort(sort, rows, ordering, SortMode::Global);
    assert!(
        matches!(result, Err(BuildError::OrderingRequiresInput(id, r)) if id == sort && r == root)
    );
}

fn ordered_input() -> (FragmentBuilder, NodeId, ValueId, ValueId) {
    let mut builder = FragmentBuilder::new(FragmentId::new(1));
    let rows = builder.reserve_node_id().unwrap();
    let key = value(&mut builder, rows, 0);
    let measure = value(&mut builder, rows, 1);
    builder
        .add_values(rows, Box::default(), Box::new([key, measure]))
        .unwrap();
    let sort = builder.reserve_node_id().unwrap();
    let unit = builder.unit(sort).unwrap();
    let read = unit
        .add(
            None,
            ValueType::new(DataType::Int64, false),
            ExprKind::input(key),
        )
        .unwrap();
    let root = unit
        .root(read, EvaluationDemand::Value, RootScope::Port(0))
        .unwrap();
    builder
        .add_sort(
            sort,
            rows,
            Box::new([SortExpr {
                expr: root,
                direction: SortDirection::Ascending,
                null_ordering: NullOrdering::Last,
            }]),
            SortMode::Global,
        )
        .unwrap();
    install_unit(&mut builder, sort);
    assert_eq!(
        builder.node_output_properties(sort).unwrap().ordering[0].value,
        key
    );
    (builder, sort, key, measure)
}

fn assert_output_order(builder: FragmentBuilder, node: NodeId, expected: &[OrderingKey]) {
    assert_eq!(
        builder
            .node_output_properties(node)
            .unwrap()
            .ordering
            .as_ref(),
        expected,
    );
    let fragment = builder
        .finish_definition(
            node,
            FragmentSink::Result,
            PipelineDopDomain {
                min: 1,
                max: 1,
                requires_power_of_two: false,
            },
            StagePlacementPolicy::Singleton,
        )
        .unwrap();
    validate_fragment_output_properties_observed(
        &fragment,
        1 << 20,
        PropertyProofProjectionLimits {
            max_request_bytes: 1 << 20,
            max_coexisting_bytes: 8 << 20,
            max_projection_work: 1 << 20,
        },
        &Control,
    )
    .unwrap();
    let declared = &fragment.nodes()[&node].output_properties;
    assert_eq!(declared.ordering.as_ref(), expected);
    assert_eq!(declared.distribution, Distribution::Singleton);
    assert_eq!(declared.row_multiplicity, RowMultiplicity::SingleCopy);
}

#[test]
fn global_row_assertion_preserves_order() {
    let (mut builder, input, key, _) = ordered_input();
    let node = builder.reserve_node_id().unwrap();
    builder
        .add_assert_one_row(
            node,
            input,
            RowCountAssertionSpec::Global {
                subject: "scalar subquery".into(),
                desired_rows: 1,
                comparison: RowCountAssertion::Le,
            },
        )
        .unwrap();
    assert_output_order(
        builder,
        node,
        &[OrderingKey {
            value: key,
            direction: SortDirection::Ascending,
            null_ordering: NullOrdering::Last,
        }],
    );
}

#[test]
fn per_key_row_assertion_drops_input_ordering() {
    let (mut builder, input, key, _) = ordered_input();
    let node = builder.reserve_node_id().unwrap();
    builder
        .add_assert_one_row(
            node,
            input,
            RowCountAssertionSpec::PerKeyAtMostOne {
                declared_violation: None,
                applicability: AssertionApplicability::AllRows,
                keys: Box::new([key]),
                labels: Box::new(["key".into()]),
                message: "duplicate key".into(),
            },
        )
        .unwrap();
    assert_output_order(builder, node, &[]);
}

#[test]
fn repeat_drops_ordering_of_a_passthrough_key() {
    let (mut builder, input, key, measure) = ordered_input();
    let node = builder.reserve_node_id().unwrap();
    builder
        .add_repeat(
            node,
            input,
            Box::default(),
            Box::new([Box::default(), Box::default()]),
            Box::default(),
            Box::default(),
            Box::new([key, measure]),
        )
        .unwrap();
    assert_output_order(builder, node, &[]);
}

#[test]
fn replacement_requires_strict_equality_in_the_same_hash_representation() {
    let int = ValueType::new(DataType::Int64, false);
    let nullable = ValueType::new(DataType::Int64, true);
    let narrow = ValueType::new(DataType::Int32, false);
    let float = ValueType::new(DataType::Float64, false);
    let binary = ValueType::new(DataType::BinaryView, true);
    let permits = |relation, null_safe, left, right| {
        join_partition_keys_interchangeable(
            PartitionHashAlgorithm::ExchangeV1,
            relation,
            null_safe,
            left,
            right,
        )
    };
    assert!(permits(JoinKeyMatch::Grouping, false, &int, &nullable));
    assert!(!permits(JoinKeyMatch::Grouping, true, &int, &nullable));
    assert!(!permits(JoinKeyMatch::Grouping, false, &int, &narrow));
    assert!(!permits(JoinKeyMatch::IeeeFloat, false, &float, &float));
    assert!(!permits(
        JoinKeyMatch::JsonCanonical,
        false,
        &binary,
        &binary
    ));
}

fn partitioned_input(
    builder: &mut FragmentBuilder,
    edge: EdgeId,
    peer: FragmentId,
) -> (NodeId, [ValueId; 2], InboundFragmentCut) {
    let node = builder.reserve_node_id().unwrap();
    let source = [ValueId::new(1), ValueId::new(2)];
    let columns = source.map(|source_value| {
        builder
            .add_value(
                ValueType::new(DataType::Int64, false),
                ValueOrigin::ExchangeImport { edge, source_value },
            )
            .unwrap()
    });
    let hash = |ids: [ValueId; 2]| Distribution::Hash {
        keys: Box::new(ids),
        scheme: novarocks_physical_plan::testkit::plan::hash_scheme(1),
    };
    let imports = [(source[0], columns[0]), (source[1], columns[1])];
    builder
        .add_exchange_source(
            node,
            edge,
            Box::new(imports),
            Box::new(columns),
            hash(columns),
            RowMultiplicity::SingleCopy,
        )
        .unwrap();
    let cut = InboundFragmentCut {
        merge_keys: Box::default(),
        edge,
        kind: EdgeKind::Stream,
        source_fragment: peer,
        destination_node: node,
        imports: imports
            .into_iter()
            .map(|(value, destination)| CutImport {
                source: CutValue {
                    value,
                    ty: ValueType::new(DataType::Int64, false),
                },
                destination,
            })
            .collect(),
        partitioning: EdgePartitioning {
            source: hash(source),
            source_multiplicity: RowMultiplicity::SingleCopy,
            destination: hash(columns),
            destination_multiplicity: RowMultiplicity::SingleCopy,
            routing_only: Box::default(),
        },
        source_port: FragmentOutputPort::Root,
        payload: ExchangePayloadContract::Relational,
        delivery: DeliveryRequirement::DemandDriven,
        order: ExchangeInputOrder::Unordered,
    };
    (node, columns, cut)
}

#[test]
fn partitioned_join_checks_declared_positions_and_preserves_the_choice_in_derivation() {
    use Claim::*;
    use JoinKind::{Inner, LeftOuter};
    use JoinSide::{Left, Right};
    #[derive(Debug, Copy, Clone)]
    enum Claim {
        Omit,
        Replace,
        Hidden,
        Short,
        WrongSpace,
        WrongPartner,
        ReplaceVisible,
    }
    for (kind, build_side, null_safe, claim, valid) in [
        (Inner, Right, false, Omit, true),
        (Inner, Right, false, Replace, true),
        (Inner, Left, false, Replace, true),
        (Inner, Right, false, Hidden, false),
        (Inner, Right, false, Short, false),
        (Inner, Right, false, WrongPartner, false),
        (Inner, Right, false, ReplaceVisible, false),
        (Inner, Right, false, WrongSpace, false),
        (Inner, Right, true, Omit, true),
        (Inner, Right, true, Replace, false),
        (LeftOuter, Right, false, Omit, true),
        (LeftOuter, Right, false, Replace, false),
    ] {
        let mut builder = FragmentBuilder::new(FragmentId::new(1));
        let (left, l, left_cut) =
            partitioned_input(&mut builder, EdgeId::new(1), FragmentId::new(2));
        let (right, r, right_cut) =
            partitioned_input(&mut builder, EdgeId::new(2), FragmentId::new(3));
        let join = builder.reserve_node_id().unwrap();
        let unit = builder.unit(join).unwrap();
        let mut key_root = |id, port| {
            let expr = unit
                .add(
                    None,
                    ValueType::new(DataType::Int64, false),
                    ExprKind::input(id),
                )
                .unwrap();
            unit.root(expr, EvaluationDemand::Value, RootScope::Port(port))
                .unwrap()
        };
        let keys = [0, 1].map(|i| JoinKey {
            left: key_root(l[i], 0),
            right: key_root(r[i], 1),
            null_safe: i == 1 && null_safe,
            match_relation: JoinKeyMatch::Grouping,
        });
        let requirements =
            [left, right].map(|side| builder.node_output_properties(side).unwrap().clone());
        let (probe, build) = match build_side {
            Right => (l, r),
            Left => (r, l),
        };
        let (build, null_extended) = if kind == LeftOuter {
            let widened = build.map(|of| {
                builder
                    .add_value(
                        ValueType::new(DataType::Int64, true),
                        ValueOrigin::NullExtended { node: join, of },
                    )
                    .unwrap()
            });
            (widened, Box::<[ValueId]>::from(widened))
        } else {
            (build, Box::default())
        };
        let hash = |keys: &[ValueId], space| {
            let mut scheme = novarocks_physical_plan::testkit::plan::hash_scheme(1);
            scheme.space = PartitionSpaceId::try_new([space; 32]).unwrap();
            Distribution::Hash {
                keys: Box::from(keys),
                scheme,
            }
        };
        let declared = match claim {
            Omit => Distribution::Unconstrained,
            Replace => hash(&[probe[0], build[1]], 1),
            Hidden => hash(&probe, 1),
            Short => hash(&probe[..1], 1),
            WrongSpace => hash(&[probe[0], build[1]], 3),
            WrongPartner => hash(&[probe[0], build[0]], 1),
            ReplaceVisible => hash(&build, 1),
        };
        builder
            .add_join(
                join,
                [left, right],
                Box::new(requirements),
                Box::new([probe[0], build[0], build[1]]),
                declared.clone(),
                NodeKind::HashJoin {
                    kind,
                    condition: HashJoinCondition::Ordinary {
                        keys: Box::new(keys),
                        residual: None,
                    },
                    build_side,
                    distribution: JoinDistribution::Partitioned,
                    null_extended,
                },
            )
            .unwrap();
        install_unit(&mut builder, join);
        let result = builder
            .finish_definition(
                join,
                FragmentSink::Result,
                PipelineDopDomain {
                    min: 1,
                    max: 1,
                    requires_power_of_two: false,
                },
                StagePlacementPolicy::Singleton,
            )
            .map_err(FragmentPropertyError::Structure)
            .and_then(|fragment| {
                let limits = PropertyProofProjectionLimits {
                    max_request_bytes: 1 << 20,
                    max_coexisting_bytes: 8 << 20,
                    max_projection_work: 1 << 20,
                };
                validate_fragment_output_properties_observed(&fragment, 1 << 20, limits, &Control)?;
                let cuts = FragmentCuts {
                    inbound: Box::new([left_cut, right_cut]),
                    ..FragmentCuts::default()
                };
                let (derived, _) = derive_fragment_output_properties_observed(
                    &fragment,
                    &cuts,
                    1 << 20,
                    limits,
                    &Control,
                )?;
                Ok(derived[&join].distribution.clone())
            });
        if valid {
            assert_eq!(
                result.unwrap(),
                declared,
                "{kind:?} {build_side:?} {claim:?}"
            );
        } else {
            assert!(
                matches!(result, Err(FragmentPropertyError::Structure(_))),
                "{kind:?} {build_side:?} {claim:?} {result:?}"
            );
        }
    }
}

#[test]
fn projected_order_prefix_is_insufficient_for_a_merging_exchange() {
    let (mut builder, input, a, b) = ordered_input();
    let mut read = |node, value| {
        let unit = builder.unit(node).unwrap();
        let column = unit
            .add(
                None,
                ValueType::new(DataType::Int64, false),
                ExprKind::input(value),
            )
            .unwrap();
        unit.root(column, EvaluationDemand::Value, RootScope::Port(0))
            .unwrap()
    };
    let sort = NodeId::new(10);
    let keys = [a, b].map(|value| SortExpr {
        expr: read(sort, value),
        direction: SortDirection::Ascending,
        null_ordering: NullOrdering::Last,
    });
    builder
        .add_sort(sort, input, Box::new(keys), SortMode::Global)
        .unwrap();
    install_unit(&mut builder, sort);
    let project = NodeId::new(11);
    let unit = builder.unit(project).unwrap();
    let column = unit
        .add(
            None,
            ValueType::new(DataType::Int64, false),
            ExprKind::input(a),
        )
        .unwrap();
    let root = unit
        .root(column, EvaluationDemand::Value, RootScope::Port(0))
        .unwrap();
    builder
        .add_project(project, sort, Box::new([(root, a)]), Box::new([a]))
        .unwrap();
    install_unit(&mut builder, project);
    let edge = EdgeId::new(1);
    let fragment = builder
        .finish_definition(
            project,
            FragmentSink::Stream { edge },
            novarocks_physical_plan::testkit::plan::dop(),
            StagePlacementPolicy::Singleton,
        )
        .unwrap();
    let prefix = fragment.nodes()[&project]
        .output_properties
        .ordering
        .clone();
    assert_eq!(prefix.len(), 1);
    assert_eq!(prefix[0].value, a);
    let source = CutValue {
        value: a,
        ty: fragment.values()[&a].ty.clone(),
    };
    let cuts = FragmentCuts {
        outbound: Box::new([OutboundFragmentCut {
            edge,
            order: ExchangeInputOrder::MergeSorted,
            merge_keys: prefix,
            kind: EdgeKind::Stream,
            destination_fragment: FragmentId::new(2),
            destination_node: NodeId::new(0),
            projection: Box::new([source.clone()]),
            destination_imports: Box::new([CutImport {
                source,
                destination: ValueId::new(0),
            }]),
            partitioning: EdgePartitioning {
                source: Distribution::Singleton,
                destination: Distribution::Singleton,
                source_multiplicity: RowMultiplicity::SingleCopy,
                destination_multiplicity: RowMultiplicity::SingleCopy,
                routing_only: Box::default(),
            },
            source_port: FragmentOutputPort::Root,
            payload: ExchangePayloadContract::Relational,
            delivery: DeliveryRequirement::DemandDriven,
        }]),
        ..Default::default()
    };
    let error = validate_fragment(&fragment, &cuts).unwrap_err().to_string();
    assert!(error.contains("producer contract"), "{error}");
}

// Derived from which rows each kind returns, not from the implementation. A
// side is preserved when its rows are output, and kept when its unmatched rows
// are. A preserved side cannot be copied, a kept side cannot be filtered.
#[test]
fn join_side_rules_follow_which_rows_a_kind_returns() {
    use JoinSide::{Left, Right};
    // (kind, may broadcast left/right build, build keys may filter right/left)
    for (kind, broadcast, filter) in [
        (JoinKind::Inner, [true, true], [true, true]),
        (JoinKind::LeftSemi, [false, true], [true, true]),
        (JoinKind::RightSemi, [true, false], [true, true]),
        (JoinKind::LeftAnti, [false, true], [true, false]),
        (JoinKind::RightAnti, [true, false], [false, true]),
        (JoinKind::LeftOuter, [false, true], [true, false]),
        (JoinKind::RightOuter, [true, false], [false, true]),
        (JoinKind::FullOuter, [false, false], [false, false]),
        (JoinKind::NullAwareLeftAnti, [false, true], [false, false]),
        (JoinKind::LeftMark, [false, true], [false, false]),
        (JoinKind::Cross, [false, false], [false, false]),
    ] {
        for (index, build) in [Left, Right].into_iter().enumerate() {
            assert_eq!(
                kind.build_side_can_be_broadcast(build),
                broadcast[index],
                "{kind:?} build {build:?}"
            );
            assert_eq!(
                kind.key_filter_reaches_side(build.opposite()),
                filter[index],
                "{kind:?} build {build:?}"
            );
        }
    }
}
