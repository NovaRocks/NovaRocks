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
    CompileCheckpoints, CompileControlError, CompilePhase, EvaluationDemand, PureCompileControl,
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

fn partitioned_input(builder: &mut FragmentBuilder, edge: EdgeId) -> (NodeId, [ValueId; 2]) {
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
    builder
        .add_exchange_source(
            node,
            edge,
            Box::new([(source[0], columns[0]), (source[1], columns[1])]),
            Box::new(columns),
            Distribution::Hash {
                keys: Box::new(columns),
                scheme: HashPartitionScheme {
                    space: PartitionSpaceId::try_new([1; 32]).unwrap(),
                    count: PartitionCountParameter {
                        id: PartitionCountParameterId::try_new([2; 32]).unwrap(),
                        admissible: PartitionCountDomain {
                            min: 1,
                            max: 64,
                            requires_power_of_two: true,
                        },
                    },
                    definition: HashDefinition::exchange(),
                },
            },
            RowMultiplicity::SingleCopy,
        )
        .unwrap();
    (node, columns)
}

#[test]
fn partitioned_join_cannot_publish_a_distribution_that_needs_a_hidden_key() {
    for claim_hidden in [false, true] {
        let mut builder = FragmentBuilder::new(FragmentId::new(1));
        let (left, l) = partitioned_input(&mut builder, EdgeId::new(1));
        let (right, r) = partitioned_input(&mut builder, EdgeId::new(2));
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
            null_safe: false,
            match_relation: novarocks_scalar_types::JoinKeyMatch::Grouping,
        });
        let requirements =
            [left, right].map(|side| builder.node_output_properties(side).unwrap().clone());
        let declared = if claim_hidden {
            requirements[0].distribution.clone()
        } else {
            Distribution::Unconstrained
        };
        builder
            .add_join(
                join,
                [left, right],
                Box::new(requirements),
                Box::new([l[0], r[0], r[1]]),
                declared,
                NodeKind::HashJoin {
                    kind: JoinKind::Inner,
                    condition: HashJoinCondition::Ordinary {
                        keys: Box::new(keys),
                        residual: None,
                    },
                    build_side: JoinSide::Right,
                    distribution: JoinDistribution::Partitioned,
                    null_extended: Box::default(),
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
            });
        if claim_hidden {
            assert!(matches!(result, Err(FragmentPropertyError::Structure(_))));
        } else {
            result.unwrap();
        }
    }
}
