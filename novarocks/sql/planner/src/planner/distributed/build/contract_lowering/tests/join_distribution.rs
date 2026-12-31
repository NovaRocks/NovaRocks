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

use super::super::super::fixtures::{column, dop, literal_int, stats, values, version};
use super::super::*;
use super::fixtures::{
    attach_singleton_join_runtime_filter, column_ref, finish_for_test, hash_join, literal_bool,
    literal_int32, redistribute,
};
use crate::analysis::ProjectItem;
use crate::planner::payload::{PlanFilterNode, PlanProjectNode};
use novarocks_physical_plan::NodeKind;

#[test]
fn hash_join_unknown_distribution_fails_closed() {
    let installation = installation![Identity];

    let left = column(1, "left_key", DataType::Int64, false);
    let right = column(2, "right_key", DataType::Int64, false);
    let hash_join = hash_join(
        crate::common::JoinKind::Inner,
        PhysicalHashJoinBuildSide::Right,
        SqlJoinDistribution::Unknown,
        None,
        values(vec![left.clone()], vec![vec![literal_int(1)]]),
        values(vec![right.clone()], vec![vec![literal_int(1)]]),
        vec![left, right],
    );
    assert!(matches!(
        lower_final_physical_plan(
            &hash_join,
            version(),
            dop(),
            crate::compiler::SqlFunctionCatalog::snapshot(installation.metadata()),
            installation.clone(),
            crate::constant::test_constant_policy(),
            &crate::compiler::SqlCompileControl::unbounded()
        )
        .err()
        .expect("unknown distribution must fail"),
        ContractLoweringError::MissingPlannerFact {
            node: "HashJoin",
            fact: "exact distribution mode",
        }
    ));
}

#[test]
fn json_join_rejects_raw_and_unprepared_frozen_key_positions() {
    let installation = installation![Identity];

    use novarocks_scalar_types::{JoinKeyMatch, ValueLogicalType};

    for (carrier, domain, match_relation, reason) in [
        (
            DataType::LargeBinary,
            ValueLogicalType::Json,
            JoinKeyMatch::Grouping,
            "JSON hash matching requires prepared keys",
        ),
        (
            DataType::BinaryView,
            ValueLogicalType::Physical,
            JoinKeyMatch::JsonCanonical,
            "ordinary JSON hash matching requires two private prepared key positions",
        ),
    ] {
        let mut left = column(1, "left_key", carrier.clone(), false);
        left.value_type = ValueType::try_with_logical_type(carrier.clone(), false, domain).unwrap();
        let mut right = column(2, "right_key", carrier.clone(), false);
        right.value_type = left.value_type.clone();
        let visible = column(3, "payload", DataType::Int64, false);
        let mut plan = hash_join(
            crate::common::JoinKind::Inner,
            PhysicalHashJoinBuildSide::Right,
            SqlJoinDistribution::Singleton,
            Some(JoinExecutionMode::Singleton),
            values(vec![left, visible.clone()], vec![]),
            values(vec![right], vec![]),
            vec![visible],
        );
        let PhysicalPlanKind::HashJoin(join) = &mut plan.kind else {
            unreachable!();
        };
        join.condition.keys_mut()[0].match_relation = match_relation;
        let error = lower_final_physical_plan(
            &plan,
            version(),
            dop(),
            crate::compiler::SqlFunctionCatalog::snapshot(installation.metadata()),
            installation.clone(),
            crate::constant::test_constant_policy(),
            &crate::compiler::SqlCompileControl::unbounded(),
        )
        .err()
        .expect("hash join must reject false JSON key claims");
        assert!(error.to_string().contains(reason), "{error}");
    }
}

#[test]
fn colocated_hash_join_requires_matching_bucket_proof() {
    let installation = installation![Numeric];

    let left = column(1, "left_key", DataType::Int64, false);
    let right = column(2, "right_key", DataType::Int64, false);
    let hash_join = hash_join(
        crate::common::JoinKind::Inner,
        PhysicalHashJoinBuildSide::Right,
        SqlJoinDistribution::Colocate,
        Some(JoinExecutionMode::Colocate),
        values(vec![left.clone()], vec![vec![literal_int(1)]]),
        values(vec![right.clone()], vec![vec![literal_int(1)]]),
        vec![left, right],
    );
    assert!(matches!(
        lower_final_physical_plan(
            &hash_join,
            version(),
            dop(),
            crate::compiler::SqlFunctionCatalog::snapshot(installation.metadata()),
            installation.clone(),
            crate::constant::test_constant_policy(),
            &crate::compiler::SqlCompileControl::unbounded()
        )
        .err()
        .expect("colocate without bucket proof must fail"),
        ContractLoweringError::MissingPlannerFact {
            node: "HashJoin",
            fact: "matching key-aligned bucket partition schemes on both inputs",
        }
    ));
}

#[test]
fn broadcast_hash_join_uses_an_explicit_build_exchange() {
    let left = column(1, "left_key", DataType::Int64, false);
    let right = column(2, "right_key", DataType::Int64, false);
    let hash_join = hash_join(
        crate::common::JoinKind::Inner,
        PhysicalHashJoinBuildSide::Right,
        SqlJoinDistribution::Broadcast,
        Some(JoinExecutionMode::Broadcast),
        values(vec![left.clone()], vec![vec![literal_int(1)]]),
        redistribute(
            values(vec![right.clone()], vec![vec![literal_int(1)]]),
            RedistributeMode::Broadcast,
        ),
        vec![left, right],
    );
    let final_plan = finish_for_test(&hash_join).unwrap();
    let fragment = final_plan.fragments().get(&ROOT_FRAGMENT_ID).unwrap();
    let root = fragment.nodes().get(&fragment.root()).unwrap();
    assert!(matches!(
        root.kind,
        NodeKind::HashJoin {
            build_side: ContractJoinSide::Right,
            distribution: ContractJoinDistribution::BroadcastBuild,
            ..
        }
    ));
    assert!(final_plan.edges().values().any(|edge| {
        edge.partitioning.destination == Distribution::Broadcast
            && edge.partitioning.destination_multiplicity == RowMultiplicity::Replicated
    }));
}

#[test]
fn right_preserving_joins_broadcast_their_left_build() {
    use crate::common::JoinKind;
    for kind in [
        JoinKind::RightSemi,
        JoinKind::RightAnti,
        JoinKind::RightOuter,
    ] {
        let left = column(1, "left_key", DataType::Int64, false);
        let right = column(2, "right_key", DataType::Int64, false);
        let output = if kind == JoinKind::RightOuter {
            vec![column(1, "left_key", DataType::Int64, true), right.clone()]
        } else {
            vec![right.clone()]
        };
        let join = hash_join(
            kind,
            PhysicalHashJoinBuildSide::Left,
            SqlJoinDistribution::Broadcast,
            Some(JoinExecutionMode::Broadcast),
            redistribute(
                values(vec![left], vec![vec![literal_int(1)]]),
                RedistributeMode::Broadcast,
            ),
            values(vec![right], vec![vec![literal_int(1)]]),
            output,
        );
        let plan = finish_for_test(&join).unwrap();
        let fragment = plan.fragments().get(&ROOT_FRAGMENT_ID).unwrap();
        let root = fragment.nodes().get(&fragment.root()).unwrap();
        assert!(
            matches!(
                root.kind,
                NodeKind::HashJoin {
                    build_side: ContractJoinSide::Left,
                    distribution: ContractJoinDistribution::BroadcastBuild,
                    ..
                }
            ),
            "{kind:?}"
        );
    }
}

#[test]
fn broadcast_hash_join_accepts_replication_preserved_by_project_and_filter() {
    let left = column(1, "left_key", DataType::Int64, false);
    let right = column(2, "right_key", DataType::Int64, false);
    for exchanged in [true, false] {
        let source = values(vec![right.clone()], vec![vec![literal_int(1)]]);
        let source = if exchanged {
            redistribute(source, RedistributeMode::Broadcast)
        } else {
            source
        };
        let filtered = PhysicalPlanNode {
            kind: PhysicalPlanKind::Filter(PlanFilterNode {
                predicate: literal_bool(true),
            }),
            children: vec![source],
            output_columns: vec![right.clone()],
            stats: stats(),
            probe_runtime_filters: Vec::new(),
        };
        let projected = PhysicalPlanNode {
            kind: PhysicalPlanKind::Project(PlanProjectNode {
                items: vec![ProjectItem {
                    expr: column_ref(&right),
                    output_name: right.name.clone(),
                    output_column_id: right.column_id,
                }],
                output_qualifier: None,
            }),
            children: vec![filtered],
            output_columns: vec![right.clone()],
            stats: stats(),
            probe_runtime_filters: Vec::new(),
        };
        let joined = hash_join(
            crate::common::JoinKind::Inner,
            PhysicalHashJoinBuildSide::Right,
            SqlJoinDistribution::Broadcast,
            Some(JoinExecutionMode::Broadcast),
            values(vec![left.clone()], vec![vec![literal_int(1)]]),
            projected,
            vec![left.clone(), right.clone()],
        );
        if exchanged {
            let plan = finish_for_test(&joined).unwrap();
            let fragment = &plan.fragments()[&ROOT_FRAGMENT_ID];
            let root = &fragment.nodes()[&fragment.root()];
            assert_eq!(
                root.required_inputs[1].distribution,
                Distribution::Broadcast
            );
            assert_eq!(
                root.required_inputs[1].row_multiplicity,
                RowMultiplicity::Replicated
            );
            assert_eq!(
                root.required_inputs[0].row_multiplicity,
                RowMultiplicity::SingleCopy
            );
            assert!(plan.edges().values().any(|edge| {
                edge.partitioning.destination == Distribution::Broadcast
                    && edge.partitioning.destination_multiplicity == RowMultiplicity::Replicated
            }));
        } else {
            assert!(
                matches!(
                    finish_for_test(&joined),
                    Err(ContractLoweringError::PropertyRequirementUnsatisfied {
                        node: "HashJoin",
                        ..
                    })
                ),
                "the planner's Broadcast mode cannot manufacture replication"
            );
        }
    }
}

#[test]
fn shuffle_hash_join_allocates_one_shared_key_aligned_scheme() {
    let left = column(1, "left_key", DataType::Int64, false);
    let right = column(2, "right_key", DataType::Int64, false);
    let hash_join = hash_join(
        crate::common::JoinKind::Inner,
        PhysicalHashJoinBuildSide::Right,
        SqlJoinDistribution::Shuffle,
        Some(JoinExecutionMode::Partitioned),
        redistribute(
            values(vec![left.clone()], vec![vec![literal_int(1)]]),
            RedistributeMode::Hash {
                cols: vec![left.column_id],
                source: crate::planner::physical::HashSource::ShuffleJoin,
            },
        ),
        redistribute(
            values(vec![right.clone()], vec![vec![literal_int(1)]]),
            RedistributeMode::Hash {
                cols: vec![right.column_id],
                source: crate::planner::physical::HashSource::ShuffleJoin,
            },
        ),
        vec![left, right],
    );
    let final_plan = finish_for_test(&hash_join).unwrap();
    let fragment = final_plan.fragments().get(&ROOT_FRAGMENT_ID).unwrap();
    let root = fragment.nodes().get(&fragment.root()).unwrap();
    let NodeKind::HashJoin {
        distribution: ContractJoinDistribution::Partitioned,
        ..
    } = &root.kind
    else {
        panic!("expected partitioned hash join")
    };
    let left_scheme = match &root.required_inputs[0].distribution {
        Distribution::Hash { scheme, .. } => scheme,
        other => panic!("expected left hash distribution, got {other:?}"),
    };
    let right_scheme = match &root.required_inputs[1].distribution {
        Distribution::Hash { scheme, .. } => scheme,
        other => panic!("expected right hash distribution, got {other:?}"),
    };
    assert_eq!(left_scheme, right_scheme);
}

#[test]
fn shared_shuffle_imports_preserve_hidden_join_key_display_names() {
    for kind in [
        crate::common::JoinKind::Inner,
        crate::common::JoinKind::LeftOuter,
        crate::common::JoinKind::LeftSemi,
        crate::common::JoinKind::LeftAnti,
    ] {
        let left = column(1, "l.k", DataType::Int64, false);
        let right = column(2, "r.k", DataType::Int64, false);
        let mut output = vec![left.clone()];
        if matches!(
            kind,
            crate::common::JoinKind::Inner | crate::common::JoinKind::LeftOuter
        ) {
            let mut visible_right = right.clone();
            visible_right.value_type = visible_right
                .value_type
                .with_nullable(kind == crate::common::JoinKind::LeftOuter)
                .unwrap();
            output.push(visible_right);
        }
        let plan = hash_join(
            kind,
            PhysicalHashJoinBuildSide::Right,
            SqlJoinDistribution::Shuffle,
            Some(JoinExecutionMode::Partitioned),
            redistribute(
                values(vec![left.clone()], vec![vec![literal_int(1)]]),
                RedistributeMode::Hash {
                    cols: vec![left.column_id],
                    source: crate::planner::physical::HashSource::ShuffleJoin,
                },
            ),
            redistribute(
                values(vec![right.clone()], vec![vec![literal_int(1)]]),
                RedistributeMode::Hash {
                    cols: vec![right.column_id],
                    source: crate::planner::physical::HashSource::ShuffleJoin,
                },
            ),
            output,
        );
        let completed = finish_for_test(&plan).unwrap();
        let text = crate::explain::completed_tree::render_completed_plan_tree(
            &completed,
            crate::explain::ExplainLevel::Verbose,
            &crate::compiler::SqlCompileControl::unbounded(),
        )
        .unwrap()
        .join("\n");
        assert!(text.contains("eq: [l.k = r.k]"), "{kind:?}: {text}");
        // Check the import contract itself rather than just the final text:
        // each new receiver identity carries exactly its sender's name.
        for edge in completed.edges().values() {
            for (source, destination) in edge.destination.receive_mapping.iter() {
                let name = |fragment, value| {
                    completed
                        .annotations()
                        .iter()
                        .find(|annotation| {
                            annotation.subject
                                == novarocks_physical_plan::AnnotationSubject::Value(
                                    fragment, value,
                                )
                                && annotation.key.as_ref() == "sql.display_name"
                        })
                        .map(|annotation| annotation.value.as_ref())
                        .expect("named exchange value")
                };
                assert_eq!(
                    name(edge.source.fragment, *source),
                    name(edge.destination.fragment, *destination)
                );
            }
        }
    }
}

#[test]
fn singleton_outer_hash_join_finishes_with_explicit_cast_expression_key() {
    for kind in [
        crate::common::JoinKind::RightOuter,
        crate::common::JoinKind::FullOuter,
    ] {
        let left = column(1, "left_key", DataType::Int64, false);
        let right = column(2, "right_key", DataType::Int32, false);
        let mut output_left = left.clone();
        output_left.value_type = output_left.value_type.with_nullable(true).unwrap();
        let mut output_right = right.clone();
        if kind == crate::common::JoinKind::FullOuter {
            output_right.value_type = output_right.value_type.with_nullable(true).unwrap();
        }
        let mut hash_join = hash_join(
            kind,
            PhysicalHashJoinBuildSide::Right,
            SqlJoinDistribution::Singleton,
            Some(JoinExecutionMode::Singleton),
            values(vec![left], vec![vec![literal_int(1)]]),
            values(vec![right.clone()], vec![vec![literal_int32(1)]]),
            vec![output_left, output_right],
        );
        let PhysicalPlanKind::HashJoin(join) = &mut hash_join.kind else {
            unreachable!("hash_join fixture always constructs HashJoin")
        };
        join.condition.keys_mut()[0].right = TypedExpr {
            kind: ExprKind::Cast {
                cast_mode: None,
                expr: novarocks_sql_parser::ast::AstBox::new(column_ref(&right)),
                target: DataType::Int64,
                decimal_overflow_policy: novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
            },
            value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int64, false),
        };

        let final_plan = finish_for_test(&hash_join).expect("singleton outer join must finish");
        let fragment = final_plan.fragments().get(&ROOT_FRAGMENT_ID).unwrap();
        let root = fragment.nodes().get(&fragment.root()).unwrap();
        assert!(matches!(
            root.kind,
            NodeKind::HashJoin {
                distribution: ContractJoinDistribution::Singleton,
                ..
            }
        ));
        assert!(root.required_inputs.iter().all(|required| {
            required.distribution == Distribution::Singleton
                && required.row_multiplicity == RowMultiplicity::SingleCopy
        }));
        assert_eq!(root.output_properties.distribution, Distribution::Singleton);
        assert_eq!(
            root.output_properties.row_multiplicity,
            RowMultiplicity::SingleCopy
        );
    }
}

#[test]
fn composite_shuffle_requires_every_key_in_the_original_order() {
    let left = column(1, "left_key", DataType::Int64, false);
    let right = column(2, "right_key", DataType::Int64, false);
    let private = column(3, "private", DataType::Int64, false);
    let other = column(4, "other", DataType::Int64, false);
    let expected = vec![left.column_id, private.column_id];
    for cols in [
        expected.clone(),
        vec![left.column_id],
        vec![private.column_id, left.column_id],
    ] {
        let valid = cols == expected;
        let exchange = |columns, cols| {
            redistribute(
                values(columns, vec![vec![literal_int(1), literal_int(2)]]),
                RedistributeMode::Hash {
                    cols,
                    source: crate::planner::physical::HashSource::ShuffleJoin,
                },
            )
        };
        let mut plan = hash_join(
            crate::common::JoinKind::Inner,
            PhysicalHashJoinBuildSide::Right,
            SqlJoinDistribution::Shuffle,
            Some(JoinExecutionMode::Partitioned),
            exchange(vec![left.clone(), private.clone()], cols),
            exchange(
                vec![right.clone(), other.clone()],
                vec![right.column_id, other.column_id],
            ),
            vec![left.clone(), right.clone(), other.clone()],
        );
        let PhysicalPlanKind::HashJoin(join) = &mut plan.kind else {
            unreachable!()
        };
        let mut key = join.condition.keys()[0].clone();
        key.left = column_ref(&private);
        key.right = column_ref(&other);
        key.facts.private_left = Some(private.column_id);
        key.facts.runtime_filter_eligible = false;
        join.condition.keys_mut().push(key);
        let result = finish_for_test(&plan);
        if valid {
            let completed = result.unwrap();
            let fragment = &completed.fragments()[&ROOT_FRAGMENT_ID];
            let root = &fragment.nodes()[&fragment.root()];
            assert_eq!(
                root.output_properties.distribution,
                Distribution::Unconstrained
            );
            assert_eq!(root.output.columns.len(), 3);

            // RF eligibility is deliberately false for both versions. Only
            // the FE's private marker prevents this second position moving.
            let PhysicalPlanKind::HashJoin(join) = &mut plan.kind else {
                unreachable!()
            };
            join.condition.keys_mut()[1].facts.private_left = None;
            join.output_hash_keys = Some(vec![left.column_id, other.column_id]);
            let completed = finish_for_test(&plan).unwrap();
            let fragment = &completed.fragments()[&ROOT_FRAGMENT_ID];
            let root = &fragment.nodes()[&fragment.root()];
            let Distribution::Hash { scheme, .. } = &root.required_inputs[0].distribution else {
                panic!("partitioned input")
            };
            assert_eq!(
                root.output_properties.distribution,
                Distribution::Hash {
                    keys: Box::new([root.output.columns[0], root.output.columns[2]]),
                    scheme: scheme.clone(),
                }
            );
            let PhysicalPlanKind::HashJoin(join) = &mut plan.kind else {
                unreachable!()
            };
            join.output_hash_keys = Some(vec![left.column_id, right.column_id]);
            assert!(matches!(
                finish_for_test(&plan),
                Err(ContractLoweringError::InvalidJoin {
                    node: "HashJoin",
                    ..
                })
            ));
        } else {
            assert!(matches!(
                result,
                Err(ContractLoweringError::PropertyRequirementUnsatisfied {
                    node: "HashJoin",
                    ..
                })
            ));
        }
    }
}

#[test]
fn projected_key_cannot_reacquire_a_filter_during_lowering() {
    let left = column(1, "private", DataType::Int64, false);
    let right = column(2, "right_key", DataType::Int64, false);
    let mut plan = hash_join(
        crate::common::JoinKind::Inner,
        PhysicalHashJoinBuildSide::Right,
        SqlJoinDistribution::Singleton,
        Some(JoinExecutionMode::Singleton),
        values(vec![left.clone()], vec![vec![literal_int(1)]]),
        values(vec![right.clone()], vec![vec![literal_int(1)]]),
        vec![right],
    );
    attach_singleton_join_runtime_filter(&mut plan, 7, false, true);
    let PhysicalPlanKind::HashJoin(join) = &mut plan.kind else {
        unreachable!()
    };
    let key = &mut join.condition.keys_mut()[0];
    key.facts.private_left = Some(left.column_id);
    key.facts.runtime_filter_eligible = false;
    let completed = finish_for_test(&plan).unwrap();
    assert!(completed.runtime_filters().is_empty());
}

#[test]
fn partitioned_subtrees_share_the_destination_fragment_space_without_new_exchanges() {
    let input = |id, name| {
        let key = column(id, name, DataType::Int64, false);
        redistribute(
            values(vec![key.clone()], vec![vec![literal_int(1)]]),
            RedistributeMode::Hash {
                cols: vec![key.column_id],
                source: crate::planner::physical::HashSource::ShuffleJoin,
            },
        )
    };
    let join = |left: PhysicalPlanNode, right: PhysicalPlanNode| {
        let output = [left.output_columns.clone(), right.output_columns.clone()].concat();
        hash_join(
            crate::common::JoinKind::Inner,
            PhysicalHashJoinBuildSide::Right,
            SqlJoinDistribution::Shuffle,
            Some(JoinExecutionMode::Partitioned),
            left,
            right,
            output,
        )
    };
    let left = join(input(1, "ak"), input(2, "bk"));
    let right = join(input(3, "ck"), input(4, "dk"));
    let plan = finish_for_test(&join(left, right)).unwrap();
    let fragment = &plan.fragments()[&ROOT_FRAGMENT_ID];
    let top = &fragment.nodes()[&fragment.root()];
    let Distribution::Hash { scheme, .. } = &top.required_inputs[0].distribution else {
        panic!("expected a hash partition")
    };
    for (id, required) in top.inputs.iter().zip(&top.required_inputs) {
        let child = &fragment.nodes()[id];
        assert!(matches!(
            child.kind,
            NodeKind::HashJoin {
                distribution: ContractJoinDistribution::Partitioned,
                ..
            }
        ));
        assert_eq!(required.distribution, child.output_properties.distribution);
        assert!(
            matches!(&required.distribution,Distribution::Hash {scheme:actual,..} if actual==scheme)
        );
    }
    assert_eq!(plan.edges().len(), 4);
}
