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

//! Inspect the alternatives and private key identities before the cost model chooses a plan.

use super::*;
use crate::analysis::{ExprKind, JoinKind, TypedExpr};
use crate::column_id::ColumnId;
use crate::optimizer::derive::PropertyAlternativeKind;
use crate::optimizer::property::HashSource;
use crate::optimizer::scalar::ScalarArena;

use crate::planner::optimizer_bridge::scalar::intern_typed;
use std::ops::{Deref, DerefMut};

fn col(id: u32) -> TypedExpr {
    col_with_type(id, arrow::datatypes::DataType::Int64)
}

fn col_with_type(id: u32, data_type: arrow::datatypes::DataType) -> TypedExpr {
    TypedExpr {
        kind: ExprKind::ColumnRef {
            column_id: ColumnId(id),
            qualifier: None,
            column: format!("c{id}"),
        },
        value_type: novarocks_scalar_types::FunctionValueType::new(data_type, false),
    }
}

fn nested_col(id: u32) -> TypedExpr {
    TypedExpr {
        kind: ExprKind::Nested(novarocks_sql_parser::ast::AstBox::new(col(id))),
        value_type: novarocks_scalar_types::FunctionValueType::new(
            arrow::datatypes::DataType::Int64,
            false,
        ),
    }
}

fn cast_col(id: u32, target: arrow::datatypes::DataType) -> TypedExpr {
    let input = col(id);
    TypedExpr {
        kind: ExprKind::Cast {
            cast_mode: None,
            expr: novarocks_sql_parser::ast::AstBox::new(input),
            target: target.clone(),
            decimal_overflow_policy: novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
        },
        value_type: novarocks_scalar_types::FunctionValueType::new(target, false),
    }
}

struct TestHashJoinOp {
    scalars: ScalarArena,
    op: PhysicalHashJoinOp,
}

impl Deref for TestHashJoinOp {
    type Target = PhysicalHashJoinOp;

    fn deref(&self) -> &Self::Target {
        &self.op
    }
}

impl DerefMut for TestHashJoinOp {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.op
    }
}

impl TestHashJoinOp {
    fn derive_output(&self, children: &[&PhysicalPropertySet]) -> PhysicalPropertySet {
        self.op.derive_output(&self.scalars, children)
    }

    fn derive_required(
        &self,
        parent_required: &PhysicalPropertySet,
        num_children: usize,
    ) -> Vec<PhysicalPropertySet> {
        self.op
            .derive_required(&self.scalars, parent_required, num_children)
    }

    fn derive_required_alternatives(
        &self,
        parent_required: &PhysicalPropertySet,
        num_children: usize,
    ) -> Vec<ChildRequirementAlternative> {
        self.op
            .derive_required_alternatives(&self.scalars, parent_required, num_children)
    }
}

fn eq(left: TypedExpr, right: TypedExpr) -> (TypedExpr, TypedExpr, bool) {
    (left, right, false)
}

fn null_safe_eq(left: TypedExpr, right: TypedExpr) -> (TypedExpr, TypedExpr, bool) {
    (left, right, true)
}

fn join_op(
    join_type: JoinKind,
    eq_conditions: Vec<(TypedExpr, TypedExpr, bool)>,
    distribution: JoinDistribution,
) -> TestHashJoinOp {
    let mut scalars = ScalarArena::new();
    let eq_conditions = eq_conditions
        .into_iter()
        .map(|(left, right, null_safe)| PhysicalHashJoinEqCondition {
            facts: crate::optimizer::operator::HashJoinKeyFacts::new(true),
            left: intern_typed(
                &mut scalars,
                &left,
                crate::optimizer::test_optimizer_control(),
            )
            .unwrap(),
            right: intern_typed(
                &mut scalars,
                &right,
                crate::optimizer::test_optimizer_control(),
            )
            .unwrap(),
            null_safe,
            match_relation: novarocks_scalar_types::JoinKeyMatch::Grouping,
        })
        .collect();
    TestHashJoinOp {
        scalars,
        op: PhysicalHashJoinOp {
            join_type,
            build_side: crate::optimizer::operator::default_hash_join_build_side(join_type)
                .expect("hash-join property fixture uses a legal join kind"),
            distribution,
            condition: novarocks_physical_plan::HashJoinCondition::Ordinary {
                keys: eq_conditions,
                residual: None,
            },
        },
    }
}

fn broadcast_inner(eq_left: u32, eq_right: u32) -> TestHashJoinOp {
    join_op(
        JoinKind::Inner,
        vec![eq(col(eq_left), col(eq_right))],
        JoinDistribution::Broadcast,
    )
}

#[test]
fn mark_hash_join_offers_only_singleton_and_broadcast_and_preserves_probe() {
    let mark = JoinKind::LeftMark {
        nullable: true,
        mark: ColumnId(99),
    };
    let join_op = |kind, keys, distribution| {
        let mut join = join_op(kind, keys, distribution);
        join.op.condition = novarocks_physical_plan::HashJoinCondition::NullAwareEqual {
            member_relation: novarocks_scalar_types::KeyRelation::Identical,
            value_equal_keys: join.op.condition.keys().clone(),
            scope_keys: vec![],
            eligibility: None,
        };
        join
    };
    let op = join_op(mark, vec![eq(col(10), col(20))], JoinDistribution::Unknown);
    let alternatives = op.derive_required_alternatives(&PhysicalPropertySet::any(), 2);
    assert_eq!(alternatives.len(), 2);
    assert_eq!(alternatives[0].kind, PropertyAlternativeKind::SingletonJoin);
    assert_eq!(alternatives[1].kind, PropertyAlternativeKind::BroadcastJoin);
    let broadcast = join_op(
        mark,
        vec![eq(col(10), col(20))],
        JoinDistribution::Broadcast,
    );
    let probe = PhysicalPropertySet {
        distribution: DistributionSpec::shuffle_agg([ColumnId(10)]),
        ordering: OrderingSpec::Any,
    };
    assert_eq!(
        broadcast.derive_output(&[&probe, &PhysicalPropertySet::gather()]),
        probe
    );
    for distribution in [JoinDistribution::Shuffle, JoinDistribution::Colocate] {
        let rejected = join_op(mark, vec![eq(col(10), col(20))], distribution);
        assert!(
            rejected
                .derive_required_alternatives(&PhysicalPropertySet::any(), 2)
                .is_empty()
        );
    }
}

#[test]
fn hash_join_broadcast_inner_preserves_left_distribution() {
    let op = broadcast_inner(10, 20);
    let left_out = PhysicalPropertySet {
        distribution: DistributionSpec::shuffle_agg([ColumnId(10)]),
        ordering: OrderingSpec::Any,
    };
    let right_out = PhysicalPropertySet::gather();
    let out = op.derive_output(&[&left_out, &right_out]);
    assert_eq!(out.distribution, left_out.distribution);
    assert_eq!(out.ordering, OrderingSpec::Any);
}

#[test]
fn hash_join_broadcast_inner_inherits_shuffle_join_distribution() {
    let op = broadcast_inner(10, 20);
    let left_out = PhysicalPropertySet {
        distribution: DistributionSpec::shuffle_join([ColumnId(10)]),
        ordering: OrderingSpec::Any,
    };
    let right_out = PhysicalPropertySet::gather();
    let out = op.derive_output(&[&left_out, &right_out]);
    assert_eq!(out, left_out);
}

#[test]
fn hash_join_unknown_distribution_enumerates_implementation_alternatives() {
    let op = join_op(
        JoinKind::Inner,
        vec![eq(col(10), col(20))],
        JoinDistribution::Unknown,
    );

    let alternatives = op.derive_required_alternatives(&PhysicalPropertySet::any(), 2);
    assert_eq!(alternatives.len(), 2);
    assert_eq!(alternatives[0].kind, PropertyAlternativeKind::BroadcastJoin);
    assert_eq!(
        alternatives[0].child_props[0].distribution,
        DistributionSpec::Any
    );
    assert_eq!(
        alternatives[0].child_props[1].distribution,
        DistributionSpec::Broadcast
    );
    assert_eq!(alternatives[1].kind, PropertyAlternativeKind::ShuffleJoin);
    assert_eq!(
        alternatives[1].child_props[0].distribution,
        DistributionSpec::shuffle_join([ColumnId(10)])
    );
    assert_eq!(
        alternatives[1].child_props[1].distribution,
        DistributionSpec::shuffle_join([ColumnId(20)])
    );
}

#[test]
fn hash_join_unknown_distribution_uses_singleton_for_expression_keys() {
    let op = join_op(
        JoinKind::Inner,
        vec![eq(col(10), col(20)), eq(nested_col(11), nested_col(21))],
        JoinDistribution::Unknown,
    );

    let alternatives = op.derive_required_alternatives(&PhysicalPropertySet::any(), 2);
    assert_eq!(alternatives.len(), 2);
    assert_eq!(alternatives[0].kind, PropertyAlternativeKind::BroadcastJoin);
    assert_eq!(alternatives[1].kind, PropertyAlternativeKind::SingletonJoin);
    assert_eq!(
        alternatives[1].child_props,
        vec![PhysicalPropertySet::gather(), PhysicalPropertySet::gather()]
    );
}

#[test]
fn canonical_json_join_projects_private_shuffle_keys_but_keeps_broadcast_available() {
    let mut op = join_op(
        JoinKind::Inner,
        vec![
            eq(col(10), col(20)),
            eq(
                col_with_type(11, DataType::BinaryView),
                col_with_type(21, DataType::BinaryView),
            ),
        ],
        JoinDistribution::Unknown,
    );
    op.condition.keys_mut()[1].match_relation = novarocks_scalar_types::JoinKeyMatch::JsonCanonical;
    op.condition.keys_mut()[1].facts.private_left = Some(ColumnId(11));
    op.condition.keys_mut()[1].facts.private_right = Some(ColumnId(21));

    let alternatives = op.derive_required_alternatives(&PhysicalPropertySet::any(), 2);
    assert_eq!(alternatives[0].kind, PropertyAlternativeKind::BroadcastJoin);
    let partitioned = &alternatives[1];
    assert_eq!(partitioned.kind, PropertyAlternativeKind::ShuffleJoin);
    assert_eq!(
        partitioned.child_props[0].distribution,
        DistributionSpec::shuffle_join([ColumnId(10), ColumnId(11)])
    );
    assert_eq!(
        partitioned.child_props[1].distribution,
        DistributionSpec::shuffle_join([ColumnId(20), ColumnId(21)])
    );
    assert_eq!(
        op.op.derive_output_for_alternative(
            &op.scalars,
            &[&partitioned.child_props[0], &partitioned.child_props[1]],
            &partitioned.kind,
            &[ColumnId(10), ColumnId(20)],
            &[],
        ),
        PhysicalPropertySet::any(),
    );
}

#[test]
fn hash_join_unknown_distribution_includes_shuffle_for_null_safe_keys() {
    let op = join_op(
        JoinKind::Inner,
        vec![null_safe_eq(col(10), col(20)), eq(col(11), col(21))],
        JoinDistribution::Unknown,
    );

    let alternatives = op.derive_required_alternatives(&PhysicalPropertySet::any(), 2);
    assert_eq!(alternatives.len(), 2);
    assert_eq!(alternatives[0].kind, PropertyAlternativeKind::BroadcastJoin);
    assert_eq!(alternatives[1].kind, PropertyAlternativeKind::ShuffleJoin);
    assert_eq!(
        alternatives[1].child_props[0].distribution,
        DistributionSpec::shuffle_join([ColumnId(10), ColumnId(11)])
    );
    assert_eq!(
        alternatives[1].child_props[1].distribution,
        DistributionSpec::shuffle_join([ColumnId(20), ColumnId(21)])
    );
}

#[test]
fn only_the_unpreserved_build_of_a_join_can_be_broadcast() {
    use crate::optimizer::operator::HashJoinBuildSide::{Left, Right};
    let any = PhysicalPropertySet::any();
    for (kind, copyable) in [
        (JoinKind::LeftOuter, Some(Right)),
        (JoinKind::LeftSemi, Some(Right)),
        (JoinKind::LeftAnti, Some(Right)),
        (JoinKind::RightOuter, Some(Left)),
        (JoinKind::RightSemi, Some(Left)),
        (JoinKind::RightAnti, Some(Left)),
        (JoinKind::FullOuter, None),
    ] {
        for side in [Left, Right] {
            let mut op = join_op(kind, vec![eq(col(10), col(20))], JoinDistribution::Unknown);
            op.build_side = side;
            let mut alternatives = op.derive_required_alternatives(&any, 2);
            let shuffle = alternatives.pop().unwrap();
            assert_eq!(shuffle.kind, PropertyAlternativeKind::ShuffleJoin);
            // Both inputs keep the comparison order whichever one is built.
            assert_eq!(
                shuffle
                    .child_props
                    .iter()
                    .map(|p| p.distribution.clone())
                    .collect::<Vec<_>>(),
                [10, 20].map(|id| DistributionSpec::shuffle_join([ColumnId(id)]))
            );
            let broadcast = alternatives.pop();
            assert!(alternatives.is_empty());
            assert_eq!(broadcast.is_some(), copyable == Some(side), "{kind:?}");
            if let Some(broadcast) = broadcast {
                assert_eq!(broadcast.kind, PropertyAlternativeKind::BroadcastJoin);
                assert_eq!(
                    broadcast.child_props[side.input_ordinal()],
                    PhysicalPropertySet::broadcast()
                );
                assert_eq!(broadcast.child_props[side.probe_ordinal()], any);
            }
        }
    }
}

#[test]
fn hash_join_legacy_concrete_distribution_limits_alternatives() {
    let mut op = join_op(
        JoinKind::Inner,
        vec![eq(col(10), col(20))],
        JoinDistribution::Broadcast,
    );

    let broadcast = op.derive_required_alternatives(&PhysicalPropertySet::any(), 2);
    assert_eq!(broadcast.len(), 1);
    assert_eq!(broadcast[0].kind, PropertyAlternativeKind::BroadcastJoin);

    op.join_type = crate::analysis::JoinKind::RightOuter;
    let right_outer_broadcast = op.derive_required_alternatives(&PhysicalPropertySet::any(), 2);
    assert_eq!(right_outer_broadcast.len(), 1);
    assert_eq!(
        right_outer_broadcast[0].kind,
        PropertyAlternativeKind::ShuffleJoin
    );

    op.join_type = crate::analysis::JoinKind::Inner;
    op.distribution = JoinDistribution::Shuffle;
    let shuffle = op.derive_required_alternatives(&PhysicalPropertySet::any(), 2);
    assert_eq!(shuffle.len(), 1);
    assert_eq!(shuffle[0].kind, PropertyAlternativeKind::ShuffleJoin);

    op.distribution = JoinDistribution::Colocate;
    let colocate = op.derive_required_alternatives(&PhysicalPropertySet::any(), 2);
    assert_eq!(colocate.len(), 1);
    assert_eq!(colocate[0].kind, PropertyAlternativeKind::Default);
}

#[test]
fn hash_join_shuffle_alternative_aligns_with_parent_required_order() {
    let op = join_op(
        JoinKind::Inner,
        vec![eq(col(10), col(20)), eq(col(11), col(21))],
        JoinDistribution::Unknown,
    );
    let parent = PhysicalPropertySet {
        distribution: DistributionSpec::shuffle_join([ColumnId(11), ColumnId(10)]),
        ordering: OrderingSpec::Any,
    };

    let alternatives = op.derive_required_alternatives(&parent, 2);
    let shuffle = alternatives
        .iter()
        .find(|alt| alt.kind == PropertyAlternativeKind::ShuffleJoin)
        .expect("shuffle alternative");

    assert_eq!(
        shuffle.child_props[0].distribution,
        DistributionSpec::shuffle_join([ColumnId(11), ColumnId(10)])
    );
    assert_eq!(
        shuffle.child_props[1].distribution,
        DistributionSpec::shuffle_join([ColumnId(21), ColumnId(20)])
    );
}

#[test]
fn hash_join_shuffle_alignment_rejects_duplicate_eq_pair_matches() {
    let op = join_op(
        JoinKind::Inner,
        vec![eq(col(10), col(20)), eq(col(11), col(21))],
        JoinDistribution::Unknown,
    );
    let parent = PhysicalPropertySet {
        distribution: DistributionSpec::shuffle_join([ColumnId(10), ColumnId(20)]),
        ordering: OrderingSpec::Any,
    };

    let alternatives = op.derive_required_alternatives(&parent, 2);
    let shuffle = alternatives
        .iter()
        .find(|alt| alt.kind == PropertyAlternativeKind::ShuffleJoin)
        .expect("shuffle alternative");
    assert_eq!(
        shuffle.child_props[0].distribution,
        DistributionSpec::shuffle_join([ColumnId(10), ColumnId(11)])
    );
    assert_eq!(
        shuffle.child_props[1].distribution,
        DistributionSpec::shuffle_join([ColumnId(20), ColumnId(21)])
    );
}

#[test]
fn hash_join_shuffle_alignment_rejects_duplicate_single_side_keys() {
    let op = join_op(
        JoinKind::Inner,
        vec![eq(col(10), col(20)), eq(col(10), col(21))],
        JoinDistribution::Unknown,
    );
    let parent = PhysicalPropertySet {
        distribution: DistributionSpec::shuffle_join([ColumnId(20), ColumnId(21)]),
        ordering: OrderingSpec::Any,
    };

    let alternatives = op.derive_required_alternatives(&parent, 2);
    let shuffle = alternatives
        .iter()
        .find(|alt| alt.kind == PropertyAlternativeKind::ShuffleJoin)
        .expect("shuffle alternative");
    assert_eq!(
        shuffle.child_props[0].distribution,
        DistributionSpec::HashPartitioned {
            cols: vec![ColumnId(10), ColumnId(10)],
            source: HashSource::ShuffleJoin,
        }
    );
    assert_eq!(
        shuffle.child_props[1].distribution,
        DistributionSpec::shuffle_join([ColumnId(20), ColumnId(21)])
    );
}

#[test]
fn hash_join_shuffle_alignment_rejects_mixed_side_parent_keys() {
    let op = join_op(
        JoinKind::Inner,
        vec![eq(col(10), col(20)), eq(col(11), col(21))],
        JoinDistribution::Unknown,
    );
    let parent = PhysicalPropertySet {
        distribution: DistributionSpec::shuffle_join([ColumnId(10), ColumnId(21)]),
        ordering: OrderingSpec::Any,
    };

    let alternatives = op.derive_required_alternatives(&parent, 2);
    let shuffle = alternatives
        .iter()
        .find(|alt| alt.kind == PropertyAlternativeKind::ShuffleJoin)
        .expect("shuffle alternative");
    assert_eq!(
        shuffle.child_props[0].distribution,
        DistributionSpec::shuffle_join([ColumnId(10), ColumnId(11)])
    );
    assert_eq!(
        shuffle.child_props[1].distribution,
        DistributionSpec::shuffle_join([ColumnId(20), ColumnId(21)])
    );
}

#[test]
fn hash_join_right_outer_cast_key_does_not_emit_half_shuffle() {
    use crate::optimizer::operator::HashJoinBuildSide::{Left, Right};
    for (side, broadcasts) in [(Left, true), (Right, false)] {
        let mut op = join_op(
            JoinKind::RightOuter,
            vec![eq(col(10), cast_col(20, arrow::datatypes::DataType::Int64))],
            JoinDistribution::Unknown,
        );
        op.build_side = side;

        let mut alternatives = op.derive_required_alternatives(&PhysicalPropertySet::any(), 2);
        let gathered = alternatives.pop().unwrap();
        assert_eq!(gathered.kind, PropertyAlternativeKind::SingletonJoin);
        assert_eq!(
            gathered.child_props,
            vec![PhysicalPropertySet::gather(), PhysicalPropertySet::gather()]
        );
        assert_eq!(
            alternatives.iter().map(|alt| &alt.kind).collect::<Vec<_>>(),
            if broadcasts {
                vec![&PropertyAlternativeKind::BroadcastJoin]
            } else {
                vec![]
            }
        );
    }
}

#[test]
fn hash_join_unknown_string_int_key_uses_singleton_fallback() {
    let op = join_op(
        JoinKind::Inner,
        vec![eq(
            col_with_type(10, arrow::datatypes::DataType::Utf8),
            col_with_type(20, arrow::datatypes::DataType::Int32),
        )],
        JoinDistribution::Unknown,
    );

    let alternatives = op.derive_required_alternatives(&PhysicalPropertySet::any(), 2);
    assert_eq!(alternatives.len(), 2);
    assert_eq!(alternatives[0].kind, PropertyAlternativeKind::BroadcastJoin);
    assert_eq!(alternatives[1].kind, PropertyAlternativeKind::SingletonJoin);
}

#[test]
fn hash_join_forced_shuffle_mixed_type_key_becomes_singleton() {
    let op = join_op(
        JoinKind::RightOuter,
        vec![eq(
            col_with_type(10, arrow::datatypes::DataType::Utf8),
            col_with_type(20, arrow::datatypes::DataType::Int32),
        )],
        JoinDistribution::Shuffle,
    );

    let alternatives = op.derive_required_alternatives(&PhysicalPropertySet::any(), 2);
    assert_eq!(alternatives.len(), 1);
    assert_eq!(alternatives[0].kind, PropertyAlternativeKind::SingletonJoin);
    assert_eq!(
        alternatives[0].child_props,
        vec![PhysicalPropertySet::gather(), PhysicalPropertySet::gather()]
    );
}

#[test]
fn hash_join_mixed_integer_key_uses_singleton_instead_of_shuffle() {
    let op = join_op(
        JoinKind::Inner,
        vec![eq(
            col_with_type(10, arrow::datatypes::DataType::Int32),
            col_with_type(20, arrow::datatypes::DataType::Int64),
        )],
        JoinDistribution::Unknown,
    );

    let alternatives = op.derive_required_alternatives(&PhysicalPropertySet::any(), 2);
    let singleton = alternatives
        .iter()
        .find(|alt| alt.kind == PropertyAlternativeKind::SingletonJoin)
        .expect("mixed integer keys require an explicit common cast before shuffle");
    assert_eq!(
        singleton.child_props[0].distribution,
        DistributionSpec::Gather
    );
    assert_eq!(
        singleton.child_props[1].distribution,
        DistributionSpec::Gather
    );
}

#[test]
fn required_input_shuffle_join() {
    let left_key = TypedExpr {
        kind: ExprKind::ColumnRef {
            column_id: ColumnId(6),
            qualifier: Some("a".into()),
            column: "id".into(),
        },
        value_type: novarocks_scalar_types::FunctionValueType::new(
            arrow::datatypes::DataType::Int32,
            false,
        ),
    };
    let right_key = TypedExpr {
        kind: ExprKind::ColumnRef {
            column_id: ColumnId(7),
            qualifier: Some("b".into()),
            column: "id".into(),
        },
        value_type: novarocks_scalar_types::FunctionValueType::new(
            arrow::datatypes::DataType::Int32,
            false,
        ),
    };
    let op = join_op(
        JoinKind::Inner,
        vec![eq(left_key, right_key)],
        JoinDistribution::Shuffle,
    );
    let reqs = op.derive_required(&PhysicalPropertySet::any(), 2);
    assert_eq!(reqs.len(), 2);

    // Shuffle children must be partitioned by their own side of each eq
    // pair. Mixing both sides into each child is unsafe for qualified
    // self-joins because fragment building may resolve the other side by
    // name and create a different physical hash key.
    for (side_label, req, expected) in [
        ("left", &reqs[0], ColumnId(6)),
        ("right", &reqs[1], ColumnId(7)),
    ] {
        match &req.distribution {
            DistributionSpec::HashPartitioned { cols, source } => {
                assert_eq!(*source, HashSource::ShuffleJoin);
                assert_eq!(cols.as_slice(), &[expected], "{side_label} side");
            }
            other => panic!(
                "expected HashPartitioned for {} side, got {:?}",
                side_label, other
            ),
        }
    }
}

#[test]
fn shuffle_join_uses_paired_requests_and_preserves_probe_order() {
    let op = join_op(
        JoinKind::Inner,
        vec![eq(col(10), col(20)), eq(col(11), col(21))],
        JoinDistribution::Shuffle,
    );
    for source in [HashSource::ShuffleJoin, HashSource::ShuffleSet] {
        let parent = PhysicalPropertySet {
            distribution: DistributionSpec::hash_partitioned([ColumnId(21), ColumnId(20)], source),
            ordering: OrderingSpec::Any,
        };
        let reqs = op.derive_required(&parent, 2);
        assert_eq!(
            reqs[0].distribution,
            DistributionSpec::shuffle_join([ColumnId(11), ColumnId(10)])
        );
        assert_eq!(
            reqs[1].distribution,
            DistributionSpec::shuffle_join([ColumnId(21), ColumnId(20)])
        );
        assert_eq!(op.derive_output(&[&reqs[0], &reqs[1]]), reqs[0]);
    }
}

// ── Broadcast non-preserves-left → output stays Any ─────────────────────

fn broadcast_with_type(jk: crate::analysis::JoinKind) -> TestHashJoinOp {
    join_op(jk, vec![eq(col(10), col(20))], JoinDistribution::Broadcast)
}

#[test]
fn right_kinds_inherit_the_visible_probe_only_over_a_broadcast_left_build() {
    use crate::optimizer::operator::HashJoinBuildSide::{Left, Right};
    let probe = PhysicalPropertySet {
        distribution: DistributionSpec::shuffle_agg([ColumnId(20)]),
        ordering: OrderingSpec::Any,
    };
    let any = PhysicalPropertySet::any();
    for kind in [
        JoinKind::RightOuter,
        JoinKind::RightSemi,
        JoinKind::RightAnti,
    ] {
        let mut op = broadcast_with_type(kind);
        assert_eq!(op.build_side, Left);
        let copy = PhysicalPropertySet::broadcast();
        assert_eq!(op.derive_output(&[&copy, &probe]), probe, "{kind:?}");
        // Nothing is promised when the probe itself proves nothing.
        assert_eq!(op.derive_output(&[&copy, &any]), any, "{kind:?}");
        op.build_side = Right;
        assert_eq!(op.derive_output(&[&any, &copy]), any, "{kind:?}");
    }
}

#[test]
fn hash_join_broadcast_full_outer_returns_any() {
    let op = broadcast_with_type(crate::analysis::JoinKind::FullOuter);
    let left_out = PhysicalPropertySet {
        distribution: DistributionSpec::shuffle_agg([ColumnId(10)]),
        ordering: OrderingSpec::Any,
    };
    let out = op.derive_output(&[&left_out, &PhysicalPropertySet::gather()]);
    assert_eq!(out.distribution, DistributionSpec::Any);
}

// ── Task 18: Colocate preserves-left + negative ───────────────────────────

fn colocate_inner(eq_left: u32, eq_right: u32) -> TestHashJoinOp {
    join_op(
        JoinKind::Inner,
        vec![eq(col(eq_left), col(eq_right))],
        JoinDistribution::Colocate,
    )
}

#[test]
fn hash_join_colocate_inner_preserves_left_distribution() {
    let op = colocate_inner(10, 20);
    let left_out = PhysicalPropertySet {
        distribution: DistributionSpec::shuffle_agg([ColumnId(10)]),
        ordering: OrderingSpec::Any,
    };
    let right_out = PhysicalPropertySet {
        distribution: DistributionSpec::shuffle_agg([ColumnId(20)]),
        ordering: OrderingSpec::Any,
    };
    let out = op.derive_output(&[&left_out, &right_out]);
    assert_eq!(out, left_out);
}

#[test]
fn hash_join_colocate_right_outer_preserves_right() {
    let mut op = colocate_inner(10, 20);
    op.join_type = crate::analysis::JoinKind::RightOuter;
    let left_out = PhysicalPropertySet {
        distribution: DistributionSpec::shuffle_agg([ColumnId(10)]),
        ordering: OrderingSpec::Any,
    };
    let right_out = PhysicalPropertySet {
        distribution: DistributionSpec::shuffle_agg([ColumnId(20)]),
        ordering: OrderingSpec::Any,
    };
    let out = op.derive_output(&[&left_out, &right_out]);
    assert_eq!(out, right_out);
}

#[test]
fn hash_join_broadcast_required_never_pushes_hash_to_left() {
    let op = broadcast_inner(10, 20);
    let parent = PhysicalPropertySet {
        distribution: DistributionSpec::shuffle_agg([ColumnId(10)]),
        ordering: OrderingSpec::Any,
    };
    let reqs = op.derive_required(&parent, 2);
    assert_eq!(reqs[0].distribution, DistributionSpec::Any);
    assert_eq!(reqs[1].distribution, DistributionSpec::Gather);
}

#[test]
fn hash_join_broadcast_required_does_not_push_gather() {
    let op = broadcast_inner(10, 20);
    let parent = PhysicalPropertySet::gather();
    let reqs = op.derive_required(&parent, 2);
    assert_eq!(reqs[0].distribution, DistributionSpec::Any);
    assert_eq!(reqs[1].distribution, DistributionSpec::Gather);
}

#[test]
fn hash_join_broadcast_required_right_outer_gathers_its_left_build() {
    let op = broadcast_with_type(crate::analysis::JoinKind::RightOuter);
    let parent = PhysicalPropertySet {
        distribution: DistributionSpec::shuffle_agg([ColumnId(10)]),
        ordering: OrderingSpec::Any,
    };
    let reqs = op.derive_required(&parent, 2);
    assert_eq!(reqs[0].distribution, DistributionSpec::Gather);
    assert_eq!(reqs[1].distribution, DistributionSpec::Any);
}

#[test]
fn hash_join_colocate_required_returns_any_any() {
    let op = colocate_inner(10, 20);
    let parent = PhysicalPropertySet {
        distribution: DistributionSpec::shuffle_agg([ColumnId(10)]),
        ordering: OrderingSpec::Any,
    };
    let reqs = op.derive_required(&parent, 2);
    assert_eq!(reqs[0].distribution, DistributionSpec::Any);
    assert_eq!(reqs[1].distribution, DistributionSpec::Any);
}

#[test]
fn broadcast_output_left_any_stays_any() {
    let op = broadcast_inner(10, 20);
    let left_out = PhysicalPropertySet::any();
    let right_out = PhysicalPropertySet::gather();
    let out = op.derive_output(&[&left_out, &right_out]);
    assert_eq!(out.distribution, DistributionSpec::Any);
}

#[test]
fn broadcast_keeps_the_existing_probe_layout() {
    let probe = PhysicalPropertySet {
        distribution: DistributionSpec::shuffle_join([ColumnId(10)]),
        ordering: OrderingSpec::Any,
    };
    for kind in [
        JoinKind::Inner,
        JoinKind::LeftOuter,
        JoinKind::LeftSemi,
        JoinKind::LeftAnti,
    ] {
        let op = broadcast_with_type(kind);
        for input in [&probe, &PhysicalPropertySet::gather()] {
            assert_eq!(
                op.derive_output(&[input, &PhysicalPropertySet::broadcast()]),
                *input
            );
        }
    }
}

#[test]
fn outer_and_selection_shuffle_outputs_keep_only_published_partition_keys() {
    for (kind, expected) in [
        (JoinKind::LeftOuter, vec![ColumnId(10)]),
        (JoinKind::LeftSemi, vec![ColumnId(10)]),
        (JoinKind::LeftAnti, vec![ColumnId(10)]),
        (JoinKind::NullAwareLeftAnti, vec![ColumnId(10)]),
        (JoinKind::RightOuter, vec![ColumnId(20)]),
        (JoinKind::RightSemi, vec![ColumnId(20)]),
        (JoinKind::RightAnti, vec![ColumnId(20)]),
    ] {
        let op = join_op(kind, vec![eq(col(10), col(20))], JoinDistribution::Shuffle);
        let left = PhysicalPropertySet {
            distribution: DistributionSpec::shuffle_join([ColumnId(10)]),
            ordering: OrderingSpec::Any,
        };
        let right = PhysicalPropertySet {
            distribution: DistributionSpec::shuffle_join([ColumnId(20)]),
            ordering: OrderingSpec::Any,
        };
        let out = op.derive_output(&[&left, &right]);
        assert_eq!(
            out.distribution,
            DistributionSpec::shuffle_join(expected),
            "{kind:?}"
        );
        assert_eq!(
            op.derive_output(&[&PhysicalPropertySet::any(), &PhysicalPropertySet::any()])
                .distribution,
            DistributionSpec::Any,
            "{kind:?}: absent facts grant no partition property"
        );
    }
    let full = join_op(
        JoinKind::FullOuter,
        vec![eq(col(10), col(20))],
        JoinDistribution::Shuffle,
    );
    assert_eq!(
        full.derive_output(&[&PhysicalPropertySet::any(), &PhysicalPropertySet::any()])
            .distribution,
        DistributionSpec::Any
    );
}

#[test]
fn null_extended_keys_require_original_downstream_group_and_join_enforcers() {
    use crate::optimizer::derive::{EnforcerKind, needed_enforcers};
    // With an empty non-preserved input, distinct preserved keys still
    // hash to different partitions while every extended key is NULL.
    for (kind, preserved, extended) in [
        (JoinKind::LeftOuter, ColumnId(10), ColumnId(20)),
        (JoinKind::RightOuter, ColumnId(20), ColumnId(10)),
    ] {
        let op = join_op(kind, vec![eq(col(10), col(20))], JoinDistribution::Shuffle);
        let left = PhysicalPropertySet {
            distribution: DistributionSpec::shuffle_join([ColumnId(10)]),
            ordering: OrderingSpec::Any,
        };
        let right = PhysicalPropertySet {
            distribution: DistributionSpec::shuffle_join([ColumnId(20)]),
            ordering: OrderingSpec::Any,
        };
        let out = op.derive_output(&[&left, &right]);
        for required_distribution in [
            DistributionSpec::shuffle_agg([extended]),
            DistributionSpec::shuffle_join([extended]),
        ] {
            let required = PhysicalPropertySet {
                distribution: required_distribution.clone(),
                ordering: OrderingSpec::Any,
            };
            assert!(
                !out.satisfies(&required),
                "{kind:?}: NULL extension must not satisfy {required:?}"
            );
            assert!(
                matches!(needed_enforcers(&required, &out, None, true).as_slice(), [EnforcerKind::Distribution(distribution)] if *distribution == required_distribution)
            );
        }
        assert!(out.satisfies(&PhysicalPropertySet {
            distribution: DistributionSpec::shuffle_agg([preserved]),
            ordering: OrderingSpec::Any
        }));
    }
    let op = broadcast_with_type(JoinKind::LeftOuter);
    let out = op.derive_output(&[
        &PhysicalPropertySet {
            distribution: DistributionSpec::shuffle_agg([ColumnId(10)]),
            ordering: OrderingSpec::Any,
        },
        &PhysicalPropertySet::broadcast(),
    ]);
    assert_eq!(
        out.distribution,
        DistributionSpec::shuffle_agg([ColumnId(10)])
    );
    let extended = PhysicalPropertySet {
        distribution: DistributionSpec::shuffle_agg([ColumnId(20)]),
        ordering: OrderingSpec::Any,
    };
    assert!(!out.satisfies(&extended));
    assert!(matches!(
        needed_enforcers(&extended, &out, None, true).as_slice(),
        [EnforcerKind::Distribution(_)]
    ));
}
#[test]
fn right_outer_shuffle_output_retains_chosen_parent_aligned_composite_key_order() {
    use crate::optimizer::derive::{EnforcerKind, needed_enforcers};
    let op = join_op(
        JoinKind::RightOuter,
        vec![eq(col(10), col(20)), eq(col(11), col(21))],
        JoinDistribution::Unknown,
    );
    let parent = PhysicalPropertySet {
        distribution: DistributionSpec::shuffle_join([ColumnId(21), ColumnId(20)]),
        ordering: OrderingSpec::Any,
    };
    let alternatives = op.derive_required_alternatives(&parent, 2);
    let [broadcast, alternative] = alternatives.as_slice() else {
        panic!("right outer broadcasts its left build or keeps the original shuffle")
    };
    assert_eq!(broadcast.kind, PropertyAlternativeKind::BroadcastJoin);
    assert_eq!(alternative.kind, PropertyAlternativeKind::ShuffleJoin);
    assert_eq!(
        alternative.child_props[0].distribution,
        DistributionSpec::shuffle_join([ColumnId(11), ColumnId(10)])
    );
    assert_eq!(alternative.child_props[1].distribution, parent.distribution);
    let children = alternative.child_props.iter().collect::<Vec<_>>();
    let out = op.op.derive_output_for_alternative(
        &op.scalars,
        &children,
        &alternative.kind,
        &[ColumnId(20), ColumnId(21)],
        &[],
    );
    assert_eq!(out.distribution, parent.distribution);
    assert!(out.satisfies(&parent));
    let reordered = PhysicalPropertySet {
        distribution: DistributionSpec::shuffle_join([ColumnId(20), ColumnId(21)]),
        ordering: OrderingSpec::Any,
    };
    assert!(!out.satisfies(&reordered));
    assert!(matches!(
        needed_enforcers(&reordered, &out, None, true).as_slice(),
        [EnforcerKind::Distribution(_)]
    ));
    // Keep the original chosen hash source, rather than reauthoring it.
    let chosen = PhysicalPropertySet {
        distribution: DistributionSpec::shuffle_agg([ColumnId(21), ColumnId(20)]),
        ordering: OrderingSpec::Any,
    };
    let out = op.op.derive_output_for_alternative(
        &op.scalars,
        &[&alternative.child_props[0], &chosen],
        &alternative.kind,
        &[ColumnId(20), ColumnId(21)],
        &[],
    );
    assert_eq!(out.distribution, chosen.distribution);
}

#[test]
fn composite_partition_never_publishes_a_private_operand_or_just_its_visible_prefix() {
    for kind in [
        JoinKind::Inner,
        JoinKind::LeftOuter,
        JoinKind::RightOuter,
        JoinKind::FullOuter,
    ] {
        for private_left in [true, false] {
            let mut join = join_op(
                kind,
                vec![eq(col(1), col(2)), eq(col(3), col(4))],
                JoinDistribution::Unknown,
            );
            let key = &mut join.condition.keys_mut()[1];
            if private_left {
                key.facts.private_left = Some(ColumnId(3));
            } else {
                key.facts.private_right = Some(ColumnId(4));
            }
            let alternatives = join.derive_required_alternatives(&PhysicalPropertySet::any(), 2);
            let shuffle = alternatives
                .iter()
                .find(|alt| alt.kind == PropertyAlternativeKind::ShuffleJoin)
                .unwrap();
            let [left, right] = shuffle.child_props.as_slice() else {
                unreachable!()
            };
            assert_eq!(
                left.distribution,
                DistributionSpec::shuffle_join([ColumnId(1), ColumnId(3)])
            );
            assert_eq!(
                right.distribution,
                DistributionSpec::shuffle_join([ColumnId(2), ColumnId(4)])
            );
            let visible = [
                ColumnId(1),
                ColumnId(2),
                ColumnId(if private_left { 4 } else { 3 }),
            ];
            let output = join.op.derive_output_for_alternative(
                &join.scalars,
                &[left, right],
                &shuffle.kind,
                &visible,
                &[],
            );
            let expected = match (kind, private_left) {
                (JoinKind::Inner | JoinKind::LeftOuter, false) => left.clone(),
                (JoinKind::RightOuter, true) => right.clone(),
                _ => PhysicalPropertySet::any(),
            };
            assert_eq!(output, expected);
        }
    }
}

#[test]
fn broadcast_does_not_enrich_a_visible_key_with_a_private_partner() {
    let mut join = broadcast_inner(1, 2);
    join.condition.keys_mut()[0].facts.private_right = Some(ColumnId(2));
    let left = PhysicalPropertySet {
        distribution: DistributionSpec::shuffle_agg([ColumnId(1)]),
        ordering: OrderingSpec::Any,
    };
    assert_eq!(join.derive_output(&[&left]), left);
    join.condition.keys_mut()[0].facts.private_left = Some(ColumnId(1));
    assert_eq!(join.derive_output(&[&left]), PhysicalPropertySet::any());
}

#[test]
fn a_visible_hash_tuple_preserves_the_source_positions_and_probe_direction() {
    use crate::optimizer::operator::HashJoinBuildSide;
    let mut join = join_op(
        JoinKind::Inner,
        vec![eq(col(1), col(2)), eq(col(3), col(4))],
        JoinDistribution::Broadcast,
    );
    let hash = |keys: [u32; 3]| PhysicalPropertySet {
        distribution: DistributionSpec::HashPartitioned {
            cols: keys.map(ColumnId).to_vec(),
            source: HashSource::ShuffleAgg,
        },
        ordering: OrderingSpec::Any,
    };
    let output = |join: &TestHashJoinOp, input, visible: &[u32]| {
        let visible = visible.iter().copied().map(ColumnId).collect::<Vec<_>>();
        join.op
            .describe_output(&join.scalars, hash(input), &visible, &[])
    };
    assert_eq!(output(&join, [1, 3, 1], &[1, 2, 4]), hash([1, 4, 1]));
    assert_eq!(output(&join, [1, 3, 1], &[2, 4]), hash([2, 4, 2]));
    assert_eq!(output(&join, [1, 3, 1], &[2]), PhysicalPropertySet::any());
    join.build_side = HashJoinBuildSide::Left;
    assert_eq!(output(&join, [2, 4, 2], &[1, 3]), hash([1, 3, 1]));
    join.join_type = JoinKind::RightOuter;
    assert_eq!(
        output(&join, [2, 4, 2], &[1, 3]),
        PhysicalPropertySet::any()
    );
}

#[test]
fn replacement_uses_the_first_visible_strict_non_private_comparison_independent_of_filter_eligibility()
 {
    let mut join = join_op(
        JoinKind::Inner,
        vec![
            null_safe_eq(col(1), col(2)),
            eq(col(1), col(3)),
            eq(col(1), col_with_type(4, DataType::Int32)),
            eq(col(1), cast_col(5, DataType::Int64)),
            eq(col(1), col(6)),
            eq(col(1), col(7)),
        ],
        JoinDistribution::Broadcast,
    );
    join.condition.keys_mut()[1].facts.private_right = Some(ColumnId(3));
    join.condition.keys_mut()[4].facts.runtime_filter_eligible = false;
    let hash = |id| PhysicalPropertySet {
        distribution: DistributionSpec::shuffle_join([ColumnId(id)]),
        ordering: OrderingSpec::Any,
    };
    let output = |last| {
        let visible = (2..=last).map(ColumnId).collect::<Vec<_>>();
        join.op
            .describe_output(&join.scalars, hash(1), &visible, &[])
    };
    assert_eq!(output(7), hash(6));
    assert_eq!(output(5), PhysicalPropertySet::any());
}

#[test]
fn repeated_probe_positions_choose_the_first_strict_partner_in_the_aligned_order() {
    let join = join_op(
        JoinKind::Inner,
        vec![
            null_safe_eq(col(1), col(4)),
            eq(col(5), col(2)),
            eq(col(6), col(3)),
        ],
        JoinDistribution::Shuffle,
    );
    let parent = PhysicalPropertySet {
        distribution: DistributionSpec::shuffle_join([ColumnId(4), ColumnId(3), ColumnId(2)]),
        ordering: OrderingSpec::Any,
    };
    let alternative = join.derive_required_alternatives(&parent, 2).remove(0);
    let requested = &alternative.child_props;
    let mut delivered = requested.clone();
    delivered[0].distribution = DistributionSpec::HashPartitioned {
        cols: vec![ColumnId(1); 3],
        source: HashSource::ShuffleJoin,
    };
    let mut probe = crate::optimizer::memo::LogicalProperties::new(
        [1, 5, 6]
            .into_iter()
            .map(|id| crate::analysis::OutputColumn {
                column_id: ColumnId(id),
                name: format!("c{id}"),
                value_type: col(id).value_type,
                is_internal: false,
            })
            .collect(),
        10.,
    );
    for id in [5, 6] {
        probe
            .equivalence_classes
            .merge_pair(ColumnId(1), ColumnId(id));
    }
    assert!(delivered[0].distribution_satisfies_in_group(&requested[0], Some(&probe)));
    let mut work = CompileCheckpoints::try_new(
        crate::optimizer::test_optimizer_control(),
        novarocks_scalar_types::CompilePhase::Validate,
    )
    .unwrap();
    let bindings = partition_key_bindings(
        &join.scalars,
        join.condition.keys(),
        requested,
        &delivered,
        &mut work,
    )
    .unwrap();
    work.finish().unwrap();
    assert_eq!(
        bindings.iter().map(|b| b.comparison).collect::<Vec<_>>(),
        [0, 2, 1]
    );
    let declared = join.op.derive_output_for_alternative(
        &join.scalars,
        &[&delivered[0], &delivered[1]],
        &alternative.kind,
        &[ColumnId(2), ColumnId(3), ColumnId(4)],
        &bindings,
    );
    assert_eq!(
        declared.distribution.hash_cols().unwrap(),
        &[ColumnId(3); 3]
    );
}
