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
//! The position of each match input and the prerequisites of its ON
//! condition are visible only while building the join region.

use super::super::region::{Region, find_regions_with_matches};
use super::*;

pub(super) fn matching(
    arena: &mut ScalarArena,
    kind: JoinKind,
    left: OptExpr,
    right: OptExpr,
    terms: &[ScalarId],
) -> OptExpr {
    let mut op = join_op(arena, terms);
    op.join_type = kind;
    if kind == JoinKind::NullAwareLeftAnti {
        op.naa_author = Some(crate::common::naa::NaaAuthorFacts {
            update_target: false,
            canonical_json: false,
            member_relation: novarocks_scalar_types::KeyRelation::Equal,
            comparison: op.condition.unwrap(),
            eligibility: None,
        });
    }
    OptExpr::new(Operator::LogicalJoin(op), vec![left, right])
}

pub(super) fn discover(
    arena: ScalarArena,
    plan: &OptExpr,
    max_joins: usize,
) -> (Memo, GroupId, HashMap<GroupId, Region>) {
    let (mut memo, root) = memo_of(arena, plan);
    known_rows(&mut memo, 100.);
    let control = test_optimizer_control();
    let mut work = CompileCheckpoints::try_new(control, CompilePhase::Validate).unwrap();
    let kinds = [PartitionKind::Crossing, PartitionKind::AsWritten];
    let regions =
        find_regions_with_matches(&mut memo, root, max_joins, &kinds, true, control, &mut work)
            .unwrap();
    (memo, root, regions)
}

#[test]
fn one_right_subtree_and_one_condition_with_two_left_inputs() {
    let mut arena = ScalarArena::new();
    let ab = equal(&mut arena, 101, 201);
    let left = join(&mut arena, scan(&[101, 102]), scan(&[201, 202]), &[ab]);
    let cd = equal(&mut arena, 301, 401);
    let right = join(&mut arena, scan(&[301]), scan(&[401]), &[cd]);
    let terms = [
        equal(&mut arena, 102, 301),
        compared(&mut arena, 202, BinOp::Ne, 401),
        compared(&mut arena, 101, BinOp::Lt, 102),
    ];
    let on = join_op(&mut arena, &terms).condition;
    let test = matching(&mut arena, JoinKind::LeftAnti, left, right, &terms);
    let above = compared(&mut arena, 201, BinOp::Gt, 202);
    let plan = filter(&mut arena, &[above], test);
    let (memo, root, regions) = discover(arena, &plan, 8);
    let [part] = &regions[&root].partitions[..] else {
        panic!()
    };
    assert_eq!(part.terms, [ab, above]);
    assert_eq!(part.inputs.len(), 3);
    let [edge] = &part.matches[..] else { panic!() };
    assert_eq!(
        (edge.kind, edge.right, edge.required_left),
        (JoinKind::LeftAnti, 2, 0b11)
    );
    assert_eq!(edge.condition, on);
    assert_eq!(edge.referenced_columns, columns(&[101, 102, 202, 301, 401]));
    let right = part.inputs[edge.right].group;
    assert_eq!(members(&memo, right), 0b1100);
    assert_eq!(regions[&right].partitions[0].terms, [cd]);
}

#[test]
fn fallible_matches_need_preceding_tests_but_safe_matches_can_move_first() {
    for kind in [JoinKind::LeftSemi, JoinKind::LeftAnti] {
        for paid_first in [true, false] {
            let mut arena = ScalarArena::new();
            let paid = [equal(&mut arena, 1, 3)];
            let ratio = compared(&mut arena, 5, BinOp::Div, 2);
            let hundred = int(&mut arena, 100);
            let detail = [
                equal(&mut arena, 1, 4),
                compare(&mut arena, BinOp::Gt, ratio, hundred),
            ];
            let mut tests = [
                (scan(&[3]), paid.as_slice()),
                (scan(&[4, 5]), detail.as_slice()),
            ];
            if !paid_first {
                tests.reverse();
            }
            let mut plan = scan(&[1, 2]);
            for (right, terms) in tests {
                plan = matching(&mut arena, kind, plan, right, terms);
            }
            let (_, root, regions) = discover(arena, &plan, 8);
            let part = &regions[&root].partitions[0];
            let [first, second] = &part.matches[..] else {
                panic!()
            };
            assert_eq!(first.required_left, 1);
            assert_eq!(second.required_left, if paid_first { 0b11 } else { 1 });
            let detail = if paid_first { second } else { first };
            assert_eq!(detail.referenced_columns, columns(&[1, 2, 4, 5]));
        }
    }
}

#[test]
fn a_delayed_precondition_stops_only_its_own_branch_below_a_fallible_match() {
    for filter_above in [false, true] {
        let mut arena = ScalarArena::new();
        let ab = equal(&mut arena, 1, 2);
        let guarded = if filter_above {
            let joined = join(&mut arena, scan(&[1]), scan(&[2]), &[ab]);
            let (zero, one) = (int(&mut arena, 0), int(&mut arena, 1));
            let never = compare(&mut arena, BinOp::Eq, zero, one);
            filter(&mut arena, &[never], joined)
        } else {
            let delayed = shifted(&mut arena, 1, 2, 1);
            join(&mut arena, scan(&[1]), scan(&[2]), &[ab, delayed])
        };
        let bc = equal(&mut arena, 2, 3);
        let left = join(&mut arena, guarded, scan(&[3]), &[bc]);
        let test = shifted(&mut arena, 1, 4, 1);
        let plan = matching(&mut arena, JoinKind::LeftSemi, left, scan(&[4]), &[test]);
        let (memo, root, regions) = discover(arena, &plan, 8);
        let part = &regions[&root].partitions[0];
        assert_eq!(part.terms, [bc]);
        assert_eq!(part.inputs.len(), 3);
        assert_eq!(part.matches[0].required_left, 0b11);
        let guard = part.inputs[0].group;
        assert_eq!(props(&memo, guard).row_layout, [id(1), id(2)]);
        assert_eq!(regions[&guard].partitions[0].terms.len(), 2);
    }
}

#[test]
fn rolling_back_a_keyless_branch_restores_the_neighboring_match_positions() {
    let mut arena = ScalarArena::new();
    let first = equal(&mut arena, 1, 2);
    let a = matching(
        &mut arena,
        JoinKind::LeftSemi,
        scan(&[1]),
        scan(&[2]),
        &[first],
    );
    let renamed = project(vec![item(11, column(&mut arena, 1))], a);
    let non_key = compared(&mut arena, 11, BinOp::Lt, 3);
    let left = join(&mut arena, renamed, scan(&[3]), &[non_key]);
    let next = equal(&mut arena, 4, 5);
    let right = matching(
        &mut arena,
        JoinKind::LeftAnti,
        scan(&[4]),
        scan(&[5]),
        &[next],
    );
    let key = equal(&mut arena, 11, 4);
    let plan = join(&mut arena, left, right, &[key]);
    let (_, root, regions) = discover(arena, &plan, 8);
    let [part] = &regions[&root].partitions[..] else {
        panic!()
    };
    assert_eq!(part.terms, [key]);
    assert_eq!(part.inputs.len(), 3);
    assert!(part.outputs.contains(&(id(11), id(11))));
    let [edge] = &part.matches[..] else { panic!() };
    assert_eq!(
        (edge.right, edge.required_left, edge.condition),
        (2, 0b10, Some(next))
    );
}

#[test]
fn an_unconditional_match_still_occupies_one_position_at_the_limit() {
    let mut arena = ScalarArena::new();
    let left = keyed(&mut arena, 3, &chain(3));
    let plan = matching(&mut arena, JoinKind::LeftSemi, left, scan(&[401]), &[]);
    let (memo, root, regions) = discover(arena, &plan, 2);
    let part = &regions[&root].partitions[0];
    let sets: Vec<_> = part
        .inputs
        .iter()
        .map(|input| members(&memo, input.group))
        .collect();
    assert_eq!(sets, [0b11, 0b100, 0b1000]);
    let edge = &part.matches[0];
    assert_eq!((edge.condition, edge.required_left), (None, 0));
    assert!(edge.referenced_columns.is_empty());
}

#[test]
fn only_plain_deterministic_left_matches_join_the_region() {
    for kind in [
        JoinKind::LeftMark {
            mark: id(4),
            nullable: true,
        },
        JoinKind::NullAwareLeftAnti,
        JoinKind::LeftOuter,
        JoinKind::RightSemi,
        JoinKind::RightAnti,
        JoinKind::LeftSemi,
    ] {
        let mut arena = ScalarArena::new();
        let left = keyed(&mut arena, 2, &chain(2));
        let mut terms = vec![equal(&mut arena, 102, 301)];
        if kind == JoinKind::LeftSemi {
            terms.push(random_below_one(&mut arena));
        }
        let plan = matching(&mut arena, kind, left, scan(&[301]), &terms);
        let (memo, root, regions) = discover(arena, &plan, 8);
        assert!(!regions.contains_key(&root), "{kind:?}");
        let child = memo.groups[root].logical_exprs[0].children[0];
        assert!(regions.contains_key(&child));
    }
}
