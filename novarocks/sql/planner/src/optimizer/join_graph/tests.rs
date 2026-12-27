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
//! Classification of join terms and the conditions of inputs and splits.

use super::fixtures::*;
use super::*;
use crate::common::BooleanOp;
use arrow::datatypes::{DataType, Field};

fn graph(arena: &ScalarArena, inputs: &[&[u32]], terms: &[ScalarId]) -> JoinGraph {
    let inputs: Vec<_> = inputs.iter().map(|ids| columns(ids)).collect();
    JoinGraph::new(
        arena,
        &inputs,
        terms,
        crate::optimizer::test_optimizer_control(),
    )
    .unwrap()
    .unwrap()
}

fn split(arena: &mut ScalarArena, graph: &mut JoinGraph, left: u64, right: u64) -> Vec<ScalarId> {
    let control = crate::optimizer::test_optimizer_control();
    graph
        .split_conditions(catalog().as_ref(), arena, &left, &right, control)
        .unwrap()
}

fn input(
    arena: &mut ScalarArena,
    graph: &mut JoinGraph,
    position: usize,
    guaranteed: &[(u32, u32)],
) -> Vec<ScalarId> {
    leveled_input(arena, graph, position, guaranteed, |_| 0)
}

fn leveled_input(
    arena: &mut ScalarArena,
    graph: &mut JoinGraph,
    position: usize,
    guaranteed: &[(u32, u32)],
    level: impl Fn(ColumnId) -> usize,
) -> Vec<ScalarId> {
    let mut classes = EquivalenceClasses::default();
    for &(a, b) in guaranteed {
        classes.merge_pair(id(a), id(b));
    }
    let control = crate::optimizer::test_optimizer_control();
    graph
        .input_conditions(
            catalog().as_ref(),
            arena,
            position,
            &classes,
            level,
            control,
        )
        .unwrap()
}

fn edges(graph: &JoinGraph) -> Vec<(usize, usize)> {
    (0..graph.len())
        .flat_map(|a| graph.neighbors(a).range(a..).map(move |&b| (a, b)))
        .collect()
}

#[test]
fn a_column_equality_is_transitive_and_checked_once_per_split() {
    let mut arena = ScalarArena::new();
    // o(from=1, to=2), k(3), c(4)
    let terms = [
        equal(&mut arena, 1, 3),
        equal(&mut arena, 2, 3),
        equal(&mut arena, 3, 4),
    ];
    let mut graph = graph(&arena, &[&[1, 2], &[3], &[4]], &terms);
    assert_eq!(edges(&graph), [(0, 1), (0, 2), (1, 2)]);
    // The representative of {o,k} is o.from, not k's key from the
    // written last equality. o.to is consumed by the single-input filter.
    assert_eq!(graph.crossing_columns(0b001), columns(&[1]));
    assert_eq!(graph.crossing_columns(0b011), columns(&[1]));
    assert_eq!(graph.crossing_columns(0b110), columns(&[3]));
    assert!(graph.crossing_columns(0b111).is_empty());
    let same_side = equal(&mut arena, 1, 2);
    assert_eq!(input(&mut arena, &mut graph, 0, &[]), [same_side]);
    assert!(input(&mut arena, &mut graph, 0, &[(2, 1)]).is_empty());
    assert!(input(&mut arena, &mut graph, 1, &[]).is_empty());
    for (left, right, pair) in [
        (0b001, 0b010, (1, 3)),
        (0b001, 0b100, (1, 4)),
        (0b010, 0b100, (3, 4)),
        (0b101, 0b010, (1, 3)),
        (0b011, 0b100, (1, 4)),
        (0b001, 0b110, (1, 3)),
    ] {
        let expected = equal(&mut arena, pair.0, pair.1);
        assert_eq!(split(&mut arena, &mut graph, left, right), [expected]);
    }
}

#[test]
fn an_input_equality_waits_for_as_few_projections_as_possible() {
    let mut arena = ScalarArena::new();
    // Columns 2 and 3 belong to the input itself, 1 is computed above them.
    let terms = [equal(&mut arena, 2, 3), equal(&mut arena, 1, 2)];
    let mut graph = graph(&arena, &[&[1, 2, 3], &[4]], &terms);
    let mut conditions = |level: usize| {
        leveled_input(&mut arena, &mut graph, 0, &[], |column| {
            if column == id(1) { level } else { 0 }
        })
    };
    let (flat, computed) = (conditions(0), conditions(1));
    assert_eq!(flat, [equal(&mut arena, 1, 2), equal(&mut arena, 1, 3)]);
    assert_eq!(computed, [equal(&mut arena, 2, 3), equal(&mut arena, 1, 2)]);
}

#[test]
fn a_null_safe_or_converted_key_connects_without_becoming_transitive() {
    let mut arena = ScalarArena::new();
    let null_safe = compared(&mut arena, 1, BinOp::EqForNull, 2);
    let ordinary = equal(&mut arena, 2, 3);
    let mut graph = graph(&arena, &[&[1], &[2], &[3]], &[null_safe, ordinary]);
    assert_eq!(edges(&graph), [(0, 1), (1, 2)]);
    assert_eq!(split(&mut arena, &mut graph, 0b001, 0b010), [null_safe]);
    assert_eq!(split(&mut arena, &mut graph, 0b001, 0b110), [null_safe]);
}

#[test]
fn a_null_safe_term_over_equal_columns_is_kept_apart_from_their_equality() {
    let mut arena = ScalarArena::new();
    let ordinary = equal(&mut arena, 1, 2);
    let null_safe = compared(&mut arena, 1, BinOp::EqForNull, 2);
    let mut graph = graph(&arena, &[&[1], &[2]], &[null_safe, ordinary]);
    assert_eq!(
        split(&mut arena, &mut graph, 0b01, 0b10),
        [ordinary, null_safe]
    );
}

#[test]
fn other_safe_terms_run_where_their_inputs_first_meet() {
    let mut arena = ScalarArena::new();
    let policy = novarocks_scalar_types::DecimalOverflowPolicy::OutputNull;
    let link = [equal(&mut arena, 1, 3), equal(&mut arena, 3, 5)];
    let itself = equal(&mut arena, 2, 2);
    let less = compared(&mut arena, 2, BinOp::Lt, 4);
    let either = {
        let (a, b) = (equal(&mut arena, 2, 4), equal(&mut arena, 4, 6));
        arena.test_intern_operator(BooleanOp::Or, a, b, policy)
    };
    let mut graph = graph(
        &arena,
        &[&[1, 2], &[3, 4], &[5, 6]],
        &[link[0], itself, less, link[1], either],
    );
    // Neither the inequality nor the three-way OR connects anything.
    assert_eq!(edges(&graph), [(0, 1), (0, 2), (1, 2)]);
    assert_eq!(input(&mut arena, &mut graph, 0, &[]), [itself]);
    // Both operands of the disjunction remain live even after the
    // inequality is consumed. Neither is a class representative.
    assert_eq!(graph.crossing_columns(0b011), columns(&[1, 2, 4]));
    assert_eq!(graph.crossing_columns(0b101), columns(&[1, 2, 6]));
    assert!(graph.crossing_columns(0b111).is_empty());
    let count = |graph: &mut JoinGraph, arena: &mut ScalarArena, steps: [(u64, u64); 2]| {
        let run: Vec<_> = steps
            .iter()
            .flat_map(|&(left, right)| split(arena, graph, left, right))
            .collect();
        [less, either].map(|term| run.iter().filter(|&&seen| seen == term).count())
    };
    for steps in [
        [(0b001, 0b010), (0b011, 0b100)],
        [(0b001, 0b100), (0b101, 0b010)],
        [(0b010, 0b100), (0b001, 0b110)],
    ] {
        assert_eq!(count(&mut graph, &mut arena, steps), [1, 1], "{steps:?}");
    }
    assert!(graph.top().is_empty());
}

#[test]
fn an_array_equality_is_transitive_but_cannot_drive_a_hash_join() {
    let mut arena = ScalarArena::new();
    let array = DataType::List(Field::new("item", DataType::Int64, true).into());
    let [a, b] = [2, 4].map(|id| typed_column(&mut arena, id, array.clone()));
    let arrays = compare(&mut arena, BinOp::Eq, a, b);
    let alone = graph(&arena, &[&[2], &[4]], &[arrays]);
    assert!(edges(&alone).is_empty());
    let key = equal(&mut arena, 1, 3);
    let mut both = graph(&arena, &[&[1, 2], &[3, 4]], &[arrays, key]);
    assert_eq!(edges(&both), [(0, 1)]);
    assert_eq!(split(&mut arena, &mut both, 0b01, 0b10), [key, arrays]);
}

#[test]
fn constants_and_fallible_terms_stay_above_the_region_in_order() {
    let mut arena = ScalarArena::new();
    let fallible = shifted(&mut arena, 1, 2, 52);
    let constant = {
        let (one, two) = (int(&mut arena, 1), int(&mut arena, 2));
        compare(&mut arena, BinOp::Lt, one, two)
    };
    let key = equal(&mut arena, 3, 4);
    let graph = graph(&arena, &[&[1, 3], &[2, 4]], &[fallible, key, constant]);
    assert_eq!(graph.top(), [constant, fallible]);
    assert_eq!(edges(&graph), [(0, 1)]);
    let only_fallible = self::graph(&arena, &[&[1, 3], &[2, 4]], &[fallible]);
    assert!(edges(&only_fallible).is_empty());
    let sides = [columns(&[1, 3]), columns(&[2, 4])];
    let control = crate::optimizer::test_optimizer_control();
    for (terms, link) in [
        (vec![fallible, key], JoinLink::SafeKey),
        (vec![fallible], JoinLink::FallibleKey),
        (vec![constant], JoinLink::None),
    ] {
        let found = join_link(&arena, &terms, &sides[0], &sides[1], control).unwrap();
        assert_eq!(found, link);
    }
}

#[test]
fn a_random_term_pins_its_operator() {
    let mut arena = ScalarArena::new();
    let key = equal(&mut arena, 1, 2);
    assert!(conditions_can_move(&arena, &[key]));
    let random = random_below_one(&mut arena);
    assert!(!conditions_can_move(&arena, &[key, random]));
}

#[test]
fn the_written_order_does_not_change_derived_equalities() {
    let mut arena = ScalarArena::new();
    let terms = [
        equal(&mut arena, 2, 4),
        equal(&mut arena, 1, 3),
        equal(&mut arena, 3, 5),
        equal(&mut arena, 6, 4),
    ];
    let inputs: [&[u32]; 3] = [&[1, 2], &[3, 4], &[5, 6]];
    let expected = {
        let mut graph = graph(&arena, &inputs, &terms);
        split(&mut arena, &mut graph, 0b001, 0b110)
    };
    assert_eq!(expected.len(), 2);
    let mut reversed = terms;
    reversed.reverse();
    let mut graph = graph(&arena, &inputs, &reversed);
    assert_eq!(split(&mut arena, &mut graph, 0b001, 0b110), expected);
}
