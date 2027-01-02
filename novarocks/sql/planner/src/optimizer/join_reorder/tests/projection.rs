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
//! Regions that look through the projections between their joins.

use super::super::region::{PartitionKind, find_regions};
use super::*;
use std::collections::BTreeMap;

/// The written tree below a group. A scan is its first column, a filter has
/// square brackets and a projection angle brackets.
fn written(memo: &Memo, group: GroupId) -> String {
    let expr = &memo.groups[group].logical_exprs[0];
    let children: Vec<_> = expr.children.iter().map(|&g| written(memo, g)).collect();
    let children = children.join(" ");
    match &expr.op {
        Operator::LogicalScan(scan) => scan.columns[0].column_id.0.to_string(),
        Operator::LogicalJoin(_) => format!("({children})"),
        Operator::LogicalFilter(_) => format!("[{children}]"),
        _ => format!("<{children}>"),
    }
}

/// Give every scan 1,000 rows unless its first column is in `unknown`.
fn known_rows_except(memo: &mut Memo, unknown: &[u32]) {
    let scans: Vec<_> = memo
        .groups
        .iter()
        .filter_map(|group| match &group.logical_exprs[0].op {
            Operator::LogicalScan(scan) => Some(scan.columns[0].column_id.0),
            _ => None,
        })
        .filter(|scan| !unknown.contains(scan))
        .map(|scan| [(scan, Some(1000.))])
        .collect();
    let facts: Vec<_> = scans.iter().map(|scan| (1000., scan.as_slice())).collect();
    with_facts(memo, &facts);
}

/// `<kind> of <root>: <inputs>` for every partition, inner regions first.
/// `+n` is a column computed above the input. Scans in `unknown` have no rows.
fn partitions(
    arena: ScalarArena,
    plan: &OptExpr,
    max_joins: usize,
    unknown: &[u32],
) -> Vec<String> {
    let (mut memo, root) = memo_of(arena, plan);
    known_rows_except(&mut memo, unknown);
    let control = test_optimizer_control();
    let mut work = CompileCheckpoints::try_new(control, CompilePhase::Validate).unwrap();
    let kinds = [PartitionKind::Crossing, PartitionKind::AsWritten];
    let regions = find_regions(
        &mut memo, root, max_joins, &kinds, false, control, &mut work,
    )
    .unwrap();
    let mut regions: Vec<_> = regions.into_values().collect();
    regions.sort_by_key(|region| region.root);
    let mut found = Vec::new();
    for region in &regions {
        for part in &region.partitions {
            let inputs: Vec<_> = part
                .inputs
                .iter()
                .map(|input| {
                    let computed = input.layers.iter().flatten();
                    let computed = computed.map(|item| format!("+{}", item.output_column_id.0));
                    written(&memo, input.group) + &computed.collect::<String>()
                })
                .collect();
            let root = written(&memo, region.root);
            found.push(format!("{:?} of {root}: {}", part.kind, inputs.join(" ")));
        }
    }
    found
}

/// `a(1, 2) JOIN b(11, 12) ON 2 = 11`.
fn a_b(arena: &mut ScalarArena) -> OptExpr {
    let key = equal(arena, 2, 11);
    join(arena, scan(&[1, 2]), scan(&[11, 12]), &[key])
}

/// `coalesce(1, 12) = 21`, which reads both sides of `a_b`.
fn either(arena: &mut ScalarArena) -> ScalarId {
    let args = [1, 12, 21].map(|id| column(arena, id));
    let first = call(arena, "coalesce", &args[..2]);
    compare(arena, BinOp::Eq, first, args[2])
}

fn kept(arena: &mut ScalarArena, ids: &[u32]) -> Vec<ScalarProjectItem> {
    let items = ids.iter().map(|&id| item(id, column(arena, id)));
    items.collect()
}

#[test]
fn a_projection_between_joins_gives_a_region_two_partitions() {
    for computed in [false, true] {
        let mut arena = ScalarArena::new();
        let source = column(&mut arena, 12);
        let source = if computed {
            let one = int(&mut arena, 1);
            compare(&mut arena, BinOp::Add, source, one)
        } else {
            source
        };
        let mut items = kept(&mut arena, &[1]);
        items.push(item(31, source));
        let inside = a_b(&mut arena);
        let view = project(items, inside);
        let key = equal(&mut arena, 31, 21);
        let plan = join(&mut arena, view, scan(&[21]), &[key]);
        let b = if computed { "11+31" } else { "11" };
        assert_eq!(
            partitions(arena, &plan, 8, &[]),
            [
                "AsWritten of (1 11): 1 11".to_string(),
                format!("Crossing of (<(1 11)> 21): 1 {b} 21"),
                "AsWritten of (<(1 11)> 21): <(1 11)> 21".to_string(),
            ]
        );
    }
}

#[test]
fn a_crossed_region_reads_the_columns_below_its_projections() {
    let mut arena = ScalarArena::new();
    let renamed = column(&mut arena, 12);
    let inside = a_b(&mut arena);
    let view = project(vec![item(31, renamed)], inside);
    let again = column(&mut arena, 31);
    let view = project(vec![item(32, again)], view);
    let key = equal(&mut arena, 32, 21);
    let plan = join(&mut arena, view, scan(&[21]), &[key]);
    let expected = [equal(&mut arena, 2, 11), equal(&mut arena, 12, 21)];
    let (mut memo, root) = memo_of(arena, &plan);
    known_rows(&mut memo, 10.);
    let control = test_optimizer_control();
    let mut work = CompileCheckpoints::try_new(control, CompilePhase::Validate).unwrap();
    let kinds = [PartitionKind::Crossing];
    let regions = find_regions(&mut memo, root, 8, &kinds, false, control, &mut work).unwrap();
    let part = &regions[&root].partitions[0];
    assert_eq!(part.terms, expected);
    assert_eq!(part.outputs, [(id(32), id(12)), (id(21), id(21))]);
}

#[test]
fn a_projection_above_the_joins_stays_outside() {
    let mut arena = ScalarArena::new();
    let inside = a_b(&mut arena);
    let key = equal(&mut arena, 12, 21);
    let joins = join(&mut arena, inside, scan(&[21]), &[key]);
    let (hundred, weight) = (int(&mut arena, 100), column(&mut arena, 1));
    let share = compare(&mut arena, BinOp::Div, hundred, weight);
    let plan = project(vec![item(31, share)], joins);
    let positive = compared(&mut arena, 31, BinOp::Gt, 31);
    let plan = filter(&mut arena, &[positive], plan);
    assert_eq!(
        partitions(arena, &plan, 8, &[]),
        ["AsWritten of ((1 11) 21): 1 11 21"]
    );
}

#[test]
fn a_key_from_two_tables_of_a_view_keeps_the_written_partition() {
    let mut arena = ScalarArena::new();
    let inside = a_b(&mut arena);
    let view = project(kept(&mut arena, &[1, 12]), inside);
    let first = either(&mut arena);
    let vc = join(&mut arena, view, scan(&[21, 22]), &[first]);
    // At the root itself only the written partition is left.
    assert_eq!(
        partitions(arena.clone(), &vc, 8, &[]),
        [
            "AsWritten of (1 11): 1 11",
            "AsWritten of (<(1 11)> 21): <(1 11)> 21"
        ]
    );
    let key = equal(&mut arena, 22, 41);
    let plan = join(&mut arena, vc, scan(&[41]), &[key]);
    assert_eq!(
        partitions(arena, &plan, 8, &[]),
        [
            "AsWritten of (1 11): 1 11",
            "AsWritten of (<(1 11)> 21): <(1 11)> 21",
            "Crossing of ((<(1 11)> 21) 41): (<(1 11)> 21) 41",
            "AsWritten of ((<(1 11)> 21) 41): <(1 11)> 21 41",
        ]
    );
}

#[test]
fn a_key_from_two_tables_of_a_flat_query_ends_a_region() {
    let mut arena = ScalarArena::new();
    let ab = a_b(&mut arena);
    let first = either(&mut arena);
    let abc = join(&mut arena, ab, scan(&[21, 22]), &[first]);
    let key = equal(&mut arena, 22, 41);
    let plan = join(&mut arena, abc, scan(&[41]), &[key]);
    assert_eq!(
        partitions(arena, &plan, 8, &[]),
        [
            "AsWritten of (1 11): 1 11",
            "AsWritten of (((1 11) 21) 41): ((1 11) 21) 41"
        ]
    );

    let mut arena = ScalarArena::new();
    let ab = a_b(&mut arena);
    let key = equal(&mut arena, 12, 41);
    let abs = join(&mut arena, ab, scan(&[41]), &[key]);
    let first = either(&mut arena);
    let plan = join(&mut arena, abs, scan(&[21]), &[first]);
    assert_eq!(
        partitions(arena, &plan, 8, &[]),
        ["AsWritten of ((1 11) 41): 1 11 41"]
    );
}

#[test]
fn a_column_computed_from_two_inputs_keeps_them_together() {
    let mut arena = ScalarArena::new();
    let inside = a_b(&mut arena);
    let key = equal(&mut arena, 12, 21);
    let inside = join(&mut arena, inside, scan(&[21]), &[key]);
    let sum = compared(&mut arena, 1, BinOp::Add, 12);
    let view = project(vec![item(31, sum)], inside);
    let key = equal(&mut arena, 31, 41);
    let plan = join(&mut arena, view, scan(&[41]), &[key]);
    assert_eq!(
        partitions(arena, &plan, 8, &[]),
        [
            "AsWritten of (1 11): 1 11",
            "AsWritten of ((1 11) 21): 1 11 21",
            "Crossing of (<((1 11) 21)> 41): (1 11)+31 21 41",
            "AsWritten of (<((1 11) 21)> 41): <((1 11) 21)> 41",
        ]
    );
}

#[test]
fn joins_beside_an_input_without_rows_are_still_found_once() {
    for view in [false, true] {
        let mut arena = ScalarArena::new();
        let inside = a_b(&mut arena);
        let key = equal(&mut arena, 12, 21);
        let mut inside = join(&mut arena, inside, scan(&[21, 22]), &[key]);
        if view {
            inside = project(kept(&mut arena, &[22]), inside);
        }
        let key = equal(&mut arena, 22, 41);
        let plan = join(&mut arena, inside, scan(&[41]), &[key]);
        let found = partitions(arena, &plan, 8, &[41]);
        let expected: &[&str] = if view {
            &[
                "AsWritten of ((1 11) 21): 1 11 21",
                "Crossing of (<((1 11) 21)> 41): 1 11 21 41",
                "AsWritten of (<((1 11) 21)> 41): <((1 11) 21)> 41",
            ]
        } else {
            &[
                "AsWritten of ((1 11) 21): 1 11 21",
                "AsWritten of (((1 11) 21) 41): 1 11 21 41",
            ]
        };
        assert_eq!(found, expected);
    }
}

/// A view of five tables, then a chain of others.
#[test]
fn the_limit_counts_the_tables_inside_a_view() {
    for (others, inputs) in [(6, vec![9, 7]), (8, vec![9])] {
        let mut arena = ScalarArena::new();
        let mut plan = keyed(&mut arena, 5, &chain(5));
        let source = column(&mut arena, 501);
        plan = project(vec![item(502, source)], plan);
        for table in 6..6 + others {
            let key = equal(&mut arena, table * 100 - 98, table * 100 + 1);
            let next = scan(&[table * 100 + 1, table * 100 + 2]);
            plan = join(&mut arena, plan, next, &[key]);
        }
        let found = partitions(arena, &plan, 8, &[]);
        let view = "<((((102 201) 301) 401) 501)>";
        let of_root: Vec<_> = found
            .iter()
            .filter(|line| line.contains(" of (((((("))
            .collect();
        let lists: Vec<Vec<&str>> = of_root
            .iter()
            .map(|line| line.split_once(": ").unwrap().1)
            .map(|line| line.strip_prefix(view).map_or(line, |rest| rest))
            .map(|line| line.split(' ').collect())
            .collect();
        assert_eq!(of_root.len(), inputs.len(), "{found:?}");
        for (line, (list, inputs)) in of_root.iter().zip(lists.iter().zip(&inputs)) {
            // The crossing partition starts with the bottom three tables.
            let nested = if line.contains(": ((102 201) 301)") {
                2
            } else {
                0
            };
            assert_eq!(list.len() - nested, *inputs, "{line}");
        }
        assert!(
            found.contains(&format!(
                "AsWritten of {}: 102 201 301 401 501",
                &view[1..view.len() - 1]
            )),
            "{found:?}"
        );
    }
}

const BOTH: [PartitionKind; 2] = [PartitionKind::Crossing, PartitionKind::AsWritten];

fn reorder_as(
    memo: &mut Memo,
    root: GroupId,
    max_joins: usize,
    kinds: &[PartitionKind],
) -> Vec<RegionReport> {
    reorder_partitions(
        memo,
        root,
        max_joins,
        kinds,
        true,
        &no_statistics(),
        test_optimizer_control(),
        &mut RegionClock::start(&RuleRecorder::default()),
    )
    .unwrap()
}

fn splits_of(report: &RegionReport, kind: PartitionKind) -> Option<usize> {
    let part = report.partitions.iter().find(|part| part.kind == kind)?;
    match part.outcome {
        RegionOutcome::Enumerated { splits, .. } => Some(splits),
        _ => None,
    }
}

/// Every split below `root` as the written groups on its two sides. Groups
/// from `written` on are new.
fn written_splits(memo: &Memo, root: GroupId, written: usize) -> BTreeSet<[Vec<GroupId>; 2]> {
    fn leaves(memo: &Memo, group: GroupId, written: usize) -> Vec<GroupId> {
        if group < written {
            return vec![group];
        }
        let children = &memo.groups[group].logical_exprs[0].children;
        let mut found: Vec<_> = children
            .iter()
            .flat_map(|&child| leaves(memo, child, written))
            .collect();
        found.sort();
        found
    }
    let mut found = BTreeSet::new();
    let mut pending = vec![root];
    let mut seen = HashSet::from([root]);
    while let Some(group) = pending.pop() {
        for expr in &memo.groups[group].logical_exprs {
            if let [left, right] = expr.children[..] {
                let mut sides = [left, right].map(|side| leaves(memo, side, written));
                sides.sort();
                found.insert(sides);
            }
            pending.extend(expr.children.iter().filter(|&&child| seen.insert(child)));
        }
    }
    found
}

/// `o(1 from, 2 to, 3 weight)`, `k(11 city, 12 rider)`, `c(21 city, 22 area)`
/// and `d(31 id)`. Several joins drop or repeat rows, and some keys are NULL.
fn riders() -> Tables {
    let row = |values: [i64; 3]| values.map(|value| (value != 0).then_some(value));
    Tables::default()
        .with(
            [1, 2, 3],
            &[
                row([1, 1, 5]),
                row([1, 1, 8]),
                row([1, 2, 4]),
                row([2, 2, 9]),
                row([2, 0, 7]),
                row([3, 3, 0]),
            ],
        )
        .with(
            [11, 12],
            &[
                [Some(1), Some(5)],
                [Some(1), Some(8)],
                [Some(2), Some(9)],
                [None, Some(1)],
            ],
        )
        .with(
            [21, 22],
            &[[Some(1), Some(1)], [Some(2), Some(2)], [Some(2), None]],
        )
        .with([31], &[[Some(1)], [Some(2)], [Some(2)]])
}

/// The join inside the view of these tests, on both cities.
fn orders(arena: &mut ScalarArena) -> OptExpr {
    let keys = [equal(arena, 1, 11), equal(arena, 2, 11)];
    join(arena, scan(&[1, 2, 3]), scan(&[11, 12]), &keys)
}

fn with_c_and_d(arena: &mut ScalarArena, view: OptExpr, city: u32, last: u32) -> OptExpr {
    let key = equal(arena, city, 21);
    let c = join(arena, view, scan(&[21, 22]), &[key]);
    let key = equal(arena, last, 31);
    join(arena, c, scan(&[31]), &[key])
}

/// All statistics of a group in a fixed order.
fn numbers(props: &LogicalProperties) -> String {
    let stats = props.statistics();
    let columns: BTreeMap<_, _> = stats.column_statistics.iter().collect();
    format!(
        "{:?} {:?} {:?} {columns:?}",
        stats.output_row_count, stats.row_count_confidence, stats.grounded_rows
    )
}

/// Views over `orders` joined with `c` and `d`.
pub(super) fn views() -> Vec<(&'static str, ScalarArena, OptExpr)> {
    let mut plans = Vec::new();
    let mut add = |name, build: &dyn Fn(&mut ScalarArena) -> OptExpr| {
        let mut arena = ScalarArena::new();
        let plan = build(&mut arena);
        plans.push((name, arena, plan));
    };
    add("renamed", &|arena| {
        let (city, rider) = (column(arena, 2), column(arena, 12));
        let view = project(vec![item(41, city), item(42, rider)], orders(arena));
        with_c_and_d(arena, view, 41, 22)
    });
    add("same ids", &|arena| {
        let view = project(kept(arena, &[1, 3]), orders(arena));
        with_c_and_d(arena, view, 1, 1)
    });
    add("computed from one side", &|arena| {
        let (weight, one) = (or_else(arena, 3, 0), int(arena, 1));
        let next = compare(arena, BinOp::Add, weight, one);
        let mut items = kept(arena, &[1, 12]);
        items.extend([item(41, next), item(42, one)]);
        let view = project(items, orders(arena));
        with_c_and_d(arena, view, 1, 42)
    });
    add("a computed key", &|arena| {
        let (city, zero) = (or_else(arena, 2, 9), int(arena, 0));
        let same = compare(arena, BinOp::Add, city, zero);
        let mut items = kept(arena, &[12]);
        items.push(item(41, same));
        let view = project(items, orders(arena));
        with_c_and_d(arena, view, 41, 22)
    });
    add("a filter between two views", &|arena| {
        let weight = or_else(arena, 3, 0);
        let mut items = kept(arena, &[1]);
        items.push(item(41, weight));
        let view = project(items, orders(arena));
        let (inner, zero) = (column(arena, 41), int(arena, 0));
        let positive = compare(arena, BinOp::Gt, inner, zero);
        let view = filter(arena, &[positive], view);
        let hundred = int(arena, 100);
        let share = compare(arena, BinOp::Div, hundred, inner);
        let mut items = kept(arena, &[1]);
        items.push(item(42, share));
        let view = project(items, view);
        with_c_and_d(arena, view, 1, 22)
    });
    add("a fallible filter in the view", &|arena| {
        let (hundred, rider) = (int(arena, 100), column(arena, 12));
        let share = compare(arena, BinOp::Div, hundred, rider);
        let ten = int(arena, 12);
        let small = compare(arena, BinOp::Gt, share, ten);
        let joined = orders(arena);
        let view = filter(arena, &[small], joined);
        let view = project(kept(arena, &[1, 3]), view);
        with_c_and_d(arena, view, 1, 22)
    });
    add("a column from two inputs", &|arena| {
        let sum = compared(arena, 3, BinOp::Add, 12);
        let mut items = kept(arena, &[1]);
        items.push(item(41, sum));
        let view = project(items, orders(arena));
        with_c_and_d(arena, view, 1, 22)
    });
    plans
}

#[test]
fn both_partitions_return_the_written_rows_and_keep_the_written_splits() {
    let tables = riders();
    for (name, arena, plan) in views() {
        let expected = tables.run(&arena, &plan);
        assert!(!expected.is_empty(), "{name}");
        let run = |kinds: &[PartitionKind]| {
            let (mut memo, root) = memo_of(arena.clone(), &plan);
            known_rows(&mut memo, 100.);
            let written = memo.groups.len();
            let first = format!("{:?}", memo.groups[root].logical_exprs[0]);
            let before = memo.groups[root].logical_props.clone().unwrap();
            let reports = reorder_as(&mut memo, root, 8, kinds);
            assert_eq!(format!("{:?}", memo.groups[root].logical_exprs[0]), first);
            let after = memo.groups[root].logical_props.clone().unwrap();
            assert_eq!(after.row_layout, before.row_layout, "{name}");
            assert_eq!(
                format!("{:?}", after.output_columns),
                format!("{:?}", before.output_columns)
            );
            let rows = tables.run_group(&memo, root, &mut HashMap::new());
            assert_eq!(rows, expected, "{name}");
            let splits = written_splits(&memo, root, written);
            (reports.last().unwrap().clone(), after, splits)
        };
        let (_, old, old_splits) = run(&BOTH[1..]);
        let (report, props, splits) = run(&BOTH);
        let kinds = BOTH.map(|kind| splits_of(&report, kind).is_some());
        if name == "a column from two inputs" {
            // The view stays one input, so both partitions are the same one.
            assert_eq!(kinds, [false, true], "{report:?}");
            assert_eq!(splits, old_splits);
        } else {
            assert_eq!(kinds, [true, true], "{name}: {report:?}");
            assert!(splits.is_superset(&old_splits), "{name}");
            assert!(splits.len() > old_splits.len(), "{name}");
        }

        // The second partition may not overwrite what the first one found.
        let (_, swapped, _) = run(&[BOTH[1], BOTH[0]]);
        assert_eq!(numbers(&props), numbers(&swapped), "{name}");
        assert_eq!(props.equivalence_classes, swapped.equivalence_classes);
        assert!(props.row_count <= old.row_count);
        for class in old.equivalence_classes.classes() {
            let first = class.iter().next().unwrap();
            let merged = props.equivalence_classes.class_containing(first).unwrap();
            assert!(class.is_subset(merged), "{name}");
        }
    }
}

/// A view of two tables joined with a third one could not be reordered before.
#[test]
fn a_small_view_joins_the_enumeration_and_restores_its_columns() {
    for computed in [false, true] {
        let mut arena = ScalarArena::new();
        let mut items = kept(&mut arena, &[1, 12]);
        if computed {
            let weight = or_else(&mut arena, 3, 0);
            items.push(item(41, weight));
        }
        let inside = orders(&mut arena);
        let view = project(items, inside);
        let key = equal(&mut arena, 1, 21);
        let plan = join(&mut arena, view, scan(&[21, 22]), &[key]);
        let (mut memo, root) = memo_of(arena, &plan);
        known_rows(&mut memo, 100.);
        let reports = reorder_as(&mut memo, root, 8, &BOTH);
        let report = reports.last().unwrap();
        // Both cities equal one key, so every pair of tables is connected.
        assert_eq!(splits_of(report, PartitionKind::Crossing), Some(6));
        assert_eq!(
            report.partitions[1].outcome,
            RegionOutcome::TooFewInputs,
            "the written partition has the view and one table"
        );
        // No rename is needed. All three splits select the view's
        // occurrences directly, including the optional computed column.
        let added = &memo.groups[root].logical_exprs[1..];
        assert_eq!(added.len(), 3);
        for expr in added {
            let Operator::LogicalJoin(join) = &expr.op else {
                panic!("{expr:?}")
            };
            assert_eq!(
                join.output_columns.as_deref(),
                Some(props(&memo, root).output_columns.as_slice())
            );
        }
        // The orders between two cities leave before anything is computed.
        // Only the representative of the two cities crosses the next edge.
        let o = added
            .iter()
            .flat_map(|join| join.children.clone())
            .find(|&side| written(&memo, side) == "<[1]>")
            .unwrap();
        let expected = if computed {
            vec![id(1), id(41)]
        } else {
            vec![id(1)]
        };
        assert_eq!(props(&memo, o).row_layout, expected);
    }
}

/// Crossing a view gives exactly the splits of the query without the view.
/// Tables are numbered `o`, `k`, `c`, `d` from 1.
#[test]
fn a_crossed_view_has_the_splits_of_the_flat_query() {
    let same_city = [(1, 2), (1, 3), (2, 3)];
    let edges = |extra: &[(u32, u32)]| same_city.iter().chain(extra).copied().collect();
    let expected: HashMap<_, BTreeSet<_>> = HashMap::from([
        ("renamed", edges(&[(3, 4)])),
        ("same ids", edges(&[(1, 4), (2, 4), (3, 4)])),
        // The key of `d` is a constant of the view, which goes to its left side.
        ("computed from one side", edges(&[(1, 4)])),
        // The computed key is the only one of `c`, so `c` can meet `o` first.
        ("a computed key", BTreeSet::from([(1, 2), (1, 3), (3, 4)])),
        ("a filter between two views", edges(&[(3, 4)])),
    ]);
    fn tables(memo: &Memo, group: GroupId) -> u64 {
        let expr = &memo.groups[group].logical_exprs[0];
        match &expr.op {
            Operator::LogicalScan(scan) => 1 << (scan.columns[0].column_id.0 / 10),
            _ => expr.children.iter().map(|&child| tables(memo, child)).sum(),
        }
    }
    let mut checked = 0;
    for (name, arena, plan) in views() {
        let Some(edges) = expected.get(name) else {
            continue;
        };
        let (mut memo, root) = memo_of(arena, &plan);
        known_rows(&mut memo, 100.);
        let written = memo.groups.len();
        reorder_as(&mut memo, root, 8, &BOTH[..1]);
        let found: BTreeSet<_> = written_splits(&memo, root, written)
            .into_iter()
            .map(|sides| sides.map(|side| side.iter().map(|&g| tables(&memo, g)).sum::<u64>()))
            .map(|[l, r]| (l.min(r), l.max(r)))
            .collect();
        assert_eq!(found, brute_force_splits(4, edges), "{name}");
        checked += 1;
    }
    assert_eq!(checked, expected.len());
}

#[test]
fn no_written_split_is_lost_at_the_limit_or_beside_missing_rows() {
    let tables = riders();
    for (name, arena, plan) in views() {
        let expected = tables.run(&arena, &plan);
        for max_joins in [2, 3] {
            for unknown in [&[][..], &[31], &[21]] {
                let run = |kinds: &[PartitionKind]| {
                    let (mut memo, root) = memo_of(arena.clone(), &plan);
                    known_rows_except(&mut memo, unknown);
                    let written = memo.groups.len();
                    reorder_as(&mut memo, root, max_joins, kinds);
                    let rows = tables.run_group(&memo, root, &mut HashMap::new());
                    assert_eq!(rows, expected, "{name} {max_joins} {unknown:?}");
                    written_splits(&memo, root, written)
                };
                let (old, new) = (run(&BOTH[1..]), run(&BOTH));
                assert!(new.is_superset(&old), "{name} {max_joins} {unknown:?}");
            }
        }
    }
}

/// Each number of the root is the smallest one of a single partition. A filter
/// that may fail is therefore counted once, although both partitions have it.
#[test]
fn the_root_takes_the_smaller_estimate_of_its_partitions() {
    for (name, arena, plan) in views() {
        let rows = |kinds: &[PartitionKind]| {
            let (mut memo, root) = memo_of(arena.clone(), &plan);
            known_rows(&mut memo, 100.);
            reorder_as(&mut memo, root, 8, kinds);
            let props = memo.groups[root].logical_props.as_ref().unwrap();
            (props.row_count, props.grounded_rows.value())
        };
        let [crossing, written] = BOTH.map(|kind| rows(&[kind]));
        let both = rows(&BOTH);
        assert_eq!(both.0, crossing.0.min(written.0), "{name}");
        assert_eq!(
            both.1,
            crossing.1.into_iter().chain(written.1).reduce(f64::min),
            "{name}"
        );
    }
}

#[test]
fn both_partitions_restore_repeated_aliases_without_retaining_spent_keys() {
    let (_, arena, plan) = views()
        .into_iter()
        .find(|(name, ..)| *name == "renamed")
        .unwrap();
    let plan = select_join(plan, &[42, 42]);
    let expected = riders().run(&arena, &plan);
    assert!(!expected.is_empty());
    for kinds in [BOTH, [BOTH[1], BOTH[0]]] {
        let (mut memo, root) = memo_of(arena.clone(), &plan);
        known_rows(&mut memo, 100.);
        let reports = reorder_as(&mut memo, root, 8, &kinds);
        let report = reports.last().unwrap();
        for kind in BOTH {
            assert!(splits_of(report, kind).is_some());
        }
        let root_group = &memo.groups[root];
        let restored = root_group
            .logical_exprs
            .iter()
            .find(|expr| matches!(expr.op, Operator::LogicalProject(_)))
            .unwrap();
        assert_eq!(props(&memo, restored.children[0]).row_layout, [id(12)]);
        assert_eq!(props(&memo, root).row_layout, [id(42), id(42)]);
        assert_eq!(
            riders().run_group(&memo, root, &mut HashMap::new()),
            expected
        );
    }
}

#[test]
fn a_match_reads_renames_and_computed_columns_from_their_actual_inputs() {
    let mut arena = ScalarArena::new();
    let inside = a_b(&mut arena);
    let renamed = item(31, column(&mut arena, 12));
    let computed = item(32, or_else(&mut arena, 1, 0));
    let view = project(vec![renamed, computed.clone()], inside);
    let again = item(41, column(&mut arena, 31));
    let view = project(vec![again, item(42, column(&mut arena, 32))], view);
    let key = equal(&mut arena, 41, 21);
    let test = semi_anti::matching(&mut arena, JoinKind::LeftSemi, view, scan(&[21]), &[key]);
    let other = equal(&mut arena, 42, 51);
    let plan = semi_anti::matching(&mut arena, JoinKind::LeftAnti, test, scan(&[51]), &[other]);
    let restored = [equal(&mut arena, 12, 21), equal(&mut arena, 32, 51)];
    let (_, root, regions) = semi_anti::discover(arena, &plan, 8);
    let [crossed, written] = &regions[&root].partitions[..] else {
        panic!()
    };
    assert_eq!(crossed.inputs[0].layers, [vec![computed]]);
    assert_eq!(crossed.outputs, [(id(41), id(12)), (id(42), id(32))]);
    let [first, second] = &crossed.matches[..] else {
        panic!()
    };
    assert_eq!((first.required_left, second.required_left), (0b10, 0b01));
    assert_eq!([first.condition, second.condition], restored.map(Some));
    assert_eq!(first.referenced_columns, columns(&[12, 21]));
    assert_eq!(second.referenced_columns, columns(&[32, 51]));
    assert_eq!(written.inputs.len(), 3);
    assert_eq!(written.matches[0].condition, Some(key));
    assert_eq!(written.matches[1].condition, Some(other));
}

#[test]
fn a_fallible_layer_can_cross_only_between_inner_joins_on_its_path() {
    for (lower, upper) in [
        (JoinKind::LeftSemi, JoinKind::Inner),
        (JoinKind::Inner, JoinKind::LeftAnti),
        (JoinKind::Inner, JoinKind::Inner),
    ] {
        let mut arena = ScalarArena::new();
        let key = equal(&mut arena, 1, 11);
        let lower_join = semi_anti::matching(&mut arena, lower, scan(&[1, 2]), scan(&[11]), &[key]);
        let (hundred, weight) = (int(&mut arena, 100), column(&mut arena, 2));
        let share = compare(&mut arena, BinOp::Div, hundred, weight);
        let view = project(
            vec![item(1, column(&mut arena, 1)), item(31, share)],
            lower_join,
        );
        let key = equal(&mut arena, 1, 21);
        let upper_join = semi_anti::matching(&mut arena, upper, view, scan(&[21]), &[key]);
        let last = equal(&mut arena, 1, 41);
        let plan = semi_anti::matching(
            &mut arena,
            JoinKind::LeftSemi,
            upper_join,
            scan(&[41]),
            &[last],
        );
        let (memo, root, regions) = semi_anti::discover(arena, &plan, 8);
        let parts = &regions[&root].partitions;
        if lower == JoinKind::Inner && upper == JoinKind::Inner {
            assert_eq!(parts.len(), 2);
            assert_eq!(parts[0].inputs.len(), 4);
            assert_eq!(parts[0].inputs[0].layers[0][0].expr, share);
        } else {
            assert_eq!(parts.len(), 1);
            assert_eq!(parts[0].inputs.len(), 3);
            assert_eq!(written(&memo, parts[0].inputs[0].group), "<(1 11)>");
        }
    }
}
