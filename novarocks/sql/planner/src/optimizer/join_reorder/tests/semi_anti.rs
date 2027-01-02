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

use super::super::region::{Region, find_regions};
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
        find_regions(&mut memo, root, max_joins, &kinds, true, control, &mut work).unwrap();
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
            let (mut memo, root, regions) = discover(arena, &plan, 8);
            let part = &regions[&root].partitions[0];
            let [first, second] = &part.matches[..] else {
                panic!()
            };
            assert_eq!(first.required_left, 1);
            assert_eq!(second.required_left, if paid_first { 0b11 } else { 1 });
            let detail = if paid_first { second } else { first };
            assert_eq!(detail.referenced_columns, columns(&[1, 2, 4, 5]));
            reorder(&mut memo, root, 8);
            let last: HashSet<_> = joins_of(&memo, root)
                .iter()
                .map(|expr| expr.children[1])
                .collect();
            assert!(last.contains(&part.inputs[second.right].group));
            assert_eq!(last.contains(&part.inputs[first.right].group), !paid_first);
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

#[test]
fn matches_share_the_default_budget_and_keep_the_last_complete_input() {
    for count in [8, 9] {
        let mut arena = ScalarArena::new();
        let mut plan = scan(&[101]);
        for n in 1..=count {
            let right = 101 + n * 100;
            let key = equal(&mut arena, 101, right);
            plan = matching(&mut arena, JoinKind::LeftSemi, plan, scan(&[right]), &[key]);
        }
        let (mut memo, root) = memo_of(arena, &plan);
        known_rows(&mut memo, 100.);
        let reports = reorder(&mut memo, root, 8);
        let top = only(reports.last().unwrap());
        assert_eq!(top.inputs.len(), 9);
        assert_eq!(
            members(&memo, top.inputs[0]),
            if count == 8 { 1 } else { 3 }
        );
        // Every nonempty subset of eight independent tests. Each test
        // can be last with any subset of the other seven already done.
        assert_eq!(
            top.outcome,
            RegionOutcome::Enumerated {
                subsets: 255,
                splits: 8 * 128
            }
        );
        assert_eq!(props(&memo, root).row_layout, [id(101)]);
    }
}

/// Use the original scan ids as bits (A=1, B=2, C=4, D=8). Neither
/// connectivity nor eligibility comes from the production enumerator.
#[test]
fn a_multi_input_match_needs_both_operands_and_cannot_connect_them() {
    for bridge in [false, true] {
        let mut arena = ScalarArena::new();
        let ad = equal(&mut arena, 101, 401);
        let bd = equal(&mut arena, 201, if bridge { 402 } else { 401 });
        let first = join(&mut arena, scan(&[101, 102]), scan(&[401, 402]), &[ad]);
        let input = join(&mut arena, first, scan(&[201, 202]), &[bd]);
        let on = [equal(&mut arena, 102, 301), equal(&mut arena, 202, 302)];
        let plan = matching(
            &mut arena,
            JoinKind::LeftSemi,
            input,
            scan(&[301, 302]),
            &on,
        );
        let plan = select_join(plan, &[101, 202, 401, 101]);
        let (mut memo, root) = memo_of(arena, &plan);
        known_rows(&mut memo, 100.);
        let before = memo.groups.len();
        let reports = reorder(&mut memo, root, 8);
        let mut expected = BTreeSet::from([(1, 8), (2, 8), (1, 10), (2, 9), (4, 11)]);
        if !bridge {
            expected.extend([(1, 2), (3, 8), (3, 4), (7, 8)]);
        }
        assert_eq!(
            only(reports.last().unwrap()).outcome,
            RegionOutcome::Enumerated {
                subsets: if bridge { 4 } else { 6 },
                splits: expected.len(),
            }
        );
        assert_eq!(reachable_splits(&memo, root), expected);
        assert_eq!(
            props(&memo, root).row_layout,
            [id(101), id(202), id(401), id(101)]
        );
        for g in before..memo.groups.len() {
            let ids = &props(&memo, g).row_layout;
            assert!(!ids.contains(&id(301)) && !ids.contains(&id(302)));
            match members(&memo, g) {
                3 | 11 => assert!(ids.contains(&id(102)) && ids.contains(&id(202))),
                7 => assert!(!ids.contains(&id(102))),
                _ => {}
            }
        }
    }
}

pub(super) fn two_tests(arena: &mut ScalarArena, first: JoinKind, second: JoinKind) -> OptExpr {
    let ab = equal(arena, 101, 201);
    let ac = equal(arena, 101, 301);
    let left = matching(arena, first, scan(&[101]), scan(&[201]), &[ab]);
    matching(arena, second, left, scan(&[301]), &[ac])
}

#[test]
fn each_test_can_be_last_and_only_inner_joins_commute() {
    use crate::optimizer::{cascades_rules, explore, options::OptimizerOptions};
    use JoinKind::{LeftAnti, LeftSemi};
    for first in [LeftSemi, LeftAnti] {
        for second in [LeftSemi, LeftAnti] {
            let mut arena = ScalarArena::new();
            let plan = two_tests(&mut arena, first, second);
            let (mut memo, root) = memo_of(arena, &plan);
            known_rows(&mut memo, 100.);
            let reports = reorder(&mut memo, root, 8);
            assert_eq!(
                only(reports.last().unwrap()).outcome,
                RegionOutcome::Enumerated {
                    subsets: 3,
                    splits: 4
                }
            );
            explore(
                &mut memo,
                &cascades_rules::all_transformation_rules(),
                &OptimizerOptions::default_settings(),
                test_optimizer_control(),
                &RuleRecorder::default(),
            )
            .unwrap();
            let mut rights = BTreeSet::new();
            for expr in joins_of(&memo, root) {
                let Operator::LogicalJoin(op) = &expr.op else {
                    unreachable!()
                };
                let right = members(&memo, expr.children[1]);
                assert_eq!(op.join_type, if right == 2 { first } else { second });
                assert_eq!(members(&memo, expr.children[0]), 7 ^ right);
                rights.insert(right);
            }
            assert_eq!(rights, BTreeSet::from([2, 4]));
            assert_eq!(props(&memo, root).row_layout, [id(101)]);
        }
    }
}

#[test]
fn an_inner_split_can_use_two_independently_filtered_children() {
    let mut arena = ScalarArena::new();
    let [ac, bd, ab] = [(101, 301), (201, 401), (101, 201)].map(|(l, r)| equal(&mut arena, l, r));
    let a = matching(
        &mut arena,
        JoinKind::LeftSemi,
        scan(&[101]),
        scan(&[301]),
        &[ac],
    );
    let b = matching(
        &mut arena,
        JoinKind::LeftAnti,
        scan(&[201]),
        scan(&[401]),
        &[bd],
    );
    let plan = select_join(join(&mut arena, a, b, &[ab]), &[]);
    let (mut memo, root) = memo_of(arena, &plan);
    known_rows(&mut memo, 100.);
    reorder(&mut memo, root, 8);
    let steps: BTreeSet<_> = joins_of(&memo, root)
        .iter()
        .map(|expr| {
            (
                members(&memo, expr.children[0]),
                members(&memo, expr.children[1]),
            )
        })
        .collect();
    assert_eq!(steps, BTreeSet::from([(5, 10), (11, 4), (7, 8)]));
    assert!(props(&memo, root).row_layout.is_empty());
    assert!(props(&memo, root).column_statistics.is_empty());
}

/// Exercise implementation and cost search after the private Memo pass.
/// Each input has one equally wide key. Changing its coverage changes the
/// cheapest first operation even though the set of legal splits is identical.
fn first_pair(mut memo: Memo, root: GroupId, b: f64, c: f64) -> u64 {
    use crate::optimizer::{
        cascades_rules, explore, implement, options::OptimizerOptions,
        property::PhysicalPropertySet, search::SearchContext,
    };
    with_facts(
        &mut memo,
        &[
            (100_000., &[(101, Some(100_000.))]),
            (b, &[(201, Some(b))]),
            (c, &[(301, Some(c))]),
        ],
    );
    let control = test_optimizer_control();
    let options = OptimizerOptions::default_settings();
    let recorder = RuleRecorder::default();
    reorder(&mut memo, root, 8);
    let rows = props(&memo, root).row_count;
    explore(
        &mut memo,
        &cascades_rules::all_transformation_rules(),
        &options,
        control,
        &recorder,
    )
    .unwrap();
    implement(
        &mut memo,
        &cascades_rules::all_implementation_rules(),
        &options,
        control,
        &recorder,
    )
    .unwrap();
    stats::derive_group_statistics(&mut memo, &no_statistics(), control).unwrap();
    assert_eq!(props(&memo, root).row_count, rows);
    let mut ctx = SearchContext::new(no_statistics(), options.cost_options, control);
    let required = PhysicalPropertySet::any();
    ctx.optimize_group(&memo, root, &required).unwrap();
    let winner = &ctx.winners[&(root, required)];
    let join = &memo.groups[root].physical_exprs[winner.expr_index];
    join.children
        .iter()
        .map(|&child| members(&memo, child))
        .find(|set| set.count_ones() == 2)
        .unwrap()
}

#[test]
fn the_cost_search_can_prefer_either_first_operation() {
    for first in [JoinKind::Inner, JoinKind::LeftAnti] {
        for (b, c, expected) in [(100_000., 10., 5), (10., 100_000., 3)] {
            let mut arena = ScalarArena::new();
            let plan = two_tests(&mut arena, first, JoinKind::LeftSemi);
            let (memo, root) = memo_of(arena, &plan);
            assert_eq!(
                first_pair(memo, root, b, c),
                expected,
                "{first:?}, B={b}, C={c}"
            );
        }
    }
}

/// Feed the original statements through analysis and logical rewriting. We
/// need the losing alternatives too, which a physical EXPLAIN does not show.
fn query_memo(sql: &str, enabled: bool) -> (Memo, GroupId) {
    use crate::catalog::memory::PlannerMemoryCatalog;
    use crate::optimizer::stats_input::{
        BaseTableStatistics, QueryStatsSnapshot, StatValue, StatsRef,
    };
    use crate::optimizer::{
        OptimizerEnvironment, memo_copy,
        options::{OptimizerWorkerCount, SessionOptimizerSettings},
        rewrite_for_relations,
    };
    use crate::planner::table::{ScanSource, TableDef};
    use arrow::datatypes::DataType::{Date32, Decimal128, Int64, Utf8};
    use novarocks_catalog_types::schema::ColumnDef;
    use std::num::NonZeroU32;
    let mut catalog = PlannerMemoryCatalog::default();
    let mut snapshot = QueryStatsSnapshot::empty();
    let mut bindings = HashMap::new();
    for (n, (name, rows, columns)) in [
        (
            "orders",
            1_500_000,
            vec![
                ("o_orderkey", Int64),
                ("o_custkey", Int64),
                ("o_orderdate", Date32),
                ("o_totalprice", Decimal128(12, 2)),
                ("o_orderstatus", Utf8),
            ],
        ),
        (
            "customer",
            150_000,
            vec![("c_custkey", Int64), ("c_name", Utf8)],
        ),
        (
            "supplier",
            10_000,
            vec![
                ("s_suppkey", Int64),
                ("s_nationkey", Int64),
                ("s_name", Utf8),
            ],
        ),
        ("nation", 25, vec![("n_nationkey", Int64), ("n_name", Utf8)]),
        (
            "lineitem",
            6_001_215,
            vec![
                ("l_orderkey", Int64),
                ("l_suppkey", Int64),
                ("l_quantity", Decimal128(12, 2)),
                ("l_receiptdate", Date32),
                ("l_commitdate", Date32),
            ],
        ),
    ]
    .into_iter()
    .enumerate()
    {
        let number = n as u32 + 1;
        let mut source =
            crate::compiler::mv_rewrite::test_data_scan_source_for("ice", "default", name);
        let ScanSource::Sql(scan) = &mut source;
        scan.binding = crate::binding::SqlTableBindingId::new_for_test(number);
        catalog
            .register(
                "default",
                TableDef {
                    name: name.into(),
                    source,
                    iceberg_row_lineage_metadata_columns: vec![],
                    columns: columns
                        .into_iter()
                        .map(|(name, data_type)| ColumnDef {
                            name: name.into(),
                            data_type,
                            nullable: true,
                            write_default: None,
                            logical_type: None,
                        })
                        .collect(),
                },
            )
            .unwrap();
        let reference = StatsRef::new(number);
        bindings.insert(name, reference);
        snapshot.insert(
            reference,
            name,
            BaseTableStatistics {
                row_count: StatValue::known(rows, Confidence::Exact, StatsSource::TestFixture),
                columns: HashMap::new(),
                source: StatsSource::TestFixture,
            },
        );
    }
    let functions = installation![
        Value, Aggregate, Numeric, Text, Temporal, Conversion, Window
    ];
    let control = crate::compiler::SqlCompileControl::unbounded();
    let query =
        novarocks_sql_parser::parser::parse_query(sql.trim().trim_end_matches(';')).unwrap();
    let (resolved, ctes, mut factory) =
        crate::analyzer::analyze(functions.metadata(), &query, &catalog, "default").unwrap();
    let mut settings = SessionOptimizerSettings::default();
    if !enabled {
        settings.disabled_rules.push(REORDER_SEMI_ANTI_JOINS.into());
    }
    let logical =
        crate::planner::plan_query(resolved, ctes, &settings, &mut factory, &control).unwrap();
    let mut arena = ScalarArena::new();
    let mut plan = crate::planner::optimizer_bridge::logical::try_to_optimizer_expr(
        &logical, &mut arena, &control,
    )
    .unwrap();
    let mut pending = vec![&mut plan];
    while let Some(expr) = pending.pop() {
        if let Operator::LogicalScan(scan) = &mut expr.op {
            scan.stats_ref = Some(bindings[scan.table.name.as_str()]);
        }
        pending.extend(&mut expr.children);
    }
    let workers = OptimizerWorkerCount::new(NonZeroU32::new(3));
    let catalog: Arc<dyn crate::compiler::SqlFunctionCatalog> =
        Arc::new(functions.metadata().clone());
    let env = OptimizerEnvironment::new(
        &settings,
        workers,
        catalog.clone(),
        Arc::clone(functions),
        novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
        &control,
    );
    let rewritten =
        rewrite_for_relations(plan, arena, &snapshot, factory, Vec::new(), None, env).unwrap();
    let mut memo = Memo::with_scalar_arena(rewritten.arena);
    memo.function_catalog = Some(catalog);
    memo.factory = rewritten.factory;
    let root = memo_copy::opt_expr_to_memo(&rewritten.expr, &mut memo, &control).unwrap();
    stats::derive_group_statistics(&mut memo, &rewritten.stats, &control).unwrap();
    let options = crate::optimizer::options::OptimizerOptions::from_session(&settings, workers);
    reorder_joins(
        &mut memo,
        root,
        options.max_reordered_joins,
        options.is_enabled(REORDER_SEMI_ANTI_JOINS),
        &rewritten.stats,
        &control,
        &RuleRecorder::default(),
    )
    .unwrap();
    (memo, root)
}

fn reachable(memo: &Memo, root: GroupId) -> BTreeSet<GroupId> {
    let mut pending = vec![root];
    let mut seen = BTreeSet::new();
    while let Some(g) = pending.pop() {
        if seen.insert(g) {
            for expr in &memo.groups[g].logical_exprs {
                pending.extend(expr.children.iter().copied());
            }
        }
    }
    seen
}

/// Every alternative in a group refers to the same input occurrences.
fn scans(memo: &Memo, group: GroupId) -> Vec<&str> {
    let expr = &memo.groups[group].logical_exprs[0];
    if let Operator::LogicalScan(scan) = &expr.op {
        return vec![scan.alias.as_deref().unwrap_or(&scan.table.name)];
    }
    expr.children.iter().flat_map(|&g| scans(memo, g)).collect()
}

#[test]
fn orders_can_check_the_grouped_list_before_customer_and_the_outer_lineitem() {
    let sql = include_str!("../../../../../../../tests/sql/correctness/tpc-h/sql/q18.sql");
    for enabled in [false, true] {
        let (memo, root) = query_memo(sql, enabled);
        let mut found = false;
        let mut inputs = scans(&memo, root);
        inputs.sort_unstable();
        assert_eq!(inputs, ["customer", "lineitem", "lineitem", "orders"]);
        for group in reachable(&memo, root) {
            for expr in joins_of(&memo, group) {
                let Operator::LogicalJoin(join) = &expr.op else {
                    unreachable!()
                };
                if join.join_type != JoinKind::LeftSemi
                    || scans(&memo, expr.children[0]) != ["orders"]
                {
                    continue;
                }
                let right = expr.children[1];
                assert_eq!(scans(&memo, right), ["lineitem"]);
                let ops: Vec<_> = reachable(&memo, right)
                    .into_iter()
                    .map(|g| &memo.groups[g].logical_exprs[0].op)
                    .collect();
                assert!(ops.iter().any(
                    |op| matches!(op, Operator::LogicalAggregate(agg) if agg.group_by.len() == 1)
                ));
                assert!(
                    ops.iter()
                        .any(|op| matches!(op, Operator::LogicalFilter(_)))
                );
                found = true;
            }
        }
        assert_eq!(found, enabled);
    }
}

#[test]
fn each_supplier_test_can_run_first_with_its_own_lineitem() {
    let sql = include_str!("../../../../../../../tests/sql/correctness/tpc-h/sql/q21.sql");
    let (memo, root) = query_memo(sql, true);
    let mut first = BTreeSet::new();
    let mut lineitems = HashMap::new();
    for group in reachable(&memo, root) {
        if let Operator::LogicalScan(scan) = &memo.groups[group].logical_exprs[0].op
            && scan.table.name == "lineitem"
        {
            lineitems.insert(scan.alias.as_deref().unwrap(), scan);
        }
    }
    let column = |alias: &str, name: &str| {
        lineitems[alias]
            .columns
            .iter()
            .find(|column| column.name == name)
            .unwrap_or_else(|| panic!("missing {alias}.{name}"))
            .column_id
    };
    for group in reachable(&memo, root) {
        for expr in joins_of(&memo, group) {
            let Operator::LogicalJoin(join) = &expr.op else {
                unreachable!()
            };
            let alias = match join.join_type {
                JoinKind::LeftSemi => "l2",
                JoinKind::LeftAnti => "l3",
                _ => continue,
            };
            assert_eq!(scans(&memo, expr.children[1]), [alias]);
            let mut terms = Vec::new();
            scalar_expr::split_conjuncts(&memo.scalars, join.condition.unwrap(), &mut terms);
            let right = expr.children[1];
            for child in reachable(&memo, right) {
                match &memo.groups[child].logical_exprs[0].op {
                    Operator::LogicalScan(scan) => {
                        for &predicate in &scan.predicates {
                            scalar_expr::split_conjuncts(&memo.scalars, predicate, &mut terms);
                        }
                    }
                    Operator::LogicalFilter(filter) => {
                        scalar_expr::split_conjuncts(&memo.scalars, filter.predicate, &mut terms)
                    }
                    _ => {}
                }
            }
            let has_comparison = |ops: &[BinOp], expected: HashSet<ColumnId>| {
                terms.iter().any(|&term| {
                    crate::common::binary_operator::scalar_comparison(&memo.scalars, term)
                        .is_some_and(|(op, _)| {
                            ops.contains(&op)
                                && scalar_expr::collect_column_ids(&memo.scalars, term) == expected
                        })
                })
            };
            for (op, name) in [(BinOp::Eq, "l_orderkey"), (BinOp::Ne, "l_suppkey")] {
                let expected = HashSet::from([column("l1", name), column(alias, name)]);
                assert!(has_comparison(&[op], expected), "{alias} {name}");
            }
            if alias == "l3" {
                assert!(has_comparison(
                    &[BinOp::Gt, BinOp::Lt],
                    HashSet::from([
                        column(alias, "l_receiptdate"),
                        column(alias, "l_commitdate")
                    ])
                ));
            }
            let left = scans(&memo, expr.children[0]);
            if left == ["l1"] {
                first.insert(alias);
            }
        }
    }
    assert_eq!(first, BTreeSet::from(["l2", "l3"]));
}
