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

use arrow::datatypes::{DataType, Field};
use novarocks_physical_plan::{
    Distribution, HashJoinCondition, JoinDistribution, NodeKind, expression_value,
};
use novarocks_sql_testkit::sql_source_with_declared_fields_in;

#[test]
fn mixed_join_keys_keep_both_input_positions_and_only_public_outputs() {
    for predicate in [
        "l.k = r.k AND CAST(l.s AS BIGINT) = r.v",
        "CAST(l.s AS BIGINT) = r.v AND l.k = r.k",
    ] {
        let source = sql_source_with_declared_fields_in(
            installed![Value],
            &format!(
                "SELECT l.k AS left_key, l.s, r.k AS right_key, r.v FROM fixture l FULL JOIN fixture r ON {predicate}"
            ),
            &[
                Field::new("k", DataType::Int64, false),
                Field::new("s", DataType::Utf8, false),
                Field::new("v", DataType::Int64, false),
            ],
        );
        let plan = source.plan();
        let (fragment, join, keys) = plan
            .fragments()
            .values()
            .flat_map(|fragment| fragment.nodes().values().map(move |node| (fragment, node)))
            .find_map(|(fragment, node)| match &node.kind {
                NodeKind::HashJoin {
                    distribution: JoinDistribution::Partitioned,
                    condition:
                        HashJoinCondition::Ordinary {
                            keys,
                            residual: None,
                        },
                    ..
                } => Some((fragment, node, keys)),
                _ => None,
            })
            .expect("full join with a direct key and a checked cast must retain shuffle");
        assert_eq!(keys.len(), 2);
        for (side, input) in join.required_inputs.iter().enumerate() {
            let Distribution::Hash {
                keys: positions, ..
            } = &input.distribution
            else {
                panic!("expected a complete partition on both join inputs");
            };
            let expected = keys
                .iter()
                .map(|key| {
                    let root = if side == 0 { key.left } else { key.right };
                    expression_value(fragment, join.id, root).unwrap()
                })
                .collect::<Vec<_>>();
            assert_eq!(positions.as_ref(), expected.as_slice());
        }
        assert_eq!(join.output.columns.len(), 4);
        assert_eq!(
            join.output_properties.distribution,
            Distribution::Unconstrained
        );
        assert_eq!(plan.result_port().unwrap().fields.len(), 4);
    }
}

use novarocks_physical_plan::{AnnotationSubject, FragmentId, PhysicalPlan, ValueId};
use novarocks_sql::compiler::{SessionOptimizerSettings, SqlAuthoredPhysicalPlan};
use novarocks_sql_testkit::try_sql_source_with_optimizer_in;

pub(super) fn partitioned_query(sql: &str, columns: &[&str]) -> SqlAuthoredPhysicalPlan {
    let settings = SessionOptimizerSettings {
        disabled_rules: vec!["JoinCommutativity".into()],
        join_reordering_strategy: Some(novarocks_sql::compiler::JoinReorderingStrategy::None),
        join_distribution_type: Some(novarocks_sql::compiler::JoinDistributionType::Partitioned),
        enable_materialized_view_rewrite: Some(false),
        enable_common_subexpr_reuse: Some(false),
        ..Default::default()
    };
    let fields = columns
        .iter()
        .map(|&name| Field::new(name, DataType::Int64, false))
        .collect::<Vec<_>>();
    try_sql_source_with_optimizer_in(
        installed![Value, Aggregate, Window, Collection],
        sql,
        &fields,
        Default::default(),
        settings,
    )
    .unwrap_or_else(|err| panic!("{sql}: {err:?}"))
}

// Each fixture names its columns distinctly across tables. Look up names only
// after resolving the physical value in its own fragment.
fn name(plan: &PhysicalPlan, fragment: FragmentId, value: ValueId) -> &str {
    let label = plan
        .annotations()
        .iter()
        .find(|a| {
            a.subject == AnnotationSubject::Value(fragment, value)
                && a.key.as_ref() == "sql.display_name"
        })
        .expect("named key")
        .value
        .as_ref();
    label.rsplit('.').next().unwrap()
}

pub(super) fn hash_edges(plan: &PhysicalPlan) -> Vec<Vec<&str>> {
    let mut layouts = plan
        .edges()
        .values()
        .filter_map(|edge| {
            let Distribution::Hash { keys, .. } = &edge.partitioning.source else {
                return None;
            };
            Some(
                keys.iter()
                    .map(|&key| name(plan, edge.source.fragment, key))
                    .collect(),
            )
        })
        .collect::<Vec<Vec<_>>>();
    layouts.sort();
    layouts
}

fn assert_join_layout(
    sql: &str,
    columns: &[&str],
    mut expected: Vec<Vec<&str>>,
    comparison: &[(&str, &str)],
) {
    let compiled = partitioned_query(sql, columns);
    let plan = compiled.plan();
    expected.sort();
    assert_eq!(hash_edges(plan), expected, "{sql}");
    let mut joins = Vec::new();
    for fragment in plan.fragments().values() {
        for node in fragment.nodes().values() {
            if let NodeKind::HashJoin {
                distribution,
                condition,
                ..
            } = &node.kind
            {
                assert_eq!(*distribution, JoinDistribution::Partitioned);
                let operand = |root| {
                    name(
                        plan,
                        fragment.id(),
                        expression_value(fragment, node.id, root).unwrap(),
                    )
                };
                joins.push(
                    condition
                        .keys()
                        .iter()
                        .map(|key| (operand(key.left), operand(key.right)))
                        .collect::<Vec<_>>(),
                );
            }
        }
    }
    assert!(
        joins.iter().any(|keys| keys == comparison),
        "{sql}: {joins:?}"
    );
}

#[test]
fn upper_join_uses_actual_probe_keys_from_one_or_both_lower_joins() {
    assert_join_layout(
        "SELECT a.ak,b.bk,c.ck FROM a JOIN b ON a.ak=b.bk JOIN c ON b.bk=c.ck",
        &["ak", "bk", "ck"],
        vec![vec!["ak"], vec!["bk"], vec!["ck"]],
        &[("ak", "ck")],
    );
    assert_join_layout(
        "SELECT a.ak,b.bk,c.ck,d.dk FROM (a JOIN b ON a.ak=b.bk) JOIN (c JOIN d ON c.ck=d.dk) ON b.bk=d.dk",
        &["ak", "bk", "ck", "dk"],
        vec![vec!["ak"], vec!["bk"], vec!["ck"], vec!["dk"]],
        &[("ak", "ck")],
    );
}

#[test]
fn composite_join_reorders_both_inputs_and_preserves_distinct_key_positions() {
    for (k, t) in [("a.ak", "a.at2"), ("b.bk", "b.bt")] {
        assert_join_layout(
            &format!(
                "SELECT a.ak,a.at2,b.bk,b.bt,c.ck,c.ct FROM a JOIN b ON a.ak=b.bk AND a.at2=b.bt JOIN c ON {t}=c.ct AND {k}=c.ck"
            ),
            &["ak", "at2", "bk", "bt", "ck", "ct"],
            vec![vec!["at2", "ak"], vec!["bt", "bk"], vec!["ct", "ck"]],
            &[("at2", "ct"), ("ak", "ck")],
        );
    }
    for (predicate, left, right) in [
        ("a.ak=c.x AND b.bk=c.y", vec!["ak", "bk"], vec!["x", "y"]),
        ("b.bk=c.y AND a.ak=c.x", vec!["bk", "ak"], vec!["y", "x"]),
    ] {
        let pairs = left
            .iter()
            .copied()
            .zip(right.iter().copied())
            .collect::<Vec<_>>();
        assert_join_layout(
            &format!("SELECT a.ak,b.bk,c.x,c.y FROM a JOIN b ON a.ak=b.bk JOIN c ON {predicate}"),
            &["ak", "bk", "x", "y"],
            vec![vec!["ak"], vec!["bk"], left, right],
            &pairs,
        );
    }
}

#[test]
fn window_keeps_single_key_until_composite_join_requests_both() {
    let sql = "SELECT w.ak,w.t,w.rn,c.ck FROM (
        SELECT a.ak,a.t,row_number() OVER (PARTITION BY a.ak,a.t ORDER BY b.bk) AS rn
        FROM a JOIN b ON a.ak=b.bk
    ) w JOIN c ON w.ak=c.ck AND w.t=c.ct";
    let compiled = partitioned_query(sql, &["ak", "t", "bk", "ck", "ct"]);
    let plan = compiled.plan();
    assert_eq!(
        hash_edges(plan),
        [vec!["ak"], vec!["ak", "t"], vec!["bk"], vec!["ck", "ct"]]
    );
    let fragment = plan
        .fragments()
        .values()
        .find(|f| {
            f.nodes()
                .values()
                .any(|n| matches!(n.kind, NodeKind::Window(_)))
        })
        .unwrap();
    assert!(
        fragment
            .nodes()
            .values()
            .any(|n| matches!(n.kind, NodeKind::HashJoin { .. }))
    );
    assert!(plan.edges().values().any(|edge|edge.source.fragment == fragment.id() && matches!(&edge.partitioning.source,Distribution::Hash{keys,..} if keys.len()==2)));
}

#[test]
fn hidden_probe_key_is_replaced_only_on_the_inner_side_of_a_window() {
    for (kind, expected) in [
        ("JOIN", vec![vec!["ak"], vec!["bk"]]),
        ("LEFT JOIN", vec![vec!["ak"], vec!["bk"], vec!["bk"]]),
    ] {
        let sql = format!(
            "SELECT sum(a.revenue) OVER (PARTITION BY b.bk)
                           FROM a {kind} b ON a.ak = b.bk"
        );
        let compiled = partitioned_query(&sql, &["ak", "revenue", "bk"]);
        let plan = compiled.plan();
        let (fragment, join) = plan
            .fragments()
            .values()
            .find_map(|f| {
                f.nodes()
                    .values()
                    .find(|n| matches!(n.kind, NodeKind::HashJoin { .. }))
                    .map(|n| (f, n))
            })
            .unwrap();
        let output = join
            .output
            .columns
            .iter()
            .map(|&v| name(plan, fragment.id(), v))
            .collect::<Vec<_>>();
        assert_eq!(output, ["revenue", "bk"], "{sql}");
        if kind == "JOIN" {
            let Distribution::Hash { keys, .. } = &join.output_properties.distribution else {
                panic!("inner equality preserves partitioning")
            };
            assert_eq!(keys.as_ref(), &join.output.columns[1..]);
        } else {
            assert_eq!(
                join.output_properties.distribution,
                Distribution::Unconstrained
            );
        }
        assert_eq!(hash_edges(plan), expected, "{sql}");
    }
}

#[test]
fn only_consumed_columns_survive_join_extraction_and_reuse() {
    use novarocks_sql::compiler::JoinReorderingStrategy;
    let fields = ["ak", "bk", "revenue", "region"].map(|n| Field::new(n, DataType::Int64, false));
    for reuse in [false, true] {
        for strategy in [
            JoinReorderingStrategy::None,
            JoinReorderingStrategy::Automatic,
        ] {
            for (sql, width, hash) in [
                ("SELECT count(*) FROM a JOIN b ON a.ak=b.bk", 0, true),
                ("SELECT count(*) FROM a JOIN b ON a.ak<b.bk", 0, false),
                (
                    "SELECT a.revenue, a.revenue AS price FROM a JOIN b ON a.ak=b.bk AND a.revenue>b.region",
                    1,
                    true,
                ),
                ("SELECT a.revenue FROM a JOIN b ON a.ak<b.bk", 1, false),
                (
                    "WITH q AS (SELECT a.revenue AS price, b.bk FROM a JOIN b ON a.ak=b.bk) SELECT price FROM q",
                    1,
                    true,
                ),
            ] {
                let compiled = try_sql_source_with_optimizer_in(
                    installed![Numeric, Value, Aggregate],
                    sql,
                    &fields,
                    Default::default(),
                    SessionOptimizerSettings {
                        join_reordering_strategy: Some(strategy),
                        enable_materialized_view_rewrite: Some(false),
                        enable_common_subexpr_reuse: Some(reuse),
                        ..Default::default()
                    },
                )
                .unwrap_or_else(|error| panic!("{sql}: {error:?}"));
                let joins = compiled
                    .plan()
                    .fragments()
                    .values()
                    .flat_map(|f| f.nodes().values())
                    .filter_map(|n| match &n.kind {
                        NodeKind::HashJoin { .. } => Some((n.output.columns.len(), true)),
                        NodeKind::NestLoopJoin { .. } => Some((n.output.columns.len(), false)),
                        _ => None,
                    })
                    .collect::<Vec<_>>();
                assert_eq!(joins, [(width, hash)], "{sql}, reuse={reuse}");
            }
        }
    }
}

#[test]
fn broadcast_transports_keys_and_live_payload_but_no_filter_only_columns() {
    use novarocks_sql::compiler::{JoinDistributionType, JoinReorderingStrategy};
    let fields = [
        "supplier",
        "customer",
        "part",
        "date_key",
        "revenue",
        "cost",
        "sk",
        "region",
        "ck",
        "nation",
        "pk",
        "manufacturer",
        "dk",
        "year_no",
    ]
    .map(|name| Field::new(name, DataType::Int64, false));
    let compiled = try_sql_source_with_optimizer_in(
        installed![Numeric, Value, Aggregate],
        "SELECT d.year_no, c.nation, sum(f.revenue) - sum(f.cost) AS profit
         FROM fact f JOIN suppliers s ON f.supplier=s.sk
           JOIN customers c ON f.customer=c.ck
           JOIN parts p ON f.part=p.pk
           JOIN dates d ON f.date_key=d.dk
         WHERE s.region=1 AND c.region=1 AND p.manufacturer=2
         GROUP BY d.year_no, c.nation",
        &fields,
        Default::default(),
        SessionOptimizerSettings {
            disabled_rules: vec!["JoinCommutativity".into()],
            join_reordering_strategy: Some(JoinReorderingStrategy::None),
            join_distribution_type: Some(JoinDistributionType::Broadcast),
            enable_materialized_view_rewrite: Some(false),
            ..Default::default()
        },
    )
    .unwrap();
    let plan = compiled.plan();
    let mut broadcasts = Vec::new();
    for edge in plan
        .edges()
        .values()
        .filter(|e| e.partitioning.source == Distribution::Broadcast)
    {
        let sent = &edge.source.projection;
        let received = &edge.destination.receive_mapping;
        assert_eq!(sent.len(), received.len());
        let mut columns = Vec::new();
        for (&id, &(source, target)) in sent.iter().zip(received) {
            assert_eq!(id, source);
            let column = name(plan, edge.source.fragment, source);
            assert_eq!(column, name(plan, edge.destination.fragment, target));
            columns.push(column);
        }
        columns.sort();
        broadcasts.push(columns);
    }
    broadcasts.sort();
    assert_eq!(
        broadcasts,
        [
            vec!["ck", "nation"],
            vec!["dk", "year_no"],
            vec!["pk"],
            vec!["sk"]
        ]
    );
    // Identify each join by the key it consumes, independent of physical node numbering.
    let mut widths = std::collections::BTreeMap::new();
    for fragment in plan.fragments().values() {
        for node in fragment.nodes().values() {
            if let NodeKind::HashJoin { condition, .. } = &node.kind {
                let value = expression_value(fragment, node.id, condition.keys()[0].left).unwrap();
                widths.insert(name(plan, fragment.id(), value), node.output.columns.len());
            }
        }
    }
    assert_eq!(
        widths,
        [
            ("supplier", 5),
            ("customer", 5),
            ("part", 4),
            ("date_key", 4)
        ]
        .into()
    );
}

#[test]
fn nearest_ranks_the_same_trade_instance_after_broadcasting_the_smaller_input() {
    use novarocks_expression_types::ExprKind;
    use novarocks_physical_plan::ValueOrigin;

    let compiled = try_sql_source_with_optimizer_in(
        installed![Numeric, Value, Aggregate, Conversion, Window],
        "SELECT t.ts, q.price FROM (VALUES (1, 7), (1, 7)) t(sym, ts)
         JOIN NEAREST (FROM quotes q WHERE t.sym = q.symbol
                       MATCH q.quote_time <= t.ts) ON TRUE",
        &["symbol", "quote_time", "price"].map(|name| Field::new(name, DataType::Int64, false)),
        Default::default(),
        SessionOptimizerSettings {
            enable_materialized_view_rewrite: Some(false),
            ..Default::default()
        },
    )
    .unwrap();
    let plan = compiled.plan();
    let broadcast = plan
        .edges()
        .values()
        .find(|edge| edge.partitioning.source == Distribution::Broadcast)
        .expect("known small trades should become the build input");
    let source = &plan.fragments()[&broadcast.source.fragment];
    let mut uuid = Vec::new();
    for (&sent, &(value, received)) in broadcast
        .source
        .projection
        .iter()
        .zip(&broadcast.destination.receive_mapping)
    {
        assert_eq!(sent, value);
        if let ValueOrigin::Expr { node, root } = source.values()[&sent].origin
            && let ExprKind::FunctionCall { function, .. } =
                &source.root_expression(node, root).unwrap().kind
            && function
                .function_id
                .as_str()
                .starts_with("builtin.scalar/uuid/")
        {
            uuid.push(received);
        }
    }
    let [instance] = uuid.as_slice() else {
        panic!("the broadcast must carry one projected UUID")
    };
    let pairs = &plan.fragments()[&broadcast.destination.fragment];
    assert!(
        pairs
            .nodes()
            .values()
            .any(|node| matches!(node.kind, NodeKind::Scan { .. }))
    );
    assert!(pairs.nodes().values().any(|node| matches!(&node.kind,
        NodeKind::HashJoin { distribution: JoinDistribution::BroadcastBuild,
            condition: HashJoinCondition::Ordinary {keys, residual: Some(_)}, .. }
        if keys.len() == 1 && node.output.columns.contains(instance))));
    let repartition = plan
        .edges()
        .values()
        .find(|edge| {
            edge.source.fragment == broadcast.destination.fragment
                && matches!(&edge.partitioning.source, Distribution::Hash { keys, .. }
                if keys.as_ref() == [*instance])
        })
        .expect("all candidates of the original trade must meet again");
    let imported = repartition
        .destination
        .receive_mapping
        .iter()
        .find(|(value, _)| value == instance)
        .unwrap()
        .1;
    let ranked = &plan.fragments()[&repartition.destination.fragment];
    assert!(ranked.nodes().values().any(|node| matches!(&node.kind,
        NodeKind::Window(window) if window.partition_by.len() == 1
            && expression_value(ranked, node.id, window.partition_by[0].expr) == Some(imported))));
    assert_eq!(plan.result_port().unwrap().fields.len(), 2);
}
