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
//! The session strategy decides which inputs each physical join covers.

use std::collections::BTreeSet;

use novarocks_physical_plan::{AnnotationSubject, FragmentId, NodeId, NodeKind, PhysicalPlan};
use novarocks_sql::compiler::{JoinReorderingStrategy, SessionOptimizerSettings};
use novarocks_sql_testkit::try_sql_source_with_optimizer_in;

struct Joins {
    /// Inputs below each join, one letter per input.
    covered: BTreeSet<String>,
    products: usize,
}

fn planned(sql: &str, strategy: Option<JoinReorderingStrategy>, max_joins: Option<usize>) -> Joins {
    let compiled = try_sql_source_with_optimizer_in(
        installed![Numeric, Value, Aggregate],
        sql,
        &[],
        Default::default(),
        SessionOptimizerSettings {
            join_reordering_strategy: strategy,
            max_reordered_joins: max_joins,
            enable_materialized_view_rewrite: Some(false),
            enable_common_subexpr_reuse: Some(false),
            ..Default::default()
        },
    )
    .unwrap_or_else(|err| panic!("{sql}: {err:?}"));
    let mut joins = Joins {
        covered: BTreeSet::new(),
        products: 0,
    };
    let plan = compiled.plan();
    for fragment in plan.fragments().values() {
        for node in fragment.nodes().values() {
            match node.kind {
                NodeKind::HashJoin { .. } => {}
                NodeKind::NestLoopJoin { .. } => joins.products += 1,
                _ => continue,
            }
            let inputs = inputs_below(plan, fragment.id(), node.id);
            joins.covered.insert(inputs.into_iter().collect());
        }
    }
    joins
}

/// Each input is a sequence whose column name starts with the input's letter.
fn inputs_below(plan: &PhysicalPlan, fragment: FragmentId, node: NodeId) -> BTreeSet<char> {
    let current = &plan.fragments()[&fragment].nodes()[&node];
    match &current.kind {
        NodeKind::GenerateSeries { .. } => {
            let name = plan
                .annotations()
                .iter()
                .find(|annotation| {
                    annotation.subject
                        == AnnotationSubject::Value(fragment, current.output.columns[0])
                        && annotation.key.as_ref() == "sql.display_name"
                })
                .expect("a sequence names its column")
                .value
                .as_ref();
            let name = name.rsplit('.').next().unwrap();
            BTreeSet::from([name.chars().next().unwrap()])
        }
        NodeKind::ExchangeSource { edge, .. } => {
            let source = plan.edges()[edge].source.fragment;
            inputs_below(plan, source, plan.fragments()[&source].root())
        }
        _ => current
            .inputs
            .iter()
            .flat_map(|&input| inputs_below(plan, fragment, input))
            .collect(),
    }
}

fn covered(joins: &Joins) -> Vec<&str> {
    joins.covered.iter().map(String::as_str).collect()
}

const LARGE_PAIR_FIRST: &str = "
    SELECT a.ak, b.bk, c.ck
    FROM TABLE(sequence(1, 1000000)) AS a(ak)
    JOIN TABLE(sequence(1, 900000)) AS b(bk) ON a.ak = b.bk
    JOIN TABLE(sequence(1, 10)) AS c(ck) ON b.bk = c.ck";

#[test]
fn only_the_automatic_strategy_changes_a_connected_order() {
    for strategy in [
        JoinReorderingStrategy::None,
        JoinReorderingStrategy::EliminateCrossJoins,
    ] {
        let joins = planned(LARGE_PAIR_FIRST, Some(strategy), None);
        assert_eq!(covered(&joins), ["ab", "abc"], "{strategy:?}");
    }
    for strategy in [None, Some(JoinReorderingStrategy::Automatic)] {
        let joins = planned(LARGE_PAIR_FIRST, strategy, None);
        assert!(!joins.covered.contains("ab"), "{:?}", joins.covered);
        assert_eq!(joins.products, 0);
    }
}

/// The product of a and b is avoidable, because both connect to c.
const AVOIDABLE_PRODUCT: &str = "
    SELECT a.ak, b.bk
    FROM TABLE(sequence(1, 1000)) AS a(ak)
    CROSS JOIN TABLE(sequence(1, 900)) AS b(bk)
    JOIN (SELECT ck, ck + 1 AS dk FROM TABLE(sequence(1, 800)) AS s(ck)) AS c
      ON a.ak = c.ck AND b.bk = c.dk";

#[test]
fn an_avoidable_product_stays_only_without_reordering() {
    let written = planned(AVOIDABLE_PRODUCT, Some(JoinReorderingStrategy::None), None);
    assert_eq!(covered(&written), ["ab", "abc"]);
    assert_eq!(written.products, 1);
    for (strategy, max_joins) in [
        (JoinReorderingStrategy::EliminateCrossJoins, None),
        (JoinReorderingStrategy::Automatic, None),
        (JoinReorderingStrategy::Automatic, Some(2)),
    ] {
        let joins = planned(AVOIDABLE_PRODUCT, Some(strategy), max_joins);
        assert!(!joins.covered.contains("ab"), "{:?}", joins.covered);
        assert_eq!(joins.products, 0, "{strategy:?} {max_joins:?}");
    }
}

/// `a.ak = c.ck AND b.bk = c.ck` makes a.ak and b.bk equal, so the lower join
/// has a key although nothing connects its inputs in the statement.
#[test]
fn keys_equal_to_one_column_connect_the_other_side() {
    let joins = planned(
        "SELECT a.ak, b.bk
         FROM TABLE(sequence(1, 1000)) AS a(ak)
         CROSS JOIN TABLE(sequence(1, 900)) AS b(bk)
         JOIN TABLE(sequence(1, 800)) AS c(ck) ON a.ak = c.ck AND b.bk = c.ck",
        Some(JoinReorderingStrategy::None),
        None,
    );
    assert_eq!(covered(&joins), ["ab", "abc"]);
    assert_eq!(joins.products, 0);
}

/// The large pair sits in a derived table that renames the key and may compute
/// another column. A CTE that the query reads once is the same thing, even if
/// an unused CTE names it again.
const LARGE_PAIRS_IN_DERIVED_TABLES: [&str; 4] = [
    "SELECT v.k, c.ck
     FROM (SELECT b.bk AS k
           FROM TABLE(sequence(1, 1000000)) AS a(ak)
           JOIN TABLE(sequence(1, 900000)) AS b(bk) ON a.ak = b.bk) v
     JOIN TABLE(sequence(1, 10)) AS c(ck) ON v.k = c.ck",
    "SELECT v.k, v.r, c.ck
     FROM (SELECT b.bk AS k, coalesce(b.bk, 0) AS r
           FROM TABLE(sequence(1, 1000000)) AS a(ak)
           JOIN TABLE(sequence(1, 900000)) AS b(bk) ON a.ak = b.bk) v
     JOIN TABLE(sequence(1, 10)) AS c(ck) ON v.k = c.ck",
    "WITH v AS (SELECT b.bk AS k
                FROM TABLE(sequence(1, 1000000)) AS a(ak)
                JOIN TABLE(sequence(1, 900000)) AS b(bk) ON a.ak = b.bk)
     SELECT v.k, c.ck FROM v JOIN TABLE(sequence(1, 10)) AS c(ck) ON v.k = c.ck",
    "WITH v AS (SELECT b.bk AS k
                FROM TABLE(sequence(1, 1000000)) AS a(ak)
                JOIN TABLE(sequence(1, 900000)) AS b(bk) ON a.ak = b.bk),
          unused AS (SELECT k FROM v)
     SELECT v.k, c.ck FROM v JOIN TABLE(sequence(1, 10)) AS c(ck) ON v.k = c.ck",
];

#[test]
fn a_derived_table_is_reordered_like_the_flat_query() {
    let flat = planned(LARGE_PAIR_FIRST, None, None);
    for sql in LARGE_PAIRS_IN_DERIVED_TABLES {
        let joins = planned(sql, None, None);
        assert!(!joins.covered.contains("ab"), "{:?}", joins.covered);
        assert_eq!(joins.products, 0);
        for strategy in [
            JoinReorderingStrategy::None,
            JoinReorderingStrategy::EliminateCrossJoins,
        ] {
            let joins = planned(sql, Some(strategy), None);
            assert_eq!(covered(&joins), ["ab", "abc"], "{strategy:?}");
        }
    }
    for renamed in [0, 2, 3] {
        let joins = planned(LARGE_PAIRS_IN_DERIVED_TABLES[renamed], None, None);
        assert_eq!(covered(&joins), covered(&flat));
    }
}

/// The aggregate asks the joins for a distribution on a renamed or computed
/// column.
#[test]
fn an_aggregate_reads_a_reordered_derived_table() {
    for key in ["k", "r"] {
        let sql = format!(
            "SELECT v.{key}, count(*)
             FROM (SELECT b.bk AS k, coalesce(b.bk, 0) AS r
                   FROM TABLE(sequence(1, 1000000)) AS a(ak)
                   JOIN TABLE(sequence(1, 900000)) AS b(bk) ON a.ak = b.bk) v
             JOIN TABLE(sequence(1, 10)) AS c(ck) ON v.k = c.ck
             GROUP BY v.{key}"
        );
        let joins = planned(&sql, None, None);
        assert!(!joins.covered.contains("ab"), "{key}: {:?}", joins.covered);
        assert_eq!(joins.products, 0);
    }
}

#[test]
fn a_cte_read_twice_is_planned_once() {
    let joins = planned(
        "WITH v AS (SELECT b.bk AS k
                    FROM TABLE(sequence(1, 1000000)) AS a(ak)
                    JOIN TABLE(sequence(1, 900000)) AS b(bk) ON a.ak = b.bk)
         SELECT v.k, w.k, c.ck
         FROM v JOIN v AS w ON v.k = w.k JOIN TABLE(sequence(1, 10)) AS c(ck) ON v.k = c.ck",
        None,
        None,
    );
    assert!(joins.covered.contains("ab"), "{:?}", joins.covered);
}

#[test]
fn a_product_in_a_derived_table_is_avoided() {
    let sql = "
        SELECT v.ak, v.bk
        FROM (SELECT a.ak, b.bk
              FROM TABLE(sequence(1, 1000)) AS a(ak)
              CROSS JOIN TABLE(sequence(1, 900)) AS b(bk)) v
        JOIN (SELECT ck, ck + 1 AS dk FROM TABLE(sequence(1, 800)) AS s(ck)) AS c
          ON v.ak = c.ck AND v.bk = c.dk";
    let written = planned(sql, Some(JoinReorderingStrategy::None), None);
    assert_eq!(
        (covered(&written), written.products),
        (vec!["ab", "abc"], 1)
    );
    for strategy in [
        JoinReorderingStrategy::EliminateCrossJoins,
        JoinReorderingStrategy::Automatic,
    ] {
        let joins = planned(sql, Some(strategy), None);
        assert!(!joins.covered.contains("ab"), "{:?}", joins.covered);
        assert_eq!(joins.products, 0, "{strategy:?}");
    }
}
