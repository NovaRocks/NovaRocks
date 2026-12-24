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
