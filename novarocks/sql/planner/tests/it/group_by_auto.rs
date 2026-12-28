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
use novarocks_physical_plan::{NodeKind, PhysicalPlan};
use novarocks_sql_testkit::sql_source_with_declared_fields_in;

/// What grouping decides in a plan: the key and call counts of every aggregate
/// stage, the number of exchanges, and the names and types of the result.
#[derive(Debug, PartialEq)]
struct Grouping {
    stages: Vec<(usize, usize)>,
    repeats: usize,
    exchanges: usize,
    result: Vec<(String, DataType, bool)>,
}

fn grouping(sql: &str) -> Grouping {
    let compiled = sql_source_with_declared_fields_in(
        installed![Aggregate, Numeric, Value],
        sql,
        &[
            Field::new("a", DataType::Int32, true),
            Field::new("b", DataType::Int32, true),
        ],
    );
    let plan: &PhysicalPlan = compiled.plan();
    let nodes = || {
        plan.fragments()
            .values()
            .flat_map(|fragment| fragment.nodes().values())
    };
    let mut stages: Vec<_> = nodes()
        .filter_map(|node| match &node.kind {
            NodeKind::Aggregate {
                group_by, calls, ..
            } => Some((group_by.len(), calls.len())),
            _ => None,
        })
        .collect();
    stages.sort_unstable();
    Grouping {
        stages,
        repeats: nodes()
            .filter(|node| matches!(node.kind, NodeKind::Repeat { .. }))
            .count(),
        exchanges: plan.edges().len(),
        result: plan
            .result_port()
            .unwrap()
            .fields
            .iter()
            .map(|field| {
                (
                    field.name.to_string(),
                    field.ty.data_type().clone(),
                    field.ty.nullable(),
                )
            })
            .collect(),
    }
}

#[test]
fn auto_plans_like_the_keys_written_out() {
    for (outputs, keys) in [
        ("abs(a) AS k, sum(b) AS s", "GROUP BY abs(a)"),
        ("t.*, count(*)", "GROUP BY t.a, t.b"),
        ("a, a + sum(b)", "GROUP BY a"),
        ("a AS x, a AS y, sum(b)", "GROUP BY a"),
        // An alias does not replace the input column of the same name.
        ("b AS a, count(*)", "GROUP BY b"),
        ("7 AS seven, count(*)", "GROUP BY 1"),
        ("sum(b)", ""),
    ] {
        let expected = grouping(&format!("SELECT {outputs} FROM t {keys}"));
        assert_eq!(expected.repeats, 0);
        for auto in ["AUTO", "ALL AUTO", "DISTINCT AUTO"] {
            assert_eq!(
                grouping(&format!("SELECT {outputs} FROM t GROUP BY {auto}")),
                expected,
                "{outputs} by {auto}"
            );
        }
    }
}

#[test]
fn auto_groups_outputs_without_any_aggregate() {
    let grouped = grouping("SELECT a FROM t GROUP BY AUTO");
    assert!(!grouped.stages.is_empty());
    assert_eq!(grouped, grouping("SELECT a FROM t GROUP BY a"));
}

#[test]
fn every_volatile_output_is_its_own_key() {
    for grouping_clause in ["GROUP BY AUTO", "GROUP BY 1, 2"] {
        let keys = |outputs: &str| {
            let plan = grouping(&format!("SELECT {outputs} FROM t {grouping_clause}"));
            plan.stages.iter().map(|(keys, _)| *keys).max()
        };
        assert_eq!(
            keys("random(9) AS x, random(9) AS y, count(*)"),
            Some(2),
            "{grouping_clause}"
        );
        assert_eq!(
            keys("abs(a) AS x, abs(a) AS y, count(*)"),
            Some(1),
            "{grouping_clause}"
        );
    }
}
