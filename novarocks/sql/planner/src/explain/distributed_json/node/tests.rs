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

use super::super::{
    display::{limit_name, structure, top_n_name},
    symbols::typed,
};
use super::*;
use crate::{
    compiler::{SqlCompileIntent, SqlCompiler},
    explain::ExplainLevel,
    testkit::completion::display_request,
};
use arrow::datatypes::{DataType, Field};
use novarocks_physical_plan::{LimitPhase, TopNPhase, ValueType};
use novarocks_scalar_types::{
    CharacterKind, CharacterType, TemporalPrecision, TemporalType, ValueKind, ValueLayout,
    ValueTypeRef, ValueTypeStorageLifetime,
};
use serde_json::json;

#[test]
fn outputs_use_semantic_types_even_for_identical_carriers() {
    fn declared(kind: ValueKind, carrier: DataType) -> ValueType {
        let storage = ValueTypeStorageLifetime::pure();
        ValueType::try_from_value(
            ValueTypeRef::try_new(kind, false, storage.clone()).unwrap(),
            ValueLayout::try_new(&carrier, storage).unwrap(),
        )
        .unwrap()
    }
    for (kind, expected) in [
        (CharacterKind::Char, "char(3)"),
        (CharacterKind::Varchar, "varchar(3)"),
    ] {
        let ty = declared(
            ValueKind::BoundedCharacter(CharacterType::new(kind, 3).unwrap()),
            DataType::Utf8,
        );
        assert_eq!(
            typed("x", &ty).unwrap(),
            json!({"name": "x", "type": expected})
        );
    }
    let time = TemporalType::TimestampWithTimeZone(TemporalPrecision::MICROSECONDS);
    let ty = declared(ValueKind::Temporal(time), time.carrier());
    assert_eq!(
        typed("t", &ty).unwrap()["type"],
        "timestamp(6) with time zone"
    );
    let row = ValueType::new(
        DataType::Struct(
            vec![
                Field::new("a\"b", DataType::Decimal128(12, 2), false),
                Field::new("", DataType::Int64, true),
            ]
            .into(),
        ),
        true,
    );
    assert_eq!(
        typed("r", &row).unwrap()["type"],
        r#"row("a""b" decimal(12,2),bigint)"#
    );
}

#[test]
fn bounds_and_phases_are_strings_and_offset_is_not_a_limit() {
    let mut partial = Description::default();
    partial.top_n(TopNPhase::Partial, 11, 0);
    assert_eq!(top_n_name(TopNPhase::Partial), "TopNPartial");
    assert_eq!(
        Value::Object(partial.descriptor),
        json!({"step":"PARTIAL", "count":"11", "offset":"0"})
    );
    let mut last = Description::default();
    last.top_n(TopNPhase::Final, 10, 1);
    assert_eq!(top_n_name(TopNPhase::Final), "TopN");
    assert_eq!(
        Value::Object(last.descriptor),
        json!({"step":"FINAL", "count":"10", "offset":"1"})
    );
    let mut offset = Description::default();
    offset.limit(LimitPhase::Single, None, 8);
    assert_eq!(limit_name(LimitPhase::Single, None), "Offset");
    assert_eq!(Value::Object(offset.descriptor), json!({"count":"8"}));
}

#[test]
fn real_ports_keep_aliases_and_resolve_each_exchange_from_its_own_edge() {
    let control = SqlCompileControl::unbounded();
    let request = display_request(
        installed![Numeric, Value, Aggregate],
        "WITH p AS (SELECT sequential_number AS k FROM TABLE(sequence(1, 1000))),
              b AS (SELECT sequential_number AS k FROM TABLE(sequence(1, 10)))
         SELECT COUNT(*) AS cnt FROM p JOIN b ON p.k = b.k",
        SqlCompileIntent::Explain {
            level: ExplainLevel::Verbose,
            analyze: false,
        },
        17,
        control.clone(),
    );
    let completed = SqlCompiler::start(request.try_into_completion().unwrap(), &control)
        .unwrap()
        .into_complete()
        .unwrap();
    let plan = completed.plan();
    let facts = Facts::default();
    let symbols = Symbols::new(plan, &facts, &control).unwrap();
    let port = plan.result_port().unwrap();
    let result = output(port, &symbols).unwrap();
    assert_eq!(result.descriptor["columnNames"], "[cnt]");
    assert_eq!(result.outputs[0]["type"], "bigint");
    let value = port.fields[0].value;
    let repeated = symbols.outputs(port.fragment, &[value, value]).unwrap();
    assert_eq!(repeated.len(), 2);
    assert_eq!(repeated[0], repeated[1]);

    assert!(!plan.edges().is_empty());
    for edge in plan.edges().values() {
        let fragment = &plan.fragments()[&edge.destination.fragment];
        let node = &fragment.nodes()[&edge.destination.node];
        let remote = describe(fragment, node, &symbols, &facts, &control).unwrap();
        assert_eq!(structure(plan, node, false).unwrap().1, "RemoteSource");
        assert_eq!(
            remote.descriptor["sourceFragmentIds"],
            format!("[{}]", edge.source.fragment.get())
        );
        let send = symbols
            .outputs(edge.source.fragment, &edge.source.projection)
            .unwrap();
        let receive = &remote.outputs;
        assert_eq!(send.len(), receive.len());
        for (source, destination) in send.iter().zip(receive) {
            assert_eq!(source["type"], destination["type"]);
            assert!(destination["name"].is_string());
        }
    }
}

#[test]
fn grouped_states_count_groups_and_only_row_ties_set_with_ties() {
    use novarocks_physical_plan::TopNReduction;
    let control = SqlCompileControl::unbounded();
    let facts = Facts::default();
    let mut saw_groups = false;
    let mut saw_rows = false;
    let mut saw_ties = false;
    for sql in [
        "SELECT order_key, COUNT(*), MIN(order_key), MAX(order_key) FROM orders GROUP BY order_key ORDER BY order_key LIMIT 2",
        "SELECT order_key FROM orders ORDER BY order_key DESC NULLS FIRST FETCH FIRST 2 ROWS WITH TIES",
    ] {
        let owner =
            crate::compiler::compile_authored_aggregate_for_test(installed![Aggregate], sql);
        let plan = owner.plan();
        let symbols = Symbols::new(plan, &facts, &control).unwrap();
        for fragment in plan.fragments().values() {
            for node in fragment.nodes().values() {
                let NodeKind::TopN { reduction, .. } = &node.kind else {
                    continue;
                };
                let entry = describe(fragment, node, &symbols, &facts, &control).unwrap();
                let descriptor = &entry.descriptor;
                match reduction {
                    TopNReduction::RowsWithTies => {
                        saw_ties = true;
                        assert_eq!(descriptor["withTies"], "true");
                        assert!(
                            descriptor["orderBy"]
                                .as_str()
                                .unwrap()
                                .contains("DESC NULLS FIRST")
                        );
                    }
                    TopNReduction::Rows => {
                        saw_rows = true;
                        assert!(descriptor.get("withTies").is_none());
                        assert!(entry.details.is_empty());
                    }
                    TopNReduction::GroupedStates { .. } => {
                        saw_groups = true;
                        assert_eq!(structure(plan, node, false).unwrap().1, "TopNPartial");
                        assert!(descriptor.get("withTies").is_none());
                        let explanation = &entry.details[0];
                        assert!(
                            explanation.contains("grouping keys") && explanation.contains("merge")
                        );
                    }
                }
            }
        }
    }
    assert!(saw_groups && saw_rows && saw_ties);
}

#[test]
fn bernoulli_keeps_the_random_comparison_on_the_physical_filter() {
    let owner = crate::compiler::compile_authored_aggregate_for_test(
        installed![Aggregate, Numeric, Value],
        "SELECT count(*) FROM orders TABLESAMPLE BERNOULLI (50)",
    );
    let plan = owner.plan();
    let control = SqlCompileControl::unbounded();
    let facts = Facts::default();
    let symbols = Symbols::new(plan, &facts, &control).unwrap();
    let mut draws = 0;
    for fragment in plan.fragments().values() {
        for node in fragment.nodes().values() {
            if matches!(node.kind, NodeKind::Filter { .. }) {
                let entry = describe(fragment, node, &symbols, &facts, &control).unwrap();
                let condition = entry.descriptor["filterPredicate"].as_str().unwrap();
                draws += condition.matches("random()").count();
                assert!(
                    condition.contains('<') && condition.contains("0.5"),
                    "{condition}"
                );
            }
        }
    }
    assert_eq!(draws, 1);
}
