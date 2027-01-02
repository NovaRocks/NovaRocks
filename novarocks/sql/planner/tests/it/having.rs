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
use novarocks_sql::compiler::SqlAuthoredPhysicalPlan;
use novarocks_sql_testkit::sql_source_with_declared_fields_in;

fn compile(sql: &str) -> SqlAuthoredPhysicalPlan {
    sql_source_with_declared_fields_in(
        installed![
            Aggregate, Numeric, Value, Collection, Conversion, System, Text, Window
        ],
        sql,
        &[
            Field::new("a", DataType::Int32, true),
            Field::new("b", DataType::Int32, true),
            Field::new("s", DataType::Utf8, true),
        ],
    )
}

#[test]
fn a_repeated_expression_reads_the_group_key() {
    for key in [
        "upper(s) BETWEEN 'A' AND 'T'",
        "transform(ARRAY[a], x -> x + 1)",
        "transform(ARRAY[a], x -> transform(ARRAY[b], y -> x + y))",
        "transform(ARRAY[a], x -> abs(x) BETWEEN 1 AND 3)",
    ] {
        let sql = format!("SELECT {key}, count(*) FROM t GROUP BY {key}");
        compile(&sql);
    }
}

#[test]
fn valid_post_grouping_inputs() {
    for sql in [
        "SELECT (ROW(a, 1)).* FROM t GROUP BY a",
        "SELECT a, grouping(a) FROM t GROUP BY ROLLUP(a) HAVING grouping(a) = 0",
        "SELECT count(*) FROM t HAVING random() < 0.5",
        "SELECT a, sum(count(*)) OVER (PARTITION BY a) FROM t GROUP BY a",
        "SELECT a FROM t GROUP BY a HAVING a IN (SELECT 1)",
        "SELECT a FROM t GROUP BY a HAVING EXISTS (SELECT 1 WHERE a > 0)",
        "SELECT a, (SELECT count(*) FROM (VALUES 1) r(k) WHERE r.k = t.a HAVING count(*) < t.a) FROM t",
        "SELECT a FROM t GROUP BY a HAVING count(*) > (SELECT max(k) FROM (VALUES 1) r(k) WHERE k = t.a)",
    ] {
        compile(sql);
    }
}

#[test]
fn scalar_having_uses_only_the_written_group_key() {
    use novarocks_physical_plan::NodeKind;
    let compiled = compile("SELECT a FROM t GROUP BY a HAVING count(*) > (SELECT 1)");
    let mut seen = false;
    for fragment in compiled.plan().fragments().values() {
        for node in fragment.nodes().values() {
            if let NodeKind::Aggregate { group_by, .. } = &node.kind {
                assert_eq!(group_by.len(), 1);
                seen = true;
            }
        }
    }
    assert!(seen);
}

#[test]
fn having_alone_filters_a_single_row_without_scanning() {
    use novarocks_physical_plan::NodeKind;
    for sql in [
        "SELECT 1 FROM t HAVING TRUE",
        "SELECT 1 FROM t WHERE FALSE HAVING TRUE",
        "SELECT 1 FROM t HAVING FALSE",
    ] {
        let compiled = compile(sql);
        for fragment in compiled.plan().fragments().values() {
            for node in fragment.nodes().values() {
                assert!(
                    !matches!(
                        node.kind,
                        NodeKind::Scan { .. } | NodeKind::Aggregate { .. }
                    ),
                    "{sql}"
                );
            }
        }
    }
}
