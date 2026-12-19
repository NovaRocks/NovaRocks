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

use super::super::*;
use super::JoinLineageFixture;

fn lineage_for_on(on_expr: &str) -> Result<SqlMvJoinLineageResult, AnalyzeError> {
    let sql = format!(
        "select l.id as left_id, r.id as right_id \
                 from ns.left_tbl l join ns.right_tbl r on {on_expr} \
                 where l.id > 0"
    );
    let fixture = JoinLineageFixture::new();
    let resolved = fixture.analyze(&sql);
    build_join_projection_filter_lineage(
        &resolved,
        &[
            ("ice.ns.left_tbl", "l", &fixture.left_schema),
            ("ice.ns.right_tbl", "r", &fixture.right_schema),
        ],
    )
}

#[test]
fn distinguishes_same_named_columns_by_alias() {
    let result = lineage_for_on("l.id = r.id").expect("join lineage");
    assert_eq!(result.output_columns.len(), 2);
    assert_eq!(
        result.output_columns[0].expression.referenced_base_fields[0].table_fqn,
        "ice.ns.left_tbl"
    );
    assert_eq!(
        result.output_columns[1].expression.referenced_base_fields[0].table_fqn,
        "ice.ns.right_tbl"
    );
    assert_eq!(result.join.predicates.len(), 1);
    assert_eq!(result.join.predicates[0].left.table_fqn, "ice.ns.left_tbl");
    assert_eq!(result.join.predicates[0].left.qualifier_at_create, "l");
    assert_eq!(result.join.predicates[0].left.field_id, 10);
    assert_eq!(
        result.join.predicates[0].right.table_fqn,
        "ice.ns.right_tbl"
    );
    assert_eq!(result.join.predicates[0].right.qualifier_at_create, "r");
    assert_eq!(result.join.predicates[0].right.field_id, 20);
    assert_eq!(
        result.filter.as_ref().unwrap().referenced_base_fields[0].table_fqn,
        "ice.ns.left_tbl"
    );
    assert_eq!(result.base_fields_by_table["ice.ns.left_tbl"].len(), 1);
    assert_eq!(result.base_fields_by_table["ice.ns.right_tbl"].len(), 1);
}

#[test]
fn accepts_parenthesized_join_predicate() {
    let result = lineage_for_on("(l.id = r.id)").expect("join lineage");
    assert_eq!(result.join.predicates.len(), 1);
    assert_eq!(result.join.predicates[0].left.table_fqn, "ice.ns.left_tbl");
    assert_eq!(
        result.join.predicates[0].right.table_fqn,
        "ice.ns.right_tbl"
    );
}

#[test]
fn accepts_parenthesized_join_key_operands() {
    let result = lineage_for_on("(l.id) = (r.id)").expect("join lineage");
    assert_eq!(result.join.predicates.len(), 1);
    assert_eq!(result.join.predicates[0].left.qualifier_at_create, "l");
    assert_eq!(result.join.predicates[0].right.qualifier_at_create, "r");
}

#[test]
fn normalizes_reversed_join_predicate_to_left_right_order() {
    let result = lineage_for_on("r.id = l.id").expect("join lineage");
    assert_eq!(result.join.predicates.len(), 1);
    assert_eq!(result.join.predicates[0].left.table_fqn, "ice.ns.left_tbl");
    assert_eq!(result.join.predicates[0].left.qualifier_at_create, "l");
    assert_eq!(
        result.join.predicates[0].right.table_fqn,
        "ice.ns.right_tbl"
    );
    assert_eq!(result.join.predicates[0].right.qualifier_at_create, "r");
}

#[test]
fn rejects_same_side_join_predicate() {
    let err = match lineage_for_on("l.id = l.id") {
        Ok(_) => panic!("same side predicate should be rejected"),
        Err(err) => err,
    };
    assert!(
        err.message().contains("one column from each join side"),
        "unexpected error: {err}"
    );
    assert_eq!(err.span(), None, "lineage has no parser span to report");
}

#[test]
fn aggregate_output_records_qualified_input_columns() {
    let sql = "select l.id, sum(r.amount) as total \
                       from ns.left_tbl l join ns.right_tbl r on l.id = r.id \
                       group by l.id";
    let fixture = JoinLineageFixture::new();
    let resolved = fixture.analyze(sql);
    let result = build_join_projection_filter_lineage(
        &resolved,
        &[
            ("ice.ns.left_tbl", "l", &fixture.left_schema),
            ("ice.ns.right_tbl", "r", &fixture.right_schema),
        ],
    )
    .expect("join lineage");

    assert_eq!(
        result.output_columns[0].expression.referenced_base_fields,
        vec![SqlMvQualifiedFieldLineage {
            table_fqn: "ice.ns.left_tbl".to_string(),
            qualifier_at_create: "l".to_string(),
            field_id: 10,
        }]
    );
    assert_eq!(
        result.output_columns[1].expression.referenced_base_fields,
        vec![SqlMvQualifiedFieldLineage {
            table_fqn: "ice.ns.right_tbl".to_string(),
            qualifier_at_create: "r".to_string(),
            field_id: 22,
        }]
    );
}
