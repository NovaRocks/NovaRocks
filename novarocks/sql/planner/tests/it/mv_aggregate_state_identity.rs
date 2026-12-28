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

use std::sync::Arc;

use arrow::datatypes::{DataType, Field};
use novarocks_catalog_types::schema::ColumnDef;
use novarocks_scalar_types::DecimalOverflowPolicy;
use novarocks_sql::compiler::{
    CheckSubject, SqlCompileControl, SqlMvRefreshAnalysisContext, SqlPlannerTableSnapshot,
    analyze_mv_refresh_input,
};
use novarocks_sql::planning::catalog::{PlannerMemoryCatalog, register_test_iceberg_data_table};
use novarocks_sql::planning::mv::{SqlMvFieldSources, SqlMvUseLocation, SqlResolvedMvRefreshInput};
use novarocks_sql_testkit::{parse_query, sql_fixture_constant_policy};

/// Joined and unioned inputs keep private state only when named in full.
const TABLE: &str = "default_catalog.sales.t";

fn column(name: &str, data_type: DataType, nullable: bool) -> ColumnDef {
    ColumnDef {
        name: name.into(),
        data_type,
        nullable,
        write_default: None,
        logical_type: None,
    }
}

fn columns() -> Vec<ColumnDef> {
    vec![
        column("a", DataType::Int64, false),
        column("b", DataType::Int64, false),
    ]
}

fn analyze(columns: Vec<ColumnDef>, source: &str, group: &str) -> SqlResolvedMvRefreshInput {
    let mut tables = PlannerMemoryCatalog::default();
    tables.create_database("sales").unwrap();
    register_test_iceberg_data_table(&mut tables, "sales", "t", columns).unwrap();
    let functions = installed![
        Numeric, Collection, Value, Conversion, Aggregate, Window, Mv
    ];
    let sql = format!("SELECT {group} AS k, count(*) AS n FROM {source} GROUP BY {group}");
    analyze_mv_refresh_input(SqlMvRefreshAnalysisContext {
        query: parse_query(&sql),
        current_database: "sales".into(),
        catalog: &SqlPlannerTableSnapshot::new(&tables),
        functions: functions.metadata(),
        sealed_functions: functions.clone(),
        constant_policy: sql_fixture_constant_policy(),
        control: SqlCompileControl::unbounded(),
        subject: CheckSubject::Statement,
    })
    .unwrap_or_else(|error| panic!("{sql}: {error}"))
    .refresh_input
}

struct GroupKey {
    identity: Vec<u8>,
    sources: Arc<SqlMvFieldSources>,
}

fn group_key(columns: Vec<ColumnDef>, source: &str, group: &str) -> GroupKey {
    let input = analyze(columns, source, group);
    assert!(!input.full_only(), "{source} GROUP BY {group}");
    let layout = input
        .aggregate_state_table_layout(DecimalOverflowPolicy::ReportError)
        .unwrap()
        .unwrap();
    let facts = input.create_persistence_facts().unwrap();
    let usage = facts
        .field_uses()
        .iter()
        .find(|usage| {
            usage.query_path.is_empty() && usage.location == SqlMvUseLocation::GroupKey(0)
        })
        .expect("the binding includes the outer grouping key");
    GroupKey {
        identity: layout.relations[0].group_keys[0]
            .expression_identity
            .clone(),
        sources: Arc::clone(&usage.sources),
    }
}

fn key(group: &str) -> GroupKey {
    group_key(columns(), "t", group)
}

#[test]
fn reordering_columns_keeps_the_group_identity() {
    let mut reordered = columns();
    reordered.reverse();
    assert_eq!(key("a").identity, group_key(reordered, "t", "a").identity);
}

#[test]
fn nested_keys_follow_the_selected_leaf_through_row_reordering() {
    let attrs = |names: &[&str]| {
        let fields = names
            .iter()
            .map(|name| Field::new(*name, DataType::Int64, false))
            .collect::<Vec<_>>();
        vec![column("attrs", DataType::Struct(fields.into()), true)]
    };
    let before = attrs(&["id", "other"]);
    let after = attrs(&["other", "id", "extra"]);
    let original = group_key(before.clone(), "t", "attrs.id");
    assert_eq!(
        original.identity,
        group_key(after.clone(), "t", "attrs.id").identity
    );
    let positional = group_key(after, "t", "attrs[1]");
    assert_eq!(original.identity, positional.identity);
    assert_ne!(original.sources, positional.sources);
    assert_eq!(
        group_key(before.clone(), "t", "attrs.id + attrs[1]").identity,
        group_key(before.clone(), "t", "attrs.id + attrs.id").identity
    );
    assert_ne!(
        group_key(before.clone(), "t", "attrs.id + attrs.id").identity,
        group_key(before, "t", "attrs.id + attrs.other").identity
    );
}

#[test]
fn the_binding_retains_field_choices_and_argument_order() {
    for (left, right) in [("a", "b"), ("a - b", "b - a")] {
        let left = key(left);
        let right = key(right);
        assert_eq!(left.identity, right.identity);
        assert_ne!(left.sources, right.sources);
    }
}

#[test]
fn repeated_fields_share_a_slot_only_within_the_same_occurrence() {
    let repeated = key("a + a");
    let distinct = key("a + b");
    assert_ne!(repeated.identity, distinct.identity);
    let source = format!("{TABLE} l CROSS JOIN {TABLE} r");
    assert_eq!(
        repeated.identity,
        group_key(columns(), &source, "r.a + r.a").identity
    );
    assert_eq!(
        distinct.identity,
        group_key(columns(), &source, "l.a + r.a").identity
    );
}

#[test]
fn union_inputs_keep_their_ordered_sources_outside_the_group_identity() {
    let fan_in = |left, right| {
        let source = format!(
            "(SELECT {left} AS k FROM {TABLE} UNION ALL SELECT {right} AS k FROM {TABLE}) u"
        );
        group_key(columns(), &source, "k")
    };
    let first = fan_in("a", "b");
    let swapped = fan_in("b", "a");
    assert_eq!(first.identity, swapped.identity);
    assert_ne!(first.sources, swapped.sources);
}

#[test]
fn expression_identity_preserves_operators_constants_casts_and_functions() {
    for (left, right) in [
        ("a + b", "a - b"),
        ("a + 1", "a + 2"),
        ("CAST(a AS INTEGER)", "TRY_CAST(a AS INTEGER)"),
        ("abs(a)", "sign(a)"),
    ] {
        assert_ne!(
            key(left).identity,
            key(right).identity,
            "{left} and {right}"
        );
    }
}

#[test]
fn expression_identity_preserves_leaf_type_and_nullability() {
    let original = key("a").identity;
    for (data_type, nullable) in [(DataType::Int32, false), (DataType::Int64, true)] {
        let changed = group_key(vec![column("a", data_type, nullable)], "t", "a");
        assert_ne!(original, changed.identity);
    }
}

#[test]
fn a_full_join_refreshes_in_full_without_private_state() {
    // The merged key reads both inputs, so no single source field identifies it.
    let input = analyze(
        columns(),
        &format!("{TABLE} l FULL JOIN {TABLE} r USING (a)"),
        "a",
    );
    assert!(input.full_only());
    assert!(
        input
            .aggregate_state_table_layout(DecimalOverflowPolicy::ReportError)
            .unwrap()
            .is_none()
    );
}
