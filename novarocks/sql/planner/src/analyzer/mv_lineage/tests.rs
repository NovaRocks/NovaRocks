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

//! Inspect source lineage before the analyzer releases its private binding tables.

use super::*;
use crate::binding::{SqlTableBindingId, SqlTableBindingScopeId};
use crate::catalog::PlannerTableProvider;
use crate::planner::table::{
    ScanSource, SqlScanKind, SqlScanSource, SqlTableIdentity, SqlTableVersionSelector, TableDef,
};
use novarocks_catalog_types::schema::ColumnDef;
use std::num::{NonZeroU32, NonZeroU64};

fn sql_schema(fields: &[(i32, &str, &str, bool)]) -> SqlMvLineageSchema {
    SqlMvLineageSchema {
        fields: fields
            .iter()
            .map(
                |(field_id, name_at_create, type_signature, required)| SqlMvLineageField {
                    field_id: *field_id,
                    name_at_create: (*name_at_create).to_string(),
                    type_signature: (*type_signature).to_string(),
                    required: *required,
                },
            )
            .collect(),
    }
}

fn base_schema() -> SqlMvLineageSchema {
    sql_schema(&[
        (1, "id", "long", true),
        (2, "region", "string", true),
        (3, "amount", "double", false),
    ])
}

fn sql_scan_source(table: &str) -> ScanSource {
    ScanSource::Sql(SqlScanSource::new(
        SqlTableBindingId::new(
            SqlTableBindingScopeId::new(NonZeroU64::new(1).expect("non-zero scope")),
            NonZeroU32::new(1).expect("non-zero ordinal"),
        ),
        SqlTableIdentity {
            catalog: "test".to_string(),
            namespace: "ns".to_string(),
            table: table.to_string(),
        },
        SqlScanKind::Data {
            version: SqlTableVersionSelector::Current,
        },
    ))
}

struct JoinLineageFixture {
    left_schema: SqlMvLineageSchema,
    right_schema: SqlMvLineageSchema,
}

struct SingleLineageFixture {
    schema: SqlMvLineageSchema,
}

impl SingleLineageFixture {
    fn new() -> Self {
        Self {
            schema: base_schema(),
        }
    }

    fn analyze(&self, sql: &str) -> ResolvedQuery {
        let query = novarocks_sql_parser::parser::parse_query(sql).expect("parse");
        let (resolved, _registry, _factory) = crate::analyzer::analyze(
            sql_catalog![Value, Aggregate],
            &query,
            &SingleLineageCatalog,
            "default",
        )
        .expect("analyze");
        resolved
    }
}

struct SingleLineageCatalog;

impl SingleLineageCatalog {
    fn get_table(&self, _database: &str, table: &str) -> Result<TableDef, String> {
        match table {
            "fact" => Ok(TableDef {
                name: table.to_string(),
                columns: vec![
                    ColumnDef {
                        name: "id".to_string(),
                        data_type: arrow::datatypes::DataType::Int64,
                        nullable: false,
                        write_default: None,
                        logical_type: None,
                    },
                    ColumnDef {
                        name: "region".to_string(),
                        data_type: arrow::datatypes::DataType::Utf8,
                        nullable: false,
                        write_default: None,
                        logical_type: None,
                    },
                    ColumnDef {
                        name: "amount".to_string(),
                        data_type: arrow::datatypes::DataType::Float64,
                        nullable: true,
                        write_default: None,
                        logical_type: None,
                    },
                ],
                iceberg_row_lineage_metadata_columns: vec![],
                source: sql_scan_source(table),
            }),
            _ => Err(format!("table not found: {table}")),
        }
    }
}

impl PlannerTableProvider for SingleLineageCatalog {
    fn resolve_table_for_analysis(
        &self,
        catalog: Option<&str>,
        database: &str,
        table: &str,
    ) -> Result<crate::catalog::ResolvedAnalyzerTable, String> {
        let planner = self.get_table(database, table)?;
        Ok(crate::catalog::ResolvedAnalyzerTable::from_planner(
            catalog, database, planner,
        ))
    }
}

impl JoinLineageFixture {
    fn new() -> Self {
        Self {
            left_schema: sql_schema(&[(10, "id", "long", true), (11, "payload", "string", false)]),
            right_schema: sql_schema(&[
                (20, "id", "long", true),
                (21, "payload", "string", false),
                (22, "amount", "double", false),
            ]),
        }
    }

    fn analyze(&self, sql: &str) -> ResolvedQuery {
        let query = novarocks_sql_parser::parser::parse_query(sql).expect("parse");
        let (resolved, _registry, _factory) = crate::analyzer::analyze(
            sql_catalog![Value, Aggregate],
            &query,
            &JoinLineageCatalog,
            "default",
        )
        .expect("analyze");
        resolved
    }
}

struct JoinLineageCatalog;

impl JoinLineageCatalog {
    fn get_table(&self, _database: &str, table: &str) -> Result<TableDef, String> {
        match table {
            "left_tbl" | "right_tbl" => Ok(TableDef {
                name: table.to_string(),
                columns: vec![
                    ColumnDef {
                        name: "id".to_string(),
                        data_type: arrow::datatypes::DataType::Int64,
                        nullable: false,
                        write_default: None,
                        logical_type: None,
                    },
                    ColumnDef {
                        name: "payload".to_string(),
                        data_type: arrow::datatypes::DataType::Utf8,
                        nullable: true,
                        write_default: None,
                        logical_type: None,
                    },
                    ColumnDef {
                        name: "amount".to_string(),
                        data_type: arrow::datatypes::DataType::Float64,
                        nullable: true,
                        write_default: None,
                        logical_type: None,
                    },
                ],
                iceberg_row_lineage_metadata_columns: vec![],
                source: sql_scan_source(table),
            }),
            _ => Err(format!("table not found: {table}")),
        }
    }
}

impl PlannerTableProvider for JoinLineageCatalog {
    fn resolve_table_for_analysis(
        &self,
        catalog: Option<&str>,
        database: &str,
        table: &str,
    ) -> Result<crate::catalog::ResolvedAnalyzerTable, String> {
        let planner = self.get_table(database, table)?;
        Ok(crate::catalog::ResolvedAnalyzerTable::from_planner(
            catalog, database, planner,
        ))
    }
}

#[test]
fn sqlx2_mv_lineage_uses_sql_owned_schema_facts() {
    let fixture = SingleLineageFixture::new();
    let resolved = fixture.analyze(
        "select region, sum(amount) as total, count(amount) as non_null_amounts, count(*) as rows \
             from ns.fact group by region",
    );

    let result = build_projection_filter_lineage(&resolved, &fixture.schema).expect("lineage");

    assert_eq!(result.output_columns.len(), 4);
    assert_eq!(
        result.output_columns[0]
            .expression
            .referenced_base_field_ids,
        vec![2]
    );
    assert_eq!(
        result.output_columns[1]
            .expression
            .referenced_base_field_ids,
        vec![3]
    );
    assert_eq!(
        result.output_columns[2]
            .expression
            .referenced_base_field_ids,
        vec![3]
    );
    assert!(
        result.output_columns[3]
            .expression
            .referenced_base_field_ids
            .is_empty()
    );
    let base_field_ids = result
        .base_fields
        .iter()
        .map(|field| field.field_id)
        .collect::<Vec<_>>();
    assert_eq!(base_field_ids, vec![2, 3]);
}

mod join_lineage;

#[test]
fn expression_kind_hint_cast_over_column_is_cast() {
    let mut h = ExpressionKindHint::default();
    h.saw_cast();
    h.saw_column();
    assert_eq!(h.into_kind(), SqlMvExpressionKind::Cast);
}

#[test]
fn expression_kind_hint_cast_over_literal_is_cast() {
    let mut h = ExpressionKindHint::default();
    h.saw_cast();
    h.saw_literal();
    assert_eq!(h.into_kind(), SqlMvExpressionKind::Cast);
}

#[test]
fn expression_kind_hint_cast_plus_func_is_mixed() {
    let mut h = ExpressionKindHint::default();
    h.saw_cast();
    h.saw_func();
    h.saw_column();
    assert_eq!(h.into_kind(), SqlMvExpressionKind::Mixed);
}

#[test]
fn expression_kind_hint_pure_column_is_column() {
    let mut h = ExpressionKindHint::default();
    h.saw_column();
    assert_eq!(h.into_kind(), SqlMvExpressionKind::Column);
}

#[test]
fn expression_kind_hint_pure_literal_is_literal() {
    let mut h = ExpressionKindHint::default();
    h.saw_literal();
    assert_eq!(h.into_kind(), SqlMvExpressionKind::Literal);
}

#[test]
fn resolve_field_finds_column_case_insensitive() {
    let s = base_schema();
    let f = resolve_field(&s, "REGION").expect("find region");
    assert_eq!(f.field_id, 2);
    assert_eq!(f.type_signature, "string");
}

#[test]
fn resolve_field_errors_on_missing_column() {
    let s = base_schema();
    let err = resolve_field(&s, "nope").unwrap_err();
    assert!(err.message().contains("nope"), "{err}");
    assert_eq!(err.span(), None, "lineage has no parser span to report");
}
