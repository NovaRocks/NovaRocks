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

//! Persistence checks and output facts retain exact catalog domains.

use super::super::validate_persistable_output;
use super::{analyzed_refresh_input, parse_query};
use crate::catalog::{PlannerTableProvider, ResolvedAnalyzerTable};
use crate::planner::table::{
    ScanSource, SqlScanKind, SqlScanSource, SqlTableIdentity, SqlTableVersionSelector, TableDef,
};
use arrow::datatypes::DataType;
use novarocks_catalog_types::schema::ColumnDef;

struct PersistenceDomainCatalog(ColumnDef);

impl PlannerTableProvider for PersistenceDomainCatalog {
    fn resolve_table_for_analysis(
        &self,
        catalog: Option<&str>,
        database: &str,
        table: &str,
    ) -> Result<ResolvedAnalyzerTable, String> {
        let planner = TableDef {
            name: table.to_string(),
            columns: vec![self.0.clone()],
            iceberg_row_lineage_metadata_columns: Vec::new(),
            source: ScanSource::Sql(SqlScanSource::new(
                crate::compiler::mv_rewrite::test_target_binding(),
                SqlTableIdentity {
                    catalog: catalog.unwrap_or("ice").to_string(),
                    namespace: database.to_string(),
                    table: table.to_string(),
                },
                SqlScanKind::Data {
                    version: SqlTableVersionSelector::Current,
                },
            )),
        };
        Ok(ResolvedAnalyzerTable::from_planner(
            catalog, database, planner,
        ))
    }
}

#[test]
fn m07_mv_persistence_checks_complete_declared_domain_and_actual_nested_markers() {
    use arrow::datatypes::Field;
    use novarocks_catalog_types::schema::SqlType;
    use novarocks_scalar_types::arrow_logical_type::{LogicalType, field_with_logical_type};
    use std::sync::Arc;

    let list = |field| DataType::List(Arc::new(field));
    let cases = [
        (DataType::Binary, Some(SqlType::Object)),
        (
            list(Field::new("item", DataType::Binary, true)),
            Some(SqlType::Array(Box::new(SqlType::Percentile))),
        ),
        (
            list(field_with_logical_type(
                Field::new("item", DataType::Binary, true),
                LogicalType::Object,
            )),
            Some(SqlType::Array(Box::new(SqlType::Object))),
        ),
        (
            DataType::Struct(
                vec![Arc::new(field_with_logical_type(
                    Field::new("state", DataType::Binary, true),
                    LogicalType::Percentile,
                ))]
                .into(),
            ),
            Some(SqlType::Struct(vec![("state".into(), SqlType::Percentile)])),
        ),
    ];
    let query = parse_query("SELECT state AS renamed FROM source");
    for (data_type, logical_type) in cases {
        let catalog = PersistenceDomainCatalog(ColumnDef {
            name: "state".into(),
            data_type,
            nullable: true,
            write_default: None,
            logical_type,
        });
        let (resolved, _, factory) =
            crate::analyzer::analyze(sql_catalog![Identity], &query, &catalog, "sales")
                .expect("source declaration must analyze");
        assert_eq!(
            validate_persistable_output(&resolved, &factory),
            Err(
                "Object and Percentile result domains are unsupported for persisted schemas".into()
            )
        );
    }
    for logical_type in [None, Some(SqlType::Binary)] {
        let catalog = PersistenceDomainCatalog(ColumnDef {
            name: "state".into(),
            data_type: DataType::Binary,
            nullable: true,
            write_default: None,
            logical_type,
        });
        let (resolved, _, factory) =
            crate::analyzer::analyze(sql_catalog![Identity], &query, &catalog, "sales").unwrap();
        validate_persistable_output(&resolved, &factory)
            .expect("existing domains retain their existing persistence policy");
    }
}

#[test]
fn mv_output_facade_preserves_actual_catalog_root_domains() {
    use novarocks_scalar_types::ValueLogicalType;
    let facts = analyzed_refresh_input(
        "SELECT doc, variant_value, large_value, fixed_value FROM logical_domains",
    )
    .analysis_facts();
    let expected = [
        ValueLogicalType::Json,
        ValueLogicalType::Variant,
        ValueLogicalType::LargeInt,
        ValueLogicalType::Physical,
    ];
    assert_eq!(facts.output_columns.len(), expected.len());
    for (column, logical_type) in facts.output_columns.iter().zip(expected) {
        assert_eq!(column.value_type.logical_type(), logical_type);
        assert!(column.value_type.nullable());
    }
    assert_eq!(
        facts.output_columns[2].value_type.data_type(),
        facts.output_columns[3].value_type.data_type()
    );
    assert_ne!(
        facts.output_columns[2].value_type,
        facts.output_columns[3].value_type
    );
}
