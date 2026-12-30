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

//! Stateful materialized-view analysis adapter.

use crate::domain::analysis::{MvAnalysis, ResolvedTableRef};

/// Analyze an MV SELECT against an already-admitted query-local table connector.
///
/// The connector is built by the query-assembly owner that admitted the
/// request: the request-local catalog snapshot, the exact connector control
/// lease, and the catalog-application admission gate are all frozen into it
/// before analysis starts. This adapter contributes MV SELECT preparation and
/// analysis only; it never acquires catalog or connector authority itself.
pub fn analyze_mv_select_with_connector(
    current_catalog: Option<&str>,
    connector: &dyn novarocks_sql::planning::catalog::PlannerTableProvider,
    current_database: &str,
    query: &novarocks_sql_parser::ast::Query,
    subject: novarocks_sql::compiler::CheckSubject,
    functions: &dyn novarocks_sql::compiler::SqlFunctionCatalog,
    sealed_functions: std::sync::Arc<novarocks_functions::PureEngineFunctionCatalog>,
    constant_policy: novarocks_functions::ConstantValidation,
    control: novarocks_sql::compiler::SqlCompileControl,
) -> Result<MvAnalysis, novarocks_sql::compiler::SqlCompileError> {
    let catalog = novarocks_sql::compiler::SqlPlannerTableSnapshot::new(connector);
    analyze_mv_select_with_captured_catalog(
        current_catalog,
        &catalog,
        current_database,
        query,
        subject,
        functions,
        sealed_functions,
        constant_policy,
        control,
    )
}

/// Pure analysis against the caller's already captured catalog. No lookup can
/// obtain live Connector metadata while this author runs on the closed CPU.
pub(crate) fn analyze_mv_select_with_captured_catalog(
    _current_catalog: Option<&str>,
    catalog: &dyn novarocks_sql::compiler::SqlCatalogSnapshot,
    current_database: &str,
    query: &novarocks_sql_parser::ast::Query,
    subject: novarocks_sql::compiler::CheckSubject,
    functions: &dyn novarocks_sql::compiler::SqlFunctionCatalog,
    sealed_functions: std::sync::Arc<novarocks_functions::PureEngineFunctionCatalog>,
    constant_policy: novarocks_functions::ConstantValidation,
    control: novarocks_sql::compiler::SqlCompileControl,
) -> Result<MvAnalysis, novarocks_sql::compiler::SqlCompileError> {
    let novarocks_sql::compiler::SqlMvDefinitionAnalysis {
        refresh_input,
        access,
        references,
    } = novarocks_sql::compiler::analyze_mv_refresh_input(
        novarocks_sql::compiler::SqlMvRefreshAnalysisContext {
            query: Box::new(query.clone()),
            current_database: current_database.to_string(),
            catalog,
            functions,
            sealed_functions,
            constant_policy,
            control,
            subject,
        },
    )?;
    let output_columns = refresh_input.analysis_facts().output_columns;
    let resolved_refs = refresh_input
        .create_persistence_facts()?
        .relation_occurrences()
        .iter()
        .map(|source| {
            if source.catalog().is_empty() {
                return ResolvedTableRef::Unsupported {
                    display_name: format!("{}.{}", source.namespace(), source.relation()),
                };
            }
            ResolvedTableRef::Iceberg {
                catalog: source.catalog().into(),
                namespace: source.namespace().into(),
                table: source.relation().into(),
            }
        })
        .collect();
    Ok(MvAnalysis {
        resolved_refs,
        output_columns,
        refresh_input,
        access,
        references,
    })
}

#[cfg(test)]
mod compile_control_tests {
    use super::analyze_mv_select_with_connector;
    use novarocks_sql::compiler::{SqlCancellationObservation, SqlCompileControl, SqlCompileError};
    use std::sync::Arc;

    struct Cancelled(bool);
    impl SqlCancellationObservation for Cancelled {
        fn is_cancelled(&self) -> bool {
            self.0
        }
    }

    struct NoLookupAfterControl;
    impl novarocks_sql::planning::catalog::PlannerTableProvider for NoLookupAfterControl {
        fn resolve_table_for_analysis(
            &self,
            _catalog: Option<&str>,
            _database: &str,
            _table: &str,
        ) -> Result<novarocks_sql::planning::catalog::ResolvedAnalyzerTable, String> {
            panic!("entry control failure must precede catalog materialization")
        }
    }

    #[test]
    fn aggregate_preanalysis_preserves_original_request_entry_control() {
        let query = crate::domain::refresh::definition::read_stored_mv_query(
            "SELECT sum(x) FROM t",
            &novarocks_catalog_types::naming::TableIdentity::new(
                "default_catalog",
                "default_db",
                "mv",
            ),
        )
        .unwrap();
        let connector = NoLookupAfterControl;
        for deadline in [false, true] {
            let control = SqlCompileControl::new(
                deadline.then(std::time::Instant::now),
                Arc::new(Cancelled(!deadline)),
            );
            use crate::test_functions::{Aggregate, installed};
            let sealed = installed(&[&Aggregate]);
            let result = analyze_mv_select_with_connector(
                Some("default_catalog"),
                &connector,
                "default_db",
                &query,
                novarocks_sql::compiler::CheckSubject::Statement,
                sealed.metadata(),
                sealed.clone(),
                novarocks_query::preparation::testing::test_constant_policy(),
                control,
            );
            assert!(matches!(
                (deadline, result),
                (false, Err(SqlCompileError::Cancelled))
                    | (true, Err(SqlCompileError::DeadlineExceeded))
            ));
        }
    }
}

#[cfg(test)]
mod captured_create_analysis_tests {
    use super::*;
    use novarocks_sql::column_value_type::ColumnValueType;
    use novarocks_sql::compiler::{
        CatalogRelationFact, SqlCapturedCatalogPreparation, SqlCompileControl,
    };
    use novarocks_sql::planning::catalog::{
        ConnectorReadTableFacts, materialize_connector_read_table,
    };

    fn orders() -> novarocks_sql::planning::catalog::ResolvedAnalyzerTable {
        let mut bindings = novarocks_sql::binding::SqlTableBindingAllocator::new_unique().unwrap();
        let table = materialize_connector_read_table(ConnectorReadTableFacts {
            catalog: "ice".into(),
            namespace: "sales".into(),
            table: "orders".into(),
            columns: vec![
                novarocks_catalog_types::schema::ColumnDef::from_value_type(
                    "id".into(),
                    novarocks_scalar_types::FunctionValueType::new(
                        arrow::datatypes::DataType::Int64,
                        true,
                    ),
                    None,
                )
                .unwrap(),
            ],
            iceberg_row_lineage_metadata_columns: Vec::new(),
            schema: std::sync::Arc::new(arrow::datatypes::Schema::new(vec![
                arrow::datatypes::Field::new("id", arrow::datatypes::DataType::Int64, true),
            ])),
            binding: bindings.allocate().unwrap(),
            selector: novarocks_connector_types::ConnectorReadSelector::Current,
            planning_facts: novarocks_connector_types::ConnectorTablePlanningFacts::empty(),
        })
        .unwrap();
        table.into_resolved_table()
    }

    #[test]
    fn create_aggregate_analysis_consumes_exact_captured_facts_without_live_lookup() {
        let query = crate::domain::refresh::definition::read_stored_mv_query(
            "SELECT count(*) AS n FROM ice.sales.orders",
            &novarocks_catalog_types::naming::TableIdentity::new("ice", "sales", "mv"),
        )
        .unwrap();
        let preparation = SqlCapturedCatalogPreparation::try_new(
            query.clone(),
            Some("ice"),
            "sales",
            SqlCompileControl::unbounded(),
        )
        .unwrap();
        let [need] = preparation.needs() else {
            panic!("one exact original relation");
        };
        let fact = CatalogRelationFact::resolved(need, orders()).unwrap();
        let captured = preparation.capture(&[fact]).unwrap();
        use crate::test_functions::{Aggregate, installed};
        let sealed = installed(&[&Aggregate]);
        let analysis = analyze_mv_select_with_captured_catalog(
            Some("ice"),
            &captured,
            "sales",
            &query,
            novarocks_sql::compiler::CheckSubject::Statement,
            sealed.metadata(),
            sealed.clone(),
            novarocks_query::preparation::testing::test_constant_policy(),
            SqlCompileControl::unbounded(),
        )
        .unwrap();
        assert_eq!(analysis.output_columns[0].name, "n");
        assert_eq!(
            analysis.resolved_refs,
            vec![crate::domain::analysis::ResolvedTableRef::Iceberg {
                catalog: "ice".into(),
                namespace: "sales".into(),
                table: "orders".into(),
            }]
        );
        assert_eq!(
            analysis
                .refresh_input
                .create_persistence_facts()
                .unwrap()
                .relation_occurrences()
                .len(),
            1
        );
        assert!(
            captured
                .provider()
                .resolve_table_for_analysis(Some("ice"), "other", "orders")
                .is_err()
        );
    }

    #[test]
    fn captured_view_origin_and_expanded_shape_control_mv_admission() {
        use crate::test_functions::{Aggregate, installed};
        use novarocks_sql::planning::catalog::{
            SqlViewColumn, SqlViewDefinition, SqlViewDialect, SqlViewOrigin,
        };
        use std::sync::Arc;

        let query = novarocks_sql_parser::parser::parse_query(
            "WITH candidates AS (SELECT id FROM orders_view) SELECT id FROM candidates",
        )
        .unwrap();
        let sealed = installed(&[&Aggregate]);
        for (origin, limit, eligible) in [
            (
                SqlViewOrigin::Iceberg {
                    uuid: [3; 16],
                    version_id: 1,
                },
                "",
                true,
            ),
            (
                SqlViewOrigin::Iceberg {
                    uuid: [3; 16],
                    version_id: 2,
                },
                " LIMIT 2",
                false,
            ),
            (SqlViewOrigin::Session, "", false),
        ] {
            let preparation = SqlCapturedCatalogPreparation::try_new(
                query.clone(),
                Some("ice"),
                "sales",
                SqlCompileControl::unbounded(),
            )
            .unwrap();
            let [view] = preparation.needs() else {
                panic!("the CTE is local")
            };
            assert_eq!(view.relation().table, "orders_view");
            let definition = Arc::new(SqlViewDefinition {
                materialized: false,
                execution_mode: novarocks_connector_types::ViewExecutionMode::Invoker,
                identity: view.relation().clone(),
                origin,
                dialect: SqlViewDialect::Trino,
                version: "view-version".into(),
                raw_sql: format!("SELECT id FROM orders{limit}").into(),
                default_catalog: "ice".into(),
                default_database: "sales".into(),
                columns: Arc::from([SqlViewColumn {
                    name: "id".into(),
                    value_type: novarocks_scalar_types::FunctionValueType::new(
                        arrow::datatypes::DataType::Int64,
                        true,
                    ),
                }]),
            });
            let answer = CatalogRelationFact::view(view, definition).unwrap();
            let preparation = preparation
                .continue_catalog(vec![answer].into_boxed_slice())
                .unwrap();
            let [base] = preparation.needs() else {
                panic!("one expanded source")
            };
            assert_eq!(base.relation().table, "orders");
            let fact = CatalogRelationFact::resolved(base, orders()).unwrap();
            let captured = preparation
                .continue_catalog(vec![fact].into_boxed_slice())
                .unwrap()
                .capture(&[])
                .unwrap();
            let result = analyze_mv_select_with_captured_catalog(
                Some("ice"),
                &captured,
                "sales",
                &query,
                novarocks_sql::compiler::CheckSubject::Statement,
                sealed.metadata(),
                sealed.clone(),
                novarocks_query::preparation::testing::test_constant_policy(),
                SqlCompileControl::unbounded(),
            );
            if origin == SqlViewOrigin::Session {
                let analyzed = result.unwrap();
                assert!(!analyzed.access.is_empty());
                let error = analyzed
                    .refresh_input
                    .validate_persistent_views()
                    .unwrap_err();
                assert!(matches!(
                    error,
                    novarocks_sql::compiler::SqlCompileError::Analyze(_)
                ));
                assert!(error.to_string().contains("session view"));
                continue;
            }
            let analysis = result.unwrap();
            assert_eq!(analysis.refresh_input.simple_scan(), eligible);
            assert_eq!(analysis.refresh_input.full_only(), !eligible);
            assert_eq!(analysis.refresh_input.view_dependencies().len(), 1);
            assert_eq!(analysis.access.len(), 2);
            assert_eq!(
                analysis.resolved_refs,
                [ResolvedTableRef::Iceberg {
                    catalog: "ice".into(),
                    namespace: "sales".into(),
                    table: "orders".into(),
                }]
            );
        }
    }
}
