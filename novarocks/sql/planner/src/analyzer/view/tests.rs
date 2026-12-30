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

//! Check the internal view context, stored definitions and error chain.

use super::*;
use crate::catalog::SqlViewColumn;
use crate::planner::table::{
    ScanSource, SqlMetadataTableKind, SqlScanKind, SqlScanSource, SqlTableIdentity,
    SqlTableVersionSelector, TableDef,
};
use arrow::datatypes::DataType as D;
use novarocks_catalog_types::naming::TableIdentity;
use novarocks_catalog_types::schema::ColumnDef;
use novarocks_scalar_types::{FunctionValueType, PureCompileControl};
use std::{cell::RefCell, collections::HashMap, sync::Arc};

#[derive(Default)]
struct Catalog {
    views: HashMap<String, SqlViewDefinition>,
    owner: Option<novarocks_access_control::AccessSubject>,
    tables: crate::planning::catalog::PlannerMemoryCatalog,
    target: Option<TableIdentity>,
    lookup_error: Option<AnalyzeError>,
    table_lookups: RefCell<Vec<(String, String, String)>>,
    quoted_metadata_lookups: RefCell<Vec<(String, String, String)>>,
}
impl PlannerTableProvider for Catalog {
    fn view_owner(&self, user: &str) -> Option<&novarocks_access_control::AccessSubject> {
        self.owner
            .as_ref()
            .filter(|subject| subject.user().as_ref() == user)
    }
    fn resolve_view_for_analysis(
        &self,
        catalog: Option<&str>,
        database: &str,
        view: &str,
    ) -> Result<Option<&SqlViewDefinition>, AnalyzeError> {
        if view == "stop"
            && let Some(error) = &self.lookup_error
        {
            return Err(error.clone());
        }
        Ok(self.views.get(&format!(
            "{}.{}.{}",
            catalog.unwrap_or("caller"),
            database,
            view
        )))
    }
    fn view_definition_target(&self) -> Option<&TableIdentity> {
        self.target.as_ref()
    }
    fn resolve_table_for_analysis(
        &self,
        catalog: Option<&str>,
        database: &str,
        table: &str,
    ) -> Result<ResolvedAnalyzerTable, String> {
        self.table_lookups.borrow_mut().push((
            catalog.unwrap_or("caller").into(),
            database.into(),
            table.into(),
        ));
        if catalog != Some("ice") || database != "saved" {
            return Err("relation absent in the exact saved context".into());
        }
        self.tables
            .resolve_table_for_analysis(catalog, database, table)
    }
    fn resolve_quoted_iceberg_metadata(
        &self,
        name: &ast::ObjectName,
        catalog: Option<&str>,
        database: &str,
    ) -> Option<QuotedMetadataTable> {
        let authored = name.parts.last()?;
        assert!(authored.quoted);
        self.quoted_metadata_lookups.borrow_mut().push((
            catalog.unwrap_or("caller").into(),
            database.into(),
            authored.value.clone(),
        ));
        if catalog != Some("ice") || database != "saved" {
            return None;
        }
        let base = authored.value.strip_suffix("$files")?;
        let kind = SqlMetadataTableKind::Files;
        let resolved = if base == "missing" {
            Err("captured metadata table is missing".into())
        } else {
            Ok(ResolvedAnalyzerTable::from_planner(
                catalog,
                database,
                TableDef {
                    name: base.into(),
                    columns: vec![ColumnDef {
                        name: "a".into(),
                        data_type: D::Int64,
                        nullable: false,
                        write_default: None,
                        logical_type: None,
                    }],
                    iceberg_row_lineage_metadata_columns: vec![],
                    source: ScanSource::Sql(SqlScanSource::new(
                        crate::binding::SqlTableBindingId::new_for_test(61),
                        SqlTableIdentity::try_new("ice".into(), database.into(), base.into())
                            .unwrap(),
                        SqlScanKind::Metadata {
                            kind,
                            version: SqlTableVersionSelector::Current,
                        },
                    )),
                },
            ))
        };
        Some(QuotedMetadataTable {
            relation: TableIdentity::new("ice", database, base),
            kind,
            resolved,
        })
    }
}
fn declaration(sql: &str, published: &str, ty: FunctionValueType) -> SqlViewDefinition {
    SqlViewDefinition {
        materialized: false,
        execution_mode: novarocks_connector_types::ViewExecutionMode::Invoker,
        identity: TableIdentity::new("caller", "db", "v"),
        origin: crate::catalog::SqlViewOrigin::Session,
        dialect: crate::catalog::SqlViewDialect::Trino,
        version: "version-1".into(),
        raw_sql: sql.into(),
        default_catalog: "caller".into(),
        default_database: "db".into(),
        columns: vec![SqlViewColumn {
            name: published.into(),
            value_type: crate::analyzer::view_value_type(
                &ty,
                &crate::compiler::SqlCompileControl::unbounded(),
            )
            .unwrap(),
        }]
        .into(),
    }
}
fn catalog(view: SqlViewDefinition) -> Catalog {
    let mut catalog = Catalog::default();
    catalog.views.insert(view.identity.fqn(), view);
    catalog
}
fn analyze(sql: &str, catalog: &Catalog) -> Result<ResolvedQuery, AnalyzeError> {
    let query = novarocks_sql_parser::parser::parse_query(sql).unwrap();
    analyze_and_plan(&query, catalog)
}

#[test]
fn stored_view_uses_caller_session_with_its_saved_name_lookup() {
    use crate::sql_mode::{SqlSemanticSettings, StatementSessionEnvironment};
    for (expression, caller_schema, expected, nullable) in [
        ("CURRENT_USER", Some("calling"), Some("reader"), false),
        ("CURRENT_CATALOG", Some("calling"), Some("lookup"), true),
        ("CURRENT_SCHEMA", Some("calling"), Some("calling"), true),
        ("CURRENT_SCHEMA", None, None, true),
    ] {
        let sql = format!(r#"SELECT {expression} AS x FROM "t$files""#);
        let mut view = declaration(&sql, "x", FunctionValueType::new(D::Utf8, nullable));
        view.default_catalog = "ice".into();
        view.default_database = "saved".into();
        let catalog = catalog(view);
        let query = novarocks_sql_parser::parser::parse_query("SELECT x FROM v").unwrap();
        let settings = SqlSemanticSettings::default().with_statement_session(Some(
            StatementSessionEnvironment::new(
                novarocks_connector_types::ConnectorIdentity::new("reader", vec![]).unwrap(),
                Some("lookup".into()),
                caller_schema.map(str::to_owned),
            ),
        ));
        let (resolved, _, _) = crate::analyzer::analyze_with_function_catalog_and_sql_semantics(
            &query,
            &catalog,
            "db",
            sql_catalog![Identity],
            &settings,
            crate::constant::test_constant_policy(),
            &crate::compiler::SqlCompileControl::unbounded(),
        )
        .unwrap();
        let QueryBody::Select(outer) = resolved.body else {
            panic!("outer SELECT");
        };
        let Some(Relation::Subquery { query, .. }) = outer.from else {
            panic!("expanded stored view");
        };
        let QueryBody::Select(inner) = &query.body else {
            panic!("stored SELECT");
        };
        let value = &inner.projection[0].expr;
        assert_eq!(
            value.value_type,
            FunctionValueType::new(D::Utf8View, nullable)
        );
        let ExprKind::Constant(constant) = &value.kind else {
            panic!("frozen session expression");
        };
        assert_eq!(constant.try_utf8().unwrap(), expected);
        assert_eq!(
            catalog.quoted_metadata_lookups.borrow().as_slice(),
            &[("ice".into(), "saved".into(), "t$files".into())],
        );
    }
}

#[test]
fn definer_does_not_change_the_projected_session_user() {
    let mut view = declaration(
        "SELECT CURRENT_USER AS x",
        "x",
        FunctionValueType::new(D::Utf8, false),
    );
    view.execution_mode = novarocks_connector_types::ViewExecutionMode::Definer {
        owner: "etl".into(),
    };
    let mut catalog = catalog(view);
    catalog.owner = Some(
        novarocks_access_control::AccessSubject::new("etl", vec!["owner-group".into()]).unwrap(),
    );
    let statement = crate::sql_mode::StatementSessionEnvironment::new(
        novarocks_access_control::AccessSubject::new("reader", vec![]).unwrap(),
        None,
        None,
    );
    let (resolved, _, _) = crate::analyzer::analyze_with_function_catalog_and_sql_semantics(
        &novarocks_sql_parser::parser::parse_query("SELECT x FROM v").unwrap(),
        &catalog,
        "db",
        sql_catalog![Identity],
        &crate::sql_mode::SqlSemanticSettings::default().with_statement_session(Some(statement)),
        crate::constant::test_constant_policy(),
        &crate::compiler::SqlCompileControl::unbounded(),
    )
    .unwrap();
    let QueryBody::Select(outer) = resolved.body else {
        panic!("outer SELECT")
    };
    let Some(Relation::Subquery { query, .. }) = outer.from else {
        panic!("stored view")
    };
    let QueryBody::Select(inner) = &query.body else {
        panic!("stored SELECT")
    };
    let ExprKind::Constant(user) = &inner.projection[0].expr.kind else {
        panic!("session user")
    };
    assert_eq!(user.try_utf8().unwrap(), Some("reader"));
}

#[test]
fn nested_stored_recursive_view_uses_the_callers_effective_depth() {
    let recursive = declaration(
        "WITH RECURSIVE seq(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM seq WHERE x < 4) SELECT x FROM seq",
        "x",
        FunctionValueType::new(D::Int32, false),
    );
    let mut outer = declaration(
        "SELECT x FROM v",
        "x",
        FunctionValueType::new(D::Int32, false),
    );
    outer.identity.table = "nested".into();
    let mut catalog = catalog(recursive);
    catalog.views.insert(outer.identity.fqn(), outer);
    let query = novarocks_sql_parser::parser::parse_query("SELECT x FROM nested").unwrap();
    for depth in [2, 3] {
        let settings =
            crate::sql_mode::SqlSemanticSettings::default().with_recursive_cte_max_depth(depth);
        let (resolved, registry, _) =
            crate::analyzer::analyze_with_function_catalog_and_sql_semantics(
                &query,
                &catalog,
                "db",
                sql_catalog![Numeric, Value],
                &settings,
                crate::constant::test_constant_policy(),
                &crate::compiler::SqlCompileControl::unbounded(),
            )
            .unwrap();
        assert_eq!(resolved.output_columns[0].value_type.data_type(), &D::Int32);
        let recursive = registry
            .entries
            .iter()
            .find(|entry| entry.name == "seq")
            .unwrap();
        let QueryBody::SetOperation(probe) = &recursive.resolved_query.body else {
            panic!("stored recursion must retain its convergence check");
        };
        assert_eq!(
            probe.right_recursion_probe_depth.unwrap().get(),
            depth as u32
        );
    }
    assert!(
        catalog.table_lookups.borrow().is_empty(),
        "self-reference never resolves in the catalog"
    );
}

fn visible_mv_view_dependencies(
    catalog: &Catalog,
) -> Result<Vec<SqlMvViewDependency>, AnalyzeError> {
    let query = novarocks_sql_parser::parser::parse_query("SELECT x FROM v").unwrap();
    let (_, _, _, views) = crate::analyzer::analyze_mv_definition(
        &query,
        catalog,
        "db",
        crate::compiler::CheckSubject::Statement,
        sql_catalog![Identity],
        crate::constant::test_constant_policy(),
        &crate::compiler::SqlCompileControl::unbounded(),
    )?
    .into_parts();
    crate::analyzer::validate_mv_view_origins(&views)?;
    Ok(views)
}

#[test]
fn mv_analysis_preserves_nested_view_identity_and_exact_declaration_version() {
    use crate::catalog::SqlViewOrigin;

    let build = |declaration_token: &str| {
        let mut outer = declaration(
            "SELECT x FROM inner_view",
            "x",
            FunctionValueType::new(D::Int32, false),
        );
        outer.origin = SqlViewOrigin::Iceberg {
            uuid: [4; 16],
            version_id: 1,
        };
        let mut inner_view = declaration(
            "SELECT 1 AS x",
            "x",
            FunctionValueType::new(D::Int32, false),
        );
        inner_view.identity.table = "inner_view".into();
        inner_view.origin = SqlViewOrigin::Iceberg {
            uuid: [9; 16],
            version_id: 17,
        };
        inner_view.version = declaration_token.into();
        let mut catalog = catalog(outer);
        catalog.views.insert(inner_view.identity.fqn(), inner_view);
        catalog
    };
    let original = visible_mv_view_dependencies(&build("iceberg-view:original-declaration"))
        .expect("original views");
    let replaced = visible_mv_view_dependencies(&build("iceberg-view:changed-declaration"))
        .expect("reused version number");

    assert_eq!(original.len(), 2);
    assert_eq!(original[0].identity().fqn(), "caller.db.v");
    assert_eq!(original[0].version(), "version-1");
    assert_eq!(original[0].depth(), 1);
    assert_eq!(original[0].iceberg_version(), Some(([4; 16], 1)));
    assert_eq!(original[0].dialect(), "trino");
    assert_eq!(original[1].identity().fqn(), "caller.db.inner_view");
    assert_eq!(original[1].depth(), 2);
    assert_eq!(original[1].iceberg_version(), Some(([9; 16], 17)));
    assert_eq!(original[1].dialect(), "trino");
    assert_eq!(original[1].iceberg_version(), replaced[1].iceberg_version());
    assert_eq!(original[0].canonical_bytes(), replaced[0].canonical_bytes());
    assert_ne!(original[1].canonical_bytes(), replaced[1].canonical_bytes());
}

#[test]
fn mv_rejects_bound_session_views_after_ordinary_resolution() {
    let mut outer = declaration(
        "WITH src AS (SELECT x FROM inner_view) SELECT x FROM src",
        "x",
        FunctionValueType::new(D::Int32, false),
    );
    outer.origin = crate::catalog::SqlViewOrigin::Iceberg {
        uuid: [1; 16],
        version_id: 1,
    };
    let mut inner = declaration(
        "SELECT 1 AS x",
        "x",
        FunctionValueType::new(D::Int32, false),
    );
    inner.identity.table = "inner_view".into();
    let mut catalog = catalog(outer);
    catalog.views.insert(inner.identity.fqn(), inner);
    assert!(analyze("SELECT x FROM v", &catalog).is_ok());
    let error = visible_mv_view_dependencies(&catalog).unwrap_err();
    assert_eq!(error.kind(), AnalyzeErrorKind::UnsupportedExpression);
    assert!(
        error
            .message()
            .contains("session view 'caller.db.inner_view'")
    );
}

#[test]
fn mv_declared_cte_shadows_session_view_but_rebind_checks_the_real_origin() {
    let view = declaration(
        "SELECT 1 AS x",
        "x",
        FunctionValueType::new(D::Int32, false),
    );
    let mut catalog = catalog(view);
    let error = visible_mv_view_dependencies(&catalog).unwrap_err();
    assert!(error.message().contains("session view"));
    let query =
        novarocks_sql_parser::parser::parse_query("WITH v AS (SELECT 2 AS x) SELECT x FROM v")
            .unwrap();
    let (_, _, _, views) = crate::analyzer::analyze_mv_definition(
        &query,
        &catalog,
        "db",
        crate::compiler::CheckSubject::Statement,
        sql_catalog![Identity],
        crate::constant::test_constant_policy(),
        &crate::compiler::SqlCompileControl::unbounded(),
    )
    .unwrap()
    .into_parts();
    assert!(views.is_empty());
    catalog.views.get_mut("caller.db.v").unwrap().origin = crate::catalog::SqlViewOrigin::Iceberg {
        uuid: [6; 16],
        version_id: 8,
    };
    assert_eq!(
        visible_mv_view_dependencies(&catalog).unwrap()[0].iceberg_version(),
        Some(([6; 16], 8))
    );
}

#[test]
fn mv_iceberg_metadata_is_unknown_and_not_a_fake_table_occurrence() {
    let catalog = Catalog::default();
    let query =
        novarocks_sql_parser::parser::parse_query(r#"SELECT a FROM ice.saved."orders$files""#)
            .unwrap();
    let definition = crate::analyzer::analyze_mv_definition(
        &query,
        &catalog,
        "db",
        crate::compiler::CheckSubject::Statement,
        sql_catalog![Identity],
        crate::constant::test_constant_policy(),
        &crate::compiler::SqlCompileControl::unbounded(),
    )
    .unwrap();
    let input = crate::planning::mv::SqlResolvedMvRefreshInput::from_admitted_definition(
        sql_catalog![Identity],
        definition,
        &query,
    )
    .unwrap();
    assert!(input.full_only());
    let facts = input.create_persistence_facts().unwrap();
    assert!(facts.relation_occurrences().is_empty());
    assert_eq!(
        facts.unknown_sources(),
        &[crate::planning::mv::SqlMvUnknownSource {
            occurrence_id: 0,
            kind: crate::planning::mv::SqlMvUnknownSourceKind::IcebergMetadata
        }]
    );
}

#[test]
fn mv_analysis_refuses_a_view_without_exact_external_identity() {
    let mut view = declaration(
        "SELECT 1 AS x",
        "x",
        FunctionValueType::new(D::Int32, false),
    );
    view.origin = crate::catalog::SqlViewOrigin::External;
    let catalog = catalog(view);
    assert!(analyze("SELECT x FROM v", &catalog).is_ok());
    let error = visible_mv_view_dependencies(&catalog).expect_err("exact MV dependency required");
    assert_eq!(error.kind(), AnalyzeErrorKind::UnsupportedExpression);
    assert!(error.message().contains("no exact Connector view identity"));
}

fn analyze_and_plan(query: &ast::Query, catalog: &Catalog) -> Result<ResolvedQuery, AnalyzeError> {
    let (resolved, ctes, mut factory) =
        crate::analyzer::analyze(sql_catalog![Collection, Value, Json], query, catalog, "db")?;
    // Check the actual logical construction, including CTE and wrapper IDs.
    let logical = crate::planner::plan_query(
        resolved.clone(),
        ctes,
        &Default::default(),
        &mut factory,
        &crate::compiler::SqlCompileControl::unbounded(),
    )
    .unwrap();
    let actual = crate::planner::plan_output_columns(&logical).unwrap();
    crate::compiler::root_output::RootOutputSemantics::bind_analyzed(
        &resolved.output_columns,
        &actual,
        &factory,
    )
    .unwrap();
    Ok(resolved)
}

#[test]
fn quoted_metadata_uses_the_authored_qualifier_or_explicit_alias() {
    let catalog = Catalog::default();
    for (sql, qualifier) in [
        (r#"SELECT "t$files".a FROM ice.saved."t$files""#, "t$files"),
        (
            r#"SELECT saved."t$files".a FROM ice.saved."t$files""#,
            "t$files",
        ),
        (r#"SELECT m.a FROM ice.saved."t$files" AS m"#, "m"),
    ] {
        let query = novarocks_sql_parser::parser::parse_query(sql).unwrap();
        let resolved = analyze_and_plan(&query, &catalog).unwrap();
        let QueryBody::Select(select) = resolved.body else {
            panic!("select query");
        };
        let Some(Relation::IcebergMetadataScan(scan)) = select.from else {
            panic!("captured metadata scan");
        };
        assert_eq!(scan.alias.as_deref(), Some(qualifier));
        assert_eq!(scan.database, "saved");
        assert_eq!(scan.table.name, "t");
        let [project] = select.projection.as_slice() else {
            panic!("one selected column");
        };
        let ExprKind::ColumnRef { column_id, .. } = &project.expr.kind else {
            panic!("resolved column reference");
        };
        assert_eq!(scan.column_ids, [*column_id]);
    }
    let error = analyze(r#"SELECT t.a FROM ice.saved."t$files""#, &catalog).unwrap_err();
    assert_eq!(error.kind(), AnalyzeErrorKind::UnknownColumn);
    assert!(catalog.table_lookups.borrow().is_empty());
}

#[test]
fn quoted_metadata_keeps_cte_version_and_missing_precedence() {
    let catalog = Catalog::default();
    analyze(
        r#"WITH "t$files" AS (SELECT 1 AS a) SELECT a FROM "t$files""#,
        &catalog,
    )
    .unwrap();
    assert!(catalog.quoted_metadata_lookups.borrow().is_empty());
    let error = analyze(
        r#"SELECT a FROM ice.saved."missing$files" FOR VERSION AS OF 1"#,
        &catalog,
    )
    .unwrap_err();
    assert_eq!(error.kind(), AnalyzeErrorKind::UnsupportedQueryShape);
    assert!(
        error
            .message()
            .contains("time travel is not supported on metadata relations")
    );
    let error = analyze(r#"SELECT a FROM ice.saved."missing$files""#, &catalog).unwrap_err();
    assert_eq!(error.kind(), AnalyzeErrorKind::UnknownTable);
    assert_eq!(error.message(), "captured metadata table is missing");
    assert!(catalog.table_lookups.borrow().is_empty());

    let error = analyze(r#"SELECT a FROM "t$files""#, &catalog).unwrap_err();
    assert_eq!(error.kind(), AnalyzeErrorKind::UnknownTable);
    assert_eq!(
        catalog.table_lookups.borrow().as_slice(),
        &[("caller".into(), "db".into(), "t$files".into())],
    );
}

#[test]
fn quoted_metadata_saved_body_uses_the_saved_catalog_and_database() {
    let mut view = declaration(
        r#"SELECT a AS x FROM "t$files""#,
        "x",
        FunctionValueType::new(D::Int64, false),
    );
    view.default_catalog = "ice".into();
    view.default_database = "saved".into();
    let mut catalog = catalog(view);
    analyze("SELECT x FROM v", &catalog).unwrap();
    assert_eq!(
        catalog.quoted_metadata_lookups.borrow().as_slice(),
        &[("ice".into(), "saved".into(), "t$files".into())],
    );
    catalog.views.get_mut("caller.db.v").unwrap().raw_sql =
        r#"SELECT a AS x FROM "missing$files""#.into();
    let error = analyze("SELECT x FROM v", &catalog).unwrap_err();
    assert_eq!(error.kind(), AnalyzeErrorKind::InvalidView);
    let source = std::error::Error::source(&error)
        .unwrap()
        .downcast_ref::<AnalyzeError>()
        .unwrap();
    assert_eq!(source.kind(), AnalyzeErrorKind::UnknownTable);
    assert!(catalog.table_lookups.borrow().is_empty());
}

#[test]
fn stored_replay_keeps_the_existing_uncaptured_semantics_refusals() {
    let catalog = catalog(declaration(
        "WITH SESSION sql_mode='ERROR_IF_OVERFLOW' SELECT 1 AS x",
        "x",
        FunctionValueType::new(D::Int64, false),
    ));
    let error = analyze("SELECT x FROM v", &catalog).unwrap_err();
    assert_eq!(error.kind(), AnalyzeErrorKind::UnsupportedExpression);
    assert!(error.message().contains("ERROR_IF_OVERFLOW"));
    assert!(catalog.table_lookups.borrow().is_empty());
}

#[test]
fn public_names_are_validated_before_outer_relation_aliases() {
    let ty = FunctionValueType::new(D::Int64, false);
    let mut catalog = catalog(declaration("SELECT 1 AS published", "Published", ty));
    let resolved = analyze("SELECT Published FROM v", &catalog).unwrap();
    assert_eq!(
        resolved.output_columns[0].field_name.as_deref(),
        Some("Published")
    );
    let QueryBody::Select(select) = resolved.body else {
        panic!("select");
    };
    let Some(Relation::Subquery {
        query,
        output_columns,
        ..
    }) = select.from
    else {
        panic!("view relation");
    };
    assert_eq!(query.output_columns[0].name, "published");
    assert_eq!(output_columns[0].field_name.as_deref(), Some("Published"));
    analyze("SELECT caller_name FROM v AS t(caller_name)", &catalog).unwrap();
    for changed in [
        "SELECT 1 AS changed",
        "SELECT 1",
        "VALUES (1)",
        "SELECT 1 AS published, 2 AS extra",
    ] {
        catalog.views.get_mut("caller.db.v").unwrap().raw_sql = changed.into();
        let error = analyze("SELECT caller_name FROM v AS t(caller_name)", &catalog).unwrap_err();
        assert_eq!(error.kind(), AnalyzeErrorKind::ViewIsStale, "{changed}");
    }
}

#[test]
fn saved_body_has_exact_context_and_its_own_cte_visibility() {
    let mut view = declaration(
        "SELECT a AS x FROM t",
        "x",
        FunctionValueType::new(D::Int64, false),
    );
    view.default_catalog = "ice".into();
    view.default_database = "saved".into();
    let mut catalog = catalog(view);
    catalog.tables.create_database("saved").unwrap();
    crate::planning::catalog::register_test_connector_read_table(
        &mut catalog.tables,
        "saved",
        "t",
        vec![ColumnDef {
            name: "a".into(),
            data_type: D::Int64,
            nullable: false,
            write_default: None,
            logical_type: None,
        }],
    )
    .unwrap();
    analyze("WITH t AS (SELECT 'caller' AS a) SELECT x FROM v", &catalog).unwrap();
    assert_eq!(
        catalog.table_lookups.borrow().as_slice(),
        &[("ice".into(), "saved".into(), "t".into())]
    );
    let view = catalog.views.get_mut("caller.db.v").unwrap();
    view.raw_sql = "WITH t AS (SELECT 1 AS a) SELECT a AS x FROM t".into();
    analyze("WITH t AS (SELECT 'caller' AS a) SELECT x FROM v", &catalog).unwrap();
    catalog.views.get_mut("caller.db.v").unwrap().raw_sql = "SELECT a FROM caller_only".into();
    let error = analyze(
        "WITH caller_only AS (SELECT 1 AS a) SELECT x FROM v",
        &catalog,
    )
    .unwrap_err();
    assert_eq!(error.kind(), AnalyzeErrorKind::InvalidView);
    assert_eq!(
        std::error::Error::source(&error)
            .unwrap()
            .downcast_ref::<AnalyzeError>()
            .unwrap()
            .kind(),
        AnalyzeErrorKind::UnknownTable
    );
}

#[test]
fn sibling_views_keep_cte_and_scalar_subquery_identities_distinct() {
    let ty = FunctionValueType::new(D::Int64, true);
    let mut catalog = catalog(declaration(
        "WITH c AS (SELECT 1 AS a) SELECT (SELECT a FROM c) AS x",
        "x",
        ty.clone(),
    ));
    let mut sibling = declaration(
        "WITH c AS (SELECT 2 AS a) SELECT (SELECT a FROM c) AS x",
        "x",
        ty,
    );
    sibling.identity.table = "b".into();
    catalog.views.insert(sibling.identity.fqn(), sibling);
    for sql in [
        "SELECT v.x, b.x FROM v CROSS JOIN b",
        "SELECT a.x, b.x FROM v a CROSS JOIN v b",
    ] {
        let resolved = analyze(sql, &catalog).unwrap();
        assert_eq!(resolved.output_columns.len(), 2);
        assert_ne!(
            resolved.output_columns[0].column_id,
            resolved.output_columns[1].column_id
        );
    }
}

#[test]
fn stored_boundaries_wrap_stale_children_and_preserve_actual_control_or_source() {
    let ty = FunctionValueType::new(D::Int64, false);
    let mut catalog = catalog(declaration("SELECT x FROM inner_view", "x", ty.clone()));
    let mut inner = declaration("SELECT 1 AS changed", "x", ty.clone());
    inner.identity.table = "inner_view".into();
    catalog.views.insert(inner.identity.fqn(), inner);
    let error = analyze("SELECT x FROM v", &catalog).unwrap_err();
    assert_eq!(error.kind(), AnalyzeErrorKind::InvalidView);
    assert_eq!(
        std::error::Error::source(&error)
            .unwrap()
            .downcast_ref::<AnalyzeError>()
            .unwrap()
            .kind(),
        AnalyzeErrorKind::ViewIsStale
    );
    catalog.views.get_mut("caller.db.v").unwrap().raw_sql = "SELECT x FROM stop".into();
    for cause in [
        novarocks_scalar_types::CompileControlError::Cancelled,
        novarocks_scalar_types::CompileControlError::DeadlineExceeded,
        novarocks_scalar_types::CompileControlError::ResourceExhausted,
    ] {
        catalog.lookup_error = Some(AnalyzeError::control(cause.clone()));
        let error = analyze("SELECT x FROM v", &catalog).unwrap_err();
        assert_eq!(error.control_error(), Some(cause));
        assert_eq!(error.span(), None);
    }
    let original = AnalyzeError::control(novarocks_scalar_types::CompileControlError::Source(
        novarocks_failure_types::SharedFailureCause::new(
            novarocks_functions::CastPrepareError::Unsupported,
        ),
    ));
    catalog.lookup_error = Some(original.clone());
    let error = analyze("SELECT x FROM v", &catalog).unwrap_err();
    assert_eq!(error.control_error(), original.control_error());
    let compiled = crate::compiler::SqlCompileError::from(error);
    assert!(matches!(
        compiled,
        crate::compiler::SqlCompileError::CompilationSource(_)
    ));
    let source = compiled.source_failure().expect("actual cast source");
    use novarocks_failure_types::FailureProjection;
    assert_eq!(
        source.failure_fact(),
        novarocks_functions::CastPrepareError::Unsupported.failure_fact()
    );
    assert_eq!(
        source.downcast_ref::<novarocks_functions::CastPrepareError>(),
        Some(&novarocks_functions::CastPrepareError::Unsupported)
    );

    catalog.views.get_mut("caller.db.v").unwrap().raw_sql = "SELECT t.a AS x".into();
    catalog.lookup_error = None;
    let error = analyze("SELECT x FROM (SELECT 1 AS a) t CROSS JOIN v", &catalog).unwrap_err();
    assert_eq!(error.kind(), AnalyzeErrorKind::InvalidView);
}

#[test]
fn stored_numeric_aggregate_declarations_bind_after_result_type_changes() {
    let query = novarocks_sql_parser::parser::parse_query("SELECT x FROM v").unwrap();
    for (body, published) in [
        (
            "SELECT avg(CAST(1 AS DECIMAL(10,2))) AS x",
            D::Decimal128(38, 8),
        ),
        (
            "SELECT avg(DISTINCT CAST(1 AS REAL)) OVER () AS x",
            D::Float64,
        ),
        ("SELECT sum(CAST(1 AS REAL)) AS x", D::Float64),
    ] {
        let view = catalog(declaration(
            body,
            "x",
            FunctionValueType::new(published.clone(), true),
        ));
        let (resolved, _, _) =
            crate::analyzer::analyze(sql_catalog![Aggregate], &query, &view, "db").unwrap();
        assert_eq!(
            resolved.output_columns[0].value_type.data_type(),
            &published
        );
    }
}

#[test]
fn numeric_assignment_preserves_public_type_for_select_values_and_set_roots() {
    for sql in [
        "SELECT CAST(1 AS INT) AS x",
        "SELECT x FROM (VALUES (CAST(1 AS INT))) AS t(x)",
        "SELECT 1 AS x UNION ALL SELECT 2",
    ] {
        let body = novarocks_sql_parser::parser::parse_query(sql).unwrap();
        let (source, _, _) =
            crate::analyzer::analyze(sql_catalog![Identity], &body, &Catalog::default(), "db")
                .unwrap();
        let catalog = catalog(declaration(
            sql,
            "x",
            FunctionValueType::new(D::Int64, true),
        ));
        let resolved = analyze("SELECT x FROM v", &catalog).unwrap();
        assert_eq!(
            resolved.output_columns[0].value_type.data_type(),
            &D::Int64,
            "{sql}"
        );
        assert_eq!(
            resolved.output_columns[0].value_type.nullable(),
            source.output_columns[0].value_type.nullable(),
            "{sql}"
        );
    }
    let catalog = catalog(declaration(
        "SELECT '1' AS x",
        "x",
        FunctionValueType::new(D::Int64, true),
    ));
    assert_eq!(
        analyze("SELECT x FROM v", &catalog).unwrap_err().kind(),
        AnalyzeErrorKind::ViewIsStale
    );
}

#[test]
fn mixed_view_projection_keeps_exact_sibling_origins_and_authors_converted_metadata() {
    let body =
        "SELECT json_parse('{}') AS j, CAST(ARRAY[] AS ARRAY(JSON)) AS a, CAST(1 AS INT) AS n";
    let query = novarocks_sql_parser::parser::parse_query(body).unwrap();
    let empty = Catalog::default();
    let (original, _, _) =
        crate::analyzer::analyze(sql_catalog![Collection, Json], &query, &empty, "db").unwrap();
    let mut view = declaration(body, "j", original.output_columns[0].value_type.clone());
    view.columns = original
        .output_columns
        .iter()
        .enumerate()
        .map(|(ordinal, field)| SqlViewColumn {
            name: field.field_name.as_deref().unwrap().into(),
            value_type: if ordinal == 2 {
                FunctionValueType::new(D::Int64, true)
            } else {
                crate::analyzer::view_value_type(
                    &field.value_type,
                    &crate::compiler::SqlCompileControl::unbounded(),
                )
                .unwrap()
            },
        })
        .collect::<Vec<_>>()
        .into();
    let catalog = catalog(view);
    let query = novarocks_sql_parser::parser::parse_query("SELECT * FROM v").unwrap();
    let (resolved, _, factory) =
        crate::analyzer::analyze(sql_catalog![Collection, Json], &query, &catalog, "db").unwrap();
    let QueryBody::Select(outer) = &resolved.body else {
        panic!("outer select");
    };
    let Some(Relation::Subquery { query: wrapper, .. }) = &outer.from else {
        panic!("view relation");
    };
    let QueryBody::Select(wrapped) = &wrapper.body else {
        panic!("controlled project");
    };
    let Some(Relation::Subquery { query: inner, .. }) = &wrapped.from else {
        panic!("body relation");
    };
    for ordinal in [0, 1] {
        assert_eq!(
            wrapper.output_columns[ordinal].value_type,
            inner.output_columns[ordinal].value_type
        );
        assert_eq!(
            wrapper.output_columns[ordinal].column_id,
            inner.output_columns[ordinal].column_id
        );
        assert!(factory.same_value_origin(
            wrapper.output_columns[ordinal].column_id,
            inner.output_columns[ordinal].column_id
        ));
    }
    assert_eq!(
        factory.logical_type(wrapper.output_columns[2].column_id),
        Some(novarocks_catalog_types::schema::SqlType::BigInt)
    );
    assert!(!factory.same_value_origin(
        wrapper.output_columns[2].column_id,
        inner.output_columns[2].column_id
    ));
}

#[test]
fn public_view_type_does_not_freeze_a_row_child_nonnull_fact() {
    let body = "SELECT ROW(CAST(1 AS BIGINT)) AS x";
    let empty = Catalog::default();
    let original = analyze(body, &empty).unwrap();
    let mut catalog = catalog(declaration(
        body,
        "x",
        original.output_columns[0].value_type.clone(),
    ));
    let evolved_body = "SELECT ROW(CAST(NULL AS BIGINT)) AS x";
    let expected = analyze(evolved_body, &empty).unwrap();
    let evolved = catalog.views.get_mut("caller.db.v").unwrap();
    evolved.version = "version-2".into();
    evolved.raw_sql = evolved_body.into();
    let resolved = analyze("SELECT x FROM v", &catalog).unwrap();
    assert_eq!(
        resolved.output_columns[0].value_type,
        expected.output_columns[0].value_type
    );
    let K::Struct(fields) = resolved.output_columns[0].value_type.value_type().kind() else {
        panic!("ROW output")
    };
    assert!(fields[0].value_type().nullable());
}

#[test]
fn nullable_only_map_and_nominal_columns_keep_actual_bindings_with_or_without_a_numeric_cast() {
    use novarocks_catalog_types::schema::SqlType;
    let body = "SELECT m, u, v, n FROM ice.saved.t";
    for convert_numeric in [false, true] {
        let mut catalog = Catalog::default();
        catalog.tables.create_database("saved").unwrap();
        let map = D::Map(
            Arc::new(arrow::datatypes::Field::new(
                "entries",
                D::Struct(
                    vec![
                        arrow::datatypes::Field::new("key", D::Utf8, false),
                        arrow::datatypes::Field::new("value", D::Int32, false),
                    ]
                    .into(),
                ),
                false,
            )),
            false,
        );
        let columns = [
            ("m", map, None),
            ("u", D::FixedSizeBinary(16), Some(SqlType::Uuid)),
            ("v", D::LargeBinary, Some(SqlType::Variant)),
            ("n", D::Int32, None),
        ]
        .into_iter()
        .map(|(name, data_type, logical_type)| ColumnDef {
            name: name.into(),
            data_type,
            nullable: false,
            write_default: None,
            logical_type,
        })
        .collect();
        crate::planning::catalog::register_test_connector_read_table(
            &mut catalog.tables,
            "saved",
            "t",
            columns,
        )
        .unwrap();
        let original = analyze(body, &catalog).unwrap();
        let control = crate::compiler::SqlCompileControl::unbounded();
        let columns = original
            .output_columns
            .iter()
            .enumerate()
            .map(|(ordinal, field)| SqlViewColumn {
                name: field.field_name.as_deref().unwrap().into(),
                value_type: if convert_numeric && ordinal == 3 {
                    FunctionValueType::new(D::Int64, true)
                } else {
                    crate::analyzer::view_value_type(&field.value_type, &control).unwrap()
                },
            })
            .collect::<Vec<_>>();
        let mut view = declaration(body, "m", original.output_columns[0].value_type.clone());
        view.columns = columns.into();
        catalog.views.insert(view.identity.fqn(), view);
        let query = novarocks_sql_parser::parser::parse_query("SELECT * FROM v").unwrap();
        let (resolved, ctes, mut factory) =
            crate::analyzer::analyze(sql_catalog![Identity], &query, &catalog, "db").unwrap();
        let QueryBody::Select(outer) = &resolved.body else {
            panic!("outer select")
        };
        let Some(Relation::Subquery {
            query: view_query, ..
        }) = &outer.from
        else {
            panic!("view")
        };
        for ordinal in 0..3 {
            assert_eq!(
                view_query.output_columns[ordinal].value_type,
                original.output_columns[ordinal].value_type
            );
        }
        if convert_numeric {
            let QueryBody::Select(wrapper) = &view_query.body else {
                panic!("wrapper")
            };
            let Some(Relation::Subquery { query: inner, .. }) = &wrapper.from else {
                panic!("body")
            };
            for ordinal in 0..3 {
                assert_eq!(
                    view_query.output_columns[ordinal].column_id,
                    inner.output_columns[ordinal].column_id
                );
                assert!(matches!(
                    wrapper.projection[ordinal].expr.kind,
                    ExprKind::ColumnRef { .. }
                ));
                assert_eq!(
                    wrapper.projection[ordinal].expr.value_type,
                    inner.output_columns[ordinal].value_type
                );
            }
            assert_eq!(
                view_query.output_columns[3].value_type.data_type(),
                &D::Int64
            );
            assert!(!factory.same_value_origin(
                view_query.output_columns[3].column_id,
                inner.output_columns[3].column_id
            ));
        } else {
            let QueryBody::Select(body) = &view_query.body else {
                panic!("body")
            };
            assert!(matches!(body.from, Some(Relation::Scan(_))));
            assert_eq!(
                view_query.output_columns[3].value_type,
                original.output_columns[3].value_type
            );
        }
        let fields = resolved.output_columns.clone();
        let plan =
            crate::planner::plan_query(resolved, ctes, &Default::default(), &mut factory, &control)
                .unwrap();
        let columns = crate::planner::plan_output_columns(&plan).unwrap();
        crate::compiler::root_output::RootOutputSemantics::bind_analyzed(
            &fields, &columns, &factory,
        )
        .unwrap();
    }
}

#[test]
fn view_assignment_keeps_the_cast_mode_and_actual_source_nullability() {
    for (value, declared_nullable, source_nullable) in [
        ("1", true, false),
        ("2147483648", true, false),
        ("NULL", false, true),
    ] {
        let catalog = catalog(declaration(
            &format!("SELECT CAST({value} AS BIGINT) AS x"),
            "x",
            FunctionValueType::new(D::Int32, declared_nullable),
        ));
        let resolved = analyze("SELECT x FROM v", &catalog).unwrap();
        let QueryBody::Select(outer) = &resolved.body else {
            panic!("outer query");
        };
        let Some(Relation::Subquery { query: view, .. }) = &outer.from else {
            panic!("stored view");
        };
        let QueryBody::Select(wrapper) = &view.body else {
            panic!("stored view assignment projection");
        };
        let expression = &wrapper.projection[0].expr;
        let ExprKind::Cast {
            cast_mode, expr, ..
        } = &expression.kind
        else {
            panic!("expected an assignment CAST");
        };
        assert_eq!(
            *cast_mode,
            Some(novarocks_scalar_types::TrinoCastMode::StoreAssignment)
        );
        assert_eq!(expr.value_type.data_type(), &D::Int64);
        assert_eq!(
            expression.value_type,
            FunctionValueType::new(D::Int32, source_nullable)
        );
        assert_eq!(view.output_columns[0].value_type, expression.value_type);
        assert_eq!(resolved.output_columns[0].value_type, expression.value_type);
    }
}

#[test]
fn header_case_folding_uses_the_same_unicode_names_as_scope() {
    let catalog = catalog(declaration(
        r#"SELECT 1 AS "ä""#,
        "Ä",
        FunctionValueType::new(D::Int64, false),
    ));
    let query = novarocks_sql_parser::parser::parse_query(r#"SELECT "Ä" FROM v"#).unwrap();
    let resolved = analyze_and_plan(&query, &catalog).unwrap();
    let [column] = resolved.output_columns.as_slice() else {
        panic!("expected one bound view column");
    };
    assert_eq!(column.name, "ä");
    assert_eq!(column.value_type.data_type(), &D::Int64);
}

#[test]
fn recursive_definition_preserves_direct_replace_and_stored_boundary_layering() {
    let mut catalog = catalog(declaration(
        "SELECT 1 AS x",
        "x",
        FunctionValueType::new(D::Int64, false),
    ));
    catalog.target = Some(TableIdentity::new("caller", "db", "v"));
    assert_eq!(
        analyze("SELECT * FROM v", &catalog).unwrap_err().kind(),
        AnalyzeErrorKind::ViewIsRecursive
    );
    let mut query = novarocks_sql_parser::parser::parse_query("SELECT * FROM v").unwrap();
    let ast::SetExpr::Select(select) = query.body.as_mut() else {
        panic!("select fixture");
    };
    let Some(ast::Relation::Table(table)) = &mut select.from else {
        panic!("view fixture");
    };
    table.name.span = Span::new(0, 0);
    let error =
        crate::analyzer::analyze(sql_catalog![Identity], &query, &catalog, "db").unwrap_err();
    assert_eq!(error.kind(), AnalyzeErrorKind::ViewIsRecursive);
    assert_eq!(
        error.to_user_error(Some("SELECT * FROM v")).location(),
        None
    );
    let mut outer = declaration(
        "SELECT * FROM v",
        "x",
        FunctionValueType::new(D::Int64, false),
    );
    outer.identity.table = "b".into();
    catalog.views.insert(outer.identity.fqn(), outer);
    let error = analyze("SELECT * FROM b", &catalog).unwrap_err();
    assert_eq!(error.kind(), AnalyzeErrorKind::InvalidView);
    assert_eq!(
        std::error::Error::source(&error)
            .unwrap()
            .downcast_ref::<AnalyzeError>()
            .unwrap()
            .kind(),
        AnalyzeErrorKind::ViewIsRecursive
    );
    catalog.views.remove("caller.db.v");
    assert_eq!(
        analyze("SELECT * FROM v", &catalog).unwrap_err().kind(),
        AnalyzeErrorKind::UnknownTable
    );
    catalog.target = None;
    let mut recursive = declaration(
        "SELECT * FROM b",
        "x",
        FunctionValueType::new(D::Int64, false),
    );
    recursive.identity.table = "v".into();
    catalog.views.insert(recursive.identity.fqn(), recursive);
    assert_eq!(
        analyze("SELECT * FROM v", &catalog).unwrap_err().kind(),
        AnalyzeErrorKind::InvalidView
    );
}

#[test]
fn public_view_nullability_and_row_ordinals_are_separate_from_cast_capability() {
    let control = crate::compiler::SqlCompileControl::unbounded();
    let mut work = CompileCheckpoints::try_new(&control, CompilePhase::Validate).unwrap();
    let source = FunctionValueType::new(
        D::List(Arc::new(arrow::datatypes::Field::new(
            "item",
            D::Int32,
            true,
        ))),
        false,
    );
    let target = FunctionValueType::new(
        D::List(Arc::new(arrow::datatypes::Field::new(
            "item",
            D::Int64,
            false,
        ))),
        false,
    );
    let target = crate::analyzer::view_value_type(&target, &control).unwrap();
    assert!(
        novarocks_scalar_types::trino_can_store_assign(
            source.value_type(),
            target.value_type(),
            &mut work
        )
        .unwrap()
    );
    let source = FunctionValueType::new(
        D::Struct(
            vec![
                arrow::datatypes::Field::new("a", D::Int32, false),
                arrow::datatypes::Field::new("b", D::Int32, false),
            ]
            .into(),
        ),
        false,
    );
    let target = FunctionValueType::new(
        D::Struct(
            vec![
                arrow::datatypes::Field::new("b", D::Int32, false),
                arrow::datatypes::Field::new("a", D::Int32, false),
            ]
            .into(),
        ),
        false,
    );
    assert!(
        novarocks_scalar_types::trino_can_store_assign(
            source.value_type(),
            target.value_type(),
            &mut work
        )
        .unwrap()
    );
    assert!(name_reordering_cast(source.value_type(), target.value_type(), &mut work).unwrap());
    work.finish().unwrap();
}

#[test]
fn nested_capability_context_uses_caller_spans_and_keeps_each_actual_definition_source() {
    let inner = declaration(
        "\n\nSELECT 1 AS x",
        "x",
        FunctionValueType::new(D::Int64, false),
    );
    let mut outer = declaration(
        "\nSELECT x FROM v",
        "x",
        FunctionValueType::new(D::Int64, false),
    );
    outer.identity.table = "w".into();
    let body_start = inner.raw_sql.find('1').unwrap();
    let original = AnalyzeError::unsupported_expression(
        "actual implementation refusal",
        Span::new(body_start, body_start + 1),
    );
    let inner_start = outer.raw_sql.rfind('v').unwrap();
    let annotated = stored_body_error(
        &inner,
        original.clone(),
        Span::new(inner_start, inner_start + 1),
    );
    let caller = "SELECT '😀', x FROM w";
    let caller_start = caller.rfind('w').unwrap();
    let final_error =
        stored_body_error(&outer, annotated, Span::new(caller_start, caller_start + 1));
    assert_eq!(final_error.kind(), original.kind());
    assert_eq!(final_error.message(), original.message());
    let public = final_error.to_user_error(Some(caller));
    assert_eq!(public.location().unwrap().line(), 1);
    assert_eq!(public.location().unwrap().column(), caller_start as u32 + 1);
    assert_eq!(final_error.to_user_error(None).location(), None);
    assert_eq!(
        final_error.stored_view_definition_source(),
        Some(outer.raw_sql.as_ref())
    );
    let middle = std::error::Error::source(&final_error)
        .unwrap()
        .downcast_ref::<AnalyzeError>()
        .unwrap();
    assert_eq!(
        middle.stored_view_definition_source(),
        Some(inner.raw_sql.as_ref())
    );
    let cause = std::error::Error::source(middle)
        .unwrap()
        .downcast_ref::<AnalyzeError>()
        .unwrap();
    assert_eq!(cause, &original);
    assert_eq!(
        cause
            .to_user_error(middle.stored_view_definition_source())
            .location()
            .unwrap()
            .line(),
        3
    );
    let synthetic = stored_body_error(&inner, original, Span::new(0, 0));
    assert_eq!(synthetic.to_user_error(Some(caller)).location(), None);
}

#[test]
fn stored_parser_failure_preserves_the_saved_source_and_actual_cause_at_the_user_reference() {
    use crate::analyze_error::StoredDefinitionKind;

    let saved = "SELECT\n (";
    let parser_error = novarocks_sql_parser::parser::parse_query(saved).unwrap_err();
    let parser_public = parser_error.to_user_error(saved);
    let mut catalog = catalog(declaration(
        saved,
        "x",
        FunctionValueType::new(D::Int64, false),
    ));
    let caller = "SELECT '雪' AS label,\n       x\nFROM v";
    let error = analyze(caller, &catalog).unwrap_err();
    assert_eq!(error.kind(), AnalyzeErrorKind::InvalidView);
    assert_eq!(
        error.stored_definition().unwrap().kind(),
        StoredDefinitionKind::View
    );
    assert_eq!(error.stored_definition().unwrap().name(), "caller.db.v");
    assert_eq!(error.stored_view_definition_source(), Some(saved));
    assert_eq!(
        std::error::Error::source(&error)
            .unwrap()
            .downcast_ref::<novarocks_sql_parser::ParserError>(),
        Some(&parser_error)
    );
    let public = error.to_user_error(Some(caller));
    assert_eq!(public.code().as_str(), "sql.analyze.invalid_view");
    let location = public.location().unwrap();
    assert_eq!(location.line(), 3);
    assert_eq!(location.column(), 6);
    assert_eq!(location.end_line(), Some(3));
    assert_eq!(location.end_column(), Some(7));
    assert!(public.message().contains("caller.db.v"));
    assert!(public.message().contains(parser_public.code().as_str()));
    let stored_location = parser_public.location().unwrap();
    assert!(public.message().contains(&format!(
        "{}:{}",
        stored_location.line(),
        stored_location.column()
    )));
    assert!(error.to_user_error(None).location().is_none());

    let outer_saved = "\nSELECT x FROM v";
    let mut outer = declaration(outer_saved, "x", FunctionValueType::new(D::Int64, false));
    outer.identity.table = "w".into();
    catalog.views.insert(outer.identity.fqn(), outer);
    let outer_caller = "SELECT '雪' AS label,\n       x\nFROM w";
    let nested = analyze(outer_caller, &catalog).unwrap_err();
    assert_eq!(nested.kind(), AnalyzeErrorKind::InvalidView);
    assert_eq!(nested.stored_definition().unwrap().name(), "caller.db.v");
    assert_eq!(nested.stored_view_definition_source(), Some(outer_saved));
    let location = nested
        .to_user_error(Some(outer_caller))
        .location()
        .unwrap()
        .clone();
    assert_eq!(location.line(), 3);
    assert_eq!(location.column(), 6);
    let mut cause: &(dyn std::error::Error + 'static) = &nested;
    let mut actual_parser = None;
    while let Some(next) = cause.source() {
        if let Some(parser) = next.downcast_ref::<novarocks_sql_parser::ParserError>() {
            actual_parser = Some(parser);
        }
        cause = next;
    }
    assert_eq!(actual_parser, Some(&parser_error));
    let inner = std::error::Error::source(&nested)
        .unwrap()
        .downcast_ref::<AnalyzeError>()
        .unwrap();
    assert_eq!(inner.stored_view_definition_source(), Some(saved));
}

#[test]
fn stored_view_preserves_unknown_function_cause_and_source() {
    let saved = "SELECT not_registered(1) AS x";
    let catalog = catalog(declaration(
        saved,
        "x",
        FunctionValueType::new(D::Utf8View, false),
    ));
    let caller = "SELECT x FROM v";
    let error = analyze(caller, &catalog).unwrap_err();
    assert_eq!(error.kind(), AnalyzeErrorKind::InvalidView);
    assert_eq!(error.stored_view_definition_source(), Some(saved));
    let cause = std::error::Error::source(&error)
        .and_then(|cause| cause.downcast_ref::<AnalyzeError>())
        .unwrap();
    assert_eq!(cause.kind(), AnalyzeErrorKind::UnknownFunction);
    assert_eq!(
        cause.to_user_error(Some(saved)).code().as_str(),
        "sql.analyze.unknown_function"
    );
    assert!(
        error
            .to_user_error(Some(caller))
            .message()
            .contains("not_registered")
    );
}

#[test]
fn stored_non_query_source_preserves_definition_identity_and_exact_query_parser_failure() {
    use crate::analyze_error::StoredDefinitionKind;

    for saved in [
        "DELETE FROM t",
        "SELECT 1 AS x; SELECT 2 AS x",
        "SELECT 1 AS `x`",
    ] {
        let parser_error = novarocks_sql_parser::parser::parse_query(saved).unwrap_err();
        let parser_public = parser_error.to_user_error(saved);
        let catalog = catalog(declaration(
            saved,
            "x",
            FunctionValueType::new(D::Int64, false),
        ));
        let caller = "SELECT x\nFROM v";
        let error = analyze(caller, &catalog).unwrap_err();
        assert_eq!(error.kind(), AnalyzeErrorKind::InvalidView);
        assert_eq!(
            error.stored_definition().unwrap().kind(),
            StoredDefinitionKind::View
        );
        assert_eq!(error.stored_definition().unwrap().name(), "caller.db.v");
        assert_eq!(error.stored_view_definition_source(), Some(saved));
        assert_eq!(
            std::error::Error::source(&error)
                .and_then(|cause| cause.downcast_ref::<novarocks_sql_parser::ParserError>()),
            Some(&parser_error)
        );
        let public = error.to_user_error(Some(caller));
        assert_eq!(public.code().as_str(), "sql.analyze.invalid_view");
        assert!(public.message().contains("caller.db.v"));
        assert!(public.message().contains(parser_public.code().as_str()));
        let location = public.location().unwrap();
        assert_eq!(location.line(), 2);
        assert_eq!(location.column(), 6);
    }
}

#[test]
fn assignment_walk_preserves_the_original_control_failure() {
    use std::sync::atomic::{AtomicU32, Ordering};
    struct Stop {
        observed: AtomicU32,
    }
    impl PureCompileControl for Stop {
        fn checkpoint(
            &self,
            _: CompilePhase,
            units: u32,
        ) -> Result<(), novarocks_scalar_types::CompileControlError> {
            self.observed.fetch_add(units, Ordering::SeqCst);
            if units == 0 {
                Ok(())
            } else {
                Err(novarocks_scalar_types::CompileControlError::Cancelled)
            }
        }
    }
    let fields = |data_type: D| {
        (0..300)
            .map(|ordinal| {
                arrow::datatypes::Field::new(format!("f{ordinal}"), data_type.clone(), false)
            })
            .collect::<Vec<_>>()
    };
    let source = FunctionValueType::new(D::Struct(fields(D::Int32).into()), false);
    let target = FunctionValueType::new(D::Struct(fields(D::Int64).into()), false);
    let stop = Stop {
        observed: AtomicU32::new(0),
    };
    let mut work = CompileCheckpoints::try_new(&stop, CompilePhase::Validate).unwrap();
    let error = novarocks_scalar_types::trino_can_store_assign(
        source.value_type(),
        target.value_type(),
        &mut work,
    )
    .unwrap_err();
    assert_eq!(
        error,
        novarocks_scalar_types::CompileControlError::Cancelled
    );
    assert!(stop.observed.load(Ordering::SeqCst) > 0);
}

#[test]
fn row_unnest_in_a_saved_view_can_change_the_operand_without_changing_the_header() {
    let view = catalog(declaration(
        "SELECT x IS NULL AS missing FROM UNNEST(ARRAY[ROW(CAST(NULL AS INTEGER))]) AS u(x)",
        "missing",
        FunctionValueType::new(D::Boolean, false),
    ));
    let resolved = analyze("SELECT missing FROM v", &view).unwrap();
    assert_eq!(
        resolved.output_columns[0].value_type.data_type(),
        &D::Boolean
    );
    let QueryBody::Select(select) = resolved.body else {
        panic!("select")
    };
    let Some(Relation::Subquery { query, .. }) = select.from else {
        panic!("view")
    };
    let QueryBody::Select(body) = &query.body else {
        panic!("view body")
    };
    let Some(Relation::Unnest(unnest)) = &body.from else {
        panic!("unnest")
    };
    assert_eq!(unnest.output_columns[0].value_type.data_type(), &D::Int32);
}

#[test]
fn saved_covariance_view_checks_the_declared_type_after_real_selection() {
    let outer = novarocks_sql_parser::parser::parse_query("SELECT c FROM v").unwrap();
    let rebind = |declared| {
        let source = catalog(declaration(
            "SELECT covar_samp(y,x) OVER () AS c FROM (VALUES (16777216,0),(16777217,0)) t(y,x)",
            "c",
            FunctionValueType::new(declared, true),
        ));
        crate::analyzer::analyze(
            sql_catalog![Aggregate, Value, Conversion],
            &outer,
            &source,
            "db",
        )
        .map(|(query, _, _)| query)
    };
    for expected in [D::Float32, D::Float64] {
        let query = rebind(expected.clone()).unwrap();
        assert_eq!(query.output_columns[0].value_type.data_type(), &expected);
    }
    assert_eq!(
        rebind(D::Boolean).unwrap_err().kind(),
        AnalyzeErrorKind::ViewIsStale
    );
}
