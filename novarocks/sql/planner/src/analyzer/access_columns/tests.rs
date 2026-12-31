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

use super::*;
use crate::analyzer::{
    analyze,
    tests::{PartitionsLookupCatalog, TestCatalog},
};
use crate::catalog::{PlannerTableProvider, ResolvedAnalyzerTable};
use novarocks_sql_parser::parser::parse_query;

struct WithFile;

impl PlannerTableProvider for WithFile {
    fn resolve_table_for_analysis(
        &self,
        catalog: Option<&str>,
        db: &str,
        table: &str,
    ) -> Result<ResolvedAnalyzerTable, String> {
        let mut resolved = TestCatalog.resolve_table_for_analysis(catalog, db, table)?;
        let mut file = resolved.catalog.columns[2].clone();
        file.name = "_file".into();
        resolved.catalog.hidden_columns.push(file.clone());
        resolved
            .planner
            .iceberg_row_lineage_metadata_columns
            .push(file);
        Ok(resolved)
    }
}

fn reads(sql: &str) -> Vec<AccessRecord> {
    let query = parse_query(sql).unwrap();
    let (_, _, mut factory) = analyze(
        sql_catalog![Identity, Value, Aggregate, Numeric, Collection],
        &query,
        &WithFile,
        "db",
    )
    .unwrap();
    factory.access.take()
}

fn names(values: &[&str]) -> Names {
    values.iter().copied().map(String::from).collect()
}

#[test]
fn wildcard_keeps_visible_names_and_count_keeps_the_empty_read() {
    for sql in [
        "SELECT * FROM t1",
        "SELECT a.* FROM t1 a",
        "SELECT db.t1.* FROM db.t1",
        "TABLE t1",
        "TABLE db.t1 ORDER BY db.t1.k1",
    ] {
        let result = reads(sql);
        assert_eq!(result.len(), 1);
        assert_eq!(
            result[0].relation().unwrap().columns,
            names(&["k1", "k2", "v1"])
        );
    }
    let result = reads("SELECT count(*) FROM t1");
    assert_eq!(result.len(), 1);
    assert!(result[0].relation().unwrap().columns.is_empty());
    assert_eq!(
        reads("SELECT a.y FROM t1 AS a(x,y,z)")[0]
            .relation()
            .unwrap()
            .columns,
        names(&["k2"])
    );
}

#[test]
fn references_survive_pruning_join_and_nested_scopes() {
    let result = reads(
        "WITH a AS (SELECT k1, v1 FROM t1) SELECT k1 FROM a JOIN t2 USING(k1) WHERE t2.k2 > 5 GROUP BY k1",
    );
    assert_eq!(result.len(), 2);
    assert_eq!(result[0].relation().unwrap().columns, names(&["k1", "v1"]));
    assert_eq!(result[1].relation().unwrap().columns, names(&["k1", "k2"]));
    let result = reads("SELECT 1 FROM (SELECT k1 FROM t1 WHERE false AND k2 > 5) a");
    assert_eq!(result[0].relation().unwrap().columns, names(&["k1", "k2"]));
    let result = reads("SELECT a.details.id FROM iv_orders AS a");
    assert_eq!(result[0].relation().unwrap().columns, names(&["details"]));
}

#[test]
fn file_is_a_separate_explicit_column_in_all_clauses() {
    for sql in [
        "SELECT _file FROM t1",
        "SELECT db.t1._file FROM db.t1",
        "SELECT db.t1._file FROM cat.db.t1",
        "SELECT cat.db.t1._file FROM cat.db.t1",
        "SELECT 1 FROM t1 WHERE _file IS NOT NULL",
        "SELECT 1 FROM t1 t ORDER BY t._file",
    ] {
        assert_eq!(reads(sql)[0].relation().unwrap().columns, names(&["_file"]));
    }
}

#[test]
fn nearest_preserves_qualified_reads_when_table_names_overlap() {
    let functions = sql_catalog![Value, Window, Numeric, Collection];
    for (sql, left, right) in [
        (
            "SELECT a.t1.k1, b.t1._file FROM a.t1 CROSS JOIN b.t1",
            names(&["k1"]),
            names(&["_file"]),
        ),
        (
            "SELECT a.t1.v1, b.t1._file FROM a.t1 LEFT JOIN NEAREST (
                FROM b.t1 MATCH b.t1.k1 <= a.t1.k1
            ) ON TRUE",
            names(&["k1", "v1"]),
            names(&["k1", "_file"]),
        ),
        (
            "SELECT a.db.t1.k1, b.db.t1.k2 FROM a.db.t1 CROSS JOIN b.db.t1",
            names(&["k1"]),
            names(&["k2"]),
        ),
    ] {
        let (_, _, mut factory) = analyze(functions, &parse_query(sql).unwrap(), &WithFile, "db")
            .unwrap_or_else(|error| panic!("{sql}: {error}"));
        let reads = factory.access.take();
        let mut tables = reads.iter().filter_map(AccessRecord::relation);
        assert_eq!(tables.next().unwrap().columns, left, "{sql}");
        assert_eq!(tables.next().unwrap().columns, right, "{sql}");
    }
}

#[test]
fn nearest_respects_ambiguous_suffixes_and_nearer_row_bases() {
    use crate::analyze_error::AnalyzeErrorKind;

    let functions = sql_catalog![Value, Window, Numeric, Collection];
    for (sql, expected) in [
        (
            "SELECT t1.k1 FROM a.t1 CROSS JOIN b.t1",
            AnalyzeErrorKind::AmbiguousName,
        ),
        (
            "SELECT db.t1.k1 FROM a.db.t1 CROSS JOIN b.db.t1",
            AnalyzeErrorKind::AmbiguousName,
        ),
        (
            "SELECT db.t1._file FROM db.t1 AS t1",
            AnalyzeErrorKind::UnknownColumn,
        ),
        (
            "SELECT 1 FROM a.t1 CROSS JOIN NEAREST (
                FROM (VALUES 1) a(t1) MATCH a.t1.k1 <= 2
            )",
            AnalyzeErrorKind::TypeMismatch,
        ),
    ] {
        let error = analyze(functions, &parse_query(sql).unwrap(), &WithFile, "db").unwrap_err();
        assert_eq!(error.kind(), expected, "{sql}");
    }
}

#[test]
fn an_order_that_no_reader_observes_still_reads_its_columns() {
    for (sql, columns) in [
        (
            "SELECT k1 FROM (SELECT k1 FROM t1 ORDER BY k2) a",
            &["k1", "k2"][..],
        ),
        (
            "WITH a AS (SELECT k1 FROM t1 ORDER BY v1) SELECT k1 FROM a",
            &["k1", "v1"],
        ),
        (
            "(SELECT k1 FROM t1 ORDER BY k2) UNION ALL SELECT 1",
            &["k1", "k2"],
        ),
        (
            "SELECT 1 WHERE EXISTS (SELECT k1 FROM t1 ORDER BY k2)",
            &["k1", "k2"],
        ),
    ] {
        assert_eq!(
            reads(sql)[0].relation().unwrap().columns,
            names(columns),
            "{sql}"
        );
    }
}

#[test]
fn same_table_keeps_occurrences_and_generated_mutation_fields_are_private() {
    let result = reads("SELECT a.k2, b.v1 FROM t1 a JOIN t1 b ON a.k1 = b.k1");
    assert_eq!(
        result[0].relation().unwrap().relation,
        result[1].relation().unwrap().relation
    );
    assert_ne!(result[0].span, result[1].span);
    assert_eq!(result[0].relation().unwrap().columns, names(&["k1", "k2"]));
    assert_eq!(result[1].relation().unwrap().columns, names(&["k1", "v1"]));

    let mut access = AccessColumns::default();
    let target = access.bind(
        result[0].relation().unwrap().relation.clone(),
        SYNTHETIC,
        [(ColumnId(1), "_file"), (ColumnId(2), "k1")],
    );
    access.generated_target(target);
    access.bind(
        result[1].relation().unwrap().relation.clone(),
        result[1].span,
        [(ColumnId(3), "k2")],
    );
    access.reference(ColumnId(1), SYNTHETIC);
    access.reference(ColumnId(2), SYNTHETIC);
    access.reference(ColumnId(3), result[1].span);
    assert_eq!(access.clone().take().len(), 1);
    access.reference(ColumnId(2), result[0].span);
    let reads = access.take();
    assert_eq!(reads[0].relation().unwrap().columns, names(&["k1"]));
    assert_eq!(reads[1].relation().unwrap().columns, names(&["k2"]));
}

#[test]
fn partitions_and_its_files_definition_both_require_access() {
    let catalog = PartitionsLookupCatalog::default();
    let query = parse_query(r#"SELECT record_count FROM ice.db."orders$partitions""#).unwrap();
    let (_, _, mut factory) =
        analyze(sql_catalog![Value, Aggregate], &query, &catalog, "default").unwrap();
    let reads = factory.access.take();
    assert_eq!(reads.len(), 2);
    assert_eq!(
        reads[1].relation().unwrap().relation,
        TableIdentity::new("ice", "db", "orders$files")
    );
    assert_eq!(
        reads[1].relation().unwrap().columns,
        names(&["content", "record_count", "file_size_in_bytes"])
    );
    assert_eq!(
        reads[0].relation().unwrap().relation,
        TableIdentity::new("ice", "db", "orders$partitions")
    );
    assert_eq!(
        reads[0].relation().unwrap().columns,
        names(&["record_count"])
    );
}

#[test]
fn mutation_scan_keeps_only_source_references_and_explicit_target_uses() {
    use crate::analyzer::{QueryAnalysisPurpose, analyze_with_write_assignments_and_sql_semantics};
    use novarocks_sql_parser::{ast, build};
    let mut query =
        parse_query("SELECT t.*, t._file, s.v1 FROM t1 t JOIN t1 s ON t.k1 = s.k2").unwrap();
    let ast::SetExpr::Select(select) = query.body.as_mut() else {
        panic!("select")
    };
    let Some(ast::Relation::Join(join)) = &mut select.from else {
        panic!("join")
    };
    let ast::Relation::Aliased(target) = join.left.as_mut() else {
        panic!("alias")
    };
    let ast::Relation::Table(table) = target.relation.as_mut() else {
        panic!("table")
    };
    table.name.span = SYNTHETIC;
    let target_alias = target.alias.clone();
    select.projection[0] = build::qualified_wildcard(vec![build::ident("t", false)]).unwrap();
    // MERGE reuses the original target alias on an internal column.
    select.projection[1] = build::item(
        build::column(target_alias, build::ident("_file", false)),
        None,
    );
    let (_, _, mut factory) = analyze_with_write_assignments_and_sql_semantics(
        &query,
        &WithFile,
        "db",
        sql_catalog![Value, Numeric],
        &Default::default(),
        crate::constant::test_constant_policy(),
        &crate::compiler::SqlCompileControl::unbounded(),
        None,
        None,
        true,
        None,
        None,
        None,
        QueryAnalysisPurpose::WriteSource,
        crate::compiler::SqlQueryRootUse::Result,
    )
    .unwrap();
    let result = factory.access.take();
    assert_eq!(result.len(), 2);
    assert_eq!(
        result[0].relation().unwrap().relation,
        result[1].relation().unwrap().relation
    );
    assert_eq!(result[0].relation().unwrap().columns, names(&["k1"]));
    assert_eq!(result[1].relation().unwrap().columns, names(&["v1", "k2"]));
}

#[test]
fn invoker_view_names_do_not_collapse_same_value_outputs() {
    use crate::catalog::{SqlViewColumn, SqlViewDefinition, SqlViewDialect, SqlViewOrigin};
    struct View(SqlViewDefinition);
    impl PlannerTableProvider for View {
        fn resolve_table_for_analysis(
            &self,
            catalog: Option<&str>,
            database: &str,
            table: &str,
        ) -> Result<ResolvedAnalyzerTable, String> {
            TestCatalog.resolve_table_for_analysis(catalog, database, table)
        }
        fn resolve_view_for_analysis(
            &self,
            _: Option<&str>,
            _: &str,
            view: &str,
        ) -> Result<Option<&SqlViewDefinition>, crate::analyze_error::AnalyzeError> {
            Ok((view == "v").then_some(&self.0))
        }
    }
    let view = View(SqlViewDefinition {
        materialized: false,
        execution_mode: novarocks_connector_types::ViewExecutionMode::Invoker,
        identity: TableIdentity::new("ice", "db", "v"),
        origin: SqlViewOrigin::Session,
        dialect: SqlViewDialect::Trino,
        version: "v1".into(),
        raw_sql: "SELECT k1 AS a, k1 AS b FROM t1 WHERE k2 IS NOT NULL".into(),
        default_catalog: "ice".into(),
        default_database: "saved".into(),
        columns: ["a", "b"]
            .map(|name| SqlViewColumn {
                name: name.into(),
                value_type: novarocks_scalar_types::FunctionValueType::new(
                    arrow::datatypes::DataType::Int64,
                    true,
                ),
            })
            .into(),
    });
    for (projection, column) in [("x", "a"), ("y", "b")] {
        let query = parse_query(&format!("SELECT {projection} FROM v AS t(x,y)")).unwrap();
        let (_, _, mut factory) = analyze(sql_catalog![Value], &query, &view, "db").unwrap();
        let reads = factory.access.take();
        assert_eq!(reads.len(), 2);
        assert_eq!(reads[0].relation().unwrap().columns, names(&[column]));
        assert_eq!(reads[0].span, reads[1].span);
        assert_eq!(
            reads[1].relation().unwrap().relation,
            TableIdentity::new("ice", "saved", "t1")
        );
        assert_eq!(reads[1].relation().unwrap().columns, names(&["k1", "k2"]));
    }
}

#[derive(Default)]
struct ViewChain {
    views: Vec<SqlViewDefinition>,
    owners: Vec<novarocks_access_control::AccessSubject>,
    /// Materialized views whose data serves the read under their public name.
    available: Vec<&'static str>,
    metadata: PartitionsLookupCatalog,
}

fn owner(user: &str) -> novarocks_access_control::AccessSubject {
    novarocks_access_control::AccessSubject::new(user, vec!["current".into()]).unwrap()
}

impl ViewChain {
    fn add(&mut self, name: &str, user: Option<&str>, sql: &str) {
        use crate::catalog::{SqlViewColumn, SqlViewDialect, SqlViewOrigin};
        use novarocks_connector_types::ViewExecutionMode;
        let execution_mode = if let Some(user) = user {
            self.owners.push(owner(user));
            ViewExecutionMode::Definer { owner: user.into() }
        } else {
            ViewExecutionMode::Invoker
        };
        self.views.push(SqlViewDefinition {
            materialized: false,
            execution_mode,
            identity: TableIdentity::new("ice", "db", name),
            origin: SqlViewOrigin::Iceberg {
                uuid: [u8::try_from(self.views.len() + 1).unwrap(); 16],
                version_id: 1,
            },
            dialect: SqlViewDialect::Trino,
            version: "1".into(),
            raw_sql: sql.into(),
            default_catalog: "ice".into(),
            default_database: "db".into(),
            columns: [SqlViewColumn {
                name: "x".into(),
                value_type: novarocks_scalar_types::FunctionValueType::new(
                    arrow::datatypes::DataType::Int64,
                    true,
                ),
            }]
            .into(),
        });
    }

    fn analyze(&self, reader: &str) -> Vec<AccessRecord> {
        self.analyze_sql(reader, "SELECT x FROM v")
    }

    fn analyze_definition(&self, subject: CheckSubject, sql: &str) -> Vec<AccessRecord> {
        crate::analyzer::analyze_mv_definition(
            &parse_query(sql).unwrap(),
            self,
            "db",
            subject,
            sql_catalog![Value, Aggregate],
            crate::constant::test_constant_policy(),
            &crate::compiler::SqlCompileControl::unbounded(),
        )
        .unwrap()
        .take_access()
    }

    fn analyze_sql(&self, reader: &str, sql: &str) -> Vec<AccessRecord> {
        self.bind(reader, sql).take()
    }

    fn bind(&self, reader: &str, sql: &str) -> AccessColumns {
        let settings = SqlSemanticSettings::default().with_statement_session(Some(
            StatementSessionEnvironment::new(
                novarocks_access_control::AccessSubject::new(reader, vec!["submitted".into()])
                    .unwrap(),
                Some("ice".into()),
                Some("db".into()),
            ),
        ));
        let (_, _, mut factory) = crate::analyzer::analyze_with_function_catalog_and_sql_semantics(
            &parse_query(sql).unwrap(),
            self,
            "db",
            sql_catalog![Value, Aggregate, Numeric],
            &settings,
            crate::constant::test_constant_policy(),
            &crate::compiler::SqlCompileControl::unbounded(),
        )
        .unwrap();
        *std::mem::take(&mut factory.access)
    }
}

impl PlannerTableProvider for ViewChain {
    fn view_owner(&self, user: &str) -> Option<&novarocks_access_control::AccessSubject> {
        self.owners
            .iter()
            .find(|owner| owner.user().as_ref() == user)
    }

    fn resolve_table_for_analysis(
        &self,
        catalog: Option<&str>,
        database: &str,
        table: &str,
    ) -> Result<ResolvedAnalyzerTable, String> {
        if self.available.contains(&table) {
            let mut resolved = TestCatalog.resolve_table_for_analysis(catalog, database, "t1")?;
            resolved.catalog.identity.table = table.into();
            resolved.catalog.columns[0].name = "x".into();
            resolved.planner.columns[0].name = "x".into();
            return Ok(resolved);
        }
        TestCatalog.resolve_table_for_analysis(catalog, database, table)
    }

    fn resolve_view_for_analysis(
        &self,
        _: Option<&str>,
        _: &str,
        name: &str,
    ) -> Result<Option<&SqlViewDefinition>, AnalyzeError> {
        Ok(self.views.iter().find(|view| view.identity.table == name))
    }

    fn resolve_quoted_iceberg_metadata(
        &self,
        name: &novarocks_sql_parser::ast::ObjectName,
        catalog: Option<&str>,
        database: &str,
    ) -> Option<crate::catalog::QuotedMetadataTable> {
        self.metadata
            .resolve_quoted_iceberg_metadata(name, catalog, database)
    }
}

#[test]
fn stored_view_chain_keeps_the_group_source_and_inherited_delegation() {
    let statement = CheckContext::default();
    let body = |name, delegated| CheckContext {
        subject: CheckSubject::Explicit(owner(name)),
        delegated,
    };
    let etl = body("etl", true);
    let alice = body("alice", true);
    for (reader, modes, expected) in [
        ("alice", vec![Some("etl")], vec![etl.clone()]),
        ("etl", vec![Some("etl")], vec![body("etl", false)]),
        (
            "bob",
            vec![Some("alice"), Some("alice")],
            vec![alice.clone(), alice.clone()],
        ),
        (
            "bob",
            vec![Some("etl"), Some("dana")],
            vec![etl.clone(), body("dana", true)],
        ),
        (
            "bob",
            vec![Some("etl"), None],
            vec![etl.clone(), etl.clone()],
        ),
        (
            "alice",
            vec![None, Some("etl")],
            vec![statement.clone(), etl.clone()],
        ),
        ("ETL", vec![Some("etl")], vec![etl]),
        (
            "etl",
            vec![Some("etl"), None],
            vec![body("etl", false), body("etl", false)],
        ),
        (
            "bob",
            vec![Some("alice"), Some("bob")],
            vec![alice, body("bob", true)],
        ),
    ] {
        let mut chain = ViewChain::default();
        let base = "SELECT k1 AS x FROM t1";
        if modes.len() == 2 {
            chain.add("v", modes[0], "SELECT x FROM nested");
            chain.add("nested", modes[1], base);
        } else {
            chain.add("v", modes[0], base);
        }
        let records = chain.analyze(reader);
        assert_eq!(records[0].context, statement);
        assert_eq!(records[0].relation().unwrap().columns, names(&["x"]));
        assert_eq!(
            records.last().unwrap().relation().unwrap().columns,
            names(&["k1"])
        );
        assert!(records.iter().all(|record| record.span == records[0].span));
        assert_eq!(
            records[1..]
                .iter()
                .map(|r| r.context.clone())
                .collect::<Vec<_>>(),
            expected,
            "{reader} {modes:?}"
        );
    }
}

#[test]
fn derived_metadata_view_preserves_the_definers_check_context() {
    let mut chain = ViewChain::default();
    chain.add(
        "v",
        Some("etl"),
        r#"SELECT record_count AS x FROM ice.db."orders$partitions""#,
    );
    let records = chain.analyze("alice");
    assert_eq!(records.len(), 3);
    assert_eq!(records[0].context, CheckContext::default());
    for (record, name) in records[1..]
        .iter()
        .zip(["orders$partitions", "orders$files"])
    {
        assert_eq!(record.relation().unwrap().relation.table, name);
        assert_eq!(
            record.context,
            CheckContext {
                subject: CheckSubject::Explicit(owner("etl")),
                delegated: true
            }
        );
        assert_eq!(record.span, records[0].span);
    }
}

#[test]
fn materialized_view_reads_use_the_identity_that_entered_each_definition() {
    const BASE: &str = "SELECT k1 AS x FROM t1";
    const FROM_V: &str = "SELECT x FROM v";
    const FROM_DAILY: &str = "SELECT x FROM daily";
    let ordinary = |user| CheckContext {
        subject: CheckSubject::Explicit(owner(user)),
        delegated: false,
    };
    let delegated = |user| CheckContext {
        subject: CheckSubject::Explicit(owner(user)),
        delegated: true,
    };
    let statement = CheckContext::default;
    // CREATE and REFRESH supply an explicit starting identity. An ordinary
    // query uses the statement identity. A published MV can stop the walk.
    for (explicit_user, sql, views, available, expected) in [
        (
            Some("etl"),
            BASE,
            vec![],
            vec![],
            vec![("t1", "k1", ordinary("etl"))],
        ),
        (
            Some("etl"),
            FROM_V,
            vec![("v", Some("etl"), BASE)],
            vec![],
            vec![("v", "x", ordinary("etl")), ("t1", "k1", ordinary("etl"))],
        ),
        (
            Some("etl"),
            FROM_V,
            vec![("v", Some("dana"), BASE)],
            vec![],
            vec![("v", "x", ordinary("etl")), ("t1", "k1", delegated("dana"))],
        ),
        (
            Some("etl"),
            FROM_V,
            vec![("v", None, BASE)],
            vec![],
            vec![("v", "x", ordinary("etl")), ("t1", "k1", ordinary("etl"))],
        ),
        (
            Some("carol"),
            FROM_DAILY,
            vec![],
            vec!["daily"],
            vec![("daily", "x", ordinary("carol"))],
        ),
        (
            Some("carol"),
            FROM_DAILY,
            vec![("daily", Some("etl"), BASE)],
            vec![],
            vec![
                ("daily", "x", ordinary("carol")),
                ("t1", "k1", delegated("etl")),
            ],
        ),
        (
            None,
            FROM_V,
            vec![("v", Some("dana"), FROM_DAILY)],
            vec!["daily"],
            vec![("v", "x", statement()), ("daily", "x", delegated("dana"))],
        ),
        (
            None,
            FROM_V,
            vec![
                ("v", Some("dana"), FROM_DAILY),
                ("daily", Some("etl"), BASE),
            ],
            vec![],
            vec![
                ("v", "x", statement()),
                ("daily", "x", delegated("dana")),
                ("t1", "k1", delegated("etl")),
            ],
        ),
        (
            None,
            FROM_DAILY,
            vec![],
            vec!["daily"],
            vec![("daily", "x", statement())],
        ),
        (
            None,
            FROM_DAILY,
            vec![("daily", Some("etl"), BASE)],
            vec![],
            vec![("daily", "x", statement()), ("t1", "k1", delegated("etl"))],
        ),
    ] {
        let mut chain = ViewChain {
            available,
            ..ViewChain::default()
        };
        for (name, user, body) in &views {
            chain.add(name, *user, body);
        }
        let records = match explicit_user {
            Some(user) => chain.analyze_definition(CheckSubject::Explicit(owner(user)), sql),
            None => chain.analyze_sql("alice", sql),
        };
        let reads = records
            .iter()
            .map(|record| {
                let read = record.relation().unwrap();
                (
                    read.relation.table.as_str(),
                    read.columns.clone(),
                    record.context.clone(),
                )
            })
            .collect::<Vec<_>>();
        let expected = expected
            .into_iter()
            .map(|(table, column, context)| (table, names(&[column]), context))
            .collect::<Vec<_>>();
        assert_eq!(reads, expected, "{explicit_user:?} {sql} {views:?}");
    }
}

#[test]
fn materialized_view_creation_through_the_users_own_view_is_not_delegated() {
    let submitted =
        novarocks_access_control::AccessSubject::new("etl", vec!["submitted".into()]).unwrap();
    let mut chain = ViewChain::default();
    chain.add("v", Some("etl"), "SELECT k1 AS x FROM t1");
    let contexts = |subject| {
        chain
            .analyze_definition(subject, "SELECT x FROM v")
            .into_iter()
            .map(|record| record.context)
            .collect::<Vec<_>>()
    };
    assert_eq!(
        contexts(CheckSubject::Explicit(submitted.clone())),
        [
            CheckContext {
                subject: CheckSubject::Explicit(submitted),
                delegated: false,
            },
            CheckContext {
                subject: CheckSubject::Explicit(owner("etl")),
                delegated: false,
            },
        ]
    );
    // Definition analysis has no session, so the default subject has no user
    // name to compare with the view owner. Creation must name its user.
    assert!(contexts(CheckSubject::Statement)[1].delegated);
}

type Described<'a> = (Vec<(&'a str, &'a str, bool)>, Vec<(&'a str, &'a str)>);

/// `(table, user, direct)`, with "-" for the statement's own user.
fn described(references: &StatementReferences) -> Described<'_> {
    fn user(user: &Option<std::sync::Arc<str>>) -> &str {
        user.as_deref().unwrap_or("-")
    }
    (
        references
            .relations
            .iter()
            .map(|r| (r.table.as_str(), user(&r.user), r.direct))
            .collect(),
        references
            .functions
            .iter()
            .map(|f| (f.name.as_str(), user(&f.user)))
            .collect(),
    )
}

#[test]
fn references_name_what_the_text_names_and_merge_equal_ones() {
    let chain = ViewChain::default();
    for (sql, tables, functions) in [
        (
            "SELECT count(*), COUNT(k1), max(k1 + 1) FROM t1 a WHERE k1 IN (SELECT k1 FROM t1)",
            vec![("t1", "-", true)],
            vec![("count", "-"), ("max", "-")],
        ),
        (
            "WITH c AS (SELECT k1 FROM t1) SELECT CAST(k1 AS varchar) FROM c UNION ALL SELECT 'a'",
            vec![("t1", "-", true)],
            vec![],
        ),
        (
            "SELECT k1, grouping(k1), sum(k2) OVER () FROM t1 GROUP BY k1, k2",
            vec![("t1", "-", true)],
            vec![("sum", "-")],
        ),
        ("SELECT 1", vec![], vec![]),
        (
            r#"SELECT record_count FROM ice.db."orders$partitions""#,
            vec![("orders$partitions", "-", true)],
            vec![],
        ),
    ] {
        let mut access = chain.bind("alice", sql);
        access.take();
        assert_eq!(described(&access.references), (tables, functions), "{sql}");
    }
}

#[test]
fn references_reached_through_a_view_keep_the_identity_that_was_checked() {
    let mut chain = ViewChain::default();
    chain.add("v", Some("etl"), "SELECT max(x) AS x FROM nested");
    chain.add("nested", None, "SELECT k1 AS x FROM t1");
    let access = chain.bind(
        "alice",
        "SELECT min(x) FROM v JOIN ice.db.t1 ON v.x = t1.k1",
    );
    assert_eq!(
        described(&access.references),
        (
            vec![
                ("nested", "etl", false),
                ("t1", "-", true),
                ("t1", "etl", false),
                ("v", "-", true),
            ],
            vec![("max", "etl"), ("min", "-")],
        )
    );
    // The definer is the reader here, so naming the reader joins nothing but
    // equal references.
    let access = chain.bind("etl", "SELECT max(x) FROM v");
    let named = access.references.for_user(&"etl".into());
    assert_eq!(
        described(&named),
        (
            vec![
                ("nested", "etl", false),
                ("t1", "etl", false),
                ("v", "etl", true),
            ],
            vec![("max", "etl")],
        )
    );

    let mut admitted = crate::analyzer::analyze_mv_definition(
        &parse_query("SELECT x FROM nested").unwrap(),
        &chain,
        "db",
        CheckSubject::Explicit(owner("carol")),
        sql_catalog![Value, Aggregate],
        crate::constant::test_constant_policy(),
        &crate::compiler::SqlCompileControl::unbounded(),
    )
    .unwrap();
    assert_eq!(
        described(&admitted.take_references()).0,
        [("nested", "carol", true), ("t1", "carol", false)]
    );
}

#[test]
fn a_materialized_view_that_serves_the_read_is_the_only_reference() {
    let chain = ViewChain {
        available: vec!["daily"],
        ..ViewChain::default()
    };
    let access = chain.bind("alice", "SELECT x FROM daily");
    assert_eq!(described(&access.references).0, [("daily", "-", true)]);
}

/// Check private occurrence IDs and source names after renaming the right input.
#[test]
fn nearest_predicates_register_the_original_columns_without_exposing_lineage() {
    let functions = sql_catalog![Value, Window, Numeric, Collection];
    for (projection, alias, expected) in [
        ("1", "best(ts, sym, px)", vec!["k1", "k2"]),
        ("best.px", "best(ts, sym, px)", vec!["k1", "k2", "v2"]),
        ("best.*", "best", vec!["k1", "k2", "v2"]),
        ("best._file", "best", vec!["k1", "k2", "_file"]),
    ] {
        let sql = format!(
            "SELECT {projection} FROM t1 t LEFT JOIN NEAREST (FROM t2 q WHERE q.k2 = t.k2 MATCH q.k1 <= t.k1) {alias} ON TRUE"
        );
        let (_, _, mut factory) =
            analyze(functions, &parse_query(&sql).unwrap(), &WithFile, "db").unwrap();
        let reads = factory.access.take();
        let columns = |table| {
            reads
                .iter()
                .filter_map(|item| item.relation())
                .find(|read| read.relation.table == table)
                .unwrap()
                .columns
                .clone()
        };
        assert_eq!(columns("t1"), names(&["k1", "k2"]), "{sql}");
        assert_eq!(columns("t2"), names(&expected), "{sql}");
    }
    let sql = "SELECT best._file FROM t1 t LEFT JOIN NEAREST (FROM t2 q MATCH q.k1 <= t.k1) best(ts,sym,px) ON TRUE";
    let error = analyze(functions, &parse_query(sql).unwrap(), &WithFile, "db").unwrap_err();
    assert_eq!(
        error.kind(),
        crate::analyze_error::AnalyzeErrorKind::UnknownColumn
    );
}

/// The qualified outer name and the shadowing ROW base have different
/// source IDs, even though both appear in the text as t.id.
#[test]
fn nearest_registers_the_local_row_for_predicates_and_the_outer_column_for_projection() {
    let functions = sql_catalog![Value, Numeric, Window, Collection];
    for clauses in ["WHERE t.id = 1 MATCH q.v <= 2", "MATCH t.id <= 2"] {
        for projection in ["1", "t.id"] {
            let sql = format!(
                "SELECT {projection} FROM t1 t(id,b,c) LEFT JOIN NEAREST (FROM iv_orders q(v,a,b,t) {clauses}) ON TRUE"
            );
            let (_, _, mut factory) =
                analyze(functions, &parse_query(&sql).unwrap(), &TestCatalog, "db")
                    .unwrap_or_else(|e| panic!("{sql}: {e}"));
            let reads = factory.access.take();
            let table = |name| {
                reads
                    .iter()
                    .filter_map(|item| item.relation())
                    .find(|r| r.relation.table == name)
                    .unwrap()
            };
            assert_eq!(table("t1").columns.contains("k1"), projection == "t.id");
            assert!(table("iv_orders").columns.contains("details"));
        }
    }
}
