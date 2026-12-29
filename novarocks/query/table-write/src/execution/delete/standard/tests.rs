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

use arrow::datatypes::DataType;
use novarocks_sql_parser::ast::{self, Expr, LiteralKind};

fn column(name: &str, data_type: DataType) -> novarocks_catalog_types::schema::ColumnDef {
    novarocks_catalog_types::schema::ColumnDef {
        name: name.to_string(),
        data_type,
        nullable: false,
        write_default: None,
        logical_type: None,
    }
}

fn where_expr(sql: &str) -> Expr {
    let source = format!("DELETE FROM orders WHERE {sql}");
    let novarocks_sql_parser::ast::TrinoStatement::Delete(delete) =
        novarocks_sql_parser::parser::parse_statement(&source).unwrap()
    else {
        panic!("expected DELETE");
    };
    delete.predicate.expect("WHERE clause")
}

#[test]
fn signed_delete_strategy_selects_its_sink_and_file_shuffle_requirement() {
    use novarocks_connector_api::connector::ConnectorRowMutationStrategy as Strategy;
    use novarocks_sql::planning::dml::DmlWriteSinkMode;
    let (shuffle, sink) = super::delete_write_mode(Strategy::DeletionVector).unwrap();
    assert!(shuffle);
    assert!(matches!(sink, DmlWriteSinkMode::DeletionVectors));
    let (shuffle, sink) = super::delete_write_mode(Strategy::PositionDelete).unwrap();
    assert!(!shuffle);
    assert!(matches!(sink, DmlWriteSinkMode::PositionDeletes));
    for strategy in [Strategy::MergeOnRead, Strategy::EqualityDelete] {
        assert_eq!(
            super::delete_write_mode(strategy).unwrap_err(),
            format!("DELETE cannot be served by row-mutation strategy {strategy:?}"),
        );
    }
}

#[test]
fn delete_position_sink_query_projects_row_identity_and_partition_sources() {
    let target = novarocks_catalog::resolver::ResolvedTableTarget {
        connector_name: novarocks_connector_types::ConnectorName::parse("iceberg")
            .expect("static Iceberg connector name"),
        catalog: "ice".to_string(),
        namespace: "db".to_string(),
        table: "orders".to_string(),
    };
    let sink_columns = vec![
        column("_file", DataType::Utf8),
        column("_pos", DataType::Int64),
        column("region", DataType::Utf8),
    ];
    let where_clause = where_expr("region = 'east' AND amount = 10");

    let query = super::build_delete_position_sink_query(
        &target,
        Some(&where_clause),
        &sink_columns,
        "main",
    )
    .expect("rewrite query");
    let novarocks_sql_parser::ast::SetExpr::Select(select) = query.body.as_ref() else {
        panic!("SELECT");
    };
    assert_eq!(select.selection.as_ref(), Some(&where_clause));
    assert_eq!(select.projection.len(), 3);
    for (item, expected) in select.projection.iter().zip(["_file", "_pos", "region"]) {
        let novarocks_sql_parser::ast::SelectItem::SingleColumn(column) = item else {
            panic!("identity or partition-source column");
        };
        assert!(column.alias.is_none());
        let Expr::Identifier(name) = &column.expression else {
            panic!("identity or partition-source column");
        };
        assert_eq!(name.value, expected);
        assert!(name.quoted);
    }
    let Some(novarocks_sql_parser::ast::Relation::Table(table)) = &select.from else {
        panic!("target table");
    };
    let name = &table.name;
    let version = &table.query_period;
    assert_eq!(
        name.parts
            .iter()
            .map(|part| part.value.as_str())
            .collect::<Vec<_>>(),
        vec!["ice", "db", "orders"]
    );
    assert!(name.parts.iter().all(|part| part.quoted));
    assert!(version.is_none());
}

#[test]
fn delete_position_sink_query_pins_branch_read_snapshot() {
    let target = novarocks_catalog::resolver::ResolvedTableTarget {
        connector_name: novarocks_connector_types::ConnectorName::parse("iceberg")
            .expect("static Iceberg connector name"),
        catalog: "ice".to_string(),
        namespace: "db".to_string(),
        table: "orders".to_string(),
    };
    let sink_columns = vec![
        column("_file", DataType::Utf8),
        column("_pos", DataType::Int64),
    ];
    // A policy can require the row sink even without a user predicate.
    let bare =
        super::build_delete_position_sink_query(&target, None, &sink_columns, "dev").unwrap();
    let ast::SetExpr::Select(bare) = bare.body.as_ref() else {
        panic!("SELECT")
    };
    assert!(bare.selection.is_none());
    let Some(ast::Relation::Table(input)) = &bare.from else {
        panic!("branch target")
    };
    assert!(
        matches!(input.query_period.as_ref().and_then(|p|p.end.as_deref()), Some(Expr::Literal(lit)) if lit.kind==LiteralKind::String("dev".into()))
    );
    let where_clause = where_expr("id = 1");

    let query =
        super::build_delete_position_sink_query(&target, Some(&where_clause), &sink_columns, "dev")
            .expect("rewrite query");
    let novarocks_sql_parser::ast::SetExpr::Select(select) = query.body.as_ref() else {
        panic!("SELECT");
    };
    let Some(novarocks_sql_parser::ast::Relation::Table(table)) = &select.from else {
        panic!("target table");
    };
    let name = &table.name;
    let version = &table.query_period;
    assert_eq!(
        name.parts
            .iter()
            .map(|part| part.value.as_str())
            .collect::<Vec<_>>(),
        vec!["ice", "db", "orders"]
    );
    let version = version.as_ref().expect("branch pin");
    assert!(version.start.is_none());
    assert_eq!(
        version.range_type,
        novarocks_sql_parser::ast::QueryPeriodRangeType::Version
    );
    assert!(
        matches!(version.end.as_deref(), Some(Expr::Literal(literal)) if literal.kind == LiteralKind::String("dev".into()))
    );
}

#[test]
fn delete_position_sink_keeps_branch_bytes_and_user_predicate_positions() {
    let target = novarocks_catalog::resolver::ResolvedTableTarget {
        connector_name: novarocks_connector_types::ConnectorName::parse("iceberg").unwrap(),
        catalog: "ice".into(),
        namespace: "db".into(),
        table: "orders".into(),
    };
    let where_clause = where_expr("id = 1");
    let sink_columns = [
        column("_file", DataType::Utf8),
        column("_pos", DataType::Int64),
    ];
    let branch = "feature\\branch'quoted";
    let query =
        super::delete_position_sink_query_ast(&target, Some(&where_clause), &sink_columns, branch)
            .unwrap();
    let novarocks_sql_parser::ast::SetExpr::Select(select) = query.body.as_ref() else {
        panic!("SELECT");
    };
    assert_eq!(select.selection.as_ref(), Some(&where_clause));
    let Some(novarocks_sql_parser::ast::Relation::Table(table)) = &select.from else {
        panic!("target table");
    };
    let version = table.query_period.as_ref().expect("branch pin");
    assert!(
        matches!(version.end.as_deref(), Some(Expr::Literal(literal)) if literal.kind == LiteralKind::String(branch.into()))
    );
}

#[test]
fn delete_position_sink_retains_boolean_grouping_and_source_leaves() {
    use novarocks_sql_parser::ast::{self, Visit};
    #[derive(Default)]
    struct Leaves(Vec<Expr>);
    impl ast::Visit for Leaves {
        fn visit_expr(&mut self, expression: &Expr) {
            if matches!(expression, Expr::Identifier(_) | Expr::Literal(_)) {
                self.0.push(expression.clone());
            }
            ast::walk_expr(self, expression);
        }
    }
    let target = novarocks_catalog::resolver::ResolvedTableTarget {
        connector_name: novarocks_connector_types::ConnectorName::parse("iceberg").unwrap(),
        catalog: "ice".into(),
        namespace: "db".into(),
        table: "orders".into(),
    };
    let columns = [
        column("_file", DataType::Utf8),
        column("_pos", DataType::Int64),
    ];
    for operator in ["OR", "AND"] {
        for count in [4, 8] {
            let input = (1..=count)
                .map(|value| format!("id = {value}"))
                .collect::<Vec<_>>()
                .join(&format!(" {operator} "));
            let original = where_expr(&input);
            let query =
                super::build_delete_position_sink_query(&target, Some(&original), &columns, "main")
                    .unwrap();
            let ast::SetExpr::Select(select) = query.body.as_ref() else {
                panic!("DELETE selection query");
            };
            let actual = select.selection.as_ref().unwrap();
            let Expr::Logical(original_logical) = &original else {
                panic!("original logical chain");
            };
            let Expr::Logical(actual_logical) = actual else {
                panic!("generated logical chain");
            };
            assert_eq!(actual_logical.operator, original_logical.operator);
            assert_eq!(actual_logical.terms.len(), count);
            for (actual_term, original_term) in
                actual_logical.terms.iter().zip(&original_logical.terms)
            {
                assert_eq!(actual_term, original_term, "{input}");
                assert_eq!(actual_term.span(), original_term.span(), "{input}");
            }
            assert_eq!(actual, &original, "{input}");
            let mut original_leaves = Leaves::default();
            let mut actual_leaves = Leaves::default();
            original_leaves.visit_expr(&original);
            actual_leaves.visit_expr(actual);
            assert_eq!(actual_leaves.0, original_leaves.0, "{input}");
        }
    }
    let predicate = where_expr(
        "id <= 18000 OR (id > 20000 AND id <= 38000) \
         OR (id > 40000 AND id <= 58000) OR (id > 60000 AND id <= 78000)",
    );
    let query =
        super::build_delete_position_sink_query(&target, Some(&predicate), &columns, "main")
            .unwrap();
    let ast::SetExpr::Select(select) = query.body.as_ref() else {
        panic!("DELETE selection query");
    };
    let actual = select.selection.as_ref().unwrap();
    assert_eq!(actual, &predicate);
    let Expr::Logical(logical) = actual else {
        panic!("original OR chain");
    };
    assert_eq!(logical.operator, ast::LogicalOperator::Or);
    assert_eq!(logical.terms.len(), 4);
    for term in &logical.terms[1..] {
        let Expr::Logical(group) = term else {
            panic!("original grouped AND");
        };
        assert_eq!(group.operator, ast::LogicalOperator::And);
        assert_eq!(group.terms.len(), 2);
    }
}

#[tokio::test]
async fn delete_probe_and_position_sink_reuse_the_original_owner_groups() {
    use novarocks_access_control_testkit::TestUserGroups;
    use novarocks_query::preparation::access_checks::complete_view_owners;
    use novarocks_query::preparation::testing::test_request_context;
    use novarocks_sql::compiler::{
        CatalogRelationFact, RootDistributionRequirement, SqlCompileIntent,
        SqlDmlCatalogPreparation, SqlSessionContext,
    };
    use novarocks_sql::planning::catalog::{
        SqlViewColumn, SqlViewDefinition, SqlViewDialect, SqlViewOrigin,
    };
    use std::sync::Arc;
    let target = novarocks_catalog::resolver::ResolvedTableTarget {
        connector_name: novarocks_connector_types::ConnectorName::parse("iceberg").unwrap(),
        catalog: "ice".into(),
        namespace: "db".into(),
        table: "orders".into(),
    };
    let request = test_request_context(Some("ice"), "db");
    let predicate = where_expr("id IN (SELECT id FROM allowed)");
    let probe =
        super::super::absorption::predicate_query(&target, Some(predicate.clone())).unwrap();
    let sink = super::build_delete_position_sink_query(
        &target,
        Some(&predicate),
        &[
            column("_file", DataType::Utf8),
            column("_pos", DataType::Int64),
        ],
        "main",
    )
    .unwrap();
    let groups = TestUserGroups::default();
    groups
        .groups
        .lock()
        .unwrap()
        .insert("etl".into(), Ok(vec!["loaders".into()]));
    let stop = novarocks_resource_api::stop::StopSource::new();
    for query in [probe, sink] {
        let execution = request.execution().clone();
        let preparation = SqlDmlCatalogPreparation::try_new_for_intent(
            execution.sql_statement_input(Box::new(query), false),
            SqlSessionContext {
                sql_semantics: execution.sql_semantics().clone(),
                current_catalog: Some("ice".into()),
                current_database: "db".into(),
                optimizer_settings: execution.optimizer_settings().clone(),
            },
            novarocks_query::preparation::planning::sql_compile_control_from_execution(&execution),
            SqlCompileIntent::IcebergWrite {
                root_distribution: RootDistributionRequirement::Any,
            },
        )
        .unwrap();
        let need = preparation
            .needs()
            .iter()
            .find(|need| need.relation().table == "allowed")
            .unwrap();
        let definition = Arc::new(SqlViewDefinition {
            materialized: false,
            execution_mode: novarocks_connector_types::ViewExecutionMode::Definer {
                owner: "etl".into(),
            },
            identity: need.relation().clone(),
            origin: SqlViewOrigin::Iceberg {
                uuid: [7; 16],
                version_id: 1,
            },
            dialect: SqlViewDialect::Trino,
            version: "v1".into(),
            raw_sql: "SELECT 1 AS id".into(),
            default_catalog: "ice".into(),
            default_database: "db".into(),
            columns: Arc::from([SqlViewColumn {
                name: "id".into(),
                value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int32, false),
            }]),
        });
        let mut facts = [CatalogRelationFact::view(need, definition).unwrap()];
        complete_view_owners(&mut facts, execution.view_owners(), &groups, &stop.view())
            .await
            .unwrap();
        assert_eq!(facts[0].view_owner().unwrap().groups(), ["loaders"]);
        groups.groups.lock().unwrap().clear();
    }
    assert_eq!(*groups.calls.lock().unwrap(), ["etl"]);
}
