// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::{
    cancellation::deadlines::StatementService,
    preparation::{
        property_cpu_context::PropertyCpuContext, required_constant_eval::test_constant_functions,
        test_constant_policy,
    },
    service::{operation_access::CommandAccess, preparation_plan, product_plan},
    session::StatementOutputShape,
    session_error::QueryServiceErrorKind,
    sql::{
        ProductSqlCommand, parse_single_statement,
        trino_admission::{
            TrinoStatementAction as Action, TrinoStatementPreparation as Prep,
            admit_trino_statement_in_namespace,
        },
    },
    statement_kind::StatementKind,
};
use novarocks_access_control::{
    AccessError, AccessSubject, CatalogAction, StatementAccess, TableName,
};
use novarocks_access_control_testkit::{Call, TestPolicy};
use novarocks_collection_functions::CollectionFunctions;
use novarocks_conversion_functions::ConversionFunctions;
use novarocks_query_admission::AdmissionConfig;
use novarocks_query_results::ResultWindowClass;
use novarocks_sql::compiler::SqlCompileControl;
use novarocks_string_functions::StringFunctions;
use novarocks_value_functions::ValueFunctions;
use std::sync::Arc;

fn admit(sql: &str) -> Result<Action, QueryServiceError> {
    admit_trino_statement_in_namespace(
        sql,
        parse_single_statement(sql).unwrap(),
        Some("session_lake"),
        Some("system"),
    )
}

fn with_constants<T>(evaluate: impl FnOnce(&PropertyCpuContext) -> T) -> T {
    let service =
        StatementService::new(AdmissionConfig::default(), std::task::Waker::wake).unwrap();
    service.admission.open();
    let (root, grant) = service.test_window(ResultWindowClass::Local);
    let (interpreter, functions) = test_constant_functions(&[
        &StringFunctions,
        &ConversionFunctions,
        &CollectionFunctions,
        &ValueFunctions,
    ]);
    let context = PropertyCpuContext {
        current_database: "system".into(),
        sql_semantics: Default::default(),
        interpreter: Arc::new(interpreter),
        control: SqlCompileControl::unbounded(),
        scope: root.statement.clone(),
        window: grant.retain_alias(),
        catalog: Default::default(),
        functions,
        policy: test_constant_policy(),
    };
    drop(grant);
    let result = evaluate(&context);
    assert_eq!(context.window.retained_payload_bytes(), 0);
    drop(context);
    root.statement.settle();
    service.assert_idle();
    result
}

fn command(sql: &str) -> Result<CatalogSqlCommand, QueryServiceError> {
    match admit(sql)? {
        Action::Product(product) => {
            let admission = product_plan(&product)?.admission;
            assert_eq!(admission.kind, StatementKind::RenameTable);
            assert_eq!(admission.shape, StatementOutputShape::Empty);
            let ProductSqlCommand::Catalog(command) = product else {
                panic!("expected a catalog command")
            };
            Ok(*command)
        }
        Action::Prepare(preparation) => {
            let admission = preparation_plan(&preparation)?.admission;
            assert_eq!(admission.kind, StatementKind::Call);
            assert_eq!(admission.shape, StatementOutputShape::Empty);
            let Prep::CatalogCall(call) = preparation else {
                panic!("expected a catalog procedure")
            };
            with_constants(|context| call.evaluate(sql, &mut context.constant_port()))
        }
        _ => panic!("unexpected route for {sql}"),
    }
}

// Observe the private handoff to the pinned connector before any metadata work.
fn bind(sql: &str, routine: Routine) -> Result<ConnectorProcedure, QueryServiceError> {
    let Action::Prepare(Prep::Call(call)) = admit(sql)? else {
        panic!("expected a connector procedure")
    };
    let (_, name) = system_procedure(&call.name, Some("session_lake"), None).unwrap();
    let signature = registered_procedure(name, &[routine]).unwrap();
    with_constants(|context| {
        bind_connector_procedure(
            sql,
            call,
            signature,
            &mut context.constant_port(),
            &context.control,
        )
    })
}

#[test]
fn catalog_procedure_uses_explicit_or_current_catalog() {
    let name = |sql| {
        let ast::TrinoStatement::Call(call) = parse_single_statement(sql).unwrap() else {
            panic!("expected CALL")
        };
        call.name
    };
    let execute = name("CALL db.system.execute('SELECT 1')");
    let (catalog, proc) = system_procedure(&execute, Some("other"), None).unwrap();
    assert_eq!(catalog, "db");
    assert_eq!(
        registered_procedure(proc, &[Routine::Execute]),
        Some(Routine::Execute)
    );
    let flush = name("CALL system.flush_metadata_cache()");
    assert!(system_procedure(&flush, None, None).is_none());
    let (catalog, proc) = system_procedure(&flush, Some("cur"), None).unwrap();
    assert_eq!(catalog, "cur");
    for signature in [
        Routine::FlushMetadataCache,
        Routine::ScopedFlushMetadataCache,
    ] {
        assert_eq!(registered_procedure(proc, &[signature]), Some(signature));
    }
    assert!(registered_procedure(proc, &[]).is_none());
    assert!(registered_procedure("query", &[Routine::Query]).is_none());
    for sql in [
        "CALL system.runtime.kill_query('x')",
        "CALL x.other.execute('x')",
    ] {
        assert!(system_procedure(&name(sql), Some("cur"), None).is_none());
    }
}

#[test]
fn catalog_procedure_keeps_execute_and_zero_argument_flush() {
    for sql in [
        "CALL db.system.execute('SELECT 1')",
        "CALL db.system.execute(query => 'SELECT ' || '1')",
    ] {
        let ConnectorProcedure::Execute(text) = bind(sql, Routine::Execute).unwrap() else {
            panic!("expected execute")
        };
        assert_eq!(text, "SELECT 1");
    }
    let sql = "CALL system.flush_metadata_cache()";
    for signature in [
        Routine::FlushMetadataCache,
        Routine::ScopedFlushMetadataCache,
    ] {
        assert!(matches!(
            bind(sql, signature),
            Ok(ConnectorProcedure::FlushMetadataCache)
        ));
    }
    assert!(
        bind(
            "CALL db.system.flush_metadata_cache(schema_name => 's', table_name => 't')",
            Routine::FlushMetadataCache,
        )
        .is_err()
    );
}

#[test]
fn scoped_flush_normalizes_optional_nulls_and_preserves_ordered_partition_values() {
    let flush = |args: &str| {
        bind(
            &format!("CALL db.system.flush_metadata_cache({args})"),
            Routine::ScopedFlushMetadataCache,
        )
        .unwrap()
    };
    for args in [
        "schema_name => NULL, table_name => NULL",
        "partition_values => NULL, partition_columns => ARRAY[]",
        "partition_columns => ARRAY[], partition_values => ARRAY[]",
    ] {
        assert!(matches!(
            flush(args),
            ConnectorProcedure::FlushMetadataCache
        ));
    }
    for args in [
        "table_name => 't', schema_name => 's'",
        "schema_name => 's', table_name => 't', partition_values => NULL",
        "schema_name => 's', table_name => 't', partition_columns => ARRAY[], partition_values => ARRAY[]",
    ] {
        let ConnectorProcedure::FlushTableMetadataCache { schema, table } = flush(args) else {
            panic!("expected table flush")
        };
        assert_eq!((schema.as_str(), table.as_str()), ("s", "t"));
    }
    let ConnectorProcedure::FlushPartitionMetadataCache {
        schema,
        table,
        columns,
        values,
    } = flush(
        r#"partition_values => ARRAY['007','X/Y'], table_name => 'ord' || 'ers',
           PARTITION_COLUMNS => ARRAY['p','Region'], "SCHEMA_NAME" => 'sales'"#,
    )
    else {
        panic!("expected partition flush")
    };
    assert_eq!((schema.as_str(), table.as_str()), ("sales", "orders"));
    assert_eq!(columns, ["p", "Region"]);
    assert_eq!(values, ["007", "X/Y"]);
}

#[test]
fn scoped_flush_uses_prepared_parameters_in_sql_order() {
    use crate::{
        session_value::PreparedStatementSnapshot,
        sql::trino_admission::admit_trino_statement_request_in_namespace,
    };
    let sql = "EXECUTE IMMEDIATE 'CALL system.flush_metadata_cache(\
        partition_values => ?, table_name => ?, partition_columns => ?, schema_name => ?)' \
        USING ARRAY['007'], 'orders', ARRAY['p'], 'sales'";
    let admitted = admit_trino_statement_request_in_namespace(
        sql.into(),
        parse_single_statement(sql).unwrap(),
        &PreparedStatementSnapshot::default(),
        Some("lake"),
        Some("system"),
    )
    .unwrap();
    let Action::Prepare(Prep::Call(call)) = admitted.action else {
        panic!("expected a connector procedure")
    };
    let procedure = with_constants(|context| {
        bind_connector_procedure(
            admitted.source.sql(),
            call,
            Routine::ScopedFlushMetadataCache,
            &mut context.constant_port_with_parameters(admitted.parameters.as_deref()),
            &context.control,
        )
    })
    .unwrap();
    let ConnectorProcedure::FlushPartitionMetadataCache {
        schema,
        table,
        columns,
        values,
    } = procedure
    else {
        panic!("expected partition flush")
    };
    assert_eq!((schema.as_str(), table.as_str()), ("sales", "orders"));
    assert_eq!(columns, ["p"]);
    assert_eq!(values, ["007"]);
}

#[test]
fn scoped_flush_distinguishes_invalid_names_types_combinations_and_call_failures() {
    for (args, code) in [
        ("'s', 't'", "sql.analyze.invalid_argument"),
        ("schema_name => 's', 't'", "sql.analyze.invalid_argument"),
        (
            "schema_name => 42, SCHEMA_NAME => 's'",
            "sql.analyze.invalid_argument",
        ),
        (r#""schema_name" => 's'"#, "sql.analyze.invalid_argument"),
        ("partition_columns => ARRAY[1]", "sql.analyze.type_mismatch"),
        (
            "partition_values => 'sensitive'",
            "sql.analyze.type_mismatch",
        ),
        (
            "table_name => 't'",
            "sql.admit.invalid_table_procedure_argument",
        ),
        (
            "schema_name => 's', table_name => NULL",
            "sql.admit.invalid_table_procedure_argument",
        ),
        (
            "partition_columns => ARRAY['p'], partition_values => ARRAY['007']",
            "sql.admit.invalid_table_procedure_argument",
        ),
        (
            "partition_columns => NULL, partition_values => ARRAY['007']",
            "sql.admit.procedure_call_failed",
        ),
        (
            "schema_name => 's', table_name => 't', partition_columns => ARRAY['p'], partition_values => ARRAY['007','008']",
            "sql.admit.procedure_call_failed",
        ),
        (
            "schema_name => 's', table_name => 't', partition_columns => ARRAY[NULL], partition_values => ARRAY['007']",
            "sql.admit.procedure_call_failed",
        ),
    ] {
        let sql = format!("CALL db.system.flush_metadata_cache({args})");
        let Err(error) = bind(&sql, Routine::ScopedFlushMetadataCache) else {
            panic!("unexpected flush for {args}")
        };
        assert_eq!(error.user_error().unwrap().code().as_str(), code, "{args}");
        assert!(!error.to_string().contains("sensitive"));
    }
}

#[test]
fn catalog_procedure_rejects_arguments_without_echoing_sql() {
    use crate::sql::property_evaluation::DdlPropertyConstantError;
    use novarocks_sql::compiler::RequiredConstantTarget;
    struct Refuse(Option<RequiredConstantTarget>);
    impl DdlPropertyConstantPort for Refuse {
        fn evaluate(
            &mut self,
            _: &Expr,
            target: RequiredConstantTarget,
        ) -> Result<novarocks_constant_types::ConstantValue, DdlPropertyConstantError> {
            self.0 = Some(target);
            Err(DdlPropertyConstantError::invalid_value("confidential text"))
        }
    }
    for (sql, signature, target) in [
        ("CALL db.system.execute()", Routine::Execute, None),
        ("CALL db.system.execute(a=>'x')", Routine::Execute, None),
        ("CALL db.system.execute('x','y')", Routine::Execute, None),
        (
            "CALL db.system.execute(query=>'x')",
            Routine::Execute,
            Some(RequiredConstantTarget::Varchar),
        ),
        (
            "CALL db.system.flush_metadata_cache(1)",
            Routine::FlushMetadataCache,
            None,
        ),
        (
            "CALL db.system.flush_metadata_cache(partition_values => ARRAY['x'])",
            Routine::ScopedFlushMetadataCache,
            Some(RequiredConstantTarget::ArrayVarchar),
        ),
        (
            "CALL db.system.flush_metadata_cache(schema_name => 'x', confidential => 'y')",
            Routine::ScopedFlushMetadataCache,
            None,
        ),
    ] {
        let ast::TrinoStatement::Call(call) = parse_single_statement(sql).unwrap() else {
            panic!("expected CALL")
        };
        let mut port = Refuse(None);
        let Err(error) = bind_connector_procedure(
            sql,
            call,
            signature,
            &mut port,
            &SqlCompileControl::unbounded(),
        ) else {
            panic!("unexpected successful binding")
        };
        assert_eq!(port.0, target);
        assert!(!error.to_string().contains("confidential"));
    }
}

fn object(catalog: &str, schema: &str, table: &str) -> ObjectName {
    ObjectName {
        parts: vec![catalog.into(), schema.into(), table.into()],
    }
}

#[test]
fn rename_inherits_the_source_namespace_and_preserves_the_existence_condition() {
    for (sql, catalog, schema, if_exists) in [
        (
            "ALTER TABLE IF EXISTS lake.sales.orders RENAME TO next_orders",
            "lake",
            "sales",
            true,
        ),
        (
            "ALTER TABLE sales.orders RENAME TO archive.next_orders",
            "session_lake",
            "archive",
            false,
        ),
        (
            "ALTER TABLE lake.sales.orders RENAME TO LAKE.archive.next_orders",
            "lake",
            "archive",
            false,
        ),
    ] {
        assert_eq!(
            command(sql).unwrap(),
            CatalogSqlCommand::RenameTable {
                name: object(catalog, "sales", "orders"),
                target: object(catalog, schema, "next_orders"),
                if_exists,
            }
        );
    }
    let error = admit("ALTER TABLE lake.sales.orders RENAME TO other.sales.orders").unwrap_err();
    assert_eq!(
        error.user_error().unwrap().code().as_str(),
        "sql.admit.unsupported_statement"
    );
}

#[test]
fn registration_uses_varchar_constants_and_distinct_metadata_file_and_directory_slots() {
    for sql in [
        "CALL lake.system.register_table('sales', 'orders', 's3://lake/t', 'v7.metadata.json', 's3://lake/meta')",
        "CALL LAKE.SYSTEM.REGISTER_TABLE(metadata_location => 's3://lake/meta', table_name => 'ord' || 'ers', metadata_file_name => 'v7.metadata.json', schema_name => 'sales', table_location => 's3://lake/t')",
    ] {
        assert_eq!(
            command(sql).unwrap(),
            CatalogSqlCommand::RegisterTable {
                name: object("lake", "sales", "orders"),
                table_location: "s3://lake/t".into(),
                metadata_file_name: Some("v7.metadata.json".into()),
                metadata_location: Some("s3://lake/meta".into()),
            }
        );
    }
    for sql in [
        "CALL system.register_table('sales', 'orders', 's3://lake/t')",
        "CALL register_table('sales', 'orders', 's3://lake/t', NULL, NULL)",
    ] {
        assert_eq!(
            command(sql).unwrap(),
            CatalogSqlCommand::RegisterTable {
                name: object("session_lake", "sales", "orders"),
                table_location: "s3://lake/t".into(),
                metadata_file_name: None,
                metadata_location: None,
            }
        );
    }
    assert_eq!(
        command(r#"CALL unregister_table(table_name => 'orders', "SCHEMA_NAME" => 'sales')"#)
            .unwrap(),
        CatalogSqlCommand::UnregisterTable {
            name: object("session_lake", "sales", "orders")
        }
    );
}

#[test]
fn prepared_catalog_procedure_keeps_parameters_and_the_original_sql_namespace() {
    use crate::{
        session_value::PreparedStatementSnapshot,
        sql::trino_admission::admit_trino_statement_request_in_namespace,
    };
    let sql = "EXECUTE IMMEDIATE 'CALL unregister_table(?, ?)' USING 'db', 'orders'";
    let admitted = admit_trino_statement_request_in_namespace(
        sql.into(),
        parse_single_statement(sql).unwrap(),
        &PreparedStatementSnapshot::default(),
        Some("lake"),
        Some("system"),
    )
    .unwrap();
    assert!(admitted.parameters.is_some());
    assert_eq!(
        admitted.source.sql().as_ref(),
        "CALL unregister_table(?, ?)"
    );
    let Action::Prepare(Prep::CatalogCall(call)) = admitted.action else {
        panic!("expected catalog procedure");
    };
    assert_eq!(call.catalog, "lake");
}

#[test]
fn catalog_procedure_signatures_do_not_capture_unrelated_calls() {
    for sql in [
        "CALL lake.admin.register_table()",
        "CALL lake.system.another_proc()",
    ] {
        assert!(matches!(
            admit(sql).unwrap(),
            Action::Prepare(Prep::Call(_))
        ));
    }
    for sql in [
        "CALL lake.system.register_table('s', 't')",
        "CALL lake.system.register_table('s', 't', 'p', 'f', 'd', 'extra')",
        "CALL lake.system.unregister_table('s', 't', 'extra')",
        "CALL lake.system.unregister_table('s', table_name => 't')",
        "CALL lake.system.unregister_table(schema_name => 's', SCHEMA_NAME => 's')",
        "CALL lake.system.unregister_table(table_location => 'p', table_name => 't')",
        r#"CALL lake.system.unregister_table("schema_name" => 's', table_name => 't')"#,
    ] {
        let error = admit(sql).unwrap_err();
        assert_eq!(
            error.user_error().unwrap().code().as_str(),
            "sql.analyze.invalid_argument",
            "{sql}"
        );
    }
}

#[test]
fn catalog_arguments_reject_invalid_values_and_report_the_first_expression_in_sql_order() {
    for sql in [
        "CALL register_table(NULL, 't', 'p')",
        "CALL register_table('s', '', 'p')",
        "CALL register_table('s', 't', NULL)",
        "CALL register_table('s', 't', '')",
        "CALL register_table('s', 't', 'p', ' ')",
        "CALL register_table('s', 't', 'p', 'metadata/v1.metadata.json')",
        "CALL unregister_table('', 't')",
        "CALL unregister_table('s', NULL)",
    ] {
        let error = command(sql).unwrap_err();
        assert_eq!(
            error.user_error().unwrap().code().as_str(),
            "sql.admit.invalid_table_procedure_argument",
            "{sql}"
        );
    }
    let sql = "CALL unregister_table(table_name => 42, schema_name => 13)";
    let error = command(sql).unwrap_err();
    let user = error.user_error().unwrap();
    assert_eq!(user.code().as_str(), "sql.analyze.type_mismatch");
    assert_eq!(
        user.location().unwrap().column() as usize,
        sql.find("42").unwrap() + 1
    );
}

#[tokio::test]
async fn catalog_commands_check_each_permission_on_the_effective_subject_and_target() {
    let table = || TableName::new("sales", "orders");
    let procedure = |name: &str| CatalogAction::ExecuteProcedure {
        schema: "system".into(),
        procedure: name.into(),
    };
    for (sql, actions) in [
        (
            "ALTER TABLE lake.sales.orders RENAME TO archive.moved",
            vec![CatalogAction::RenameTable {
                from: table(),
                to: TableName::new("archive", "moved"),
            }],
        ),
        (
            "CALL lake.system.register_table('sales', 'orders', 's3://lake/t')",
            vec![
                procedure("register_table"),
                CatalogAction::CreateTable(table()),
            ],
        ),
        (
            "CALL lake.system.unregister_table('sales', 'orders')",
            vec![
                procedure("unregister_table"),
                CatalogAction::DropTable(table()),
            ],
        ),
    ] {
        let command = ProductSqlCommand::Catalog(Box::new(command(sql).unwrap()));
        let subject = AccessSubject::new("alice", vec!["writers".into()]).unwrap();
        let checks = actions
            .into_iter()
            .map(|action| (subject.clone(), Call::Catalog("lake".into(), action)))
            .collect::<Vec<_>>();
        for denied in 0..=checks.len() {
            let policy = Arc::new(TestPolicy::default());
            let access = StatementAccess {
                subject: subject.clone(),
                policy: policy.clone(),
            };
            if let Some((_, rejected)) = checks.get(denied).cloned() {
                policy.decide(move |_, call| {
                    if *call == rejected {
                        Err(AccessError::Denied("denied operation".into()))
                    } else {
                        Ok(())
                    }
                });
            }
            let context = CommandAccess {
                access: &access,
                catalog: Some("unrelated"),
                database: "default",
            };
            let result = context.product(&command).await;
            if denied < checks.len() {
                assert_eq!(
                    result.unwrap_err().kind(),
                    QueryServiceErrorKind::PermissionDenied,
                    "{sql}"
                );
                assert_eq!(policy.calls(), checks[..=denied]);
            } else {
                result.unwrap();
                assert_eq!(policy.calls(), checks);
            }
        }
    }
}
