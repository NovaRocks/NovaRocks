// SPDX-License-Identifier: Apache-2.0

//! The P09 statement gate uses the grammar coverage author's original samples.

use novarocks_query::{
    session_error::QueryServiceError,
    sql::{
        property_evaluation::table,
        trino_admission::{
            TrinoQueryAction, TrinoSessionAction, TrinoStatementAction, TrinoStatementPreparation,
            admit_trino_statement, admit_trino_statement_in_namespace,
        },
        trino_table_command,
    },
    view::ViewCommand,
};
use novarocks_sql::compiler::SqlCompileControl;
use novarocks_sql_parser::{ast::TrinoStatement, parser::parse_statement};

const COVERAGE: &str = include_str!("../../../../sql/parser/tests/it/grammar-coverage.tsv");
const UNSUPPORTED: &str = "sql.admit.unsupported_statement";
const UNSUPPORTED_CREATE_FORM: &str = "sql.admit.create_table_unsupported_form";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Owner {
    Root,
    CreateTable,
    Ctas,
    Alter,
    View,
    CreateBranch,
    FastForwardBranch,
    ShowBranches,
    TableExecute,
}

fn statement_witnesses() -> impl Iterator<
    Item = (
        usize,
        &'static str,
        &'static str,
        &'static str,
        &'static str,
    ),
> {
    COVERAGE.lines().enumerate().filter_map(|(line, row)| {
        if row.starts_with('#') {
            return None;
        }
        let fields = row.split('\t').collect::<Vec<_>>();
        assert_eq!(fields.len(), 10, "grammar coverage line {}", line + 1);
        if fields[6] != "parsed-not-supported"
            || !matches!(
                fields[1],
                "statement"
                    | "columnDefinition"
                    | "likeClause"
                    | "explainOption"
                    | "transactionMode"
                    | "levelOfIsolation"
                    | "pathElement"
                    | "pathSpecification"
                    | "privilege"
                    | "privilegeOrRole"
                    | "entityKind"
                    | "ownedEntityKind"
                    | "grantObject"
                    | "grantor"
                    | "principal"
            )
        {
            return None;
        }
        assert!(matches!(fields[0], "alternative" | "optional"), "{row}");
        assert_eq!(fields[7], "accept", "{row}");
        assert!(!fields[5].is_empty(), "{row}");
        Some((line + 1, fields[1], fields[2], fields[4], fields[5]))
    })
}

fn expected_owner(rule: &str, alternative: &str, clause: &str) -> Owner {
    match (rule, alternative) {
        ("columnDefinition" | "likeClause", _) => Owner::CreateTable,
        ("statement", "9") if !matches!(clause, "1" | "g1.b1") => Owner::Ctas,
        ("statement", "15" | "18" | "19" | "20" | "21" | "22" | "25" | "26") => Owner::Alter,
        ("statement", "28") => Owner::TableExecute,
        ("statement", "32") => Owner::View,
        ("statement", "44") => Owner::CreateBranch,
        ("statement", "46") => Owner::FastForwardBranch,
        ("statement", "47") => Owner::ShowBranches,
        _ => Owner::Root,
    }
}

fn expected_subject(rule: &str, alternative: &str) -> &'static str {
    match rule {
        "columnDefinition" | "likeClause" => return "CREATE TABLE",
        "explainOption" => return "EXPLAIN",
        "transactionMode" | "levelOfIsolation" => return "START TRANSACTION",
        "pathElement" | "pathSpecification" => return "SET PATH",
        "privilege" => return "DENY",
        "privilegeOrRole" => return "GRANT",
        "entityKind" | "grantObject" => return "SHOW GRANTS",
        "ownedEntityKind" | "principal" => return "SET AUTHORIZATION",
        "grantor" => return "CREATE ROLE",
        "statement" => {}
        _ => panic!("missing statement oracle for {rule}"),
    }
    match alternative {
        "4" => "CREATE CATALOG AUTHORIZATION",
        "5" => "DROP CATALOG CASCADE",
        "6" => "CREATE SCHEMA AUTHORIZATION",
        "8" => "ALTER SCHEMA RENAME",
        "9" => "TABLE AS",
        "10" => "CREATE OR REPLACE TABLE",
        "15" => "COMMENT ON TABLE",
        "16" => "COMMENT ON VIEW",
        "18" => "COMMENT ON COLUMN",
        "19" => "ALTER TABLE RENAME TO",
        "20" => "ADD COLUMN",
        "21" => "RENAME COLUMN",
        "22" => "DROP COLUMN",
        "23" => "ALTER COLUMN SET DEFAULT",
        "24" => "ALTER COLUMN DROP DEFAULT",
        "25" => "SET DATA TYPE",
        "26" => "DROP NOT NULL",
        "29" => "SET AUTHORIZATION",
        "31" => "MATERIALIZED VIEW",
        "32" => "CREATE VIEW",
        "39" => "ALTER VIEW RENAME",
        "40" => "REFRESH VIEW",
        "42" => "CREATE FUNCTION",
        "43" => "DROP FUNCTION",
        "44" => "CREATE BRANCH FROM",
        "46" => "FAST FORWARD BRANCH",
        "47" => "SHOW BRANCHES",
        "48" => "CREATE ROLE",
        "49" => "DROP ROLE",
        "50" | "51" => "GRANT",
        "52" | "53" => "REVOKE",
        "54" => "DENY",
        "55" => "SET ROLE",
        "56" => "SHOW GRANTS",
        "60" => "SHOW CREATE SCHEMA",
        "62" => "SHOW CREATE MATERIALIZED VIEW",
        "63" => "SHOW CREATE FUNCTION",
        "69" => "SHOW STATS FOR",
        "70" => "SHOW ROLES",
        "71" => "SHOW ROLE GRANTS",
        "80" => "START TRANSACTION",
        "90" => "SET PATH",
        _ => panic!("missing statement oracle for alternative {alternative}"),
    }
}

fn assert_refusal(line: usize, source: &str, owner: Owner, subject: &str) {
    use TrinoStatementAction::Prepare;
    use TrinoStatementPreparation as Prep;

    let statement = parse_statement(source)
        .unwrap_or_else(|error| panic!("coverage line {line} did not parse: {error}\n{source}"));
    let actual = admit_trino_statement(source, statement);
    let control = SqlCompileControl::unbounded();
    let result: Result<(), QueryServiceError> = match (owner, actual) {
        (Owner::Root, result) => result.map(drop),
        (Owner::CreateTable, Ok(Prepare(Prep::CreateTable(node)))) => {
            table::validate_trino_create_table(source, &node, &control)
        }
        (Owner::Ctas, Ok(Prepare(Prep::CreateTableAsSelect(node)))) => {
            table::validate_trino_ctas(source, &node, &control)
        }
        (Owner::View, Ok(Prepare(Prep::CreateView(node)))) => {
            ViewCommand::trino_create(source, &node, "alice".into()).map(drop)
        }
        (Owner::Alter, Ok(Prepare(Prep::RenameTable(node)))) => {
            trino_table_command::lower_trino_rename_table(source, &node).map(drop)
        }
        (Owner::Alter, Ok(Prepare(Prep::AddColumn(node)))) => {
            trino_table_command::lower_trino_add_column(
                source,
                &node,
                &novarocks_sql::compiler::SqlCompileControl::unbounded(),
            )
            .map(drop)
        }
        (Owner::Alter, Ok(Prepare(Prep::RenameColumn(node)))) => {
            trino_table_command::lower_trino_rename_column(source, &node).map(drop)
        }
        (Owner::Alter, Ok(Prepare(Prep::DropColumn(node)))) => {
            trino_table_command::lower_trino_drop_column(source, &node).map(drop)
        }
        (Owner::Alter, Ok(Prepare(Prep::SetColumnType(node)))) => {
            trino_table_command::lower_trino_set_column_type(
                source,
                &node,
                &novarocks_sql::compiler::SqlCompileControl::unbounded(),
            )
            .map(drop)
        }
        (Owner::Alter, Ok(Prepare(Prep::DropNotNullConstraint(node)))) => {
            trino_table_command::lower_trino_drop_not_null(source, &node).map(drop)
        }
        (Owner::Alter, Ok(Prepare(Prep::CommentTable(node) | Prep::CommentColumn(node)))) => {
            trino_table_command::lower_trino_table_comment(source, &node).map(drop)
        }
        (Owner::CreateBranch, Ok(Prepare(Prep::CreateBranch(node)))) => {
            trino_table_command::validate_trino_create_branch(source, &node)
        }
        (Owner::FastForwardBranch, Ok(Prepare(Prep::FastForwardBranch(node)))) => {
            trino_table_command::lower_trino_fast_forward_branch(source, &node).map(drop)
        }
        (Owner::ShowBranches, Ok(Prepare(Prep::ShowBranches(node)))) => {
            trino_table_command::lower_trino_show_branches(source, &node).map(drop)
        }
        (_, other) => panic!("coverage line {line} {owner:?} reached {other:?}: {source}"),
    };
    let error = match result {
        Err(error) => error,
        Ok(()) => panic!("coverage line {line} unexpectedly accepted: {source}"),
    };
    let user = error.user_error().unwrap_or_else(|| {
        panic!("coverage line {line} lost the typed refusal: {source}\n{error:?}")
    });
    let expected = match owner {
        Owner::CreateTable | Owner::Ctas => UNSUPPORTED_CREATE_FORM,
        _ => UNSUPPORTED,
    };
    assert_eq!(
        user.code().as_str(),
        expected,
        "coverage line {line}: {source}"
    );
    assert!(
        user.message().to_ascii_uppercase().contains(subject),
        "coverage line {line} expected a refusal naming {subject}: {source}\n{error:?}"
    );
    assert!(
        user.location().is_some(),
        "coverage line {line} lost the source location: {source}"
    );
}

#[test]
fn show_admission_preserves_the_supported_grammar_witnesses() {
    for line in COVERAGE.lines() {
        let fields = line.split('\t').collect::<Vec<_>>();
        if fields.len() != 10
            || fields[1] != "statement"
            || fields[6] != "supported"
            || !matches!(
                fields[2],
                "64" | "65" | "66" | "67" | "72" | "73" | "74" | "75"
            )
        {
            continue;
        }
        let sql = fields[5];
        let statement = parse_statement(sql).unwrap_or_else(|error| panic!("{sql}: {error}"));
        assert!(
            matches!(
                admit_trino_statement(sql, statement),
                Ok(TrinoStatementAction::Query(TrinoQueryAction::Show(_)))
            ),
            "{sql}"
        );
    }
}

#[test]
fn each_pure_parsed_only_statement_witness_has_its_typed_gate() {
    let mut exercised = 0;
    for (line, rule, alternative, clause, source) in statement_witnesses() {
        let owner = expected_owner(rule, alternative, clause);
        // These cases are named in a separate test with the exact admitted
        // AST family. Their actual connector-based refusal remains outstanding.
        if owner == Owner::TableExecute {
            continue;
        }
        assert_refusal(line, source, owner, expected_subject(rule, alternative));
        exercised += 1;
    }
    assert_eq!(
        exercised, 173,
        "reconcile the statement gate with the grammar ledger"
    );
}

#[test]
fn materialized_view_ddl_admission_preserves_the_supported_grammar_witnesses() {
    use TrinoStatementAction::Prepare;
    use TrinoStatementPreparation as Prep;

    let (mut comments, mut creates, mut renames) = (0, 0, 0);
    for line in COVERAGE.lines() {
        let fields = line.split('\t').collect::<Vec<_>>();
        if fields.len() != 10
            || fields[1] != "statement"
            || fields[6] != "supported"
            || !matches!(fields[2], "17" | "31" | "35")
        {
            continue;
        }
        let sql = fields[5];
        let statement = parse_statement(sql).unwrap_or_else(|error| panic!("{sql}: {error}"));
        let action = admit_trino_statement_in_namespace(sql, statement, Some("lake"), Some("ns"));
        match (fields[2], action) {
            ("17", Ok(Prepare(Prep::CommentMaterializedView(node)))) => {
                let expected = (!sql.ends_with("IS NULL")).then_some("note");
                assert_eq!(node.comment.as_deref(), expected, "{sql}");
                comments += 1;
            }
            (
                "31",
                Ok(Prepare(Prep::CreateMaterializedView {
                    statement: node,
                    policy,
                })),
            ) => {
                use novarocks_sql_parser::ast::MaterializedViewWhenStale;
                assert_eq!(
                    policy.grace_period.map(|duration| duration.as_secs()),
                    sql.contains(" GRACE PERIOD ").then_some(86_400),
                    "{sql}"
                );
                assert_eq!(
                    policy.when_stale,
                    if sql.contains(" WHEN STALE FAIL ") {
                        MaterializedViewWhenStale::Fail
                    } else {
                        MaterializedViewWhenStale::Inline
                    },
                    "{sql}"
                );
                assert_eq!(node.replace, sql.starts_with("CREATE OR REPLACE "), "{sql}");
                assert_eq!(node.not_exists, sql.contains(" IF NOT EXISTS "), "{sql}");
                assert_eq!(
                    node.comment.as_deref(),
                    sql.contains(" COMMENT ").then_some("note"),
                    "{sql}"
                );
                creates += 1;
            }
            ("35", Ok(Prepare(Prep::RenameMaterializedView(node)))) => {
                assert!(node.exists, "{sql}");
                assert_eq!(node.source.parts[0].value, "m", "{sql}");
                assert_eq!(node.target.parts[0].value, "n", "{sql}");
                renames += 1;
            }
            (_, actual) => panic!("{sql}: {actual:?}"),
        }
    }
    assert_eq!((comments, creates, renames), (3, 15, 3));
}

#[test]
fn view_ownership_transfer_admission_keeps_the_original_principal() {
    use TrinoStatementAction::Prepare;
    use TrinoStatementPreparation as Prep;

    for principal in ["USER Reader", "ROLE Reader"] {
        let sql = format!("ALTER VIEW a.b SET AUTHORIZATION {principal}");
        let Ok(Prepare(Prep::SetViewAuthorization(view))) =
            admit_trino_statement(&sql, parse_statement(&sql).unwrap())
        else {
            panic!("{sql}");
        };
        let sql = format!("ALTER MATERIALIZED VIEW a.b SET AUTHORIZATION {principal}");
        let Ok(Prepare(Prep::SetMaterializedViewAuthorization(materialized))) =
            admit_trino_statement(&sql, parse_statement(&sql).unwrap())
        else {
            panic!("{sql}");
        };
        assert_eq!(materialized.principal.kind, view.principal.kind);
        assert_eq!(materialized.principal.name.value, "Reader");
    }
}

#[test]
fn mv_execute_witnesses_preserve_arguments_and_predicate_until_binding() {
    let mut count = 0;
    for row in COVERAGE
        .lines()
        .filter(|row| row.contains("\tstatement\t37\t"))
    {
        let fields: Vec<_> = row.split('\t').collect();
        assert_eq!(fields[6], "supported");
        let source = fields[5];
        let TrinoStatementAction::Prepare(TrinoStatementPreparation::MaterializedViewExecute(node)) =
            admit_trino_statement(source, parse_statement(source).unwrap()).unwrap()
        else {
            panic!("{row}")
        };
        assert_eq!(node.procedure_name.value, "p");
        assert_eq!(node.arguments.len(), 2);
        let predicate = node.selection.as_ref().unwrap().span();
        assert_eq!(&source[predicate.start()..predicate.end()], "id > 0");
        count += 1;
    }
    assert_eq!(count, 9);
}

#[test]
fn connector_required_witnesses_preserve_the_original_execute_predicate() {
    let mut required = Vec::new();
    for (line, rule, alternative, clause, source) in statement_witnesses() {
        if expected_owner(rule, alternative, clause) != Owner::TableExecute {
            continue;
        }
        required.push(line);
        let statement = parse_statement(source).unwrap();
        let TrinoStatementAction::Prepare(TrinoStatementPreparation::TableExecute(node)) =
            admit_trino_statement(source, statement).unwrap()
        else {
            panic!("coverage line {line} must retain the TABLE EXECUTE connector requirement");
        };
        assert_eq!(node.procedure_name.value, "optimize_manifests");
        let predicate = node.selection.as_ref().unwrap().span();
        assert_eq!(&source[predicate.start()..predicate.end()], "id > 0");
    }
    assert_eq!(required, [80, 1889]);
}

#[test]
fn uncertain_create_target_precedes_shape_validation() {
    use TrinoStatementAction::Prepare;
    use TrinoStatementPreparation as Prep;

    let source = "CREATE TABLE IF NOT EXISTS lake.ns.t (LIKE lake.ns.source INCLUDING PROPERTIES)";
    assert!(matches!(
        admit_trino_statement(source, parse_statement(source).unwrap()).unwrap(),
        Prepare(Prep::CreateTable(node)) if node.save_mode == novarocks_sql_parser::ast::StatementSaveMode::Ignore
    ));
    let source = "CREATE TABLE IF NOT EXISTS lake.ns.t (renamed) AS SELECT 1 WITH NO DATA";
    assert!(matches!(
        admit_trino_statement(source, parse_statement(source).unwrap()).unwrap(),
        Prepare(Prep::CreateTableAsSelect(node)) if node.save_mode == novarocks_sql_parser::ast::StatementSaveMode::Ignore
    ));
}

#[test]
fn commit_and_rollback_have_their_distinct_transaction_result() {
    for source in ["COMMIT", "COMMIT WORK", "ROLLBACK", "ROLLBACK WORK"] {
        let node = parse_statement(source).unwrap();
        assert!(matches!(
            node,
            TrinoStatement::Commit(_) | TrinoStatement::Rollback(_)
        ));
        let error = admit_trino_statement(source, node).unwrap_err();
        assert_eq!(
            error.user_error().unwrap().code().as_str(),
            "sql.admit.not_in_transaction"
        );
    }
}

#[test]
fn explain_uses_the_first_type_and_format_before_checking_the_subject() {
    for options in [
        "TYPE VALIDATE",
        "TYPE VALIDATE, TYPE IO, FORMAT TEXT",
        "FORMAT JSON, TYPE VALIDATE",
        "FORMAT GRAPHVIZ, TYPE VALIDATE, TYPE DISTRIBUTED",
    ] {
        let sql = format!("EXPLAIN ({options}) SELECT 1");
        assert!(
            matches!(
                admit_trino_statement(&sql, parse_statement(&sql).unwrap()),
                Ok(TrinoStatementAction::Query(TrinoQueryAction::Validate(_)))
            ),
            "{sql}"
        );
        let sql = format!("EXPLAIN ({options}) INSERT INTO dst (k) VALUES (1)");
        assert!(
            matches!(
                admit_trino_statement(&sql, parse_statement(&sql).unwrap()),
                Ok(TrinoStatementAction::Prepare(TrinoStatementPreparation::ValidateInsert(node)))
                    if node.columns.as_ref().unwrap()[0].value == "k"
            ),
            "{sql}"
        );
    }

    for options in [
        "TYPE DISTRIBUTED, TYPE VALIDATE",
        "FORMAT TEXT, FORMAT JSON",
        "TYPE LOGICAL, TYPE IO",
    ] {
        let sql = format!("EXPLAIN ({options}) SELECT 1");
        assert!(
            matches!(
                admit_trino_statement(&sql, parse_statement(&sql).unwrap()),
                Ok(TrinoStatementAction::Query(TrinoQueryAction::Explain(_)))
            ),
            "{sql}"
        );
    }
    for options in [
        "TYPE IO, TYPE VALIDATE",
        "TYPE IO, FORMAT TEXT",
        "FORMAT JSON, TYPE IO, FORMAT GRAPHVIZ",
    ] {
        let query = format!("EXPLAIN ({options}) SELECT 1");
        assert!(matches!(
            admit_trino_statement(&query, parse_statement(&query).unwrap()),
            Ok(TrinoStatementAction::Query(TrinoQueryAction::Io(_)))
        ));
        let insert = format!("EXPLAIN ({options}) INSERT INTO t VALUES 1");
        assert!(matches!(
            admit_trino_statement(&insert, parse_statement(&insert).unwrap()),
            Ok(TrinoStatementAction::Prepare(
                TrinoStatementPreparation::IoInsert(_)
            ))
        ));
    }
    for (options, deprecated) in [
        ("FORMAT JSON, FORMAT TEXT", false),
        ("TYPE LOGICAL, TYPE IO, FORMAT JSON", true),
        ("TYPE DISTRIBUTED, TYPE LOGICAL, FORMAT JSON", false),
    ] {
        let sql = format!("EXPLAIN ({options}) SELECT 1");
        assert!(
            matches!(admit_trino_statement(&sql,parse_statement(&sql).unwrap()),
            Ok(TrinoStatementAction::Query(TrinoQueryAction::DistributedJson{logical,..})) if logical==deprecated),
            "{sql}"
        );
    }
    for (sql, refused) in [
        (
            "EXPLAIN (TYPE IO, FORMAT GRAPHVIZ) SELECT 1",
            "FORMAT GRAPHVIZ",
        ),
        ("EXPLAIN (TYPE IO) DELETE FROM t", "DELETE"),
        (
            "EXPLAIN (FORMAT JSON, FORMAT TEXT) INSERT INTO t VALUES 1",
            "INSERT",
        ),
        (
            "EXPLAIN (FORMAT GRAPHVIZ, FORMAT TEXT) SHOW TABLES",
            "FORMAT GRAPHVIZ",
        ),
        (
            "EXPLAIN (FORMAT TEXT, FORMAT JSON) SHOW TABLES",
            "SHOW TABLES",
        ),
        ("EXPLAIN (TYPE VALIDATE) DELETE FROM t", "DELETE"),
        (
            "EXPLAIN (TYPE VALIDATE) REFRESH MATERIALIZED VIEW mv",
            "REFRESH",
        ),
        ("EXPLAIN INSERT INTO t VALUES (1)", "INSERT"),
        ("EXPLAIN (TYPE LOGICAL) EXECUTE p", "EXECUTE"),
    ] {
        let error = admit_trino_statement(sql, parse_statement(sql).unwrap()).unwrap_err();
        let user = error.user_error().unwrap();
        assert_eq!(user.code().as_str(), UNSUPPORTED, "{sql}");
        assert_eq!(
            user.location().unwrap().column() as usize,
            sql.find(refused).unwrap() + 1,
            "{sql}"
        );
    }
}

#[test]
fn explain_analyze_delete_does_not_admit_a_write() {
    let sql = "EXPLAIN ANALYZE DELETE FROM lake.db.t WHERE part = 1";
    let statement = parse_statement(sql).unwrap();
    assert!(matches!(statement, TrinoStatement::ExplainAnalyze(_)));
    let error = admit_trino_statement(sql, statement).unwrap_err();
    let user = error.user_error().unwrap();
    assert_eq!(user.code().as_str(), UNSUPPORTED);
    assert_eq!(
        user.message(),
        "EXPLAIN ANALYZE for this statement is not supported"
    );
    assert_eq!(
        user.location().unwrap().column() as usize,
        sql.find("DELETE").unwrap() + 1
    );
}

#[test]
fn explain_delete_execute_immediate_preserves_body_parameter_positions() {
    use std::sync::Arc;

    use novarocks_query::{
        session_value::PreparedStatementSnapshot,
        sql::trino_admission::admit_trino_statement_request,
    };

    let sql: Arc<str> =
        "EXECUTE IMMEDIATE 'EXPLAIN DELETE FROM lake.db.t WHERE part > ?' USING 10".into();
    let statement = parse_statement(&sql).unwrap();
    let admitted =
        admit_trino_statement_request(sql, statement, &PreparedStatementSnapshot::default())
            .unwrap();
    let parameters = admitted.parameters.unwrap();
    let [position] = parameters.positions() else {
        panic!("EXPLAIN DELETE must retain the original positional parameter");
    };
    assert_eq!(
        &admitted.source.sql()[position.start()..position.end()],
        "?"
    );
    assert!(matches!(
        admitted.action,
        TrinoStatementAction::Prepare(TrinoStatementPreparation::ExplainDelete(node))
            if node.predicate.is_some()
    ));
}

#[test]
fn parsed_only_statements_and_transactions_return_distinct_typed_errors() {
    for (sql, subject) in [
        ("CREATE ROLE reader", "CREATE ROLE"),
        ("PREPARE q FROM SELECT 1", "PREPARE"),
        ("EXECUTE q", "EXECUTE"),
        ("SET PATH a.b", "SET PATH"),
        ("START TRANSACTION READ ONLY", "START TRANSACTION"),
        ("SHOW STATS FOR (SELECT 1)", "SHOW STATS FOR a query"),
    ] {
        let error = admit_trino_statement(sql, parse_statement(sql).unwrap()).unwrap_err();
        let user = error.user_error().unwrap();
        assert_eq!(user.code().as_str(), UNSUPPORTED, "{sql}");
        assert_eq!(
            user.message(),
            format!("{subject} is not supported"),
            "{sql}"
        );
        assert_eq!(user.location().unwrap().column(), 1);
    }
    for sql in ["COMMIT", "COMMIT WORK", "ROLLBACK", "ROLLBACK WORK"] {
        let error = admit_trino_statement(sql, parse_statement(sql).unwrap()).unwrap_err();
        let user = error.user_error().unwrap();
        assert_eq!(user.code().as_str(), "sql.admit.not_in_transaction");
        assert!(user.location().is_none());
    }
}

#[test]
fn session_authorization_preserves_targets_and_keeps_properties_distinct() {
    use TrinoSessionAction::*;
    let session = |sql: &str| {
        let Ok(TrinoStatementAction::Session(action)) =
            admit_trino_statement(sql, parse_statement(sql).unwrap())
        else {
            panic!("expected a session command for {sql}");
        };
        action
    };
    for (input, expected) in [
        ("RePort", "RePort"),
        (r#""Example User""#, "Example User"),
        ("'Example User'", "Example User"),
        ("DEFAULT", "DEFAULT"),
        ("''", ""),
        ("U&'rep!006Frter' UESCAPE '!'", "reporter"),
    ] {
        let action = session(&format!("SET SESSION AUTHORIZATION {input}"));
        assert!(matches!(action, SetAuthorization(name) if name == expected));
    }
    assert!(matches!(
        session("RESET SESSION AUTHORIZATION"),
        ResetAuthorization
    ));
    assert!(matches!(
        session("SET SESSION authorization = 'x'"),
        Set { .. }
    ));
    assert!(matches!(
        session("RESET SESSION authorization.x"),
        Reset { .. }
    ));
}
