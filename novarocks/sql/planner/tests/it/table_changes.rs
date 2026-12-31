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
use novarocks_catalog_types::naming::TableIdentity;
use novarocks_catalog_types::schema::ColumnDef;
use novarocks_connector_types::{ConnectorName, LocalConnectorBinding};
use novarocks_scalar_types::FunctionValueType;
use novarocks_sql::column_value_type::ColumnValueType;
use novarocks_sql::{
    analyze_error::AnalyzeErrorKind,
    binding::SqlTableBindingAllocator,
    compiler::{
        CatalogQualification, CatalogQualifications, SqlCompileControl, SqlCompileError,
        SqlCompileProgress, SqlCompileProgressError, SqlCompiler, SqlFactBatch, SqlNeedBatch,
        TableChangesFact, TableChangesSelectors,
    },
    sql_mode::{SqlSemanticSettings, StatementSessionEnvironment},
};

pub(super) fn qualifications(connector: &str) -> CatalogQualifications {
    let connector = ConnectorName::parse(connector).unwrap();
    let descriptor =
        LocalConnectorBinding::try_new(connector.clone(), "ice", [17; 16], "fixture-selection")
            .unwrap();
    let binding = descriptor.binding_key().clone();
    let mut qualified = CatalogQualifications::default();
    qualified
        .record(
            binding.catalog_name.clone(),
            CatalogQualification::Ready { connector, binding },
        )
        .unwrap();
    qualified
}

fn source_session() -> novarocks_sql::compiler::SqlSessionContext {
    let semantics = SqlSemanticSettings::default().with_statement_session(Some(
        StatementSessionEnvironment::new(
            novarocks_connector_types::ConnectorIdentity::new("reader", vec![]).unwrap(),
            Some("ice".into()),
            Some("fixture".into()),
        ),
    ));
    let mut session = super::fixtures::session(semantics, true);
    session.current_catalog = Some("ice".into());
    session
}

fn start(
    sql: &str,
    connector: &str,
    control: &SqlCompileControl,
) -> Result<SqlCompileProgress, SqlCompileProgressError> {
    let session = source_session();
    let request = super::fixtures::table_free_request(
        crate::fixtures::without_builtins(),
        sql,
        session,
        control,
    )
    .with_catalog_qualifications(qualifications(connector));
    SqlCompiler::start(request.try_into_completion()?, control)
}

fn write_source(
    sql: &str,
) -> Result<novarocks_sql::compiler::SqlDmlAnalysisProgress, SqlCompileError> {
    use novarocks_sql::compiler::{
        RootDistributionRequirement, SqlCompileIntent, SqlDmlCatalogPreparation, SqlStatementInput,
    };
    let installation = crate::fixtures::without_builtins();
    let session = source_session();
    SqlDmlCatalogPreparation::try_new_for_intent_with_qualifications(
        SqlStatementInput::parsed_query(novarocks_sql_testkit::parse_query(sql)),
        session,
        SqlCompileControl::unbounded(),
        SqlCompileIntent::IcebergWrite {
            root_distribution: RootDistributionRequirement::Any,
        },
        qualifications("iceberg"),
    )?
    .begin_analysis(
        installation.metadata(),
        installation.clone(),
        novarocks_sql_testkit::sql_fixture_constant_policy(),
    )
}

fn finish_description(
    sql: &str,
    control: &SqlCompileControl,
) -> Result<SqlCompileProgress, SqlCompileProgressError> {
    let SqlCompileProgress::Incomplete(compilation) = start(sql, "iceberg", control)? else {
        panic!("table_changes must request an exact catalog description");
    };
    let SqlNeedBatch::TableChanges(needs) = compilation.needs() else {
        panic!(
            "expected only table_changes needs, received {:?}",
            compilation.needs()
        );
    };
    assert_eq!(needs.len(), 1, "one original table_changes occurrence");
    assert!(needs[0].requires_early_authorization());
    let mut bindings = SqlTableBindingAllocator::new_unique().unwrap();
    let binding = bindings.allocate().unwrap();
    let column = |name: &str, ty| {
        ColumnDef::from_value_type(name.into(), FunctionValueType::new(ty, false), None).unwrap()
    };
    let fact = TableChangesFact::new(
        &needs[0],
        &TableChangesSelectors {
            relation: TableIdentity::new("ice", "fixture", "events"),
            start_snapshot_id: 1,
            end_snapshot_id: 2,
        },
        binding,
        vec![
            column("_change_type", DataType::Utf8),
            column("_change_type", DataType::Utf8),
            column("_change_ordinal", DataType::Int32),
            column("_change_version_id", DataType::Int64),
            column(
                "_change_timestamp",
                DataType::Timestamp(arrow::datatypes::TimeUnit::Millisecond, None),
            ),
            column("order_id", DataType::Int64),
        ],
    )?;
    let access = fact.relation_access();
    assert_eq!(
        access.relation().unwrap().relation,
        TableIdentity::new("ice", "fixture", "events")
    );
    assert_eq!(access.span, needs[0].span());
    assert_eq!(
        access.relation().unwrap().columns,
        [
            "order_id",
            "_change_type",
            "_change_ordinal",
            "_change_version_id",
            "_change_timestamp"
        ]
        .map(String::from)
        .into()
    );
    SqlCompiler::finish(
        compilation,
        SqlFactBatch::TableChanges(Box::new([fact])),
        control,
    )
}

#[test]
fn table_changes_has_no_statistics_request_and_binds_duplicate_columns_by_occurrence() {
    let control = SqlCompileControl::unbounded();
    let sql = "SELECT ordinal, event_type, business_type FROM
        TABLE(system.table_changes('fixture', 'events', 1, 2)) AS e(business_type, event_type, ordinal, version_id, change_time, id)";
    let SqlCompileProgress::Incomplete(compilation) = finish_description(sql, &control).unwrap()
    else {
        panic!("expected connector read request");
    };
    let SqlNeedBatch::ConnectorReads(needs) = compilation.needs() else {
        panic!(
            "event source must never request ordinary snapshot statistics, received {:?}",
            compilation.needs()
        );
    };
    let [need] = needs.as_ref() else {
        panic!("one event source")
    };
    let mut positions = need
        .columns()
        .iter()
        .map(|col| col.relation_column_index().unwrap())
        .collect::<Vec<_>>();
    positions.sort_unstable();
    assert_eq!(positions, [0, 1, 2]);
    assert!(need.predicates().is_empty());
}

#[test]
fn table_changes_authorizes_full_endpoint_before_ordinal_projection() {
    let control = SqlCompileControl::unbounded();
    let SqlCompileProgress::Incomplete(compilation) = finish_description(
        "SELECT _change_ordinal FROM TABLE(ice.system.table_changes('fixture', 'events', 1, 2))",
        &control,
    )
    .unwrap() else {
        panic!("expected a projected read")
    };
    let SqlNeedBatch::ConnectorReads(needs) = compilation.needs() else {
        panic!("expected a projected read")
    };
    assert_eq!(needs[0].columns().len(), 1);
    assert_eq!(needs[0].columns()[0].relation_column_index(), Some(2));
}

#[test]
fn table_changes_direct_reference_to_duplicate_name_is_ambiguous() {
    let control = SqlCompileControl::unbounded();
    let result = finish_description(
        "SELECT _change_type FROM TABLE(ice.system.table_changes('fixture', 'events', 1, 2))",
        &control,
    );
    let Err(SqlCompileProgressError::Compile(SqlCompileError::Analyze(error))) = result else {
        panic!("expected ambiguity for duplicate name");
    };
    assert_eq!(error.kind(), AnalyzeErrorKind::AmbiguousName);
}

#[test]
fn table_changes_resolves_function_before_binding_its_arguments() {
    let control = SqlCompileControl::unbounded();
    let sql = "SELECT * FROM TABLE(ice.system.table_changes('fixture', 'events', 1 / 0, 2))";
    let Err(SqlCompileProgressError::Compile(SqlCompileError::Analyze(error))) =
        start(sql, "paimon", &control)
    else {
        panic!("expected FUNCTION_NOT_FOUND");
    };
    assert_eq!(error.kind(), AnalyzeErrorKind::UnknownFunction);
}

#[test]
fn table_changes_requests_one_description_per_call_and_reuses_a_cte_call() {
    let control = SqlCompileControl::unbounded();
    let sql = "WITH old_window AS (
        SELECT * FROM TABLE(ice.system.table_changes('fixture', 'events', 1, 2))
    ), new_window AS (
        SELECT * FROM TABLE(ice.system.table_changes(
            table_name => 'events', end_snapshot_id => 4,
            schema_name => CURRENT_SCHEMA, start_snapshot_id => 3))
    )
    SELECT * FROM old_window
    UNION ALL SELECT * FROM old_window
    UNION ALL SELECT * FROM new_window";
    let SqlCompileProgress::Incomplete(compilation) = start(sql, "iceberg", &control).unwrap()
    else {
        panic!("table_changes needs its original descriptions");
    };
    let SqlNeedBatch::TableChanges(needs) = compilation.needs() else {
        panic!("expected only table_changes needs");
    };
    let [older, newer] = needs.as_ref() else {
        panic!("only the two actual call sites should be prepared");
    };
    assert_ne!(older.span(), newer.span());
    assert_ne!(older.id(), newer.id());
    let novarocks_sql::compiler::SqlDmlAnalysisProgress::TableChanges(pending) =
        write_source(sql).unwrap()
    else {
        panic!("expected write descriptions")
    };
    assert_eq!(
        pending.needs().iter().map(|n| n.span()).collect::<Vec<_>>(),
        [older.span(), newer.span()]
    );
    assert!(pending.resume(Box::default()).is_err());
}

#[test]
fn table_changes_reports_typed_argument_binding_errors() {
    let control = SqlCompileControl::unbounded();
    for (arguments, expected) in [
        ("'fixture', 'events', 1", AnalyzeErrorKind::MissingArgument),
        (
            "'fixture', 'events', start_snapshot_id => 1, end_snapshot_id => 2",
            AnalyzeErrorKind::InvalidArgument,
        ),
        (
            "schema_name => 'fixture', table_name => 'events',
             start_snapshot_id => 1, start_snapshot_id => 2",
            AnalyzeErrorKind::InvalidFunctionArgument,
        ),
        (
            "schema_name => 'fixture', table_name => 'events',
             start_snapshot_id => 1, unknown => 2",
            AnalyzeErrorKind::InvalidFunctionArgument,
        ),
        (
            "'fixture', 'events', '1', 2",
            AnalyzeErrorKind::TypeMismatch,
        ),
    ] {
        let sql = format!("SELECT * FROM TABLE(ice.system.table_changes({arguments}))");
        let Err(SqlCompileProgressError::Compile(SqlCompileError::Analyze(error))) =
            start(&sql, "iceberg", &control)
        else {
            panic!("expected typed argument error: {arguments}");
        };
        assert_eq!(error.kind(), expected, "{arguments}: {error}");
        let Err(SqlCompileError::Analyze(write_error)) = write_source(&sql) else {
            panic!("expected a write argument refusal")
        };
        assert_eq!(write_error.kind(), expected);
        assert_eq!(write_error.span(), error.span());
        assert!(error.span().is_some());
    }
}

#[test]
fn table_changes_types_selectors_from_the_original_execute_bindings() {
    use novarocks_sql::compiler::{SqlCompileIntent, SqlPreparedParameters, SqlStatementInput};
    use novarocks_sql_parser::parser::{parse_expression, parse_statement};
    use std::sync::Arc;

    let sql = "SELECT * FROM TABLE(ice.system.table_changes('fixture', 'events', ?, 9))";
    let statement = parse_statement(sql).unwrap();
    let control = SqlCompileControl::unbounded();
    let run = |value: &str| {
        let parameters = SqlPreparedParameters::bind(
            &statement,
            vec![parse_expression(value).unwrap()],
            Arc::from(value),
        )
        .unwrap();
        let request = super::fixtures::plan_request(
            crate::fixtures::without_builtins(),
            SqlStatementInput::parsed_query(novarocks_sql_testkit::parse_query(sql))
                .with_prepared_parameters(Arc::new(parameters)),
            SqlCompileIntent::Query,
            super::fixtures::session(Default::default(), true),
            &control,
        )
        .with_catalog_qualifications(qualifications("iceberg"));
        SqlCompiler::start(request.try_into_completion()?, &control)
    };
    let SqlCompileProgress::Incomplete(compilation) = run("7").unwrap() else {
        panic!("bound arguments still require the original table_changes observation");
    };
    let SqlNeedBatch::TableChanges(needs) = compilation.needs() else {
        panic!("a bound BIGINT must proceed to the table_changes fact owner");
    };
    assert_eq!(
        needs[0].arguments()[2].value_type().data_type(),
        &DataType::Int64
    );
    let Err(SqlCompileProgressError::Compile(SqlCompileError::Analyze(error))) = run("'7'") else {
        panic!("a bound VARCHAR must be rejected against the BIGINT argument declaration");
    };
    assert_eq!(error.kind(), AnalyzeErrorKind::TypeMismatch);
}

/// Each of the fixture's session expressions lowers to a single string
/// constant. The BIGINT cast is left for the application interpreter.
pub(super) fn session_string(
    argument: &novarocks_sql::compiler::PreparedRequiredConstant,
) -> String {
    let pools = argument.source().constants().entries();
    assert_eq!(pools.len(), 1);
    pools
        .values()
        .next()
        .unwrap()
        .value(0)
        .unwrap()
        .try_utf8()
        .unwrap()
        .unwrap()
        .to_owned()
}

mod stored {
    use std::sync::Arc;

    use super::*;
    use novarocks_connector_types::{ConnectorIdentity, ViewExecutionMode};
    use novarocks_sql::compiler::{
        AccessRecord, AccessTarget, CatalogRelationFact, CatalogRelationNeed, CheckContext,
        CheckSubject, ConnectorReadRelationNeed, SqlLogicalExplainCatalog, SqlPlanningEnvironment,
        SqlStatementInput, TableChangesNeed,
    };

    fn owner() -> ConnectorIdentity {
        ConnectorIdentity::new("2", vec!["writers".into()]).unwrap()
    }

    fn views(needs: &[CatalogRelationNeed], delayed: bool) -> Box<[CatalogRelationFact]> {
        needs
            .iter()
            .map(|need| {
                let name = need.relation().table.as_str();
                let sql = match name {
                    "owner_read" if delayed => "SELECT x FROM bridge",
                    "reader_read" | "owner_read" | "bridge" => "SELECT x FROM changes_view",
                    "changes_view" => concat!(
                        "SELECT order_id AS x FROM TABLE(system.table_changes(",
                        "CURRENT_SCHEMA, CURRENT_CATALOG, CAST(CURRENT_USER AS BIGINT), 9))"
                    ),
                    _ => panic!("unexpected view {name}"),
                };
                let mut definition = novarocks_sql::testkit::completion::view_definition(need, sql);
                if name == "owner_read" {
                    Arc::make_mut(&mut definition).execution_mode =
                        ViewExecutionMode::Definer { owner: "2".into() };
                }
                if name == "changes_view" {
                    Arc::make_mut(&mut definition).default_database = "saved".into();
                }
                let mut fact = CatalogRelationFact::view(need, definition).unwrap();
                if name == "owner_read" {
                    fact.set_view_owner(owner());
                } else if name == "changes_view" {
                    fact = fact
                        .with_view_qualifications(qualifications("iceberg"))
                        .unwrap();
                }
                fact
            })
            .collect()
    }

    #[test]
    fn preparation_follows_the_local_view_selected_by_an_implicit_lookup() {
        let control = SqlCompileControl::unbounded();
        let sql = "SELECT x FROM v UNION ALL SELECT x FROM ice.fixture.v";
        let SqlCompileProgress::Incomplete(compilation) = start(sql, "iceberg", &control).unwrap()
        else {
            panic!("lookup")
        };
        let SqlNeedBatch::CatalogRelations(needs) = compilation.needs() else {
            panic!("lookups")
        };
        assert_eq!(needs.len(), 2);
        let facts = needs
            .iter()
            .map(|need| {
                let mut definition = novarocks_sql::testkit::completion::view_definition(
                    need,
                    "SELECT id AS x FROM TABLE(ice.system.table_changes('s', 't', 1, 3))",
                );
                if need.allows_local_view_shadow() {
                    Arc::make_mut(&mut definition).identity.catalog =
                        novarocks_catalog_types::naming::DEFAULT_CATALOG.into();
                }
                CatalogRelationFact::view(need, definition).unwrap()
            })
            .collect();
        let SqlCompileProgress::Incomplete(prepared) =
            SqlCompiler::finish(compilation, SqlFactBatch::CatalogRelations(facts), &control)
                .unwrap()
        else {
            panic!("descriptions")
        };
        let SqlNeedBatch::TableChanges(needs) = prepared.needs() else {
            panic!("descriptions")
        };
        let catalogs = needs
            .iter()
            .map(|need| need.invocation().stored_view().unwrap().catalog.as_str())
            .collect::<std::collections::BTreeSet<_>>();
        assert_eq!(
            catalogs,
            [novarocks_catalog_types::naming::DEFAULT_CATALOG, "ice"].into()
        );
    }

    fn descriptions(needs: &[TableChangesNeed], repeated: bool) -> Box<[TableChangesFact]> {
        assert_eq!(needs.len(), if repeated { 1 } else { 2 });
        if !repeated {
            assert!(needs[0].invocation() != needs[1].invocation());
        }
        let mut bindings = SqlTableBindingAllocator::new_unique().unwrap();
        let mut snapshots = Vec::new();
        let facts = needs
            .iter()
            .map(|need| {
                assert!(!need.requires_early_authorization());
                assert_eq!(
                    need.invocation().stored_view().unwrap().table,
                    "changes_view"
                );
                let [schema, table, start, _] = need.arguments() else {
                    panic!("expected change selectors")
                };
                assert_eq!(session_string(schema), "saved");
                assert_eq!(session_string(table), "ice");
                let snapshot = session_string(start).parse::<i64>().unwrap();
                let subject = if snapshot == 1 {
                    CheckSubject::Statement
                } else {
                    CheckSubject::Explicit(owner())
                };
                assert_eq!(need.invocation().subject(), &subject);
                snapshots.push(snapshot);
                let columns = [
                    "order_id",
                    if snapshot == 1 { "at_one" } else { "at_two" },
                    "_change_type",
                    "_change_version_id",
                    "_change_timestamp",
                    "_change_ordinal",
                ]
                .map(|name| {
                    ColumnDef::from_value_type(
                        name.into(),
                        FunctionValueType::new(DataType::Int64, false),
                        None,
                    )
                    .unwrap()
                });
                TableChangesFact::new(
                    need,
                    &TableChangesSelectors {
                        relation: TableIdentity::new("ice", "saved", "ice"),
                        start_snapshot_id: snapshot,
                        end_snapshot_id: 9,
                    },
                    bindings.allocate().unwrap(),
                    columns.into(),
                )
                .unwrap()
            })
            .collect();
        snapshots.sort_unstable();
        assert_eq!(snapshots, if repeated { vec![2] } else { vec![1, 2] });
        facts
    }

    fn verify_access(records: &[AccessRecord], repeated: bool) {
        let calls = records
            .iter()
            .enumerate()
            .filter(|(_, record)| matches!(&record.target, AccessTarget::Function { .. }))
            .collect::<Vec<_>>();
        assert_eq!(calls.len(), 2);
        assert_ne!(calls[0].1.span, calls[1].1.span);
        for (ordinal, (index, call)) in calls.into_iter().enumerate() {
            let delegated = repeated || ordinal == 1;
            let context = if delegated {
                CheckContext {
                    subject: CheckSubject::Explicit(owner()),
                    delegated: true,
                }
            } else {
                CheckContext::default()
            };
            assert_eq!(
                call.target,
                AccessTarget::Function {
                    catalog: "ice".into(),
                    schema: "system".into(),
                    function: "table_changes".into()
                }
            );
            let view = &records[index - 1];
            let table = &records[index + 1];
            assert_eq!(view.relation().unwrap().relation.table, "changes_view");
            assert_eq!(call.context, context);
            assert_eq!(table.context, context);
            assert_eq!(view.context, context);
            assert_eq!(call.span, view.span);
            assert_eq!(call.span, table.span);
            let read = table.relation().unwrap();
            assert_eq!(read.relation, TableIdentity::new("ice", "saved", "ice"));
            assert_eq!(
                read.columns,
                [
                    "order_id",
                    if delegated { "at_two" } else { "at_one" },
                    "_change_type",
                    "_change_version_id",
                    "_change_timestamp",
                    "_change_ordinal"
                ]
                .map(str::to_owned)
                .into()
            );
        }
    }

    fn run(delayed: bool, repeated: bool) {
        let sql = if repeated {
            "SELECT x FROM owner_read UNION ALL SELECT x FROM owner_read"
        } else {
            "SELECT x FROM reader_read UNION ALL SELECT x FROM owner_read"
        };
        let control = SqlCompileControl::unbounded();
        let semantics = SqlSemanticSettings::default().with_statement_session(Some(
            StatementSessionEnvironment::new(
                ConnectorIdentity::new("1", vec![]).unwrap(),
                Some("caller".into()),
                Some("caller_schema".into()),
            ),
        ));
        let mut session = crate::fixtures::session(semantics, true);
        session.current_catalog = Some("ice".into());
        let authors = installed![Conversion, Value, Numeric];
        let request =
            crate::fixtures::table_free_request(authors.clone(), sql, session.clone(), &control);
        let mut progress =
            SqlCompiler::start(request.try_into_completion().unwrap(), &control).unwrap();
        let access = loop {
            let SqlCompileProgress::Incomplete(compilation) = progress else {
                panic!("expected authorization")
            };
            let facts = match compilation.needs() {
                SqlNeedBatch::CatalogRelations(needs) => {
                    SqlFactBatch::CatalogRelations(views(needs, delayed))
                }
                SqlNeedBatch::TableChanges(needs) => {
                    SqlFactBatch::TableChanges(descriptions(needs, repeated))
                }
                SqlNeedBatch::RelationAccess { id, relations } => {
                    verify_access(relations, repeated);
                    // Its event scans are ordinary table scans.
                    assert!(compilation.bound_query().unwrap().reads_ordinary_table());
                    let original = relations.clone();
                    let allowed = SqlFactBatch::RelationAccess(*id);
                    let SqlCompileProgress::Incomplete(reads) =
                        SqlCompiler::finish(compilation, allowed, &control).unwrap()
                    else {
                        panic!("event scans")
                    };
                    let SqlNeedBatch::ConnectorReads(reads) = reads.needs() else {
                        panic!("connector scans")
                    };
                    let mut snapshots = reads
                        .iter()
                        .map(|read| {
                            let ConnectorReadRelationNeed::TableChanges {
                                start_snapshot_id, ..
                            } = read.relation()
                            else {
                                panic!("event source")
                            };
                            *start_snapshot_id
                        })
                        .collect::<Vec<_>>();
                    snapshots.sort_unstable();
                    assert_eq!(snapshots, if repeated { vec![2, 2] } else { vec![1, 2] });
                    break original;
                }
                other => panic!("unexpected need {other:?}"),
            };
            progress = SqlCompiler::finish(compilation, facts, &control).unwrap();
        };
        let mut logical = SqlLogicalExplainCatalog::try_new_for_input(
            SqlStatementInput::parsed_query(novarocks_sql_testkit::parse_query(sql)),
            session,
            control,
        )
        .unwrap();
        while !logical.needs().is_empty() {
            let facts = views(logical.needs(), delayed);
            logical = logical.continue_catalog(facts).unwrap();
        }
        let policy = novarocks_sql::testkit::test_constant_policy();
        let calls = logical
            .prepare_table_changes(
                Arc::new(authors.metadata().clone()),
                authors.clone(),
                policy,
            )
            .unwrap();
        logical
            .continue_table_changes(&calls, descriptions(&calls, repeated))
            .unwrap();
        let mut bound = logical
            .bind_with_table_arguments(
                &[],
                authors.metadata(),
                authors.clone(),
                policy,
                SqlPlanningEnvironment::Distributed,
                |_| panic!("no sequence arguments"),
            )
            .unwrap();
        assert_eq!(bound.take_relation_access().as_slice(), access.as_ref());
    }

    #[test]
    fn one_invoker_reached_under_two_subjects_in_one_round() {
        run(false, false);
    }

    #[test]
    fn one_invoker_reached_under_two_subjects_across_rounds() {
        run(true, false);
    }

    #[test]
    fn one_preparation_for_the_same_subject_still_checks_both_references() {
        run(false, true);
    }
}

#[test]
fn query_function_describes_each_call_and_projects_ordered_labels() {
    use novarocks_sql::compiler::{AccessTarget, ConnectorReadRelationNeed};
    let control = SqlCompileControl::unbounded();
    for name in [
        "system.query('SELECT secret')",
        "ice.system.query(query => 'SELECT secret')",
    ] {
        let sql = format!("SELECT b FROM TABLE({name}) AS q(a,b)");
        let SqlCompileProgress::Incomplete(p) = start(&sql, "mysql", &control).unwrap() else {
            panic!()
        };
        let SqlNeedBatch::TableChanges(needs) = p.needs() else {
            panic!("{:?}", p.needs())
        };
        assert_eq!(needs.len(), 1);
        let n = &needs[0];
        assert!(n.is_query());
        assert_eq!(session_string(&n.arguments()[0]), "SELECT secret");
        assert!(
            matches!(n.query_access().target,AccessTarget::Function{function,..} if function=="query")
        );
        let column = ColumnDef::from_value_type(
            "x".into(),
            FunctionValueType::new(DataType::Int32, false),
            None,
        )
        .unwrap();
        let fact = TableChangesFact::query(
            n,
            SqlTableBindingAllocator::new_unique()
                .unwrap()
                .allocate()
                .unwrap(),
            vec![column.clone(), column],
            Some("$rows".into()),
        )
        .unwrap();
        assert!(!format!("{fact:?}").contains("secret"));
        let SqlCompileProgress::Incomplete(r) =
            SqlCompiler::finish(p, SqlFactBatch::TableChanges(Box::new([fact])), &control).unwrap()
        else {
            panic!()
        };
        let SqlNeedBatch::ConnectorReads(reads) = r.needs() else {
            panic!("{:?}", r.needs())
        };
        assert!(matches!(
            reads[0].relation(),
            ConnectorReadRelationNeed::TableFunction { .. }
        ));
        assert_eq!(reads[0].columns()[0].relation_column_index(), Some(1));
    }
    for args in ["", "'a','b'", "wrong=>'a'", "query=>'a',query=>'b'", "100"] {
        assert!(
            start(
                &format!("SELECT * FROM TABLE(system.query({args}))"),
                "mysql",
                &control
            )
            .is_err(),
            "{args}"
        );
    }
}

#[test]
fn query_function_reentry_preserves_delegation_to_the_same_owner() {
    use novarocks_connector_types::{ConnectorIdentity, ViewExecutionMode};
    use novarocks_sql::compiler::CatalogRelationFact;
    let control = SqlCompileControl::unbounded();
    let sql = "SELECT x FROM direct_view UNION ALL SELECT x FROM other_view";
    let mut progress = start(sql, "mysql", &control).unwrap();
    loop {
        let SqlCompileProgress::Incomplete(p) = progress else {
            panic!("no query description")
        };
        match p.needs() {
            SqlNeedBatch::CatalogRelations(needs) => {
                let facts = needs
                    .iter()
                    .map(|need| {
                        let direct = need.relation().table == "direct_view";
                        let user = if direct { "reader" } else { "other" };
                        let sql = if direct {
                            "SELECT x FROM TABLE(system.query('SELECT 1 AS x'))"
                        } else {
                            "SELECT x FROM direct_view"
                        };
                        let mut view =
                            novarocks_sql::testkit::completion::view_definition(need, sql);
                        std::sync::Arc::make_mut(&mut view).execution_mode =
                            ViewExecutionMode::Definer { owner: user.into() };
                        let mut fact = CatalogRelationFact::view(need, view).unwrap();
                        if direct {
                            fact = fact
                                .with_view_qualifications(qualifications("mysql"))
                                .unwrap();
                        }
                        fact.set_view_owner(ConnectorIdentity::new(user, vec![]).unwrap());
                        fact
                    })
                    .collect();
                progress = SqlCompiler::finish(p, SqlFactBatch::CatalogRelations(facts), &control)
                    .unwrap();
            }
            SqlNeedBatch::TableChanges(needs) => {
                assert_eq!(needs.len(), 2);
                let direct = needs[0].query_access().context;
                let delegated = needs[1].query_access().context;
                assert_eq!(direct.subject, delegated.subject);
                assert_ne!(direct.delegated, delegated.delegated);
                // Both paths enter the same definer, but only one switches users.
                for need in needs {
                    assert_eq!(need.invocation().subject(), &direct.subject);
                }
                assert!(needs[0].invocation() != needs[1].invocation());
                return;
            }
            other => panic!("{other:?}"),
        }
    }
}
