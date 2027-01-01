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
//! What a bound statement states about its relations, and what may still be
//! stated to it, before planning starts.

use std::num::NonZeroU32;
use std::sync::Arc;

use arrow::datatypes::{DataType, Field, Schema};
use novarocks_catalog_types::schema::ColumnDef;
use novarocks_connector_types::{
    ConnectorReadSelector, ConnectorTablePlanningFacts, ViewExecutionMode,
};
use novarocks_scalar_types::FunctionValueType;
use novarocks_sql::analyze_error::AnalyzeErrorKind;
use novarocks_sql::binding::{SqlTableBindingAllocator, SqlTableBindingId};
use novarocks_sql::compiler::{
    CatalogLookupTarget, CatalogRelationFact, CatalogRelationNeed, ConnectorReadFact,
    JoinDistributionType, OptimizerWorkerCount, SessionOptimizerSettings, SqlCompilation,
    SqlCompileControl, SqlCompileError, SqlCompileIntent, SqlCompileProgress,
    SqlCompileProgressError, SqlCompiler, SqlCompletedPlan, SqlFactBatch, SqlNeedBatch,
    SqlStatementInput, StatisticsFact,
};
use novarocks_sql::planning::catalog::{
    ConnectorReadTableFacts, materialize_connector_read_table, resolved_metadata_table,
};
use novarocks_sql::planning::dml::DmlStatisticsEvidence;
use novarocks_sql::system_table::{SystemTableBinding, SystemTableColumn, SystemTableDeclaration};
use novarocks_sql::testkit::completion::view_definition;
use novarocks_sql_testkit::{connector_contract, parse_query};

/// Every relation of these statements exposes the one BIGINT column `x`.
fn relation(need: &CatalogRelationNeed, binding: SqlTableBindingId) -> CatalogRelationFact {
    let name = need.relation();
    let column = ColumnDef {
        name: "x".into(),
        data_type: DataType::Int64,
        nullable: true,
        write_default: None,
        logical_type: None,
    };
    match need.target() {
        CatalogLookupTarget::SystemTable => {
            let declaration = SystemTableDeclaration {
                binding: if name.catalog == "system" {
                    SystemTableBinding::System
                } else {
                    SystemTableBinding::Catalog(name.catalog.clone())
                },
                schema: name.namespace.clone(),
                table: name.table.clone(),
                columns: [SystemTableColumn {
                    name: "x".into(),
                    hidden: false,
                    value_type: FunctionValueType::new(DataType::Int64, true),
                }]
                .into(),
                key_columns: Arc::from([0]),
            };
            CatalogRelationFact::system_table(need, Ok(Arc::new(declaration))).unwrap()
        }
        CatalogLookupTarget::IcebergMetadata { kind } => {
            let table = resolved_metadata_table(
                &name.catalog,
                &name.namespace,
                &name.table,
                kind,
                vec![column],
                Vec::new(),
                binding,
            );
            CatalogRelationFact::resolved(need, table).unwrap()
        }
        CatalogLookupTarget::Table { .. } => {
            let sql = match name.table.as_str() {
                "orders" => {
                    let table = materialize_connector_read_table(ConnectorReadTableFacts {
                        catalog: name.catalog.clone(),
                        namespace: name.namespace.clone(),
                        table: name.table.clone(),
                        columns: vec![column],
                        iceberg_row_lineage_metadata_columns: Vec::new(),
                        schema: Arc::new(Schema::new(vec![Field::new("x", DataType::Int64, true)])),
                        binding,
                        selector: ConnectorReadSelector::Current,
                        planning_facts: ConnectorTablePlanningFacts::empty(),
                    })
                    .unwrap();
                    return CatalogRelationFact::resolved(need, table.into_resolved_table())
                        .unwrap();
                }
                "orders_view" | "refused_view" => "SELECT x FROM orders",
                "system_view" => "SELECT x FROM system.runtime.nodes",
                other => panic!("unexpected relation {other}"),
            };
            let mut view = view_definition(need, sql);
            if name.table == "refused_view" {
                Arc::make_mut(&mut view).execution_mode =
                    ViewExecutionMode::Definer { owner: " ".into() };
            }
            CatalogRelationFact::view(need, view).unwrap()
        }
    }
}

/// Bind `sql` and stop where the statement's access is to be answered.
fn bind(
    sql: &str,
    optimizer_settings: SessionOptimizerSettings,
) -> Result<SqlCompilation, SqlCompileProgressError> {
    let control = SqlCompileControl::unbounded();
    let mut session = crate::fixtures::session(Default::default(), false);
    session.current_catalog = Some("ice".into());
    session.optimizer_settings = optimizer_settings;
    let request = crate::fixtures::plan_request(
        installed![Value, Collection, Window],
        SqlStatementInput::parsed_query(parse_query(sql)),
        SqlCompileIntent::Query,
        session,
        &control,
    )
    .with_catalog_qualifications(crate::table_changes::qualifications("iceberg"))
    .require_relation_access();
    let mut bindings = SqlTableBindingAllocator::new_unique().unwrap();
    let mut progress = SqlCompiler::start(request.try_into_completion()?, &control)?;
    loop {
        let SqlCompileProgress::Incomplete(compilation) = progress else {
            panic!("{sql}: planning started before access was answered");
        };
        let facts = match compilation.needs() {
            SqlNeedBatch::RelationAccess { .. } => return Ok(compilation),
            SqlNeedBatch::CatalogRelations(needs) => {
                assert!(compilation.bound_query().is_none(), "{sql}");
                needs
                    .iter()
                    .map(|need| relation(need, bindings.allocate().unwrap()))
                    .collect()
            }
            other => panic!("{sql}: unexpected request {other:?}"),
        };
        progress =
            SqlCompiler::finish(compilation, SqlFactBatch::CatalogRelations(facts), &control)?;
    }
}

#[test]
fn only_ordinary_table_scans_are_reported_wherever_they_are_bound() {
    for (sql, ordinary) in [
        ("SELECT 1", false),
        ("SELECT x FROM (VALUES 1) t(x)", false),
        ("SELECT x FROM system.runtime.nodes", false),
        ("SELECT x FROM ice.information_schema.tables", false),
        (r#"SELECT x FROM "orders$snapshots""#, false),
        ("SELECT x FROM system_view", false),
        ("SELECT x FROM orders", true),
        (
            "SELECT o.x FROM system.runtime.nodes n JOIN orders o ON n.x = o.x",
            true,
        ),
        (
            r#"SELECT x FROM "orders$snapshots" UNION ALL SELECT x FROM orders"#,
            true,
        ),
        ("SELECT x FROM orders_view", true),
        ("WITH c AS (SELECT x FROM orders) SELECT x FROM c", true),
        ("SELECT x FROM (SELECT x FROM orders) s", true),
        (
            "SELECT x FROM system.runtime.nodes WHERE x IN (SELECT x FROM orders)",
            true,
        ),
    ] {
        let compilation = bind(sql, Default::default()).unwrap_or_else(|_| panic!("{sql}"));
        assert_eq!(
            compilation.bound_query().unwrap().reads_ordinary_table(),
            ordinary,
            "{sql}"
        );
    }
}

#[test]
fn shared_invoker_bodies_replay_the_exact_callers_catalog_answer() {
    use novarocks_connector_types::ConnectorIdentity;
    use novarocks_sql::compiler::{CheckSubject, SqlCapturedCatalogPreparation};
    use novarocks_sql::sql_mode::StatementSessionEnvironment;

    let identity =
        |name: &str| ConnectorIdentity::new(name, vec![format!("{name}_group")]).unwrap();
    let reader = StatementSessionEnvironment::new(identity("alice"), None, None);
    let authors = crate::fixtures::without_builtins();
    let mut bindings = SqlTableBindingAllocator::new_unique().unwrap();
    for (left, right) in [("bob", "carol"), ("carol", "bob")] {
        let sql = format!(
            "SELECT reader.x FROM v_{left} CROSS JOIN v_{right} CROSS JOIN v_alice CROSS JOIN reader"
        );
        for denied in [Some("bob"), Some("carol"), Some("alice"), None] {
            let mut step = SqlCapturedCatalogPreparation::try_new_definition(
                *parse_query(&sql),
                "ice",
                "db",
                None,
                SqlCompileControl::unbounded(),
            )
            .unwrap();
            for round in 0..3 {
                assert_eq!(step.needs().len(), 4);
                let facts = step
                    .needs()
                    .iter()
                    .map(|need| {
                        let name = need.relation().table.as_str();
                        if round == 0 {
                            assert_eq!(need.subject(), &CheckSubject::Statement);
                            let mut view = view_definition(need, "SELECT x FROM bridge");
                            if let Some(owner) = name.strip_prefix("v_") {
                                Arc::make_mut(&mut view).execution_mode =
                                    ViewExecutionMode::Definer {
                                        owner: owner.into(),
                                    };
                                let mut fact = CatalogRelationFact::view(need, view).unwrap();
                                fact.set_view_owner(identity(owner));
                                return fact;
                            }
                            return CatalogRelationFact::view(need, view).unwrap();
                        }
                        if round == 1 {
                            assert_eq!(name, "bridge");
                            let view = view_definition(need, "SELECT x FROM orders");
                            return CatalogRelationFact::view(need, view).unwrap();
                        }
                        assert_eq!(name, "orders");
                        if let CheckSubject::Explicit(owner) = need.subject() {
                            assert_eq!(owner, &identity(owner.user()));
                            if Some(owner.user().as_ref()) == denied {
                                return CatalogRelationFact::missing(need, "not visible").unwrap();
                            }
                        }
                        relation(need, bindings.allocate().unwrap())
                    })
                    .collect();
                step = step.continue_catalog(facts).unwrap();
            }
            let result = step.analyze_view_definition_with_access(
                authors.metadata(),
                authors.clone(),
                novarocks_sql::testkit::test_constant_policy(),
                Some(&reader),
            );
            if let Some(name) = denied {
                let Err(SqlCompileError::Analyze(error)) = result else {
                    panic!("only {name} should have lost its base-table lookup");
                };
                assert_eq!(error.kind(), AnalyzeErrorKind::InvalidView);
                assert!(error.message().contains(&format!("ice.db.v_{name}")));
            } else {
                let (_, reads, _) = result.unwrap();
                let orders = reads.iter().filter(|record| {
                    record
                        .relation()
                        .is_some_and(|read| read.relation.table == "orders")
                });
                let subjects = orders
                    .map(|record| record.context.subject.clone())
                    .collect::<Vec<_>>();
                assert_eq!(
                    subjects,
                    [
                        CheckSubject::Explicit(identity(left)),
                        CheckSubject::Explicit(identity(right)),
                        CheckSubject::Explicit(identity("alice")),
                        CheckSubject::Statement,
                    ]
                );
            }
        }
    }
}

#[test]
fn stored_mv_replacement_is_scoped_to_the_reader_even_for_a_same_name_owner() {
    use novarocks_connector_types::ConnectorIdentity;
    use novarocks_sql::compiler::{
        CatalogRelationOutcome, CheckSubject, SqlCapturedCatalogPreparation,
    };

    let alice = ConnectorIdentity::new("alice", vec![]).unwrap();
    let owner = CheckSubject::Explicit(alice.clone());
    let mut step = SqlCapturedCatalogPreparation::try_new(
        *parse_query("SELECT * FROM caller_view CROSS JOIN owned_view CROSS JOIN orders"),
        Some("ice"),
        "db",
        SqlCompileControl::unbounded(),
    )
    .unwrap()
    .with_policy_subject(owner.clone());
    let mut bindings = SqlTableBindingAllocator::new_unique().unwrap();
    let mut table = None;
    let facts = step
        .needs()
        .iter()
        .map(|need| {
            assert_eq!(need.subject(), &CheckSubject::Statement);
            if need.relation().table == "orders" {
                let fact = relation(need, bindings.allocate().unwrap());
                let CatalogRelationOutcome::Resolved(resolved) = fact.outcome() else {
                    panic!("storage table");
                };
                table = Some(resolved.clone());
                return fact;
            }
            let mut view = view_definition(need, "SELECT x FROM shared_mv");
            if need.relation().table == "owned_view" {
                Arc::make_mut(&mut view).execution_mode = ViewExecutionMode::Definer {
                    owner: "alice".into(),
                };
                let mut fact = CatalogRelationFact::view(need, view).unwrap();
                fact.set_view_owner(alice.clone());
                return fact;
            }
            CatalogRelationFact::view(need, view).unwrap()
        })
        .collect();
    step = step.continue_catalog(facts).unwrap();
    assert_eq!(step.needs().len(), 2);
    let identity = step.needs()[0].relation().clone();
    let facts = step
        .needs()
        .iter()
        .map(|need| {
            let mut view = view_definition(need, "SELECT 1 AS x");
            Arc::make_mut(&mut view).materialized = true;
            CatalogRelationFact::view(need, view).unwrap()
        })
        .collect();
    let mut catalog = step.continue_catalog(facts).unwrap().capture(&[]).unwrap();
    catalog.use_mv_storage(&identity, &owner, &table.unwrap());
    for subject in [CheckSubject::Statement, owner] {
        let declared = catalog
            .provider()
            .resolve_definition_view_for_analysis(&subject, Some("ice"), "db", "shared_mv")
            .unwrap();
        assert_eq!(declared.is_some(), subject == CheckSubject::Statement);
    }
}

#[test]
fn a_refused_statement_is_never_bound() {
    let Err(SqlCompileProgressError::Compile(SqlCompileError::Analyze(error))) =
        bind("SELECT x FROM refused_view", Default::default())
    else {
        panic!("a view without a valid owner must be refused");
    };
    assert_eq!(error.kind(), AnalyzeErrorKind::PermissionDenied);
}

fn authorize(compilation: SqlCompilation) -> SqlCompileProgress {
    let SqlNeedBatch::RelationAccess { id, .. } = compilation.needs() else {
        panic!("access was already answered");
    };
    let allowed = SqlFactBatch::RelationAccess(*id);
    SqlCompiler::finish(compilation, allowed, &SqlCompileControl::unbounded()).unwrap()
}

/// Authorize the statement and answer what its planning asks for.
fn plan(compilation: SqlCompilation) -> SqlCompletedPlan {
    let mut progress = authorize(compilation);
    loop {
        let compilation = match progress {
            SqlCompileProgress::Complete(completed) => return completed,
            SqlCompileProgress::Incomplete(compilation) => compilation,
        };
        let facts = match compilation.needs() {
            SqlNeedBatch::Statistics(needs) => SqlFactBatch::Statistics(
                needs
                    .iter()
                    .map(|need| {
                        let evidence = DmlStatisticsEvidence::Missing {
                            binding: need.binding(),
                            label: "fixture".into(),
                            reason: "fixture has no statistics".into(),
                        };
                        StatisticsFact::try_new(need, need.metrics().to_vec(), evidence).unwrap()
                    })
                    .collect(),
            ),
            SqlNeedBatch::ConnectorReads(needs) => SqlFactBatch::ConnectorReads(
                needs
                    .iter()
                    .map(|need| {
                        let contract = connector_contract(need);
                        ConnectorReadFact::negotiated_with_filter_disposition(need, contract, None)
                            .unwrap()
                    })
                    .collect(),
            ),
            other => panic!("unexpected request {other:?}"),
        };
        progress =
            SqlCompiler::finish(compilation, facts, &SqlCompileControl::unbounded()).unwrap();
    }
}

fn broadcast_join(cost_estimation_worker_count: Option<i32>) -> SqlCompilation {
    let settings = SessionOptimizerSettings {
        cost_estimation_worker_count,
        join_distribution_type: Some(JoinDistributionType::Broadcast),
        enable_materialized_view_rewrite: Some(false),
        ..Default::default()
    };
    bind(
        "SELECT a.x FROM orders a JOIN TABLE(sequence(1, 10)) AS b(x) ON a.x = b.x",
        settings,
    )
    .unwrap()
}

#[test]
fn the_worker_count_stated_after_binding_is_the_one_joins_are_costed_for() {
    // Ten rows of nine bytes reach every worker.
    for (session, stated, expected) in [
        (None, NonZeroU32::new(7), "network: 630B}"),
        (Some(5), NonZeroU32::new(7), "network: 450B}"),
        (None, None, "network: 270B}"),
    ] {
        let compilation = broadcast_join(session)
            .with_worker_count(OptimizerWorkerCount::new(stated))
            .unwrap();
        let completed = plan(compilation);
        let estimates: Vec<_> = completed
            .plan()
            .annotations()
            .iter()
            .filter(|annotation| annotation.key.as_ref() == "optimizer.estimates")
            .map(|annotation| annotation.value.as_ref())
            .collect();
        assert!(
            estimates.iter().any(|text| text.ends_with(expected)),
            "{estimates:?}"
        );
    }
}

#[test]
fn a_worker_count_is_refused_once_planning_has_started() {
    let SqlCompileProgress::Incomplete(planning) = authorize(broadcast_join(None)) else {
        panic!("planning still needs statistics");
    };
    assert!(planning.bound_query().is_none());
    assert!(matches!(
        planning.with_worker_count(OptimizerWorkerCount::new(NonZeroU32::new(7))),
        Err(SqlCompileError::InvalidRequest(_))
    ));
}

#[test]
fn standalone_unnest_preserves_scalar_input_access_and_cardinality() {
    let Err(SqlCompileProgressError::Compile(SqlCompileError::Analyze(denial))) = bind(
        "SELECT * FROM UNNEST((SELECT ARRAY[x] FROM refused_view)) u(v)",
        Default::default(),
    ) else {
        panic!("a scalar argument must not bypass view access checks")
    };
    assert_eq!(denial.kind(), AnalyzeErrorKind::PermissionDenied);
    let compilation = bind(
        "SELECT * FROM UNNEST((SELECT ARRAY[x] FROM orders)) u(v)",
        SessionOptimizerSettings {
            enable_materialized_view_rewrite: Some(false),
            ..Default::default()
        },
    )
    .unwrap();
    let SqlNeedBatch::RelationAccess { relations, .. } = compilation.needs() else {
        panic!("access must precede expansion");
    };
    assert!(relations.iter().any(|read| {
        read.relation()
            .is_some_and(|r| r.relation.table == "orders" && r.columns.contains("x"))
    }));
    assert!(compilation.bound_query().unwrap().reads_ordinary_table());
    let _ = plan(compilation);
    for sql in [
        "SELECT * FROM UNNEST((SELECT ARRAY[1,2]))",
        "SELECT * FROM UNNEST((SELECT ARRAY[1,2] WHERE false))",
        "SELECT * FROM (VALUES (ARRAY[1,2])) t(a) CROSS JOIN UNNEST(t.a) u(x)",
    ] {
        let _ = plan(bind(sql, Default::default()).unwrap_or_else(|e| panic!("{sql}: {e:?}")));
    }
}

/// A condition or a key reveals the column it reads, whether or not the match
/// returns it.
#[test]
fn a_row_pattern_reports_every_column_it_reads() {
    for (body, reads) in [
        ("MEASURES 1 AS n PATTERN (A) DEFINE A AS true", false),
        ("MEASURES 1 AS n PATTERN (A) DEFINE A AS x > 0", true),
        ("MEASURES 1 AS n PATTERN (A) DEFINE A AS A.x > 0", true),
        ("MEASURES A.x AS n PATTERN (A) DEFINE A AS true", true),
        ("PARTITION BY x PATTERN (A) DEFINE A AS true", true),
        (
            "ORDER BY x MEASURES 1 AS n PATTERN (A) DEFINE A AS true",
            true,
        ),
    ] {
        let sql = format!("SELECT 1 FROM orders MATCH_RECOGNIZE ({body})");
        let settings = SessionOptimizerSettings {
            enable_materialized_view_rewrite: Some(false),
            ..Default::default()
        };
        let compilation = bind(&sql, settings).unwrap_or_else(|error| panic!("{sql}: {error:?}"));
        let SqlNeedBatch::RelationAccess { relations, .. } = compilation.needs() else {
            panic!("{sql}: access must precede planning");
        };
        let orders = relations.iter().find_map(|read| read.relation()).unwrap();
        assert_eq!(orders.columns.contains("x"), reads, "{sql}");
        let _ = plan(compilation);
    }
}

#[test]
fn nearest_discovers_the_candidate_and_each_predicate_in_its_cte_scope() {
    for (sql, ordinary) in [
        (
            "SELECT 1 FROM (VALUES 1) t(k) CROSS JOIN NEAREST (FROM orders q MATCH q.x <= t.k)",
            true,
        ),
        (
            "SELECT 1 FROM (VALUES 1) t(k) CROSS JOIN NEAREST (FROM (VALUES 2) q(x) WHERE q.x = (SELECT x FROM orders) MATCH q.x <= t.k)",
            true,
        ),
        (
            "SELECT 1 FROM (VALUES 1) t(k) CROSS JOIN NEAREST (FROM (VALUES 2) q(x) MATCH q.x <= (SELECT x FROM orders))",
            true,
        ),
        (
            "WITH orders(x) AS (VALUES 1) SELECT best.y FROM (VALUES 1) t(k) LEFT JOIN NEAREST (FROM orders q WHERE q.x = (SELECT x FROM orders) MATCH q.x <= t.k) best(y) ON (TRUE)",
            false,
        ),
        (
            "WITH orders(x) AS (VALUES 1) SELECT best.y FROM (VALUES 1) t(k) LEFT JOIN NEAREST (FROM orders q MATCH q.x <= (SELECT x FROM ice.db.orders)) best(y) ON TRUE",
            true,
        ),
    ] {
        let compilation =
            bind(sql, Default::default()).unwrap_or_else(|error| panic!("{sql}: {error:?}"));
        assert_eq!(
            compilation.bound_query().unwrap().reads_ordinary_table(),
            ordinary,
            "{sql}"
        );
        let SqlNeedBatch::RelationAccess { relations, .. } = compilation.needs() else {
            panic!("expected access checks before planning {sql}");
        };
        let reads_orders = relations.iter().any(|record| {
            record
                .relation()
                .is_some_and(|r| r.relation.table == "orders" && r.columns.contains("x"))
        });
        assert_eq!(reads_orders, ordinary, "{sql}");
    }
}
