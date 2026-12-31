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

//! Pure SQL-owner regressions for the declaration/snapshot seam. The independent
//! oracle is the frozen declaration and exact completion protocol. No external
//! fixture, process or cleanup is required; package tests consume this coverage.
use super::*;
use crate::compiler::{
    CatalogRelationNeed, SqlCompilation, SqlCompileProgress, SqlCompletedPlan, SqlFactBatch,
    SystemTableSnapshotFact, SystemTableSnapshotNeed,
};
use crate::system_table::{
    SystemTableBinding, SystemTableColumn, SystemTableDeclaration, SystemTableLookupError,
};
use novarocks_physical_plan::{NodeKind, SystemRelationData};
use novarocks_scalar_types::{FunctionValueType, ValueTypeStorageHold, ValueTypeStorageLifetime};

fn declaration(need: &CatalogRelationNeed) -> Arc<SystemTableDeclaration> {
    let text = FunctionValueType::new(DataType::Utf8, false);
    let key_type = if need.relation().table == "bounded_fixture" {
        use novarocks_scalar_types::{
            CharacterKind, CharacterType, ValueKind, ValueLayout, ValueTypeRef,
        };
        let storage = ValueTypeStorageLifetime::pure();
        let character = CharacterType::new(CharacterKind::Varchar, 16).unwrap();
        let semantic = ValueTypeRef::try_new(
            ValueKind::BoundedCharacter(character),
            false,
            storage.clone(),
        )
        .unwrap();
        let layout = ValueLayout::try_new(&DataType::Utf8, storage).unwrap();
        FunctionValueType::try_from_value(semantic, layout).unwrap()
    } else {
        text.clone()
    };
    Arc::new(SystemTableDeclaration {
        binding: if need.relation().catalog == "system" {
            SystemTableBinding::System
        } else {
            SystemTableBinding::Catalog(need.relation().catalog.clone())
        },
        schema: need.relation().namespace.clone(),
        table: need.relation().table.clone(),
        columns: ["schema_name", "payload"]
            .into_iter()
            .map(|name| SystemTableColumn {
                name: name.into(),
                hidden: false,
                value_type: if name == "schema_name" {
                    key_type.clone()
                } else {
                    text.clone()
                },
            })
            .collect::<Vec<_>>()
            .into(),
        key_columns: vec![0].into(),
    })
}
fn start(sql: &str, intent: SqlCompileIntent) -> SqlCompilation {
    incomplete(
        SqlCompiler::start(
            request(installed![Text, Value, Aggregate], sql, intent)
                .try_into_completion()
                .unwrap(),
            &SqlCompileControl::unbounded(),
        )
        .unwrap(),
    )
}
fn answer_declarations(compilation: SqlCompilation) -> SqlCompileProgress {
    let SqlNeedBatch::CatalogRelations(needs) = compilation.needs() else {
        panic!("declaration round required");
    };
    let facts = needs
        .iter()
        .map(|need| {
            if need.target() == crate::compiler::CatalogLookupTarget::SystemTable {
                CatalogRelationFact::system_table(need, Ok(declaration(need))).unwrap()
            } else {
                CatalogRelationFact::resolved(need, resolved_table(need)).unwrap()
            }
        })
        .collect::<Vec<_>>();
    SqlCompiler::finish(
        compilation,
        SqlFactBatch::CatalogRelations(facts.into()),
        &SqlCompileControl::unbounded(),
    )
    .unwrap()
}
fn snapshot_need(sql: &str) -> SqlCompilation {
    snapshot_round(start(sql, SqlCompileIntent::Query))
}
fn snapshot_round(declaration: SqlCompilation) -> SqlCompilation {
    let mut progress = answer_declarations(declaration);
    loop {
        let compilation = incomplete(progress);
        match compilation.needs() {
            SqlNeedBatch::Statistics(_) => progress = answer_statistics(compilation),
            SqlNeedBatch::ConnectorInputs { .. } => return compilation,
            other => panic!("unexpected round {other:?}"),
        }
    }
}
struct Hold;
impl ValueTypeStorageHold for Hold {}
fn fact(need: &SystemTableSnapshotNeed, rows: usize) -> SystemTableSnapshotFact {
    use arrow::array::{ArrayRef, StringArray};
    let fields = need
        .required_columns()
        .iter()
        .map(|ordinal| {
            let column = &need.declaration().columns[*ordinal];
            Arc::new(column.value_type.try_to_field(&column.name).unwrap())
        })
        .collect::<Vec<_>>();
    let arrays = fields
        .iter()
        .map(|_| Arc::new(StringArray::from(vec!["Db"; rows])) as ArrayRef)
        .collect();
    let batch = arrow::record_batch::RecordBatch::try_new_with_options(
        Arc::new(arrow::datatypes::Schema::new(fields)),
        arrays,
        &arrow::record_batch::RecordBatchOptions::new().with_row_count(Some(rows)),
    )
    .unwrap();
    SystemTableSnapshotFact::try_new(
        need,
        vec![batch].into(),
        ValueTypeStorageLifetime::held(Arc::new(Hold)),
    )
    .unwrap()
}
fn finish(compilation: SqlCompilation) -> SqlCompletedPlan {
    let SqlNeedBatch::ConnectorInputs {
        reads,
        system_tables,
    } = compilation.needs()
    else {
        panic!("compound connector round required");
    };
    let reads = reads
        .iter()
        .map(|need| ConnectorReadFact::negotiated(need, connector_contract(need)).unwrap())
        .collect::<Vec<_>>();
    let system_tables = system_tables
        .iter()
        .map(|need| fact(need, 3))
        .collect::<Vec<_>>();
    SqlCompiler::finish(
        compilation,
        SqlFactBatch::ConnectorInputs {
            reads: reads.into(),
            system_tables: system_tables.into(),
        },
        &SqlCompileControl::unbounded(),
    )
    .unwrap()
    .into_complete()
    .unwrap()
}

#[test]
fn declaration_then_zero_column_snapshot_preserves_rows_and_original_storage() {
    let catalog = start(
        "SELECT count(*) FROM system.metadata.fixture",
        SqlCompileIntent::Query,
    );
    let SqlNeedBatch::CatalogRelations(needs) = catalog.needs() else {
        panic!();
    };
    assert_eq!(needs.len(), 1);
    assert_eq!(
        needs[0].target(),
        crate::compiler::CatalogLookupTarget::SystemTable
    );
    let connector = incomplete(answer_declarations(catalog));
    let SqlNeedBatch::ConnectorInputs {
        reads,
        system_tables,
    } = connector.needs()
    else {
        panic!();
    };
    assert!(reads.is_empty());
    assert_eq!(system_tables.len(), 1);
    assert!(system_tables[0].required_columns().is_empty());
    let completed = finish(connector);
    let data = completed
        .plan()
        .fragments()
        .values()
        .flat_map(|fragment| fragment.nodes().values())
        .find_map(|node| {
            if let NodeKind::SystemRelation {
                output_fields,
                data,
            } = &node.kind
            {
                assert!(output_fields.is_empty());
                Some(data)
            } else {
                None
            }
        })
        .unwrap();
    assert_eq!(data.resource_facts().unwrap().rows, 3);
    assert!(matches!(data, SystemRelationData::Batches { storage, .. } if !storage.is_pure()));
    assert!(
        completed
            .plan()
            .annotations()
            .iter()
            .any(|annotation| annotation.key.as_ref() == "sql.relation"
                && annotation.value.as_ref() == "system.metadata.fixture")
    );
}

#[test]
fn plain_explain_never_requests_snapshot_but_analyze_does() {
    let sql = "SELECT payload FROM system.metadata.fixture";
    let plain = answer_declarations(start(
        sql,
        SqlCompileIntent::Explain {
            level: crate::explain::ExplainLevel::Verbose,
            analyze: false,
        },
    ))
    .into_complete()
    .unwrap();
    assert!(
        plain
            .plan()
            .fragments()
            .values()
            .flat_map(|fragment| fragment.nodes().values())
            .any(|node| matches!(
                &node.kind,
                NodeKind::SystemRelation {
                    data: SystemRelationData::Deferred,
                    ..
                }
            ))
    );
    let analyze = incomplete(answer_declarations(start(
        sql,
        SqlCompileIntent::Explain {
            level: crate::explain::ExplainLevel::Verbose,
            analyze: true,
        },
    )));
    assert!(
        matches!(analyze.needs(), SqlNeedBatch::ConnectorInputs { system_tables, .. } if system_tables.len() == 1)
    );
    let _ = finish(analyze);
}

#[test]
fn conjunctive_key_constraint_is_exact_and_engine_filter_remains() {
    let connector = snapshot_need(
        "SELECT payload FROM system.metadata.fixture WHERE schema_name IN ('Db', 'other') AND schema_name = 'Db' AND payload = 'unrelated'",
    );
    let SqlNeedBatch::ConnectorInputs { system_tables, .. } = connector.needs() else {
        panic!();
    };
    let constraint = system_tables[0].key_constraint();
    assert!(constraint.allows(0, "Db"));
    assert!(!constraint.allows(0, "db"));
    assert!(!constraint.allows(0, "other"));
    assert_eq!(constraint.columns().len(), 1);
    let completed = finish(connector);
    assert!(
        completed
            .plan()
            .fragments()
            .values()
            .flat_map(|fragment| fragment.nodes().values())
            .any(|node| matches!(node.kind, NodeKind::Filter { .. }))
    );
}

#[test]
fn snapshot_keys_prune_in_both_orders_and_preserve_filter() {
    for sql in [
        "SELECT payload FROM system.metadata.fixture \
             WHERE CAST(payload AS BIGINT) > 0 AND schema_name = 'missing'",
        "SELECT payload FROM system.metadata.fixture \
             WHERE schema_name = 'missing' AND CAST(payload AS BIGINT) > 0",
        "SELECT payload FROM system.metadata.fixture \
             WHERE CAST(payload AS BIGINT) > 0 AND schema_name IN ('missing', 'other')",
        "SELECT payload FROM system.metadata.fixture \
             WHERE schema_name IN ('missing', 'other') AND CAST(payload AS BIGINT) > 0",
        "SELECT payload FROM (SELECT schema_name, payload FROM system.metadata.fixture \
             WHERE CAST(payload AS BIGINT) > 0) t WHERE schema_name = 'missing'",
        "SELECT payload FROM (SELECT schema_name, payload FROM system.metadata.fixture \
             WHERE schema_name = 'missing') t WHERE CAST(payload AS BIGINT) > 0",
    ] {
        let connector = snapshot_need(sql);
        let SqlNeedBatch::ConnectorInputs { system_tables, .. } = connector.needs() else {
            panic!("expected a system table snapshot need for {sql}");
        };
        let constraint = system_tables[0].key_constraint();
        assert_eq!(constraint.columns().len(), 1, "{sql}");
        assert!(!constraint.allows(0, "Db"), "{sql}");
        assert!(constraint.allows(0, "missing"), "{sql}");
        let completed = finish(connector);
        assert!(
            completed
                .plan()
                .fragments()
                .values()
                .flat_map(|fragment| fragment.nodes().values())
                .any(|node| matches!(node.kind, NodeKind::Filter { .. })),
            "{sql}"
        );
    }
}

#[test]
fn folded_nullable_text_constrains_snapshot_keys_only_when_present() {
    for (endpoint, has_key) in [
        ("rpad('Db', 2, 'x')", true),
        ("CAST(NULL AS VARCHAR)", false),
    ] {
        // Use a folding-enabled request. The other driver fixtures preserve
        // expressions for observation by disabling FoldConstant.
        let sql = format!(
            "SELECT payload FROM system.metadata.fixture WHERE schema_name IN ('other', {endpoint})"
        );
        let request = crate::testkit::completion::display_request(
            installed![Text, Value, Conversion],
            &sql,
            SqlCompileIntent::Query,
            17,
            SqlCompileControl::unbounded(),
        );
        let declaration = incomplete(
            SqlCompiler::start(
                request.try_into_completion().unwrap(),
                &SqlCompileControl::unbounded(),
            )
            .unwrap(),
        );
        let connector = snapshot_round(declaration);
        let SqlNeedBatch::ConnectorInputs { system_tables, .. } = connector.needs() else {
            panic!("expected a snapshot for {sql}");
        };
        let keys = system_tables[0].key_constraint();
        assert_eq!(keys.columns().len(), usize::from(has_key), "{sql}");
        assert!(keys.allows(0, "Db") && keys.allows(0, "other"), "{sql}");
        assert_eq!(keys.allows(0, "excluded"), !has_key, "{sql}");
        let completed = finish(connector);
        assert!(
            completed
                .plan()
                .fragments()
                .values()
                .flat_map(|fragment| fragment.nodes().values())
                .any(|node| matches!(node.kind, NodeKind::Filter { .. })),
            "{sql}"
        );
    }
}

#[test]
fn disjunction_offers_discrete_keys_but_nonkeys_and_ranges_do_not() {
    let connector = snapshot_need(
        "SELECT payload FROM system.metadata.fixture WHERE schema_name = 'a' OR schema_name = 'b'",
    );
    let SqlNeedBatch::ConnectorInputs { system_tables, .. } = connector.needs() else {
        panic!()
    };
    let keys = system_tables[0].key_constraint();
    assert!(keys.allows(0, "a") && keys.allows(0, "b"));
    assert!(!keys.allows(0, "c"));
    for predicate in ["payload = 'a'", "schema_name > 'a'"] {
        let connector = snapshot_need(&format!(
            "SELECT payload FROM system.metadata.fixture WHERE {predicate}"
        ));
        let SqlNeedBatch::ConnectorInputs { system_tables, .. } = connector.needs() else {
            panic!();
        };
        assert!(
            system_tables[0].key_constraint().columns().is_empty(),
            "{predicate}"
        );
    }
}

#[test]
fn exact_like_scope_uses_original_unicode_and_escape_semantics() {
    for (predicate, expected) in [
        ("schema_name LIKE 'café'", Some("café")),
        ("schema_name LIKE 'a!_b!%c!!' ESCAPE '!'", Some("a_b%c!")),
        ("schema_name LIKE 'b^_%' ESCAPE '^'", None),
        ("schema_name LIKE 'a_b'", None),
        ("schema_name LIKE 'a%b'", None),
        ("schema_name LIKE 'a!z' ESCAPE '!'", None),
        ("schema_name LIKE 'z' ESCAPE '!!'", None),
        ("schema_name NOT LIKE 'z'", None),
        ("payload LIKE 'z'", None),
        ("schema_name LIKE concat(payload, 'x')", None),
        ("schema_name LIKE 'z' OR payload = '1'", None),
    ] {
        let connector = snapshot_need(&format!(
            "SELECT payload FROM system.metadata.fixture WHERE {predicate}"
        ));
        let SqlNeedBatch::ConnectorInputs { system_tables, .. } = connector.needs() else {
            panic!("expected a system table for {predicate}");
        };
        let constraint = system_tables[0].key_constraint();
        let expected = expected.map(|literal| {
            crate::system_table::SystemTableKeyValues::Values([literal.to_owned()].into())
        });
        assert_eq!(constraint.values_for(0), expected.as_ref(), "{predicate}");
        // The key proof only narrows discovery; SQL still owns the predicate.
        let completed = finish(connector);
        assert!(
            completed
                .plan()
                .fragments()
                .values()
                .flat_map(|fragment| fragment.nodes().values())
                .any(|node| matches!(node.kind, NodeKind::Filter { .. })),
            "{predicate}"
        );
    }
}

#[test]
fn system_table_exact_scope_accepts_a_lossless_bounded_character_widening() {
    let connector = snapshot_need(
        "SELECT payload FROM system.metadata.bounded_fixture WHERE CAST(schema_name AS varchar) LIKE 'caf!_' ESCAPE '!'",
    );
    let SqlNeedBatch::ConnectorInputs { system_tables, .. } = connector.needs() else {
        panic!("expected a system table snapshot need");
    };
    let constraint = system_tables[0].key_constraint();
    assert!(constraint.allows(0, "caf_"));
    assert!(!constraint.allows(0, "cafz"));
    let _ = finish(connector);
}

#[test]
fn every_repeated_reference_has_its_own_occurrence_even_with_empty_projection() {
    let connector = snapshot_need(
        "SELECT count(*) FROM system.metadata.fixture a CROSS JOIN system.metadata.fixture b",
    );
    let SqlNeedBatch::ConnectorInputs { system_tables, .. } = connector.needs() else {
        panic!();
    };
    assert_eq!(system_tables.len(), 2);
    assert_ne!(system_tables[0].id(), system_tables[1].id());
    assert_ne!(system_tables[0].occurrence(), system_tables[1].occurrence());
    assert!(
        system_tables
            .iter()
            .all(|need| need.required_columns().is_empty())
    );
    let _ = finish(connector);
}

#[test]
fn ordinary_scan_and_system_snapshot_share_one_exact_connector_round() {
    let connector =
        snapshot_need("SELECT s.schema_name FROM system.metadata.fixture s CROSS JOIN orders o");
    let SqlNeedBatch::ConnectorInputs {
        reads,
        system_tables,
    } = connector.needs()
    else {
        panic!();
    };
    assert_eq!((reads.len(), system_tables.len()), (1, 1));
    assert_ne!(reads[0].id(), system_tables[0].id());
    let _ = finish(connector);
}

#[test]
fn declaration_lookup_preserves_catalog_schema_and_table_error_categories() {
    use crate::analyze_error::AnalyzeErrorKind;
    for (failure, expected) in [
        (
            SystemTableLookupError::CatalogNotFound,
            AnalyzeErrorKind::UnknownCatalog,
        ),
        (
            SystemTableLookupError::SchemaNotFound,
            AnalyzeErrorKind::UnknownSchema,
        ),
        (
            SystemTableLookupError::TableNotFound,
            AnalyzeErrorKind::UnknownTable,
        ),
    ] {
        let sql = match failure {
            SystemTableLookupError::CatalogNotFound => {
                "SELECT * FROM absent.information_schema.fixture"
            }
            SystemTableLookupError::SchemaNotFound => "SELECT * FROM system.absent.fixture",
            SystemTableLookupError::TableNotFound => "SELECT * FROM system.metadata.absent",
        };
        let catalog = start(sql, SqlCompileIntent::Query);
        let SqlNeedBatch::CatalogRelations(needs) = catalog.needs() else {
            panic!();
        };
        let facts = SqlFactBatch::CatalogRelations(
            vec![CatalogRelationFact::system_table(&needs[0], Err(failure)).unwrap()].into(),
        );
        let error = SqlCompiler::finish(catalog, facts, &SqlCompileControl::unbounded())
            .err()
            .expect("lookup must fail");
        let crate::compiler::SqlCompileProgressError::Compile(SqlCompileError::Analyze(error)) =
            error
        else {
            panic!("expected typed analysis failure: {error:?}");
        };
        assert_eq!(error.kind(), expected);
    }
}

#[test]
fn system_names_follow_the_session_catalog_after_cte_resolution() {
    for (sql, catalog, database, expected) in [
        (
            "SELECT payload FROM system.metadata.fixture",
            "iceberg",
            "db",
            "system.metadata.fixture",
        ),
        (
            "SELECT payload FROM information_schema.fixture",
            "iceberg",
            "db",
            "iceberg.information_schema.fixture",
        ),
        (
            "SELECT payload FROM metadata.fixture",
            "system",
            "db",
            "system.metadata.fixture",
        ),
        (
            "SELECT payload FROM fixture",
            "system",
            "metadata",
            "system.metadata.fixture",
        ),
        (
            "SELECT payload FROM system.information_schema.fixture",
            "iceberg",
            "db",
            "system.information_schema.fixture",
        ),
    ] {
        let mut input = request(installed![Identity], sql, SqlCompileIntent::Query);
        input.session.current_catalog = Some(catalog.into());
        input.session.current_database = database.into();
        let catalog = incomplete(
            SqlCompiler::start(
                input.try_into_completion().unwrap(),
                &SqlCompileControl::unbounded(),
            )
            .unwrap(),
        );
        let SqlNeedBatch::CatalogRelations(needs) = catalog.needs() else {
            panic!();
        };
        assert_eq!(needs.len(), 1);
        assert_eq!(needs[0].relation().fqn(), expected);
        assert_eq!(
            needs[0].target(),
            crate::compiler::CatalogLookupTarget::SystemTable
        );
        let connector = incomplete(answer_declarations(catalog));
        let _ = finish(connector);
    }
    let input = request(
        installed![Identity],
        "WITH fixture AS (SELECT 'local' AS payload) SELECT payload FROM fixture",
        SqlCompileIntent::Query,
    );
    assert!(
        SqlCompiler::start(
            input.try_into_completion().unwrap(),
            &SqlCompileControl::unbounded()
        )
        .unwrap()
        .into_complete()
        .is_ok()
    );
}

#[test]
fn incompatible_key_sets_make_the_snapshot_constraint_empty() {
    let connector = snapshot_need(
        "SELECT payload FROM system.metadata.fixture WHERE schema_name IN ('a', 'b') AND schema_name IN ('c', 'd')",
    );
    let SqlNeedBatch::ConnectorInputs { system_tables, .. } = connector.needs() else {
        panic!();
    };
    assert!(system_tables[0].key_constraint().is_none());
}

#[test]
fn mv_system_dependencies_retain_unknown_without_synthesizing_a_data_binding() {
    use crate::compiler::{SqlCapturedCatalogPreparation, SqlMvRefreshAnalysisContext};
    use crate::planning::mv::SqlMvUnknownSourceKind;
    for sql in [
        "SELECT payload FROM system.metadata.fixture",
        "SELECT payload FROM ice.information_schema.fixture",
    ] {
        let query = crate::compiler::test_query(sql);
        let control = SqlCompileControl::unbounded();
        let source = SqlCapturedCatalogPreparation::try_new(
            (*query).clone(),
            Some("ice"),
            "db",
            control.clone(),
        )
        .unwrap();
        let [need] = source.needs() else {
            panic!("one system declaration")
        };
        let fact = CatalogRelationFact::system_table(need, Ok(declaration(need))).unwrap();
        let catalog = source.capture(&[fact]).unwrap();
        let analysis = crate::compiler::analyze_mv_refresh_input(SqlMvRefreshAnalysisContext {
            query,
            current_database: "db".into(),
            catalog: &catalog,
            functions: sql_catalog![Identity],
            sealed_functions: installed![Identity],
            constant_policy: crate::constant::test_constant_policy(),
            control,
            subject: crate::compiler::CheckSubject::Statement,
        })
        .unwrap();
        assert!(analysis.refresh_input.full_only());
        let facts = analysis.refresh_input.create_persistence_facts().unwrap();
        assert!(facts.relation_occurrences().is_empty());
        assert_eq!(facts.unknown_sources().len(), 1);
        assert_eq!(
            facts.unknown_sources()[0].kind,
            SqlMvUnknownSourceKind::System
        );
        assert_eq!(analysis.access.len(), 1);
    }
}

#[test]
fn view_definition_needs_only_the_declaration_and_saved_context_is_exact() {
    let installation = installation![Identity];

    use crate::compiler::SqlCapturedCatalogPreparation;
    let body = (*crate::compiler::test_query("SELECT * FROM information_schema.fixture")).clone();
    let source = SqlCapturedCatalogPreparation::try_new_definition(
        body.clone(),
        "ice",
        "db",
        None,
        SqlCompileControl::unbounded(),
    )
    .unwrap();
    let [need] = source.needs() else {
        panic!("one declaration need");
    };
    assert_eq!(
        need.target(),
        crate::compiler::CatalogLookupTarget::SystemTable
    );
    let fact = CatalogRelationFact::system_table(need, Ok(declaration(need))).unwrap();
    let columns = source
        .continue_catalog(vec![fact].into())
        .unwrap()
        .analyze_view_definition(
            installation.metadata(),
            installation.clone(),
            crate::constant::test_constant_policy(),
            None,
        )
        .unwrap();
    assert_eq!(
        columns
            .iter()
            .map(|column| column.name.as_ref())
            .collect::<Vec<_>>(),
        vec!["schema_name", "payload"]
    );
    let view = Arc::new(crate::catalog::SqlViewDefinition {
        materialized: false,
        execution_mode: novarocks_connector_types::ViewExecutionMode::Invoker,
        identity: novarocks_catalog_types::naming::TableIdentity::new("ice", "db", "v"),
        origin: crate::catalog::SqlViewOrigin::Session,
        dialect: crate::catalog::SqlViewDialect::Trino,
        version: "v1".into(),
        raw_sql: "SELECT * FROM information_schema.fixture".into(),
        default_catalog: "ice".into(),
        default_database: "db".into(),
        columns: columns.into(),
    });
    let outer = (*crate::compiler::test_query("SELECT v.payload FROM ice.db.v")).clone();
    let source = SqlCapturedCatalogPreparation::try_new(
        outer.clone(),
        Some("caller"),
        "elsewhere",
        SqlCompileControl::unbounded(),
    )
    .unwrap();
    let [need] = source.needs() else {
        panic!("one view need");
    };
    let fact = CatalogRelationFact::view(need, view).unwrap();
    let source = source.continue_catalog(vec![fact].into()).unwrap();
    let [need] = source.needs() else {
        panic!("one saved-body declaration need");
    };
    assert_eq!(need.relation().fqn(), "ice.information_schema.fixture");
    assert_eq!(
        need.target(),
        crate::compiler::CatalogLookupTarget::SystemTable
    );
    let fact = CatalogRelationFact::system_table(need, Ok(declaration(need))).unwrap();
    let source = source.continue_catalog(vec![fact].into()).unwrap();
    assert!(source.needs().is_empty());
    let catalog = source.capture(&[]).unwrap();
    let (resolved, _, _) = crate::analyzer::analyze_with_function_catalog(
        &outer,
        catalog.provider(),
        "elsewhere",
        installation.metadata(),
        crate::constant::test_constant_policy(),
        &SqlCompileControl::unbounded(),
    )
    .unwrap();
    let crate::analysis::QueryBody::Select(outer) = &resolved.body else {
        panic!();
    };
    let Some(crate::analysis::Relation::Subquery { query, .. }) = &outer.from else {
        panic!();
    };
    let crate::analysis::QueryBody::Select(body) = &query.body else {
        panic!();
    };
    assert!(
        matches!(&body.from, Some(crate::analysis::Relation::SystemTable { declaration, .. }) if declaration.binding.catalog_name() == "ice")
    );
}

#[test]
fn historical_system_references_are_refused_before_snapshot_or_connector_read() {
    for sql in [
        "SELECT * FROM system.metadata.fixture FOR VERSION AS OF 17",
        "SELECT * FROM iceberg.information_schema.fixture FOR TIMESTAMP AS OF DATE '2026-01-01'",
    ] {
        let error = request(installed![Identity], sql, SqlCompileIntent::Query)
            .try_into_completion()
            .err()
            .expect("historical system reference must fail");
        assert!(
            matches!(error, SqlCompileError::Analyze(error) if error.kind() == crate::analyze_error::AnalyzeErrorKind::UnsupportedQueryShape)
        );
    }
}

#[test]
fn snapshot_schema_and_empty_rows_keep_the_original_full_declaration() {
    use arrow::array::{ArrayRef, StringArray};
    let connector = snapshot_need("SELECT schema_name AS renamed FROM system.metadata.fixture");
    let SqlNeedBatch::ConnectorInputs { system_tables, .. } = connector.needs() else {
        panic!();
    };
    let need = &system_tables[0];
    assert_eq!(need.required_columns(), &[0]);
    let storage = ValueTypeStorageLifetime::held(Arc::new(Hold));
    assert!(
        SystemTableSnapshotFact::try_new(need, Arc::from([]), ValueTypeStorageLifetime::pure())
            .is_ok()
    );
    for (name, nullable, rows) in [
        ("renamed", false, vec![Some("value")]),
        ("schema_name", true, vec![Some("value")]),
        ("schema_name", false, Vec::new()),
    ] {
        let array = Arc::new(StringArray::from(rows)) as ArrayRef;
        let batch = arrow::record_batch::RecordBatch::try_new(
            Arc::new(arrow::datatypes::Schema::new(vec![
                arrow::datatypes::Field::new(name, DataType::Utf8, nullable),
            ])),
            vec![array],
        )
        .unwrap();
        assert!(
            SystemTableSnapshotFact::try_new(need, vec![batch].into(), storage.clone()).is_err()
        );
    }
    let completed = finish(connector);
    let annotations = completed.plan().annotations();
    assert!(annotations.iter().any(|annotation| annotation.key.as_ref()
        == "sql.system.required_columns"
        && annotation.value.as_ref() == "[0]"));
}
