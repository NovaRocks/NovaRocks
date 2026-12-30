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

use novarocks_sql::column_value_type::ColumnValueType;
use std::num::{NonZeroU32, NonZeroU64};
use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};

use super::*;
use novarocks_sql::binding::SqlTableBindingAllocator;
use novarocks_sql::planning::catalog::PlannerTableProvider;

fn binding_id(scope: u64, ordinal: u32) -> SqlTableBindingId {
    let ordinal = NonZeroU32::new(ordinal).expect("non-zero ordinal");
    let mut allocator =
        SqlTableBindingAllocator::try_new_for_test(NonZeroU64::new(scope).expect("non-zero scope"))
            .expect("test binding allocator");
    for _ in 1..ordinal.get() {
        allocator.allocate().expect("non-zero test binding ordinal");
    }
    allocator.allocate().expect("non-zero test binding ordinal")
}

#[test]
fn partitions_completion_loads_only_one_files_binding_and_preserves_its_token() {
    use novarocks_sql::compiler::{
        CatalogLookupTarget, CatalogQualification, CatalogQualifications, CatalogRelationFact,
        DEFAULT_COMPLETION_LIMITS, SessionOptimizerSettings, SqlCompileControl, SqlCompileIntent,
        SqlCompileProgress, SqlCompiler, SqlFactBatch, SqlFinalPlanCompileRequest, SqlNeedBatch,
        SqlPlanningEnvironment, SqlSessionContext, SqlStatementInput, StatisticsFact,
    };
    use novarocks_sql::planning::catalog::MetadataTableKind;
    struct FilesLoader {
        calls: Arc<AtomicUsize>,
        tokens: Arc<Mutex<Vec<SqlTableBindingId>>>,
        partitioned: bool,
    }
    impl QueryTableBindingLoader for FilesLoader {
        fn load_strict_base_table(
            &self,
            _: &str,
            _: &str,
            _: &str,
            _: SqlTableBindingId,
        ) -> CatalogResolutionResult<QueryTableBinding> {
            panic!("a metadata read must not resolve the ordinary table or CTE")
        }
        fn load_metadata_table(
            &self,
            catalog: &str,
            db: &str,
            table: &str,
            kind: MetadataTableKind,
            token: SqlTableBindingId,
        ) -> CatalogResolutionResult<QueryTableBinding> {
            assert_eq!(kind, MetadataTableKind::Files);
            assert_eq!((catalog, db, table), ("ice", "db", "orders"));
            self.calls.fetch_add(1, Ordering::SeqCst);
            self.tokens.lock().unwrap().push(token);
            let mut columns = novarocks_sql::planning::catalog::metadata_table_schema(kind)
                .into_iter()
                .map(|column| novarocks_catalog_types::schema::ColumnDef {
                    name: column.name,
                    data_type: column.data_type,
                    nullable: column.nullable,
                    write_default: None,
                    logical_type: column.logical_type,
                })
                .collect::<Vec<_>>();
            let mut view_columns = Vec::new();
            if self.partitioned {
                let partition = novarocks_catalog_types::schema::ColumnDef {
                    name: "partition".into(),
                    data_type: arrow::datatypes::DataType::Struct(
                        vec![arrow::datatypes::Field::new(
                            "p",
                            arrow::datatypes::DataType::Int32,
                            true,
                        )]
                        .into(),
                    ),
                    nullable: true,
                    write_default: None,
                    logical_type: None,
                };
                view_columns.push(novarocks_connector_types::ConnectorViewColumn {
                    name: "partition".into(),
                    value_type: partition.declared_value_type().unwrap(),
                });
                columns.push(partition);
            }
            view_columns.extend(
                [
                    ("record_count", true),
                    ("file_count", false),
                    ("total_size", true),
                ]
                .map(|(name, nullable)| {
                    novarocks_connector_types::ConnectorViewColumn {
                        name: name.into(),
                        value_type: novarocks_scalar_types::FunctionValueType::new(
                            arrow::datatypes::DataType::Int64,
                            nullable,
                        ),
                    }
                }),
            );
            let resolved = novarocks_sql::planning::catalog::resolved_metadata_table(
                catalog,
                db,
                table,
                kind,
                columns,
                Vec::new(),
                token,
            );
            let partition = if self.partitioned { "partition, " } else { "" };
            let grouping = if self.partitioned {
                "GROUP BY partition"
            } else {
                "HAVING count(*) > 0"
            };
            let resolved = super::super::query_catalog::relation::project_derived_view(
                    resolved,
                    token,
                    &novarocks_connector_api::connector::ConnectorDerivedView {
                        name: format!("{table}$partitions").into(),
                        definition: novarocks_connector_types::ConnectorViewDefinition {
                            dialect: novarocks_connector_types::ConnectorViewDialect::Trino,
                            raw_sql: format!(
                                r#"SELECT {partition}sum(record_count) AS record_count, count(*) AS file_count,
                                   sum(file_size_in_bytes) AS total_size FROM "{catalog}"."{db}"."{table}$files"
                                   WHERE content = 0 {grouping}"#,
                            ).into(),
                            default_catalog: Some(catalog.into()),
                            default_namespace: db.into(),
                            columns: view_columns.into(),
                        },
                    },
                )?;
            // Local supplies only the fixture's capability-free binding
            // container. Keep the exact Metadata source and token, as the
            // production metadata loader does; no runtime is opened here.
            let mut binding = QueryTableBinding::local(resolved.clone(), token);
            binding.resolved = resolved;
            Ok(binding)
        }
    }
    let connector = novarocks_connector_types::ConnectorName::parse("iceberg").unwrap();
    let binding = novarocks_connector_types::LocalConnectorBinding::try_new(
        connector.clone(),
        "ice",
        [72; 16],
        "files-loader-test",
    )
    .unwrap();
    let binding = binding.binding_key().clone();
    let mut qualifications = CatalogQualifications::default();
    qualifications
        .record(
            binding.catalog_name.clone(),
            CatalogQualification::Ready {
                connector,
                binding: binding.clone(),
            },
        )
        .unwrap();
    for partitioned in [true, false] {
        let nested = partitioned.then_some(r#"SELECT f.partition.p FROM "orders$files" f"#);
        for sql in [
                "SELECT * FROM \"orders$partitions\"",
                "SELECT p.* FROM DB.\"ORDERS$partitions\" p",
                "SELECT * FROM ICE.DB.\"ORDERS$partitions\"",
                "WITH orders AS (SELECT 7 AS content) SELECT p.* FROM \"orders$partitions\" p",
                "SELECT count(*) FROM \"orders$partitions\"",
                "SELECT count(*) FROM \"orders$files\"",
                "SELECT count(*) FROM \"orders$files\" WHERE record_count > 0",
                "SELECT p.file_count FROM \"orders$partitions\" p JOIN ice.db.\"orders$files\" f ON p.total_size = f.file_size_in_bytes",
            ].into_iter().chain(nested) {
                let service =
                    crate::query_catalog::new_query_catalog_service();
                let bindings = Arc::new(QueryTableBindingStore::try_new().unwrap());
                let calls = Arc::new(AtomicUsize::new(0));
                let tokens = Arc::new(Mutex::new(Vec::new()));
                let catalog = CatalogServiceMaterializer::new(
                    Some("ice"),
                    &service,
                    bindings.clone(),
                    Box::new(FilesLoader {
                        calls: calls.clone(),
                        tokens: tokens.clone(),
                        partitioned,
                    }),
                );
                let control = SqlCompileControl::unbounded();
                let query = novarocks_sql_parser::parser::parse_query(sql).unwrap();
                use novarocks_aggregate_functions::AggregateFunctions as Aggregate;
use novarocks_collection_functions::CollectionFunctions as Collection;
use novarocks_value_functions::ValueFunctions as Value;
use novarocks_functions::testkit::installed_bundles as installed;
                let sealed = installed(&[&Aggregate, &Collection, &Value]);
                let request = SqlFinalPlanCompileRequest::new(
                    novarocks_physical_plan::PlanVersionId::try_new([71; 16]).unwrap(),
                    SqlStatementInput::parsed_query(Box::new(query)),
                    SqlCompileIntent::Query,
                    SqlSessionContext {
                        sql_semantics: Default::default(),
                        current_catalog: Some("ice".into()),
                        current_database: "db".into(),
                        optimizer_settings: SessionOptimizerSettings {
                            enable_materialized_view_rewrite: Some(false),
                            ..SessionOptimizerSettings::default()
                        },
                    },
                    SqlPlanningEnvironment::Distributed,
                    novarocks_sql::compiler::SqlFunctionCatalog::snapshot(sealed.metadata()),
                    sealed,
                    novarocks_query::preparation::test_constant_policy(),
                    control.clone(),
                    novarocks_physical_plan::PipelineDopRequest {
                        requested: 1,
                        domain: novarocks_physical_plan::PipelineDopDomain {
                            min: 1,
                            max: 8,
                            requires_power_of_two: true,
                        },
                    },
                    DEFAULT_COMPLETION_LIMITS,
                )
                .with_catalog_qualifications(qualifications.clone())
                .require_relation_access();
                let mut checked = false;
                let mut progress =
                    SqlCompiler::start(request.try_into_completion().unwrap(), &control).unwrap();
                loop {
                    let SqlCompileProgress::Incomplete(compilation) = progress else {
                        panic!("expected actual connector read need")
                    };
                    let facts = match compilation.needs() {
                        SqlNeedBatch::CatalogRelations(needs) => SqlFactBatch::CatalogRelations(needs.iter().map(|need| {
                            let CatalogLookupTarget::IcebergMetadata { kind } = need.target() else { panic!("only Files facts") };
                            assert_eq!(kind, MetadataTableKind::Files);
                            assert_eq!(need.quoted_metadata_binding(), Some(&binding));
                            let relation = need.relation();
                            let resolved = catalog.resolve_metadata_table_typed(Some(&relation.catalog), &relation.namespace, &relation.table, kind).unwrap();
                            CatalogRelationFact::resolved(need, resolved).unwrap()
                        }).collect::<Vec<_>>().into_boxed_slice()),
                        SqlNeedBatch::RelationAccess { id, relations } => {
                            assert!(!checked);
                            checked = true;
                            assert_eq!(calls.load(Ordering::SeqCst), 1);
                            if sql.contains("$partitions") {
                                assert_eq!(relations[0].relation().unwrap().relation.table, "orders$partitions");
                                assert_eq!(relations[1].relation().unwrap().relation.table, "orders$files");
                                let mut files = std::collections::BTreeSet::from([
                                    "content".to_owned(),
                                    "record_count".to_owned(),
                                    "file_size_in_bytes".to_owned(),
                                ]);
                                if partitioned {
                                    files.insert("partition".into());
                                }
                                assert_eq!(relations[1].relation().unwrap().columns, files);
                                if sql.contains("count(*)") {
                                    assert!(relations[0].relation().unwrap().columns.is_empty());
                                }
                                if sql.contains("JOIN") {
                                    assert_eq!(relations[0].relation().unwrap().columns, ["file_count".into(), "total_size".into()].into());
                                    assert_eq!(relations[2].relation().unwrap().relation.table, "orders$files");
                                    assert_eq!(relations[2].relation().unwrap().columns, ["file_size_in_bytes".into()].into());
                                }
                            } else {
                                assert_eq!(relations.len(), 1);
                                assert_eq!(relations[0].relation().unwrap().relation.table, "orders$files");
                                let column = if sql.contains("WHERE") {
                                    Some("record_count")
                                } else if sql.contains("partition.p") {
                                    Some("partition")
                                } else {
                                    None
                                };
                                assert_eq!(relations[0].relation().unwrap().columns, column.into_iter().map(str::to_owned).collect());
                            }
                            SqlFactBatch::RelationAccess(*id)
                        }
                        SqlNeedBatch::Statistics(needs) => SqlFactBatch::Statistics(needs.iter().map(|need| StatisticsFact::try_new(need, need.metrics().to_vec(), novarocks_sql::planning::dml::DmlStatisticsEvidence::Missing {
                            binding: need.binding(), label: "ice.db.orders$files".into(), reason: "no statistics in metadata binding test".into(),
                        }).unwrap()).collect::<Vec<_>>().into_boxed_slice()),
                        SqlNeedBatch::ConnectorReads(needs) => {
                            assert!(checked);
                            assert!(!needs.is_empty(), "{sql}");
                            if !sql.contains("JOIN") {
                                assert_eq!(needs.len(), 1, "{sql}");
                            }
                            assert_eq!(calls.load(Ordering::SeqCst), 1, "{sql}");
                            assert_eq!(bindings.captured_bindings().len(), 1, "{sql}");
                            let token = {
                                let tokens = tokens.lock().unwrap();
                                assert_eq!(tokens.len(), 1);
                                tokens[0]
                            };
                            for need in needs.iter() {
                                assert_eq!(need.binding(), token);
                                assert!(matches!(need.relation(), novarocks_sql::compiler::ConnectorReadRelationNeed::Metadata { kind: MetadataTableKind::Files, .. }));
                            }
                            let first = catalog.get_iceberg_metadata_table(None, "db", "orders", MetadataTableKind::Files).unwrap();
                            let second = catalog.get_iceberg_metadata_table(Some("ice"), "db", "orders", MetadataTableKind::Files).unwrap();
                            assert_eq!(novarocks_sql::planning::catalog::table_binding_id(&first), token);
                            assert_eq!(novarocks_sql::planning::catalog::table_binding_id(&second), token);
                            assert_eq!(calls.load(Ordering::SeqCst), 1);
                            break;
                        }
                        other => panic!("unexpected metadata completion round {other:?}"),
                    };
                    progress = SqlCompiler::finish(compilation, facts, &control).unwrap();
                }
                let error = catalog
                    .resolve_metadata_table_typed(
                        None,
                        "db",
                        "orders",
                        MetadataTableKind::Partitions,
                    )
                    .unwrap_err();
                assert!(matches!(error, CatalogResolutionError::Failed { .. }));
                assert!(
                    error
                        .message()
                        .contains("invariant: $partitions is a SQL view over $files")
                );
                assert_eq!(calls.load(Ordering::SeqCst), 1);
            }
    }
}

#[test]
fn quoted_metadata_manifests_columns_come_from_the_connector_observation() {
    use novarocks_sql::planning::catalog::MetadataTableKind;
    assert!(
        frozen_metadata_columns(MetadataTableKind::Manifests)
            .unwrap()
            .is_none()
    );
}

#[test]
fn partitions_cannot_be_materialized_as_a_connector_alias() {
    use novarocks_sql::planning::catalog::MetadataTableKind;
    assert!(
        metadata_table_alias_suffix(MetadataTableKind::Partitions)
            .unwrap_err()
            .message()
            .contains("invariant:")
    );
    assert!(
        frozen_metadata_columns(MetadataTableKind::Partitions)
            .unwrap_err()
            .message()
            .contains("invariant:")
    );
    assert_eq!(
        metadata_table_alias_suffix(MetadataTableKind::Files).unwrap(),
        "FILES"
    );
}

fn local_binding(binding: SqlTableBindingId) -> QueryTableBinding {
    QueryTableBinding::local(
        test_connector_read_materialization(
            "default_catalog",
            "orders",
            binding,
            novarocks_connector_types::ConnectorReadSelector::Current,
        ),
        binding,
    )
}

fn frozen_overlay_binding(binding: SqlTableBindingId) -> QueryTableBinding {
    QueryTableBinding {
        resolved: test_connector_read_materialization(
            "ice",
            "__nr_overlay_orders",
            binding,
            novarocks_connector_types::ConnectorReadSelector::SnapshotId(7),
        ),
        statistics_pin: None,
        admission: QueryTableBindingAdmission::Local,
        source_metadata: None,
        scan_materialization: None,
        write_target_admission: None,
        mv_target_read: None,
        frozen_cohort_read: None,
        frozen_snapshot_materializations: BTreeMap::new(),
        prepared_source_reads: BTreeMap::new(),
    }
}

fn test_connector_read_materialization(
    catalog: &str,
    table: &str,
    binding: SqlTableBindingId,
    selector: novarocks_connector_types::ConnectorReadSelector,
) -> ResolvedAnalyzerTable {
    novarocks_sql::planning::catalog::materialize_connector_read_table(
        novarocks_sql::planning::catalog::ConnectorReadTableFacts {
            catalog: catalog.to_string(),
            namespace: "db".to_string(),
            table: table.to_string(),
            columns: Vec::new(),
            iceberg_row_lineage_metadata_columns: Vec::new(),
            schema: std::sync::Arc::new(arrow::datatypes::Schema::empty()),
            binding,
            selector,
            planning_facts: novarocks_connector_types::ConnectorTablePlanningFacts::empty(),
        },
    )
    .expect("test catalog facts materialize")
    .into_resolved_table()
}

struct OverlayLoader;

impl QueryTableBindingLoader for OverlayLoader {
    fn load_strict_base_table(
        &self,
        _catalog: &str,
        _namespace: &str,
        _table: &str,
        _binding: SqlTableBindingId,
    ) -> CatalogResolutionResult<QueryTableBinding> {
        Ok(local_binding(_binding))
    }

    fn load_metadata_table(
        &self,
        _catalog: &str,
        _namespace: &str,
        _table: &str,
        _metadata_table_type: novarocks_sql::planning::catalog::MetadataTableKind,
        _binding: SqlTableBindingId,
    ) -> CatalogResolutionResult<QueryTableBinding> {
        Err(CatalogResolutionError::failed(
            "metadata is not part of this overlay fixture",
        ))
    }
}

#[derive(Clone, Copy)]
enum TypedLoaderFailure {
    Missing,
    Failed,
}

struct TypedFailingLoader(TypedLoaderFailure);

impl QueryTableBindingLoader for TypedFailingLoader {
    fn load_strict_base_table(
        &self,
        _catalog: &str,
        namespace: &str,
        table: &str,
        _binding: SqlTableBindingId,
    ) -> CatalogResolutionResult<QueryTableBinding> {
        match self.0 {
            TypedLoaderFailure::Missing => Err(CatalogResolutionError::missing(format!(
                "unknown table: {namespace}.{table}"
            ))),
            TypedLoaderFailure::Failed => {
                Err(CatalogResolutionError::failed("catalog transport failed"))
            }
        }
    }

    fn load_metadata_table(
        &self,
        _catalog: &str,
        _namespace: &str,
        _table: &str,
        _metadata_table_type: novarocks_sql::planning::catalog::MetadataTableKind,
        _binding: SqlTableBindingId,
    ) -> CatalogResolutionResult<QueryTableBinding> {
        Err(CatalogResolutionError::failed(
            "metadata is not part of this fixture",
        ))
    }
}

struct UnavailableCatalogApplication;

struct ChangingCatalogApplication {
    admissions: AtomicUsize,
}

impl ChangingCatalogApplication {
    fn observation(generation: u64) -> crate::CatalogRuntimeObservation {
        crate::CatalogRuntimeObservation {
            source_entry_id: if generation == 1 {
                uuid::Uuid::from_u128(1)
            } else {
                uuid::Uuid::from_u128(2)
            },
            catalog_name: novarocks_connector_types::CatalogName::parse("ice")
                .expect("catalog name"),
            connector_name: novarocks_connector_types::ConnectorName::parse("iceberg")
                .expect("connector name"),
            generation,
        }
    }
}

impl crate::CatalogApplicationPort for ChangingCatalogApplication {
    fn admit_catalog(
        &self,
        _catalog_name: &novarocks_connector_types::CatalogName,
    ) -> crate::CatalogAdmission {
        let attempt = self.admissions.fetch_add(1, Ordering::SeqCst);
        crate::CatalogAdmission::Ready(Self::observation(if attempt == 0 { 1 } else { 2 }))
    }
}

impl crate::CatalogApplicationPort for UnavailableCatalogApplication {
    fn admit_catalog(
        &self,
        _catalog_name: &novarocks_connector_types::CatalogName,
    ) -> crate::CatalogAdmission {
        crate::CatalogAdmission::Unavailable {
            reason: "projection is stale".to_string(),
        }
    }
}

#[test]
fn sqlx2_application_materializer_projects_local_scan_before_publication() {
    let binding = project_binding_for_sql(binding_id(101, 1), local_binding(binding_id(101, 1)))
        .expect("local scan must be tokenized before SQL receives it");

    assert!(matches!(
        novarocks_sql::planning::catalog::table_binding_id(&binding.resolved),
        token if token == binding_id(101, 1)
    ));
}

#[test]
fn sqlx2_application_materializer_rejects_foreign_scan_token() {
    let binding = local_binding(binding_id(102, 2));

    let error = match project_binding_for_sql(binding_id(102, 1), binding) {
        Ok(_) => panic!("foreign token must not enter this request"),
        Err(error) => error,
    };
    assert!(error.contains("different request binding"));
}

#[test]
fn catalog_application_admission_fails_closed_before_external_materialization() {
    let service = crate::query_catalog::new_query_catalog_service();
    let bindings = Arc::new(QueryTableBindingStore::try_new().expect("binding store"));
    let application = UnavailableCatalogApplication;
    let materializer =
        CatalogServiceMaterializer::new(Some("ice"), &service, bindings, Box::new(OverlayLoader))
            .with_catalog_application(Some(&application));

    let error = materializer
        .resolve_table_for_analysis(None, "db", "orders")
        .expect_err("stale projection must not materialize a table");

    assert_eq!(
        error,
        "catalog `ice` is unavailable on this coordinator: projection is stale"
    );
}

#[test]
fn catalog_application_rejects_generation_change_while_acquiring_planning_binding() {
    let service = crate::query_catalog::new_query_catalog_service();
    let bindings = Arc::new(QueryTableBindingStore::try_new().expect("binding store"));
    let application = ChangingCatalogApplication {
        admissions: AtomicUsize::new(0),
    };
    let materializer =
        CatalogServiceMaterializer::new(Some("ice"), &service, bindings, Box::new(OverlayLoader))
            .with_catalog_application(Some(&application));

    let error = materializer
        .resolve_table_for_analysis(None, "db", "orders")
        .expect_err("drop and recreate must not switch the request to a new generation");

    assert_eq!(
        error,
        "catalog generation changed while acquiring its planning pin"
    );
}

#[test]
fn typed_resolution_distinguishes_external_missing_from_failure() {
    let service = crate::query_catalog::new_query_catalog_service();
    let missing_materializer = CatalogServiceMaterializer::new(
        Some("ice"),
        &service,
        Arc::new(QueryTableBindingStore::try_new().expect("missing binding store")),
        Box::new(TypedFailingLoader(TypedLoaderFailure::Missing)),
    );
    let missing = missing_materializer
        .resolve_table_for_analysis_typed(None, "db", "orders")
        .expect_err("missing table must remain a typed absence");
    let repeated_missing = missing_materializer
        .resolve_table_for_analysis_typed(None, "db", "orders")
        .expect_err("memoized missing table must retain its typed absence");
    let failed = CatalogServiceMaterializer::new(
        Some("ice"),
        &service,
        Arc::new(QueryTableBindingStore::try_new().expect("failure binding store")),
        Box::new(TypedFailingLoader(TypedLoaderFailure::Failed)),
    )
    .resolve_table_for_analysis_typed(None, "db", "orders")
    .expect_err("catalog failure must interrupt resolution");

    assert!(matches!(missing, CatalogResolutionError::Missing { .. }));
    assert_eq!(missing.message(), "unknown table: db.orders");
    assert!(matches!(
        repeated_missing,
        CatalogResolutionError::Missing { .. }
    ));
    assert!(matches!(failed, CatalogResolutionError::Failed { .. }));
    assert_eq!(failed.message(), "catalog transport failed");
}

#[test]
fn typed_local_resolution_preserves_missing_and_invalid_name_failure() {
    let service = crate::query_catalog::new_query_catalog_service();
    let materializer = CatalogServiceMaterializer::new(
        Some("default_catalog"),
        &service,
        Arc::new(QueryTableBindingStore::try_new().expect("binding store")),
        Box::new(OverlayLoader),
    );

    let missing = materializer
        .resolve_table_for_analysis_typed(None, "default", "orders")
        .expect_err("absent local table must remain a typed absence");
    let invalid = materializer
        .resolve_table_for_analysis_typed(None, "default", "bad-name")
        .expect_err("invalid local name must remain a hard failure");

    assert_eq!(
        missing,
        CatalogResolutionError::Missing {
            kind: CatalogRelationMissingKind::Table,
            reason: "unknown table: orders".to_string(),
        }
    );
    assert!(matches!(invalid, CatalogResolutionError::Failed { .. }));
    assert_eq!(invalid.message(), "unsupported identifier `bad-name`");
}

#[test]
fn legacy_catalog_connector_stringifies_typed_missing_at_the_edge() {
    let service = crate::query_catalog::new_query_catalog_service();
    let materializer = CatalogServiceMaterializer::new(
        Some("ice"),
        &service,
        Arc::new(QueryTableBindingStore::try_new().expect("binding store")),
        Box::new(TypedFailingLoader(TypedLoaderFailure::Missing)),
    );

    let error = materializer
        .resolve_table_for_analysis(None, "db", "orders")
        .expect_err("legacy connector still reports a string error");

    assert_eq!(error, "unknown table: db.orders");
}

#[test]
fn sqlx2_application_query_overlay_is_tokenized_without_local_catalog_registration() {
    let service = crate::query_catalog::new_query_catalog_service();
    let bindings = Arc::new(QueryTableBindingStore::try_new().expect("binding store"));
    let materializer = CatalogServiceMaterializer::new_with_query_local_overlays(
        Some("default_catalog"),
        &service,
        Arc::clone(&bindings),
        Box::new(OverlayLoader),
        vec![QueryLocalTableOverlay::for_catalog(
            "default_catalog",
            "db",
            "__nr_overlay_orders",
            QueryTableBindingKey::snapshot("ice", "db", "orders", 7),
            |binding| Ok(frozen_overlay_binding(binding)),
        )],
    );

    let resolved = materializer
        .resolve_table_for_analysis(None, "db", "__nr_overlay_orders")
        .expect("query-local overlay resolves");
    let binding_id = novarocks_sql::planning::catalog::table_binding_id(&resolved);
    assert!(binding_id.belongs_to(bindings.scope()));
    assert_eq!(
        novarocks_sql::planning::catalog::frozen_input_snapshot_id(&resolved),
        Some(7)
    );
    assert!(
        bindings
            .scan_materialization(binding_id)
            .expect("binding materialization")
            .is_none(),
        "analysis-only overlays do not manufacture a connector read handle"
    );
    let local = service.local().read().expect("catalog read");
    assert!(
        novarocks_sql::planning::catalog::local_catalog_table(&local, "db", "__nr_overlay_orders")
            .is_err()
    );
}
fn original_schema_need(sql: &str) -> novarocks_sql::compiler::SqlCapturedCatalogPreparation {
    let query = novarocks_sql_parser::parser::parse_query(sql).unwrap();
    novarocks_sql::compiler::SqlCapturedCatalogPreparation::try_new(
        query.clone(),
        Some("ice"),
        "db",
        novarocks_sql::compiler::SqlCompileControl::unbounded(),
    )
    .unwrap()
}

#[test]
fn captured_catalog_keeps_canonical_frozen_relations_separate_from_local_names() {
    let service = crate::query_catalog::new_query_catalog_service();
    let bindings = Arc::new(QueryTableBindingStore::try_new().unwrap());
    let creations = Arc::new(AtomicUsize::new(0));
    use novarocks_sql::compiler::CheckSubject;
    let definer = CheckSubject::Explicit(
        novarocks_connector_types::ConnectorIdentity::new("owner", vec![]).unwrap(),
    );
    let overlays = [
        ("ice", CheckSubject::Statement),
        ("other", CheckSubject::Statement),
        ("ice", definer.clone()),
    ]
        .into_iter()
        .map(|(catalog, reader)| {
            let creations = creations.clone();
            QueryLocalTableOverlay::for_catalog(
                catalog,
                "db",
                "orders",
                QueryTableBindingKey::snapshot(catalog, "db", "orders", 7),
                move |binding| {
                    creations.fetch_add(1, Ordering::Relaxed);
                    let mut facts = frozen_overlay_binding(binding);
                    facts.resolved = test_connector_read_materialization(
                        catalog,
                        "orders",
                        binding,
                        novarocks_connector_types::ConnectorReadSelector::SnapshotId(7),
                    );
                    Ok(facts)
                },
            )
            .with_reader(reader)
        })
        .collect();
    let materializer = CatalogServiceMaterializer::new_with_query_local_overlays(
        Some("ice"),
        &service,
        bindings.clone(),
        Box::new(OverlayLoader),
        overlays,
    );
    // Real SQL SchemaOnly prepass -> original application lookup -> exact
    // captured catalog; an empty resolver cannot supply a fallback lease.
    let preparation =
        original_schema_need("SELECT 1 FROM ice.db.orders a JOIN other.db.orders b ON 1 = 1");
    let facts = preparation
        .needs()
        .iter()
        .map(|need| materializer.resolve_relation_fact(need).unwrap())
        .collect::<Vec<_>>();
    let catalog = preparation.capture(&facts).unwrap();
    let mut tokens = Vec::new();
    for name in ["ice", "other"] {
        let resolved = catalog
            .provider()
            .resolve_table_for_analysis(Some(name), "db", "orders")
            .unwrap();
        assert_eq!(
            novarocks_sql::planning::catalog::materialization_identity_facts(&resolved).fqn(),
            format!("{name}.db.orders"),
        );
        let token = novarocks_sql::planning::catalog::table_binding_id(&resolved);
        assert_eq!(
            novarocks_sql::planning::catalog::frozen_input_snapshot_id(&resolved),
            Some(7),
        );
        assert_eq!(
            novarocks_sql::planning::catalog::table_binding_id(
                &bindings.binding(token).unwrap().resolved
            ),
            token,
        );
        tokens.push(token);
    }
    assert_ne!(tokens[0], tokens[1]);
    assert_eq!(creations.load(Ordering::Relaxed), 2);
    let repeated = materializer
        .resolve_table_for_analysis(None, "DB", "ORDERS")
        .unwrap();
    assert_eq!(
        novarocks_sql::planning::catalog::table_binding_id(&repeated),
        tokens[0]
    );
    assert_eq!(creations.load(Ordering::Relaxed), 2);
    let owned = materializer
        .resolve_table_for_analysis_once(Some("ice"), "db", "orders", &definer)
        .unwrap();
    let owned = novarocks_sql::planning::catalog::table_binding_id(&owned);
    assert!(!tokens.contains(&owned));
    assert_eq!(bindings.subject_for_binding(owned).unwrap(), definer);
    assert_eq!(creations.load(Ordering::Relaxed), 3);
    assert!(
        materializer
            .resolve_table_for_analysis(Some("default_catalog"), "db", "orders")
            .is_err()
    );
    assert!(
        catalog
            .provider()
            .resolve_table_for_analysis(Some("foreign"), "db", "orders")
            .is_err()
    );
}

#[test]
fn captured_catalog_consumes_the_exact_local_overlay_without_a_loader() {
    let service = crate::query_catalog::new_query_catalog_service();
    let bindings = Arc::new(QueryTableBindingStore::try_new().unwrap());
    let materializer = CatalogServiceMaterializer::new_with_query_local_overlays(
        Some("default_catalog"),
        &service,
        Arc::clone(&bindings),
        Box::new(OverlayLoader),
        vec![QueryLocalTableOverlay::for_catalog(
            "default_catalog",
            "db",
            "__nr_overlay_orders",
            QueryTableBindingKey::snapshot("ice", "db", "orders", 7),
            |binding| Ok(frozen_overlay_binding(binding)),
        )],
    );
    let preparation = original_schema_need("SELECT * FROM default_catalog.db.__nr_overlay_orders");
    let [need] = preparation.needs() else {
        panic!("one actual overlay relation need");
    };
    // A frozen statement overlay is already authoritative. Looking up a
    // process view snapshot must not precede or replace this exact input.
    let ordinary = materializer.resolve_relation_fact(need).unwrap();
    let ordinary_catalog = preparation.capture(&[ordinary]).unwrap();
    let ordinary_table = ordinary_catalog
        .provider()
        .resolve_table_for_analysis(Some("default_catalog"), "db", "__nr_overlay_orders")
        .unwrap();
    let ordinary_token = novarocks_sql::planning::catalog::table_binding_id(&ordinary_table);
    let fact = materializer.resolve_relation_fact(need).unwrap();
    let catalog = preparation.capture(&[fact]).unwrap();
    let resolved = catalog
        .provider()
        .resolve_table_for_analysis(Some("default_catalog"), "db", "__nr_overlay_orders")
        .unwrap();
    let token = novarocks_sql::planning::catalog::table_binding_id(&resolved);
    assert_eq!(token, ordinary_token);
    assert!(token.belongs_to(bindings.scope()));
    assert_eq!(
        novarocks_sql::planning::catalog::materialization_identity_facts(&resolved).fqn(),
        "default_catalog.db.__nr_overlay_orders"
    );
    let physical = bindings.binding(token).unwrap();
    assert_eq!(
        novarocks_sql::planning::catalog::materialization_identity_facts(&physical.resolved).fqn(),
        "ice.db.__nr_overlay_orders"
    );
    assert_eq!(
        novarocks_sql::planning::catalog::table_binding_id(&physical.resolved),
        token
    );
    assert_eq!(
        novarocks_sql::planning::catalog::frozen_input_snapshot_id(&resolved),
        Some(7)
    );
    assert_eq!(
        novarocks_sql::planning::catalog::frozen_input_snapshot_id(&physical.resolved),
        Some(7)
    );
    let repeated = materializer
        .resolve_table_for_analysis(Some("default_catalog"), "db", "__nr_overlay_orders")
        .unwrap();
    assert_eq!(
        novarocks_sql::planning::catalog::table_binding_id(&repeated),
        token
    );
    assert_eq!(
        novarocks_sql::planning::catalog::materialization_identity_facts(&repeated).fqn(),
        "default_catalog.db.__nr_overlay_orders"
    );
    let mixed_case = materializer
        .resolve_table_for_analysis(Some("default_catalog"), "DB", "__NR_Overlay_Orders")
        .expect("the original case-insensitive overlay lookup remains supported");
    assert_eq!(
        novarocks_sql::planning::catalog::table_binding_id(&mixed_case),
        token
    );
    assert_eq!(
        novarocks_sql::planning::catalog::materialization_identity_facts(&mixed_case).fqn(),
        "default_catalog.db.__nr_overlay_orders"
    );
    assert_eq!(
        novarocks_sql::planning::catalog::frozen_input_snapshot_id(&mixed_case),
        Some(7)
    );
    let mixed_preparation =
        original_schema_need("SELECT * FROM DEFAULT_CATALOG.DB.__NR_OVERLAY_ORDERS");
    let [mixed_need] = mixed_preparation.needs() else {
        panic!("one normalized original overlay need");
    };
    let mixed_fact = materializer.resolve_relation_fact(mixed_need).unwrap();
    mixed_preparation.capture(&[mixed_fact]).unwrap();
    assert!(bindings.scan_materialization(token).unwrap().is_none());
    let local = service.local().read().unwrap();
    assert!(
        novarocks_sql::planning::catalog::local_catalog_table(&local, "db", "__nr_overlay_orders")
            .is_err()
    );
}
