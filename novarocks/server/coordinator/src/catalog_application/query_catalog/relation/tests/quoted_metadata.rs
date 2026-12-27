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

//! Exercise FE qualification, lease custody and metadata materialization with
//! installed catalog application and control owners. Only Connector I/O is doubled.

use super::*;
use crate::catalog_application::CatalogRuntimeProjection;
use crate::catalog_application::query_catalog::QueryCatalogService;
use crate::catalog_application::query_materializer::OriginalCatalogLookup;
use novarocks_catalog::{
    CatalogApplicationError, CatalogApplicationErrorKind, CatalogApplicationPort,
    CatalogApplicationService, CatalogConfigurationAdmission, CatalogDesiredStateEntry,
    CatalogDesiredStateSnapshot, CatalogDesiredStateSource, CatalogDesiredStateSourceMode,
    CatalogLogicalConfig, CatalogSourceEntryIdentity, ConnectorControlHost,
};
use novarocks_connector_api::connector::{
    CatalogScopeIdentity, ConnectorCatalogControlFactory, ConnectorControlRoleBinding,
    ConnectorControlRoleBindingFactory, ConnectorExecutionDistribution,
    ConnectorMaterializationError, ConnectorMaterializationErrorClass,
    ConnectorMaterializationRetryDisposition, MaterializationContext, NormalizedCatalogProperties,
};
use novarocks_connector_types::{
    CatalogProperties, ConnectorControlRuntimeId, ConnectorName, LocalConnectorBinding,
    LocalConnectorBindingEpoch, LocalConnectorBindingKey,
};
use novarocks_query::preparation::bindings::QueryTableBindingKey;
use novarocks_sql::{
    compiler::{
        CatalogRelationFact, CatalogRelationOutcome, SqlCapturedCatalogPreparation,
        SqlCompileControl, SqlCompileError, quoted_metadata_catalogs,
    },
    planning::catalog::{MetadataTableKind, catalog_table, table_binding_id},
};

#[derive(Clone)]
struct ObservedIcebergCatalog(Arc<Counts>);

impl ConnectorControlRoleBindingFactory for ObservedIcebergCatalog {
    fn connector_name(&self) -> ConnectorName {
        ConnectorName::parse("iceberg").unwrap()
    }

    fn normalize_and_validate(
        &self,
        properties: CatalogProperties,
    ) -> Result<NormalizedCatalogProperties, ConnectorMaterializationError> {
        NormalizedCatalogProperties::try_new(properties).map_err(|detail| {
            ConnectorMaterializationError::new(
                ConnectorMaterializationErrorClass::InvalidDefinition,
                ConnectorMaterializationRetryDisposition::UntilDefinitionChanges,
                detail,
            )
        })
    }

    fn open_catalog(
        &self,
        identity: CatalogScopeIdentity,
    ) -> Arc<dyn ConnectorCatalogControlFactory> {
        assert_eq!(identity.catalog_name().as_str(), "ice");
        assert_eq!(identity.connector_name(), &self.connector_name());
        Arc::new(self.clone())
    }
}

impl ConnectorCatalogControlFactory for ObservedIcebergCatalog {
    fn materialize(
        &self,
        properties: NormalizedCatalogProperties,
        _: MaterializationContext,
    ) -> futures::future::BoxFuture<
        'static,
        Result<ConnectorControlRoleBinding, ConnectorMaterializationError>,
    > {
        let counts = self.0.clone();
        Box::pin(async move {
            let control = binding_at_epoch(0, counts)
                .with_catalog_properties(properties.as_catalog_properties().clone())
                .map_err(ConnectorMaterializationError::from)?;
            ConnectorControlRoleBinding::try_new(
                std::sync::Arc::new(novarocks_access_control_rules::AllowAll),
                properties,
                Arc::new(control),
                None,
                None,
            )
            .map_err(ConnectorMaterializationError::from)
        })
    }
}

struct ObservedIcebergDistribution {
    selected_catalog_name: CatalogName,
    epoch: LocalConnectorBindingEpoch,
}

impl ConnectorExecutionDistribution for ObservedIcebergDistribution {
    fn declaration(
        &self,
        _: &ConnectorRequestContext,
    ) -> Result<LocalConnectorBinding, ConnectorError> {
        LocalConnectorBinding::try_new(
            novarocks_connector_types::ConnectorName::parse("iceberg")
                .expect("valid static connector identity"),
            self.selected_catalog_name.as_str(),
            self.epoch.to_bytes(),
            "fixture",
        )
    }
}

fn binding_at_epoch(epoch: u8, counts: Arc<Counts>) -> ConnectorControlBinding {
    let base = crate::connector::scan_model::planned_files_fixture_binding_for_connector(
        ConnectorName::parse("iceberg").unwrap(),
        "ice",
        HashMap::new(),
        None,
    );
    let epoch = LocalConnectorBindingEpoch::from_bytes([epoch; 16]);
    let selected_catalog_name = base.descriptor().catalog_name.clone();
    let metadata = Arc::new(ObservedMetadata {
        owner: selected_catalog_name.clone(),
        connector: base.descriptor().connector_name.clone(),
        epoch,
        error: None,
        counts,
    });
    ConnectorControlBinding::try_new(
        base.descriptor().clone(),
        epoch,
        novarocks_connector_types::testkit::connector_control_runtime_id(),
        metadata,
        base.planning().clone(),
        Arc::new(ObservedIcebergDistribution {
            selected_catalog_name,
            epoch,
        }),
        None,
    )
    .unwrap()
}

struct InstalledIcebergCatalog {
    service: Arc<QueryCatalogService>,
    controls: Arc<ConnectorControlHost>,
    application: Arc<dyn CatalogApplicationPort>,
    counts: Arc<Counts>,
}

impl InstalledIcebergCatalog {
    async fn new() -> Self {
        let counts = Arc::new(Counts::default());
        let controls = Arc::new(
            ConnectorControlHost::with_role_factories(vec![Arc::new(ObservedIcebergCatalog(
                counts.clone(),
            ))])
            .unwrap(),
        );
        let entry = CatalogDesiredStateEntry::new(
            CatalogSourceEntryIdentity::new(uuid::Uuid::now_v7()),
            CatalogLogicalConfig::try_new(
                ice(),
                ConnectorName::parse("iceberg").unwrap(),
                "ice",
                vec![("type".into(), "iceberg".into())],
                vec![],
                1,
            )
            .unwrap(),
        );
        let snapshot = CatalogDesiredStateSnapshot::try_new(
            CatalogDesiredStateSourceMode::StaticFile,
            vec![entry],
        )
        .unwrap();
        let source = CatalogDesiredStateSource::static_file(snapshot).unwrap();
        let projection = CatalogRuntimeProjection::new();
        let service =
            Arc::new(crate::catalog_application::query_catalog::new_query_catalog_service());
        let owner = Arc::new(CatalogApplicationService::new(
            source,
            controls.clone(),
            projection.publisher(),
            tokio::runtime::Handle::current(),
        ));
        let application: Arc<dyn novarocks_catalog::CatalogApplicationPort> = owner.clone();
        owner.reconcile(1).await.unwrap();
        tokio::time::timeout(Duration::from_secs(5), async {
            while !matches!(
                application.admit_catalog_configuration(&ice()),
                CatalogConfigurationAdmission::Ready(_)
            ) {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("the real catalog application must install the Iceberg control generation");
        Self {
            service,
            controls,
            application,
            counts,
        }
    }

    fn materializer<'a>(
        &'a self,
        controls: &'a dyn ConnectorControlResolver,
        context: ConnectorRequestContext,
        bindings: &Arc<QueryTableBindingStore>,
    ) -> CatalogServiceMaterializer<'a> {
        CatalogServiceMaterializer::new(
            Some("ice"),
            &self.service,
            bindings.clone(),
            iceberg_table_binding_loader(controls, context),
        )
        .with_catalog_application(Some(self.application.as_ref()))
    }

    fn quoted_preparation(
        &self,
        bindings: &QueryTableBindingStore,
    ) -> SqlCapturedCatalogPreparation {
        let query =
            novarocks_sql_parser::parser::parse_query(r#"SELECT x FROM ice.db."orders$files""#)
                .unwrap();
        let compile_control = SqlCompileControl::unbounded();
        let candidates =
            quoted_metadata_catalogs(&query, Some("ice"), "db", &compile_control).unwrap();
        assert_eq!(candidates, [ice()]);
        let qualifications = bindings
            .observe_catalog_qualifications(&candidates, Some(self.application.as_ref()))
            .unwrap();
        SqlCapturedCatalogPreparation::try_new_with_qualifications(
            query.clone(),
            Some("ice"),
            "db",
            compile_control,
            qualifications,
        )
        .unwrap()
    }
}

fn ice() -> CatalogName {
    CatalogName::try_from_canonical("ice").unwrap()
}

struct CountedInstalledControls<'a> {
    host: &'a ConnectorControlHost,
    acquired: Mutex<Vec<ConnectorControlRuntimeId>>,
}

impl<'a> CountedInstalledControls<'a> {
    fn new(host: &'a ConnectorControlHost) -> Self {
        Self {
            host,
            acquired: Mutex::default(),
        }
    }
}

impl ConnectorControlResolver for CountedInstalledControls<'_> {
    fn observe_current_binding(
        &self,
        selected_catalog_name: &CatalogName,
    ) -> Result<LocalConnectorBindingKey, ConnectorError> {
        self.host.observe_current_binding(selected_catalog_name)
    }

    fn observe_current_control_runtime(
        &self,
        selected_catalog_name: &CatalogName,
    ) -> Result<ConnectorControlRuntimeId, ConnectorError> {
        self.host
            .observe_current_control_runtime(selected_catalog_name)
    }

    fn acquire_current(
        &self,
        selected_catalog_name: &CatalogName,
    ) -> Result<ConnectorControlPlanningPin, ConnectorError> {
        assert_eq!(selected_catalog_name, &ice());
        let pin = self.host.acquire_current(selected_catalog_name)?;
        self.acquired.lock().unwrap().push(pin.control_runtime_id());
        Ok(pin)
    }
}

async fn drive_metadata_read(
    gate: &Arc<MvRefreshPreparationIo>,
    context: &ConnectorRequestContext,
    materializer: &CatalogServiceMaterializer<'_>,
    controls: &CountedInstalledControls<'_>,
    need: &CatalogRelationNeed,
) -> (CatalogRelationFact, Arc<ConnectorControlBinding>) {
    let OriginalCatalogLookup::Metadata(lookup) = materializer
        .begin_original_metadata_lookup(need, controls)
        .unwrap()
    else {
        panic!("cold metadata lookup must enter the named gate");
    };
    assert_eq!(lookup.namespace, "db");
    assert_eq!(lookup.physical_table, "orders$FILES");
    assert_eq!(
        lookup.resolution,
        ConnectorTableResolution::ConnectorReadAlias
    );
    let pin = lookup.planning_pin.binding().clone();
    let observed = drive(
        gate,
        gate.metadata(
            &lookup.planning_pin,
            context.clone(),
            &lookup.namespace,
            &lookup.physical_table,
            lookup.resolution,
        ),
    )
    .await;
    let fact = materializer
        .finish_original_metadata_lookup(lookup, observed)
        .unwrap();
    (fact, pin)
}

#[tokio::test(flavor = "current_thread")]
async fn installed_quoted_metadata_uses_one_exact_pin_and_a_separate_statement_memo() {
    with_gate(|gate, context| {
        Box::pin(async move {
            let installed = InstalledIcebergCatalog::new().await;
            check_recovered_qualifications(&installed);
            let controls = CountedInstalledControls::new(&installed.controls);
            let bindings = Arc::new(QueryTableBindingStore::try_new().unwrap());
            let materializer = installed.materializer(&controls, context.clone(), &bindings);
            let quoted = installed.quoted_preparation(&bindings);
            let [quoted_need] = quoted.needs() else {
                panic!("one quoted relation need");
            };
            assert_eq!(
                quoted_need.quoted_metadata_binding(),
                Some(&installed.controls.observe_current_binding(&ice()).unwrap()),
            );
            assert!(controls.acquired.lock().unwrap().is_empty());
            let (fact, pin) =
                drive_metadata_read(gate, context, &materializer, &controls, quoted_need).await;
            let CatalogRelationOutcome::Resolved(table) = fact.outcome() else {
                panic!("the connector alias returned a typed SQL table");
            };
            assert_eq!(&catalog_table(table).identity, quoted_need.relation());
            assert_eq!(catalog_table(table).columns[0].name, "x");
            let quoted_token = table_binding_id(table);
            quoted.capture(&[fact]).unwrap();
            let scan = bindings
                .scan_materialization(quoted_token)
                .unwrap()
                .unwrap();
            let admission = bindings
                .binding(quoted_token)
                .unwrap()
                .admission
                .exact_planning_pin()
                .unwrap();
            assert!(Arc::ptr_eq(scan.planning_pin.binding(), &pin));
            assert!(Arc::ptr_eq(admission.binding(), &pin));
            assert_eq!(
                *controls.acquired.lock().unwrap(),
                [pin.control_runtime_id()]
            );
            assert_eq!(installed.counts.table_prepare.load(Ordering::Relaxed), 1);

            let new_round = installed.materializer(&controls, context.clone(), &bindings);
            let memo = new_round
                .resolve_relation_fact_async(quoted_need)
                .await
                .unwrap();
            let CatalogRelationOutcome::Resolved(table) = memo.outcome() else {
                panic!("the original quoted memo is a successful alias");
            };
            assert_eq!(table_binding_id(table), quoted_token);
            assert_eq!(controls.acquired.lock().unwrap().len(), 1);
            assert_eq!(installed.counts.table_prepare.load(Ordering::Relaxed), 1);

            assert!(
                novarocks_sql_parser::parser::parse_query("SELECT x FROM ice.db.orders$files")
                    .is_err()
            );
            let other_bindings = Arc::new(QueryTableBindingStore::try_new().unwrap());
            let other_materializer =
                installed.materializer(&controls, context.clone(), &other_bindings);
            let other = installed.quoted_preparation(&other_bindings);
            let [other_need] = other.needs() else {
                panic!("one quoted relation need in the second statement");
            };
            assert_eq!(other_need.relation(), quoted_need.relation());
            assert_eq!(other_need.target(), quoted_need.target());
            assert_eq!(
                other_need.quoted_metadata_binding(),
                quoted_need.quoted_metadata_binding()
            );
            let (other_fact, other_pin) =
                drive_metadata_read(gate, context, &other_materializer, &controls, other_need)
                    .await;
            let CatalogRelationOutcome::Resolved(table) = other_fact.outcome() else {
                panic!("the second statement obtained its own metadata observation");
            };
            assert!(Arc::ptr_eq(&pin, &other_pin));
            assert_ne!(table_binding_id(table), quoted_token);
            other.capture(&[other_fact]).unwrap();

            assert_eq!(bindings.captured_bindings().len(), 1);
            assert_eq!(other_bindings.captured_bindings().len(), 1);
            assert_eq!(controls.acquired.lock().unwrap().len(), 2);
            assert_eq!(installed.counts.table_prepare.load(Ordering::Relaxed), 2);
            assert_eq!(installed.counts.table_create.load(Ordering::Relaxed), 2);
            assert_eq!(installed.counts.table_load.load(Ordering::Relaxed), 0);
            assert_eq!(installed.counts.view_prepare.load(Ordering::Relaxed), 0);
            assert_eq!(installed.counts.reference.load(Ordering::Relaxed), 0);
            assert_eq!(
                *installed.counts.resolutions.lock().unwrap(),
                [ConnectorTableResolution::ConnectorReadAlias; 2],
            );
            let alias = ConnectorTableIdentity {
                catalog_name: ice(),
                namespace: "db".into(),
                table: "orders$FILES".into(),
            };
            assert_eq!(
                *installed.counts.table_requests.lock().unwrap(),
                [alias.clone(), alias],
            );
        })
    })
    .await;
}

#[tokio::test(flavor = "current_thread")]
async fn original_mv_metadata_alias_preserves_resource_failure_and_can_retry() {
    use novarocks_connector_types::ConnectorErrorKind;
    use novarocks_failure_types::{FailureClass, FailureProjection};

    let installed = InstalledIcebergCatalog::new().await;
    let controls = CountedInstalledControls::new(&installed.controls);
    let bindings = Arc::new(QueryTableBindingStore::try_new().unwrap());
    let materializer = installed.materializer(&controls, context(), &bindings);
    let preparation = installed.quoted_preparation(&bindings);
    let [need] = preparation.needs() else {
        panic!("one actual relation need");
    };
    let OriginalCatalogLookup::Metadata(lookup) = materializer
        .begin_original_metadata_lookup(need, &controls)
        .unwrap()
    else {
        panic!("the original lookup must request metadata exactly once");
    };
    assert_eq!(lookup.namespace, "db");
    assert_eq!(lookup.physical_table, "orders$FILES");
    assert_eq!(
        lookup.resolution,
        ConnectorTableResolution::ConnectorReadAlias
    );
    let exact_runtime = lookup.planning_pin.control_runtime_id();
    let original = ConnectorError::from_domain(
        ConnectorErrorKind::ResourceExhausted,
        novarocks_query::statement_error::StatementError::Capacity("original catalog observation"),
    );
    let fact = original.failure_fact();
    let cause = std::error::Error::source(&original)
        .unwrap()
        .downcast_ref::<novarocks_failure_types::SharedFailureCause>()
        .unwrap()
        .clone();
    let failed = materializer
        .finish_original_metadata_lookup(lookup, Err(original))
        .map_err(
            crate::query_execution::mv_assembly::refresh_preparation::catalog_reader::catalog_error,
        )
        .unwrap_err();
    assert_eq!(failed.original_failure(), Some(&cause));
    assert_eq!(cause.failure_fact(), fact);
    assert_eq!(fact.class(), FailureClass::Resource);
    assert!(
        bindings
            .resolved_lookup(&QueryTableBindingKey::metadata_with_qualification(
                "ice",
                "db",
                "orders",
                MetadataTableKind::Files,
                need.quoted_metadata_binding(),
            ))
            .is_none()
    );
    let next_round = installed.materializer(&controls, context(), &bindings);
    let OriginalCatalogLookup::Metadata(retry) = next_round
        .begin_original_metadata_lookup(need, &controls)
        .unwrap()
    else {
        panic!("a resource failure must leave the metadata request retryable");
    };
    assert_eq!(retry.planning_pin.control_runtime_id(), exact_runtime);
    assert_eq!(*controls.acquired.lock().unwrap(), [exact_runtime; 2]);
}

fn assert_catalog_refusal(
    error: SqlCompileError,
    kind: CatalogApplicationErrorKind,
    message: &str,
) {
    let SqlCompileError::CompilationSource(source) = error else {
        panic!("the original catalog failure must be preserved");
    };
    let actual = source.downcast_ref::<CatalogApplicationError>().unwrap();
    assert_eq!(actual.kind(), kind);
    assert!(actual.to_string().contains(message));
}

#[tokio::test(flavor = "current_thread")]
async fn quoted_metadata_fences_displaced_catalog_and_wrong_planning_pin_before_connector_read() {
    let installed = InstalledIcebergCatalog::new().await;
    let bindings = Arc::new(QueryTableBindingStore::try_new().unwrap());
    let quoted = installed.quoted_preparation(&bindings);
    let [need] = quoted.needs() else {
        panic!("one quoted relation need");
    };

    let replacement_reads = Arc::new(Counts::default());
    let alternate_host = ConnectorControlHost::new();
    novarocks_catalog::test_support::register_binding(
        &alternate_host,
        binding_at_epoch(1, replacement_reads.clone()),
    )
    .unwrap();
    let wrong_controls = CountedInstalledControls::new(&alternate_host);
    let wrong = installed.materializer(&wrong_controls, context(), &bindings);
    assert_catalog_refusal(
        wrong.resolve_relation_fact_async(need).await.unwrap_err(),
        CatalogApplicationErrorKind::Conflict,
        "metadata alias planning pin differs",
    );
    assert_eq!(wrong_controls.acquired.lock().unwrap().len(), 1);

    novarocks_catalog::test_support::retire_current(&installed.controls, &ice()).unwrap();
    novarocks_catalog::test_support::register_binding(
        &installed.controls,
        binding_at_epoch(2, replacement_reads.clone()),
    )
    .unwrap();
    let controls = CountedInstalledControls::new(&installed.controls);
    let displaced = installed.materializer(&controls, context(), &bindings);
    assert_catalog_refusal(
        displaced
            .resolve_relation_fact_async(need)
            .await
            .unwrap_err(),
        CatalogApplicationErrorKind::Conflict,
        "catalog generation changed while resolving a metadata alias",
    );
    assert!(controls.acquired.lock().unwrap().is_empty());

    for counts in [&installed.counts, &replacement_reads] {
        assert!(counts.table_requests.lock().unwrap().is_empty());
        assert_eq!(counts.table_prepare.load(Ordering::Relaxed), 0);
        assert_eq!(counts.table_load.load(Ordering::Relaxed), 0);
        assert_eq!(counts.view_prepare.load(Ordering::Relaxed), 0);
        assert_eq!(counts.reference.load(Ordering::Relaxed), 0);
    }
    assert!(bindings.captured_bindings().is_empty());
}

#[tokio::test(flavor = "current_thread")]
async fn suffix_access_survives_aliases_and_memo_hits_without_a_base_table_probe() {
    with_gate(|gate, context| Box::pin(check_suffix_reads(gate, context))).await;
}

async fn check_suffix_reads(gate: &Arc<MvRefreshPreparationIo>, context: &ConnectorRequestContext) {
    use crate::fixtures::functions::{Aggregate, Value, installed};
    use novarocks_access_control::{
        AccessError, AccessSubject, CatalogAction, StatementAccess, TableName,
    };
    use novarocks_access_control_testkit::{Call, TestPolicy};
    use novarocks_sql::compiler::{SqlPreparedParameters, SqlSessionContext};

    let sealed = installed(&[&Aggregate, &Value]);
    let installed = InstalledIcebergCatalog::new().await;
    let controls = CountedInstalledControls::new(&installed.controls);
    let bindings = Arc::new(QueryTableBindingStore::try_new().unwrap());
    let catalog = installed.materializer(&controls, context.clone(), &bindings);
    let initial = installed.quoted_preparation(&bindings);
    let _ = drive_metadata_read(gate, context, &catalog, &controls, &initial.needs()[0]).await;
    let session = SqlSessionContext {
        current_catalog: Some("ice".into()),
        current_database: "db".into(),
        sql_semantics: Default::default(),
        optimizer_settings: Default::default(),
    };
    let policy = Arc::new(TestPolicy::default());
    policy.decide(|subject, call| {
        let Call::Catalog(_, CatalogAction::SelectFromColumns { table, .. }) = call else {
            panic!("expected SELECT")
        };
        match (subject.user().as_ref(), table.table.as_str()) {
            ("base-reader", "orders") | ("metadata-reader", "orders$files") => Ok(()),
            _ => Err(AccessError::Denied("Cannot select relation".into())),
        }
    });
    for (sql, expected) in [
        (
            r#"SELECT count(*) FROM ice.db."orders$files""#,
            vec![vec![]],
        ),
        (
            r#"SELECT count(*) FROM ice.db."orders$files" WHERE x IS NOT NULL"#,
            vec![vec!["x"]],
        ),
        (
            r#"SELECT count(*) FROM ice.db."orders$files" a JOIN ice.db."orders$files" b ON a.x=b.x"#,
            vec![vec!["x"], vec!["x"]],
        ),
    ] {
        let query = novarocks_sql_parser::parser::parse_query(sql).unwrap();
        let parameters = SqlPreparedParameters::describe_query(&query);
        let qualifications = bindings
            .observe_catalog_qualifications(&[ice()], Some(installed.application.as_ref()))
            .unwrap();
        let mut preparation = SqlCapturedCatalogPreparation::try_new_description(
            query,
            &parameters,
            &session,
            SqlCompileControl::unbounded(),
            qualifications,
        )
        .unwrap();
        while !preparation.needs().is_empty() {
            let mut facts = Vec::new();
            for need in preparation.needs() {
                facts.push(catalog.resolve_relation_fact_async(need).await.unwrap());
            }
            preparation = preparation
                .continue_catalog(facts.into_boxed_slice())
                .unwrap();
        }
        let description = preparation
            .describe(
                &parameters,
                &session,
                sealed.metadata(),
                crate::application::test_constant_policy(),
                None,
                None,
            )
            .unwrap();
        assert_eq!(description.relation_access.len(), expected.len());
        for (read, columns) in description.relation_access.iter().zip(expected) {
            assert_eq!(read.relation().unwrap().relation.table, "orders$files");
            assert_eq!(
                read.relation().unwrap().columns,
                columns.into_iter().map(str::to_owned).collect()
            );
            for user in ["metadata-reader", "base-reader"] {
                let access = StatementAccess {
                    subject: AccessSubject::new(user, vec![]).unwrap(),
                    policy: policy.clone(),
                };
                let result = crate::query_execution::completion_facts::check_access_record(
                    context.stop(),
                    &access,
                    read,
                )
                .await;
                if user == "metadata-reader" {
                    result.unwrap();
                } else {
                    assert!(
                        matches!(result,Err(SqlCompileError::Analyze(error)) if error.kind() == novarocks_sql::analyze_error::AnalyzeErrorKind::PermissionDenied)
                    );
                }
                assert_eq!(
                    policy.calls().last(),
                    Some(&(
                        access.subject,
                        Call::Catalog(
                            "ice".into(),
                            CatalogAction::SelectFromColumns {
                                table: TableName::new("db", "orders$files"),
                                branch: None,
                                columns: read.relation().unwrap().columns.clone(),
                            }
                        )
                    ))
                );
            }
        }
    }
    assert_eq!(installed.counts.table_prepare.load(Ordering::Relaxed), 1);
    assert_eq!(installed.counts.table_load.load(Ordering::Relaxed), 0);
    assert_eq!(installed.counts.reference.load(Ordering::Relaxed), 0);
    assert_eq!(installed.counts.source_prepare.load(Ordering::Relaxed), 0);
    assert_eq!(bindings.captured_bindings().len(), 1);
}

fn check_recovered_qualifications(installed: &InstalledIcebergCatalog) {
    use novarocks_catalog::{CatalogAdmission, CatalogConfigurationAdmission};
    use novarocks_sql::compiler::CatalogQualification;
    struct Initial(CatalogConfigurationAdmission);
    impl CatalogApplicationPort for Initial {
        fn admit_catalog(&self, _: &CatalogName) -> CatalogAdmission {
            panic!("qualification must not perform runtime admission")
        }
        fn admit_catalog_configuration(&self, name: &CatalogName) -> CatalogConfigurationAdmission {
            assert_eq!(name, &ice());
            self.0.clone()
        }
    }
    for (initial, expected) in [
        (
            CatalogConfigurationAdmission::Absent,
            CatalogQualification::Absent,
        ),
        (
            CatalogConfigurationAdmission::Unavailable {
                reason: "catalog is unavailable".into(),
            },
            CatalogQualification::Unavailable,
        ),
    ] {
        let scope = QueryTableBindingStore::try_new().unwrap();
        let first = scope
            .observe_catalog_qualifications(&[ice()], Some(&Initial(initial)))
            .unwrap();
        assert_eq!(first.observation(&ice()), Some(&expected));
        let recovered = installed.application.as_ref();
        let again = scope
            .observe_catalog_qualifications(&[ice()], Some(recovered))
            .unwrap();
        assert_eq!(again.observation(&ice()), Some(&expected));
        assert!(scope.captured_bindings().is_empty());
        let next = QueryTableBindingStore::try_new().unwrap();
        let fresh = next
            .observe_catalog_qualifications(&[ice()], Some(recovered))
            .unwrap();
        assert!(matches!(
            fresh.observation(&ice()),
            Some(CatalogQualification::Ready { .. })
        ));
        assert!(next.captured_bindings().is_empty());
    }
}
