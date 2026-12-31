// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

use super::*;
use crate::access_binding::IcebergReadBinding;
use crate::catalog_control::IcebergCatalogControlState;
use crate::iceberg::spec::{
    Datum, ManifestList, PartitionSpec, Schema, SortOrder, TableMetadataBuilder,
};
use crate::iceberg::{TableRequirement, TableUpdate};
use crate::resources::IcebergMetadataResources;
use crate::rest_protocol::test_server::{RecordedRequest, Reply, Script, TestServer};

use novarocks_connector_types::{CatalogName, ConnectorName, LocalConnectorBindingEpoch};
use serde_json::json;
use std::sync::mpsc;

const TABLE_ROUTE: &str = "/v1/namespaces/db/tables/t";

#[derive(Deserialize)]
struct StandardCommit {
    requirements: Vec<TableRequirement>,
    updates: Vec<TableUpdate>,
}

struct CatalogState {
    metadata: TableMetadata,
    revision: u32,
    requests: Vec<StandardCommit>,
    issued_unconfirmed: Option<StandardCommit>,
    fail_reads_after_commit: bool,
    reject_next: bool,
}

impl CatalogState {
    fn location(&self) -> String {
        format!(
            "{}/metadata/rest-v{}.json",
            self.metadata.location(),
            self.revision
        )
    }

    fn read(&self) -> Reply {
        Reply::json(
            200,
            &json!({
                "metadata-location": self.location(),
                "metadata": self.metadata,
            }),
        )
    }

    fn commit(&mut self, incoming: StandardCommit) -> Reply {
        if std::mem::take(&mut self.reject_next) {
            self.requests.push(incoming);
            return Reply::json(
                409,
                &json!({"error":{"message":"concurrent commit","type":"CommitFailedException","code":409}}),
            );
        }
        let result = incoming
            .requirements
            .iter()
            .try_for_each(|requirement| requirement.check(Some(&self.metadata)));
        if let Err(error) = result {
            self.requests.push(incoming);
            return Reply::json(
                409,
                &json!({"error": {
                    "message": error.message(), "type": "CommitFailedException", "code": 409
                }}),
            );
        }
        let mut next = self.metadata.clone().into_builder(Some(self.location()));
        for update in &incoming.updates {
            next = update.clone().apply(next).unwrap();
        }
        self.metadata = next.build().unwrap().metadata;
        self.revision += 1;
        self.requests.push(incoming);
        self.read()
    }
}

pub(super) struct RestTarget {
    pub(super) connector: Arc<IcebergMetadata>,
    server: TestServer,
    state: Arc<Mutex<CatalogState>>,
    runtime: tokio::runtime::Runtime,
    _warehouse: tempfile::TempDir,
}

impl RestTarget {
    fn new(on_commit: impl Fn(&RecordedRequest, usize) -> bool + Send + Sync + 'static) -> Self {
        Self::with_source(
            move |request, index, _| on_commit(request, index),
            None,
            None,
        )
    }

    pub(super) fn with_s3(source: novarocks_fs::ObjectStoreConfig) -> Self {
        Self::with_source(|_, _, _| false, Some(source), None)
    }

    pub(super) fn with_s3_spawner(
        source: novarocks_fs::ObjectStoreConfig,
        spawner: Arc<dyn novarocks_fs::FileIoSpawner>,
    ) -> Self {
        Self::with_source(|_, _, _| false, Some(source), Some(spawner))
    }

    fn with_source(
        on_commit: impl Fn(&RecordedRequest, usize, &Mutex<CatalogState>) -> bool
        + Send
        + Sync
        + 'static,
        source: Option<novarocks_fs::ObjectStoreConfig>,
        spawner: Option<Arc<dyn novarocks_fs::FileIoSpawner>>,
    ) -> Self {
        let warehouse = tempfile::tempdir().unwrap();
        let location = if source.is_some() {
            "s3://source-bucket/catalog/db/t".to_owned()
        } else {
            format!("file://{}/db/t", warehouse.path().display())
        };
        let schema = Schema::builder()
            .with_fields(vec![
                NestedField::optional(1, "value", Type::Primitive(PrimitiveType::Long)).into(),
            ])
            .build()
            .unwrap();
        let metadata = TableMetadataBuilder::new(
            schema,
            PartitionSpec::unpartition_spec(),
            SortOrder::unsorted_order(),
            location,
            FormatVersion::V2,
            HashMap::from([
                ("commit.retry.num-retries".into(), "2".into()),
                ("commit.retry.min-wait-ms".into(), "0".into()),
                ("commit.retry.max-wait-ms".into(), "0".into()),
            ]),
        )
        .unwrap()
        .build()
        .unwrap()
        .metadata;
        let state = Arc::new(Mutex::new(CatalogState {
            metadata,
            revision: 1,
            requests: vec![],
            issued_unconfirmed: None,
            fail_reads_after_commit: false,
            reject_next: false,
        }));
        let loads = Arc::clone(&state);
        let commits = Arc::clone(&state);
        let server = TestServer::start(
            Script::new()
                .on("GET", "/v1/config", Reply::config(&[], &[], None))
                .on(
                    "GET",
                    "/v1/namespaces/db",
                    Reply::json(200, &json!({"namespace":["db"], "properties":{}})),
                )
                .on_fn("GET", TABLE_ROUTE, move |_, _| {
                    let state = loads.lock().unwrap();
                    if state.fail_reads_after_commit && state.revision > 1 {
                        Reply::json(
                            404,
                            &json!({"error": {"type": "NoSuchTableException",
                            "code": 404, "message": "injected table loss during finalization"}}),
                        )
                    } else {
                        state.read()
                    }
                })
                .on_fn("POST", TABLE_ROUTE, move |request, index| {
                    let lose_response = on_commit(request, index, &commits);
                    let incoming = serde_json::from_slice(&request.body).unwrap();
                    let mut state = commits.lock().unwrap();
                    if lose_response {
                        state.issued_unconfirmed = Some(incoming);
                        Reply::CloseAfterRequest
                    } else {
                        state.commit(incoming)
                    }
                }),
        );
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let configuration = crate::catalog_config::parse_catalog_configuration(
            "ice",
            &[
                ("iceberg.catalog.type".into(), "rest".into()),
                ("iceberg.catalog.uri".into(), server.url()),
                ("iceberg.add-files-procedure.enabled".into(), "true".into()),
            ],
        )
        .unwrap();
        let handle = runtime.handle();
        let binding = IcebergReadBinding::new(
            source,
            novarocks_fs::FsAccessResolver::new(),
            Arc::new(novarocks_fs::TokioFileIoRuntime::new(handle.clone())),
            novarocks_fs::TokioRefreshExecutor::shared(handle.clone()),
            spawner
                .unwrap_or_else(|| Arc::new(novarocks_fs::TokioFileIoSpawner::new(handle.clone()))),
        );
        let context = Arc::new(
            IcebergMetadataContext::try_new(
                IcebergCatalogControlState::new(configuration),
                IcebergMetadataResources::new(binding, handle.clone()),
            )
            .unwrap(),
        );
        let connector = Arc::new(IcebergMetadata::new(
            CatalogConnectorBinding {
                connector_name: ConnectorName::parse("iceberg").unwrap(),
                catalog_name: CatalogName::parse("ice").unwrap(),
            },
            LocalConnectorBindingEpoch::from_bytes([8; 16]),
            context,
        ));
        Self {
            connector,
            server,
            state,
            runtime,
            _warehouse: warehouse,
        }
    }
}

fn manifest_list(request: &StandardCommit) -> ManifestList {
    let location = request
        .updates
        .iter()
        .find_map(|update| match update {
            TableUpdate::AddSnapshot { snapshot } => Some(snapshot.manifest_list()),
            _ => None,
        })
        .expect("regular REST append snapshot");
    let bytes = std::fs::read(location.strip_prefix("file://").unwrap_or(location)).unwrap();
    ManifestList::parse_with_version(&bytes, FormatVersion::V2).unwrap()
}

fn assert_existing_empty_main(request: &StandardCommit, uuid: uuid::Uuid) {
    assert!(
        request
            .requirements
            .contains(&TableRequirement::UuidMatch { uuid })
    );
    assert!(
        request
            .requirements
            .contains(&TableRequirement::RefSnapshotIdMatch {
                r#ref: "main".into(),
                snapshot_id: None,
            }),
        "{:?}",
        request.requirements
    );
}

#[test]
fn rest_concurrent_registration_rechecks_paths_and_reuses_added_manifests() {
    for same_path in [true, false] {
        let (issued, observed) = mpsc::channel::<Vec<u8>>();
        let (release, permit) = mpsc::channel();
        let permit = Mutex::new(permit);
        let target = RestTarget::new(move |request, index| {
            if index == 0 {
                issued.send(request.body.clone()).unwrap();
                permit
                    .lock()
                    .unwrap()
                    .recv_timeout(Duration::from_secs(20))
                    .unwrap();
            }
            false
        });
        let source = tempfile::tempdir().unwrap();
        let a = external_file(&source.path().join("a.parquet"), vec![Some(5)], None, None);
        let b = external_file(
            &source.path().join("b.parquet"),
            vec![Some(9)],
            Some(1),
            None,
        );
        let a_location = format!("file://{}", a.display());
        let b_location = format!("file://{}", b.display());
        let budget = Budget::new(8 * 1024 * 1024);
        let first = IcebergDataMutationAdapter::try_new(Arc::clone(&target.connector)).unwrap();
        let first_request = request(
            &first,
            &target.connector,
            a_location.clone(),
            context(&novarocks_resource_api::stop::StopSource::new()),
            &budget,
        );
        let (first_commit, a_manifest) = std::thread::scope(|scope| {
            let in_flight = scope.spawn(move || first.execute(first_request).unwrap());
            let body = observed.recv_timeout(Duration::from_secs(15)).unwrap();
            let frozen: StandardCommit = serde_json::from_slice(&body).unwrap();
            let a_manifest = manifest_list(&frozen).entries()[0].manifest_path.clone();
            assert_existing_empty_main(&frozen, target.state.lock().unwrap().metadata.uuid());
            let winner = if same_path { &a_location } else { &b_location };
            let won = execute(&target.connector, winner.as_str(), &budget);
            release.send(()).unwrap();
            assert_committed(
                won,
                1,
                1,
                std::fs::metadata(if same_path { &a } else { &b })
                    .unwrap()
                    .len(),
            );
            (in_flight.join().unwrap(), a_manifest)
        });
        let table = read_table(&target.connector);
        let files = live_files(&target.runtime, &table);
        let state = target.state.lock().unwrap();
        assert_eq!(state.requests.len(), if same_path { 2 } else { 3 });
        assert_eq!(state.revision, if same_path { 2 } else { 3 });
        if same_path {
            assert_failure(
                first_commit,
                connector_reason::ICEBERG_COMMIT_ERROR,
                &format!("Failed to add files: File already exists: {a_location}"),
            );
            assert_eq!(files.len(), 1);
            assert_eq!(files[0].file_path(), a_location);
            assert!(!Path::new(a_manifest.strip_prefix("file://").unwrap_or(&a_manifest)).exists());
        } else {
            assert_committed(first_commit, 1, 1, std::fs::metadata(a).unwrap().len());
            assert_eq!(files.len(), 2);
            assert!(mapping_update(&state.requests[2]).is_none());
            let updated = manifest_list(&state.requests[2]);
            assert!(
                updated
                    .entries()
                    .iter()
                    .any(|desc| desc.manifest_path == a_manifest)
            );
            assert!(state.requests[2].requirements.iter().any(|req|
                matches!(req, TableRequirement::RefSnapshotIdMatch { r#ref, snapshot_id: Some(_) } if r#ref == "main")
            ));
        }
        assert_eq!(budget.held.load(Ordering::SeqCst), 0);
    }
}

// Install a competing schema-only commit between the first prepare and POST.
// The cached duplicate check stays valid, but file bindings may have changed.
#[test]
fn registration_rechecks_the_entire_batch_after_a_schema_only_conflict() {
    for compatible in [true, false] {
        let target = RestTarget::with_source(
            move |_, index, catalog| {
                if index == 0 {
                    let mut state = catalog.lock().unwrap();
                    let original = &state.metadata;
                    let mut fields = original.current_schema().as_struct().fields().to_vec();
                    if compatible {
                        fields.push(Arc::new(NestedField::optional(
                            2,
                            "extra",
                            Type::Primitive(PrimitiveType::Long),
                        )));
                    } else {
                        fields[0] = Arc::new(NestedField::optional(
                            1,
                            "value",
                            Type::Primitive(PrimitiveType::String),
                        ));
                    }
                    let schema = Schema::builder().with_fields(fields).build().unwrap();
                    let next = original
                        .clone()
                        .into_builder(Some(state.location()))
                        .add_current_schema(schema)
                        .unwrap()
                        .build()
                        .unwrap()
                        .metadata;
                    assert_eq!(next.uuid(), original.uuid());
                    assert_eq!(
                        next.default_partition_spec_id(),
                        original.default_partition_spec_id()
                    );
                    assert_eq!(next.current_snapshot_id(), None);
                    state.metadata = next;
                    state.revision += 1;
                }
                false
            },
            None,
            None,
        );
        let dir = tempfile::tempdir().unwrap();
        let paths = [5, 9].map(|v| {
            external_file(
                &dir.path().join(format!("{v}.parquet")),
                vec![Some(v)],
                (v == 5).then_some(1),
                None,
            )
        });
        let bytes = paths
            .iter()
            .map(|path| std::fs::metadata(path).unwrap().len())
            .sum();
        let budget = Budget::new(8 * 1024 * 1024);
        let outcome = execute(
            &target.connector,
            format!("file://{}", dir.path().display()),
            &budget,
        );
        let state = target.state.lock().unwrap();
        assert!(paths.iter().all(|path| path.exists()));
        let schema_id = state.metadata.current_schema_id();
        assert!(state.requests[0].requirements.iter().any(|req|
            matches!(req, TableRequirement::CurrentSchemaIdMatch { current_schema_id } if *current_schema_id != schema_id)));
        if compatible {
            assert_committed(outcome, 2, 2, bytes);
            assert_eq!(state.requests.len(), 2);
            assert!(
                !mapping_update(&state.requests[0])
                    .unwrap()
                    .contains("extra")
            );
            assert!(
                mapping_update(&state.requests[1])
                    .unwrap()
                    .contains("extra")
            );
            assert!(state.requests[1].requirements.contains(
                &TableRequirement::CurrentSchemaIdMatch {
                    current_schema_id: schema_id,
                }
            ));
            assert!(state.metadata.current_snapshot_id().is_some());
        } else {
            assert_failure(
                outcome,
                connector_reason::ICEBERG_COMMIT_ERROR,
                "Failed to add files: Iceberg append field 1 is incompatible with the current schema",
            );
            assert_eq!(state.requests.len(), 1);
            assert_eq!(state.metadata.current_snapshot_id(), None);
        }
        assert_eq!(budget.held.load(Ordering::SeqCst), 0);
    }
}

const MAPPING: &str = TableProperties::PROPERTY_DEFAULT_NAME_MAPPING;

fn mapping_update(commit: &StandardCommit) -> Option<&str> {
    commit.updates.iter().find_map(|update| match update {
        TableUpdate::SetProperties { updates } => updates.get(MAPPING).map(String::as_str),
        _ => None,
    })
}

#[test]
fn rest_installs_a_mapping_with_the_first_append_only() {
    for input in ["empty", "embedded", "mapped"] {
        let target = RestTarget::new(|_, _| false);
        let dir = tempfile::tempdir().unwrap();
        let budget = Budget::new(8 * 1024 * 1024);
        let bytes = if input == "empty" {
            0
        } else {
            let path = external_file(
                &dir.path().join("data.parquet"),
                vec![Some(5)],
                (input == "embedded").then_some(1),
                None,
            );
            std::fs::metadata(path).unwrap().len()
        };
        let count = u32::from(bytes > 0);
        assert_committed(
            execute(
                &target.connector,
                format!("file://{}", dir.path().display()),
                &budget,
            ),
            count,
            u64::from(count),
            bytes,
        );
        let empty = tempfile::tempdir().unwrap();
        assert_committed(
            execute(
                &target.connector,
                format!("file://{}", empty.path().display()),
                &budget,
            ),
            0,
            0,
            0,
        );
        let state = target.state.lock().unwrap();
        let [first, second] = state.requests.as_slice() else {
            panic!("one request per append")
        };
        assert_existing_empty_main(first, state.metadata.uuid());
        assert_eq!(
            mapping_update(first),
            Some(state.metadata.properties()[MAPPING].as_str())
        );
        assert!(mapping_update(second).is_none());
        assert_eq!(manifest_list(first).entries().is_empty(), input == "empty");
        for request in [first, second] {
            assert!(
                request
                    .requirements
                    .iter()
                    .any(|r| matches!(r, TableRequirement::CurrentSchemaIdMatch { .. }))
            );
            assert!(
                request
                    .requirements
                    .iter()
                    .any(|r| matches!(r, TableRequirement::DefaultSpecIdMatch { .. }))
            );
            assert!(
                request
                    .updates
                    .iter()
                    .any(|u| matches!(u, TableUpdate::SetSnapshotRef { .. }))
            );
        }
        assert_eq!(budget.held.load(Ordering::SeqCst), 0);
    }
}

fn change_mapping(state: &mut CatalogState, mapping: Option<&str>) {
    let update = match mapping {
        Some(raw) => TableUpdate::SetProperties {
            updates: HashMap::from([(MAPPING.into(), raw.to_owned())]),
        },
        None => TableUpdate::RemoveProperties {
            removals: [MAPPING.to_owned()].into_iter().collect(),
        },
    };
    let builder = state.metadata.clone().into_builder(Some(state.location()));
    state.metadata = update.apply(builder).unwrap().build().unwrap().metadata;
    state.revision += 1;
}

#[test]
fn registration_rechecks_mapping_only_changes_even_when_main_and_schema_are_unchanged() {
    let original = r#"[{"field-id":1,"names":["value"]}]"#;
    let compatible = r#"[ {"field-id":1,"names":["VALUE","old"]}, {"names":["unused"]} ]"#;
    let incompatible = r#"[{"field-id":1,"names":["old"]}]"#;
    for (before, after, allowed) in [
        (None, Some(compatible), true),
        (Some(original), Some(compatible), true),
        (None, Some(incompatible), false),
        (Some(original), None, false),
    ] {
        let target = RestTarget::with_source(
            move |_, index, catalog| {
                if index == 0 {
                    let mut state = catalog.lock().unwrap();
                    change_mapping(&mut state, after);
                    state.reject_next = true;
                }
                false
            },
            None,
            None,
        );
        if before.is_some() {
            change_mapping(&mut target.state.lock().unwrap(), before);
        }
        let dir = tempfile::tempdir().unwrap();
        let path = external_file(&dir.path().join("data.parquet"), vec![Some(5)], None, None);
        let budget = Budget::new(8 * 1024 * 1024);
        let result = execute(
            &target.connector,
            format!("file://{}", path.display()),
            &budget,
        );
        let state = target.state.lock().unwrap();
        assert_eq!(
            mapping_update(&state.requests[0]).is_some(),
            before.is_none()
        );
        assert_eq!(
            state.metadata.properties().get(MAPPING).map(String::as_str),
            after
        );
        if allowed {
            assert_committed(result, 1, 1, std::fs::metadata(path).unwrap().len());
            assert_eq!(state.requests.len(), 2);
            assert!(mapping_update(&state.requests[1]).is_none());
        } else {
            assert!(
                matches!(result, ExternalMutationOutcome::KnownUncommitted { .. }),
                "{result:?}"
            );
            assert_eq!(state.requests.len(), 1);
            assert!(state.metadata.current_snapshot_id().is_none());
            assert!(path.exists());
        }
        assert_eq!(budget.held.load(Ordering::SeqCst), 0);
    }
}

#[test]
fn rest_lost_registration_response_retains_exact_evidence_until_reconciliation() {
    let target = RestTarget::new(|_, index| index == 0);
    let dir = tempfile::tempdir().unwrap();
    let path = external_file(
        &dir.path().join("exact.parquet"),
        vec![Some(5)],
        Some(1),
        None,
    );
    let original = std::fs::read(&path).unwrap();
    let budget = Budget::new(8 * 1024 * 1024);
    let adapter = IcebergDataMutationAdapter::try_new(Arc::clone(&target.connector)).unwrap();
    let execution = request(
        &adapter,
        &target.connector,
        format!("file://{}", path.display()),
        context(&novarocks_resource_api::stop::StopSource::new()),
        &budget,
    );
    let facts = execution.plan.facts().clone();
    let frozen = Arc::downgrade(execution.plan.frozen::<PlannedIcebergMutation>().unwrap());
    let original_context = execution.context.clone();
    let outcome = adapter.execute(execution).unwrap();
    let ExternalMutationOutcome::CommitUnknown { evidence, failure } = outcome else {
        panic!("expected unknown after accepted request lost its response: {outcome:?}");
    };
    assert_eq!(
        failure.failure_fact().reason(),
        connector_reason::ICEBERG_COMMIT_STATE_UNKNOWN
    );
    assert_eq!(budget.held.load(Ordering::SeqCst), 0);
    assert!(frozen.upgrade().is_none());
    assert!(evidence.connector_payload().is_empty());
    let (journal, entry) = PublicationJournal::<DataPublication>::from_evidence(&evidence)
        .unwrap()
        .unwrap();
    let original_receipt = journal.entry_applied_facts(entry).unwrap().receipt;
    assert_eq!(
        original_receipt.summary(),
        ConnectorDataMutationPlanSummary::new(1, 1, original.len() as u64)
    );
    {
        let mut state = target.state.lock().unwrap();
        let frozen = state
            .issued_unconfirmed
            .take()
            .expect("one issued unknown request");
        let manifest = manifest_list(&frozen);
        assert_eq!(manifest.entries().len(), 1);
        let path = &manifest.entries()[0].manifest_path;
        assert!(Path::new(path.strip_prefix("file://").unwrap_or(path)).exists());
        let _ = state.commit(frozen);
    }
    let reconciled = adapter
        .reconcile(
            ConnectorDataMutationReconcileRequest::try_new(
                &facts,
                evidence,
                original_context.after_external_effect(),
            )
            .unwrap(),
        )
        .unwrap();
    assert_eq!(
        assert_committed(reconciled, 1, 1, original.len() as u64),
        original_receipt
    );
    assert!(frozen.upgrade().is_none());
    assert_eq!(target.server.requests_to("POST", TABLE_ROUTE).len(), 1);
    assert_eq!(std::fs::read(path).unwrap(), original);
    let files = live_files(&target.runtime, &read_table(&target.connector));
    assert_eq!(files.len(), 1);
    assert_eq!(files[0].lower_bounds()[&1], Datum::long(5));
}

#[test]
fn registration_keeps_the_applied_count_when_necessary_finalization_fails() {
    let target = RestTarget::new(|_, _| false);
    target.state.lock().unwrap().fail_reads_after_commit = true;
    let dir = tempfile::tempdir().unwrap();
    let file = external_file(
        &dir.path().join("rows.parquet"),
        vec![Some(5)],
        Some(1),
        None,
    );
    let budget = Budget::new(8 * 1024 * 1024);
    let outcome = execute(
        &target.connector,
        format!("file://{}", file.display()),
        &budget,
    );
    let ExternalMutationOutcome::KnownCommitted {
        receipt,
        effect: ExternalMutationEffect::Applied,
        finalization: ExternalMutationFinalization::Failed(_),
        ..
    } = outcome
    else {
        panic!("expected failed finalization on a proven commit: {outcome:?}")
    };
    assert_eq!(receipt.summary().file_count(), 1);
    assert_eq!(target.server.requests_to("POST", TABLE_ROUTE).len(), 1);
    assert_eq!(target.state.lock().unwrap().metadata.snapshots().count(), 1);
    target.state.lock().unwrap().fail_reads_after_commit = false;
    assert_eq!(
        live_files(&target.runtime, &read_table(&target.connector)).len(),
        1
    );
    assert_eq!(budget.held.load(Ordering::SeqCst), 0);
}

#[test]
fn registration_reconciliation_requires_the_expected_snapshot_uuid_and_entire_marker() {
    #[derive(Clone, Copy, Debug)]
    enum Observation {
        Missing,
        OtherTable,
        DifferentMarker,
        Cancelled,
        LatePositive,
        Expired,
    }
    for observation in [
        Observation::Missing,
        Observation::OtherTable,
        Observation::DifferentMarker,
        Observation::Cancelled,
        Observation::LatePositive,
        Observation::Expired,
    ] {
        let target = RestTarget::new(|_, index| index == 0);
        let stop = StopSource::new();
        let budget = Budget::new(8 * 1024 * 1024);
        let adapter = IcebergDataMutationAdapter::try_new(Arc::clone(&target.connector)).unwrap();
        let dir = tempfile::tempdir().unwrap();
        let file = external_file(
            &dir.path().join("one.parquet"),
            vec![Some(1)],
            Some(1),
            None,
        );
        let original = context(&stop);
        let execution = request(
            &adapter,
            &target.connector,
            format!("file://{}", file.display()),
            original.clone(),
            &budget,
        );
        let facts = execution.plan.facts().clone();
        let ExternalMutationOutcome::CommitUnknown { evidence, .. } =
            adapter.execute(execution).unwrap()
        else {
            panic!("expected a lost reply");
        };
        let mut context = original.after_external_effect();
        {
            let mut state = target.state.lock().unwrap();
            let frozen = state.issued_unconfirmed.take().unwrap();
            if !matches!(observation, Observation::Missing) {
                let _ = state.commit(frozen);
                assert!(state.metadata.current_snapshot_id().is_some());
            }
            match observation {
                Observation::Missing => {}
                Observation::OtherTable | Observation::DifferentMarker => {
                    let mut metadata = serde_json::to_value(&state.metadata).unwrap();
                    if matches!(observation, Observation::OtherTable) {
                        metadata["table-uuid"] = json!(uuid::Uuid::new_v4());
                    } else {
                        // Keep the identity digest and operation id. A changed count alone invalidates the proof.
                        let marker = &mut metadata["snapshots"][0]["summary"][MARKER_PROPERTY];
                        let mut decoded: IcebergDataMutationMarkerV1 =
                            serde_json::from_str(marker.as_str().unwrap()).unwrap();
                        decoded.file_count += 1;
                        *marker = json!(serde_json::to_string(&decoded).unwrap());
                    }
                    state.metadata = serde_json::from_value(metadata).unwrap();
                }
                Observation::Cancelled | Observation::LatePositive => {
                    stop.request_stop();
                    if matches!(observation, Observation::LatePositive) {
                        let (journal, entry) =
                            PublicationJournal::<DataPublication>::from_evidence(&evidence)
                                .unwrap()
                                .unwrap();
                        let descriptor = journal.entry_descriptor(entry).unwrap();
                        let actual = descriptor
                            .attribution
                            .observe_table_metadata(&state.metadata)
                            .unwrap();
                        journal
                            .append_positive_proof_with_finalization(
                                descriptor.key,
                                actual,
                                ExternalMutationFinalization::Complete,
                            )
                            .unwrap();
                    }
                }
                Observation::Expired => context = context.with_earlier_deadline(Instant::now()),
            }
        }
        let reads = target.server.requests_to("GET", TABLE_ROUTE).len();
        let result = adapter
            .reconcile(
                ConnectorDataMutationReconcileRequest::try_new(&facts, evidence, context).unwrap(),
            )
            .unwrap();
        let after = target.server.requests_to("GET", TABLE_ROUTE).len();
        if matches!(observation, Observation::LatePositive) {
            assert_committed(result, 1, 1, std::fs::metadata(file).unwrap().len());
        } else {
            assert!(
                matches!(result, ExternalMutationOutcome::CommitUnknown { .. }),
                "{observation:?}: {result:?}"
            );
        }
        if matches!(
            observation,
            Observation::LatePositive | Observation::Cancelled | Observation::Expired
        ) {
            assert_eq!(after, reads, "{observation:?}");
        } else {
            assert!(after > reads, "{observation:?}");
        }
        assert_eq!(target.server.requests_to("POST", TABLE_ROUTE).len(), 1);
        assert_eq!(budget.held.load(Ordering::SeqCst), 0);
    }
}
