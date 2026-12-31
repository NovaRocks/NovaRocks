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

mod rest;

use super::*;
use crate::catalog_control::add_files::tests::fixtures::SourceHttpFixture;
use crate::catalog_control::data_mutation::tests::exact_connector_with_table;
use crate::iceberg::spec::{
    DataFile, FormatVersion, NestedField, PrimitiveType, TableProperties, Type,
};
use arrow::array::{ArrayRef, Int64Array};
use arrow::datatypes::{DataType, Field, Schema as ArrowSchema};
use arrow::record_batch::RecordBatch;
use novarocks_connector_api::connector::{
    ConnectorPayloadByteBudget, ConnectorPayloadRetentionGuard, ConnectorTableRequest,
    ConnectorTableResolution,
};
use novarocks_connector_types::ConnectorAddFilesRecursion;
use novarocks_connector_types::ConnectorTableIdentity;
use novarocks_resource_api::stop::StopSource;
use parquet::arrow::ArrowWriter;
use parquet::file::properties::WriterProperties;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

struct Budget {
    cap: usize,
    held: Arc<AtomicUsize>,
}

impl Budget {
    fn new(cap: usize) -> Arc<Self> {
        Arc::new(Self {
            cap,
            held: Arc::default(),
        })
    }
}

struct Receipt(Arc<AtomicUsize>, usize);

impl Drop for Receipt {
    fn drop(&mut self) {
        self.0.fetch_sub(self.1, Ordering::SeqCst);
    }
}

impl ConnectorPayloadByteBudget for Budget {
    fn reserve_bytes(
        &self,
        bytes: usize,
    ) -> Result<ConnectorPayloadRetentionGuard, ConnectorError> {
        self.held
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |held| {
                held.checked_add(bytes).filter(|total| *total <= self.cap)
            })
            .map_err(|_| {
                ConnectorError::new(
                    ConnectorErrorKind::ResourceExhausted,
                    "original statement payload budget exhausted",
                )
            })?;
        Ok(ConnectorPayloadRetentionGuard::new(Receipt(
            Arc::clone(&self.held),
            bytes,
        )))
    }
}

fn context(stop: &StopSource) -> ConnectorRequestContext {
    ConnectorRequestContext::try_new(
        Instant::now() + Duration::from_secs(120),
        stop.view(),
        novarocks_connector_types::testkit::statement_operation_identity(),
    )
    .unwrap()
}

fn read_table(connector: &IcebergMetadata) -> crate::iceberg::table::Table {
    connector
        .runtime()
        .control_state()
        .invalidate_table_cache("db", "t");
    connector
        .runtime()
        .load_table_for_request("db", "t", &table_context())
        .unwrap()
        .into_table()
}

fn request(
    adapter: &IcebergDataMutationAdapter,
    connector: &IcebergMetadata,
    location: impl Into<Arc<str>>,
    context: ConnectorRequestContext,
    budget: &Arc<Budget>,
) -> ConnectorDataMutationExecuteRequest {
    let table = connector
        .load_table(
            ConnectorTableRequest {
                table: ConnectorTableIdentity {
                    catalog_name: connector.descriptor().catalog_name.clone(),
                    namespace: "db".into(),
                    table: "t".into(),
                },
                resolution: ConnectorTableResolution::StrictBaseTable,
                context: context.clone(),
            },
            &mut novarocks_connector_api::connector::read_stack::ConnectorReadSchemaCreation::new(
                novarocks_scalar_types::ValueTypeStorageLifetime::pure(),
                &mut |_| Ok(()),
                &mut |_| Ok(()),
            ),
        )
        .unwrap();
    let plan = adapter
        .plan_mutation(
            ConnectorDataMutationPlanningRequest::try_new(
                novarocks_connector_types::testkit::connector_mutation_operation_id(),
                adapter.binding_key().clone(),
                ConnectorDataMutationOperation::register_existing_files(
                    table.table,
                    Some(location.into()),
                    Some(ConnectorAddFilesFormat::Parquet),
                    ConnectorAddFilesRecursion::Fail,
                ),
                context.clone(),
            )
            .unwrap(),
        )
        .unwrap();
    assert_eq!(
        plan.facts().summary(),
        ConnectorDataMutationPlanSummary::default()
    );
    ConnectorDataMutationExecuteRequest::new(plan, context)
        .with_registration_byte_author(ConnectorPayloadRetentionGuard::from_byte_budget(
            Arc::clone(budget),
        ))
        .unwrap()
}

fn external_file(
    path: &Path,
    values: Vec<Option<i64>>,
    embedded_id: Option<i32>,
    properties: Option<WriterProperties>,
) -> PathBuf {
    let mut field = Field::new("value", DataType::Int64, true);
    if let Some(id) = embedded_id {
        field = field.with_metadata(HashMap::from([(
            parquet::arrow::PARQUET_FIELD_ID_META_KEY.to_owned(),
            id.to_string(),
        )]));
    }
    let schema = Arc::new(ArrowSchema::new(vec![field]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::new(Int64Array::from(values)) as ArrayRef],
    )
    .unwrap();
    let mut writer =
        ArrowWriter::try_new(std::fs::File::create(path).unwrap(), schema, properties).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    path.to_path_buf()
}

fn execute(
    connector: &Arc<IcebergMetadata>,
    location: impl Into<Arc<str>>,
    budget: &Arc<Budget>,
) -> ExternalMutationOutcome<ConnectorDataMutationReceipt> {
    let adapter = IcebergDataMutationAdapter::try_new(Arc::clone(connector)).unwrap();
    let req = request(
        &adapter,
        connector,
        location,
        context(&StopSource::new()),
        budget,
    );
    adapter.execute(req).unwrap()
}

fn assert_failure(
    outcome: ExternalMutationOutcome<ConnectorDataMutationReceipt>,
    reason: novarocks_failure_types::FailureReason,
    detail: &str,
) {
    let ExternalMutationOutcome::KnownUncommitted {
        failure,
        cleanup: ExternalMutationFinalization::Complete,
    } = outcome
    else {
        panic!("expected known-uncommitted registration, got {outcome:?}");
    };
    assert_eq!(failure.failure_fact().reason(), reason, "{failure}");
    assert_eq!(failure.connector_source().unwrap().message(), detail);
}

fn assert_committed(
    outcome: ExternalMutationOutcome<ConnectorDataMutationReceipt>,
    count: u32,
    rows: u64,
    bytes: u64,
) -> ConnectorDataMutationReceipt {
    let ExternalMutationOutcome::KnownCommitted {
        receipt,
        effect: ExternalMutationEffect::Applied,
        finalization: ExternalMutationFinalization::Complete,
        ..
    } = outcome
    else {
        panic!("expected committed registration, got {outcome:?}");
    };
    assert_eq!(
        receipt.summary(),
        ConnectorDataMutationPlanSummary::new(count, rows, bytes)
    );
    receipt
}

fn live_files(
    runtime: &tokio::runtime::Runtime,
    table: &crate::iceberg::table::Table,
) -> Vec<DataFile> {
    runtime.block_on(async {
        use crate::commit::manifest_sources::SnapshotSources;
        let source = table.metadata();
        let snapshot = source.current_snapshot().unwrap();
        let sources = SnapshotSources::load(source, snapshot, table.file_io(), || Ok(()))
            .await
            .unwrap();
        let mut files = Vec::new();
        sources
            .fold(
                table.file_io(),
                || Ok(()),
                |descriptor| descriptor.content == crate::iceberg::spec::ManifestContentType::Data,
                |entry| {
                    if entry.raw.is_alive() {
                        files.push(entry.raw.data_file().clone());
                    }
                    Ok(())
                },
            )
            .await
            .unwrap();
        files
    })
}

#[test]
fn registration_checks_date_promotion_before_publishing_even_without_statistics() {
    use crate::iceberg::spec::StructType;
    use arrow::array::{Date32Array, Int32Array, StructArray};
    let field = |id: i32, name: &str, ty| {
        Field::new(name, ty, true).with_metadata(HashMap::from([(
            parquet::arrow::PARQUET_FIELD_ID_META_KEY.to_owned(),
            id.to_string(),
        )]))
    };
    for version in [FormatVersion::V1, FormatVersion::V2] {
        let day = Arc::new(Date32Array::from(vec![1])) as ArrayRef;
        let nested = StructArray::from(vec![(
            Arc::new(field(2, "d", DataType::Date32)),
            day.clone(),
        )]);
        for (input, target, success) in [
            (
                day.clone(),
                Type::Primitive(PrimitiveType::Timestamp),
                false,
            ),
            (
                Arc::new(nested) as ArrayRef,
                Type::Struct(StructType::new(vec![Arc::new(NestedField::optional(
                    2,
                    "d",
                    PrimitiveType::Timestamp.into(),
                ))])),
                false,
            ),
            (
                Arc::new(Int32Array::from(vec![42])) as ArrayRef,
                Type::Primitive(PrimitiveType::Long),
                true,
            ),
        ] {
            let (_runtime, _warehouse, connector) = exact_connector_with_table(
                version,
                NestedField::optional(1, "value", target),
                vec![],
                None,
            );
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("dates.parquet");
            let schema = Arc::new(ArrowSchema::new(vec![field(
                1,
                "value",
                input.data_type().clone(),
            )]));
            let props = WriterProperties::builder()
                .set_statistics_enabled(parquet::file::properties::EnabledStatistics::None)
                .build();
            let mut writer = ArrowWriter::try_new(
                std::fs::File::create(&path).unwrap(),
                schema.clone(),
                Some(props),
            )
            .unwrap();
            writer
                .write(&RecordBatch::try_new(schema, vec![input]).unwrap())
                .unwrap();
            writer.close().unwrap();
            let before = read_table(&connector).metadata().current_snapshot_id();
            let outcome = execute(
                &connector,
                format!("file://{}", path.display()),
                &Budget::new(8 * 1024 * 1024),
            );
            if success {
                assert_committed(outcome, 1, 1, std::fs::metadata(&path).unwrap().len());
            } else {
                let ExternalMutationOutcome::KnownUncommitted { failure, .. } = outcome else {
                    panic!("expected rejection, got {outcome:?}")
                };
                assert_eq!(
                    failure.failure_fact().reason(),
                    connector_reason::SOURCE_TYPE_MISMATCH,
                    "{failure}"
                );
                assert_eq!(
                    read_table(&connector).metadata().current_snapshot_id(),
                    before
                );
            }
        }
    }
}

#[test]
fn registration_publishes_real_footer_metrics_and_preserves_external_data() {
    for version in [FormatVersion::V1, FormatVersion::V2] {
        let (runtime, _warehouse, connector) = exact_connector_with_table(
            version,
            NestedField::optional(1, "value", Type::Primitive(PrimitiveType::Long)),
            vec![],
            None,
        );
        let dir = tempfile::tempdir().unwrap();
        let file = external_file(
            &dir.path().join("data.file"),
            vec![Some(7), None, Some(23)],
            Some(1),
            None,
        );
        let original = std::fs::read(&file).unwrap();
        let location = format!("file://{}", file.display());
        let budget = Budget::new(8 * 1024 * 1024);
        assert_committed(
            execute(&connector, location.clone(), &budget),
            1,
            3,
            original.len() as u64,
        );
        assert_eq!(budget.held.load(Ordering::SeqCst), 0);
        let table = read_table(&connector);
        assert_eq!(table.metadata().format_version(), version);
        let [registered]: [DataFile; 1] = live_files(&runtime, &table).try_into().unwrap();
        assert_eq!(registered.file_path(), location);
        assert_eq!(registered.null_value_counts()[&1], 1);
        assert_eq!(registered.value_counts()[&1], 3);
        assert_eq!(
            registered.lower_bounds()[&1],
            crate::iceberg::spec::Datum::long(7)
        );
        assert_eq!(
            registered.upper_bounds()[&1],
            crate::iceberg::spec::Datum::long(23)
        );
        assert_eq!(registered.record_count(), 3);
        assert_failure(
            execute(&connector, location.clone(), &budget),
            connector_reason::ICEBERG_COMMIT_ERROR,
            &format!("Failed to add files: File already exists: {location}"),
        );
        assert_eq!(budget.held.load(Ordering::SeqCst), 0);
        assert_eq!(std::fs::read(&file).unwrap(), original);
        assert_eq!(
            read_table(&connector).metadata().current_snapshot_id(),
            table.metadata().current_snapshot_id()
        );
    }
}

#[test]
fn registration_accepts_mixed_files_and_reuses_published_aliases_verbatim() {
    let directory = tempfile::tempdir().unwrap();
    let source = external_file(
        &directory.path().join("without-id.parquet"),
        vec![Some(7)],
        None,
        None,
    );
    let valid = external_file(
        &directory.path().join("complete.parquet"),
        vec![Some(8)],
        Some(1),
        None,
    );
    let original = std::fs::read(&source).unwrap();
    let valid_bytes = std::fs::read(&valid).unwrap();
    let key = TableProperties::PROPERTY_DEFAULT_NAME_MAPPING;
    for mapping in [
        None,
        Some(r#"[ {"field-id":1,"names":["VALUE","old"]}, {"names":["unused"]} ]"#),
    ] {
        let properties = mapping
            .into_iter()
            .map(|raw| (key.into(), raw.into()))
            .collect();
        let (runtime, warehouse, connector) = exact_connector_with_table(
            FormatVersion::V2,
            NestedField::optional(1, "value", Type::Primitive(PrimitiveType::Long)),
            properties,
            None,
        );
        let budget = Budget::new(8 * 1024 * 1024);
        assert_committed(
            execute(
                &connector,
                format!("file://{}", directory.path().display()),
                &budget,
            ),
            2,
            2,
            (original.len() + valid_bytes.len()) as u64,
        );
        let table = read_table(&connector);
        let raw = &table.metadata().properties()[key];
        if let Some(expected) = mapping {
            assert_eq!(raw, expected);
        } else {
            assert_eq!(
                serde_json::from_str::<serde_json::Value>(raw).unwrap(),
                serde_json::json!([{"field-id":1,"names":["value"]}])
            );
        }
        let files = live_files(&runtime, &table);
        assert_eq!(files.len(), 2);
        let file = files
            .iter()
            .find(|file| file.file_path().ends_with("without-id.parquet"))
            .unwrap();
        assert_eq!(
            file.lower_bounds()[&1],
            crate::iceberg::spec::Datum::long(7)
        );
        assert_eq!(file.value_counts()[&1], 1);
        assert_eq!(
            warehouse
                .requests_to("POST", "/v1/namespaces/db/tables/t")
                .len(),
            1
        );
        assert_eq!(std::fs::read(&source).unwrap(), original);
        assert_eq!(std::fs::read(&valid).unwrap(), valid_bytes);
        assert_eq!(budget.held.load(Ordering::SeqCst), 0);
    }
}

#[test]
fn registration_refuses_missing_ambiguous_or_unallocated_bindings_before_sending_any_file() {
    let dir = tempfile::tempdir().unwrap();
    let path = external_file(&dir.path().join("data.parquet"), vec![Some(7)], None, None);
    for (current, raw) in [
        ("value", r#"[{"field-id":1,"names":["old"]}]"#),
        (
            "value",
            r#"[{"field-id":1,"names":["value"]},{"names":["VALUE"]}]"#,
        ),
        (
            "other",
            r#"[{"field-id":1,"names":["other"]},{"field-id":2,"names":["value"]}]"#,
        ),
    ] {
        let (_runtime, warehouse, connector) = exact_connector_with_table(
            FormatVersion::V2,
            NestedField::optional(1, current, Type::Primitive(PrimitiveType::Long)),
            vec![(
                TableProperties::PROPERTY_DEFAULT_NAME_MAPPING.into(),
                raw.into(),
            )],
            None,
        );
        let budget = Budget::new(8 * 1024 * 1024);
        let before = read_table(&connector);
        let result = execute(&connector, format!("file://{}", path.display()), &budget);
        assert!(
            matches!(result, ExternalMutationOutcome::KnownUncommitted { .. }),
            "{result:?}"
        );
        assert!(
            warehouse
                .requests_to("POST", "/v1/namespaces/db/tables/t")
                .is_empty()
        );
        assert_eq!(
            read_table(&connector).metadata_location(),
            before.metadata_location()
        );
        assert_eq!(budget.held.load(Ordering::SeqCst), 0);
    }
}

#[test]
fn registration_accepts_an_empty_source_through_rest() {
    let (runtime, _warehouse, connector) = exact_connector_with_table(
        FormatVersion::V2,
        NestedField::optional(1, "value", Type::Primitive(PrimitiveType::Long)),
        vec![],
        None,
    );
    let dir = tempfile::tempdir().unwrap();
    let budget = Budget::new(8 * 1024 * 1024);
    assert_committed(
        execute(
            &connector,
            format!("file://{}", dir.path().display()),
            &budget,
        ),
        0,
        0,
        0,
    );
    let empty = read_table(&connector);
    assert!(live_files(&runtime, &empty).is_empty());
    let property = TableProperties::PROPERTY_DEFAULT_NAME_MAPPING;
    assert!(empty.metadata().properties().contains_key(property));

    assert_eq!(budget.held.load(Ordering::SeqCst), 0);
}

#[test]
fn bad_footer_precedes_required_column_and_budget_refuses_without_publication() {
    let (_runtime, _warehouse, connector) = exact_connector_with_table(
        FormatVersion::V2,
        NestedField::required(1, "value", Type::Primitive(PrimitiveType::Long)),
        vec![],
        None,
    );
    let dir = tempfile::tempdir().unwrap();
    let nullable = external_file(
        &dir.path().join("a.parquet"),
        vec![Some(1), None],
        Some(1),
        None,
    );
    let invalid = dir.path().join("z.not-parquet");
    std::fs::write(&invalid, b"not a Parquet file").unwrap();
    let generous = Budget::new(8 * 1024 * 1024);
    assert_failure(
        execute(
            &connector,
            format!("file://{}", dir.path().display()),
            &generous,
        ),
        connector_reason::ICEBERG_COMMIT_ERROR,
        &format!(
            "Failed to add files: Failed to read file footer: file://{}",
            invalid.display()
        ),
    );
    assert_failure(
        execute(
            &connector,
            format!("file://{}", nullable.display()),
            &generous,
        ),
        connector_reason::NOT_NULL_VIOLATION,
        "NULL value not allowed for NOT NULL column: value",
    );
    assert_eq!(generous.held.load(Ordering::SeqCst), 0);

    let tight = Budget::new(1);
    let outcome = execute(&connector, format!("file://{}", nullable.display()), &tight);
    assert!(
        matches!(outcome, ExternalMutationOutcome::KnownUncommitted { failure, .. }
        if failure.kind() == ConnectorMutationFailureKind::ResourceExhausted)
    );
    assert_eq!(tight.held.load(Ordering::SeqCst), 0);
    assert!(
        read_table(&connector)
            .metadata()
            .current_snapshot()
            .is_none()
    );
    assert!(invalid.exists() && nullable.exists());
}

fn large_footer_properties() -> WriterProperties {
    let padding = parquet::file::metadata::KeyValue {
        key: "fixture_padding".into(),
        value: Some("x".repeat(9 * 1024 * 1024)),
    };
    WriterProperties::builder()
        .set_key_value_metadata(Some(vec![padding]))
        .build()
}

#[test]
fn registration_accepts_more_than_the_retired_file_and_footer_extents() {
    let (runtime, _warehouse, connector) = exact_connector_with_table(
        FormatVersion::V2,
        NestedField::optional(1, "value", Type::Primitive(PrimitiveType::Long)),
        vec![],
        None,
    );
    let dir = tempfile::tempdir().unwrap();
    let source = dir.path().join("candidates");
    std::fs::create_dir(&source).unwrap();
    let small = external_file(
        &dir.path().join("small.parquet"),
        vec![Some(7)],
        Some(1),
        None,
    );
    let big = external_file(
        &dir.path().join("big.parquet"),
        vec![Some(8)],
        Some(1),
        Some(large_footer_properties()),
    );
    for n in 0..4097 {
        std::fs::hard_link(&small, source.join(format!("small-{n:05}"))).unwrap();
    }
    for n in 0..8 {
        std::fs::hard_link(&big, source.join(format!("large-{n}"))).unwrap();
    }
    let bytes =
        4097 * std::fs::metadata(small).unwrap().len() + 8 * std::fs::metadata(big).unwrap().len();
    let budget = Budget::new(64 * 1024 * 1024);
    assert_committed(
        execute(&connector, format!("file://{}", source.display()), &budget),
        4105,
        4105,
        bytes,
    );
    assert_eq!(budget.held.load(Ordering::SeqCst), 0);
    assert_eq!(live_files(&runtime, &read_table(&connector)).len(), 4105);
    assert_eq!(std::fs::read_dir(source).unwrap().count(), 4105);
}

#[test]
fn cancellation_during_source_stat_keeps_the_original_until_actual_exit() {
    let dir = tempfile::tempdir().unwrap();
    let local = write_external_parquet(dir.path(), vec![7, 8]);
    let source = SourceHttpFixture::new(std::fs::read(local).unwrap());
    let target = rest::RestTarget::with_s3(source.config());
    let connector = Arc::clone(&target.connector);
    let adapter = IcebergDataMutationAdapter::try_new(Arc::clone(&connector)).unwrap();
    let stop = StopSource::new();
    let budget = Budget::new(8 * 1024 * 1024);
    let req = request(
        &adapter,
        &connector,
        "s3://source-bucket/incoming/a.parquet",
        context(&stop),
        &budget,
    );
    source.arm_stat();
    std::thread::scope(|scope| {
        let (sent, observed) = std::sync::mpsc::channel();
        let running = scope.spawn(move || sent.send(adapter.execute(req)).unwrap());
        source.wait_for_tail();
        stop.request_stop();
        let before_release = observed.recv_timeout(Duration::from_millis(100));
        source.release_tail();
        assert!(matches!(
            before_release,
            Err(std::sync::mpsc::RecvTimeoutError::Timeout)
        ));
        running.join().unwrap();
        let outcome = observed.recv().unwrap().unwrap();
        assert!(
            matches!(outcome, ExternalMutationOutcome::KnownUncommitted { failure, .. }
            if failure.kind() == ConnectorMutationFailureKind::Cancelled)
        );
    });
    let requests = source.requests();
    assert_eq!(
        requests
            .iter()
            .filter(|request| request.method == "HEAD"
                && request.target.ends_with("/incoming/a.parquet"))
            .count(),
        1
    );
    assert!(requests.iter().all(|request| request.range.is_none()));
    assert_eq!(budget.held.load(Ordering::SeqCst), 0);
    assert!(
        read_table(&connector)
            .metadata()
            .current_snapshot()
            .is_none()
    );
}

#[test]
fn registration_uses_the_planned_version_gate_during_a_concurrent_upgrade() {
    let (runtime, warehouse, connector) = exact_connector_with_empty_table();
    let dir = tempfile::tempdir().unwrap();
    let input = write_external_parquet(dir.path(), vec![1, 3]);
    let adapter = IcebergDataMutationAdapter::try_new(Arc::clone(&connector)).unwrap();
    let budget = Budget::new(8 * 1024 * 1024);
    let source = format!("file://{}", input.display());
    let req = request(
        &adapter,
        &connector,
        source,
        context(&StopSource::new()),
        &budget,
    );
    let table = read_table(&connector);
    runtime.block_on(async {
        let endpoint = format!("{}/v1/namespaces/db/tables/t", warehouse.uri());
        let request = crate::rest_protocol::wire::CommitTableRequest {
            identifier: Some(table.identifier().clone()),
            requirements: vec![crate::iceberg::TableRequirement::UuidMatch {
                uuid: table.metadata().uuid(),
            }],
            updates: vec![crate::iceberg::TableUpdate::UpgradeFormatVersion {
                format_version: FormatVersion::V3,
            }],
        };
        let response = reqwest::Client::builder()
            .no_proxy()
            .build()
            .unwrap()
            .post(endpoint)
            .body(serde_json::to_vec(&request).unwrap())
            .header("content-type", "application/json")
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap();
        let response: crate::rest_protocol::wire::LoadTableResult =
            serde_json::from_slice(&response.bytes().await.unwrap()).unwrap();
        assert_eq!(response.metadata.format_version(), FormatVersion::V3);
        assert_ne!(
            response.metadata_location.as_deref(),
            table.metadata_location()
        );
    });
    assert_committed(
        adapter.execute(req).unwrap(),
        1,
        2,
        std::fs::metadata(input).unwrap().len(),
    );
    let updated = read_table(&connector);
    assert_eq!(updated.metadata().format_version(), FormatVersion::V3);
    assert_eq!(live_files(&runtime, &updated)[0].record_count(), 2);
    assert_eq!(budget.held.load(Ordering::SeqCst), 0);
}

struct FooterDrainGate {
    ready: std::sync::mpsc::Sender<()>,
    permit_exit: Mutex<Option<tokio::sync::oneshot::Receiver<()>>>,
}

impl novarocks_fs::FileIoSpawner for FooterDrainGate {
    fn spawn(
        &self,
        task: novarocks_fs::FileIoFuture,
    ) -> novarocks_fs::FileResult<novarocks_fs::FileIoJob> {
        let permit = self.permit_exit.lock().unwrap().take();
        let ready = self.ready.clone();
        Ok(novarocks_fs::FileIoJob::new(tokio::spawn(async move {
            task.await;
            if let Some(permit) = permit {
                ready.send(()).unwrap();
                let _ = permit.await;
            }
        })))
    }
}

#[test]
fn cancellation_of_an_issued_footer_waits_for_its_original_stream_exit() {
    run_footer_stop(false);
}

#[test]
fn deadline_during_an_issued_footer_waits_for_its_original_stream_exit() {
    run_footer_stop(true);
}

fn run_footer_stop(use_deadline: bool) {
    use std::sync::mpsc;
    let dir = tempfile::tempdir().unwrap();
    let original = external_file(
        &dir.path().join("large.parquet"),
        vec![Some(7)],
        Some(1),
        Some(large_footer_properties()),
    );
    let source = SourceHttpFixture::new(std::fs::read(&original).unwrap());
    let (permit_exit, permit) = tokio::sync::oneshot::channel();
    let (ready, result_ready) = mpsc::channel();
    let spawner = Arc::new(FooterDrainGate {
        ready,
        permit_exit: Mutex::new(Some(permit)),
    });
    let target = rest::RestTarget::with_s3_spawner(source.config(), spawner);
    let connector = Arc::clone(&target.connector);
    let adapter = IcebergDataMutationAdapter::try_new(Arc::clone(&connector)).unwrap();
    let budget = Budget::new(8 * 1024 * 1024);
    let owner = StopSource::new();
    let mut req = request(
        &adapter,
        &connector,
        source.source(),
        context(&owner),
        &budget,
    );
    let stopped = if use_deadline {
        req.context = req
            .context
            .with_earlier_deadline(Instant::now() + Duration::from_secs(3));
        ConnectorMutationFailureKind::DeadlineExceeded
    } else {
        ConnectorMutationFailureKind::Cancelled
    };
    source.arm_tail();
    std::thread::scope(|scope| {
        let (sent, observed) = mpsc::channel();
        let running = scope.spawn(move || sent.send(adapter.execute(req)).unwrap());
        source.wait_for_tail();
        if !use_deadline {
            owner.request_stop();
        }
        result_ready.recv_timeout(Duration::from_secs(10)).unwrap();
        source.release_tail();
        let before_release = observed.recv_timeout(Duration::from_millis(100));
        assert!(budget.held.load(Ordering::SeqCst) > 0);
        permit_exit.send(()).unwrap();
        assert!(matches!(
            before_release,
            Err(mpsc::RecvTimeoutError::Timeout)
        ));
        let outcome = observed
            .recv_timeout(Duration::from_secs(10))
            .unwrap()
            .unwrap();
        running.join().unwrap();
        assert!(
            matches!(outcome, ExternalMutationOutcome::KnownUncommitted { failure, .. }
            if failure.kind() == stopped)
        );
    });
    let requests = source.requests();
    assert_eq!(
        requests
            .iter()
            .filter(|request| request.range.as_deref() == Some(&source.tail_range()))
            .count(),
        1
    );
    assert!(
        requests
            .iter()
            .all(|request| !request.target.ends_with("/incoming/b.parquet"))
    );
    assert_eq!(budget.held.load(Ordering::SeqCst), 0);
    assert_eq!(source.bytes(), std::fs::read(&original).unwrap());
    assert!(
        read_table(&connector)
            .metadata()
            .current_snapshot()
            .is_none()
    );
}

#[test]
fn registration_refuses_a_rebound_table_before_list_or_footer_admission() {
    let (_runtime, _warehouse, connector) = exact_connector_with_empty_table();
    let adapter = IcebergDataMutationAdapter::try_new(Arc::clone(&connector)).unwrap();
    let budget = Budget::new(8 * 1024 * 1024);
    let dir = tempfile::tempdir().unwrap();
    let missing = format!("file://{}/absent", dir.path().display());
    let req = request(
        &adapter,
        &connector,
        missing,
        context(&StopSource::new()),
        &budget,
    );
    let original = read_table(&connector);
    let replacement = original
        .metadata()
        .clone()
        .into_builder(original.metadata_location().map(str::to_owned))
        .assign_uuid(uuid::Uuid::now_v7())
        .build()
        .unwrap()
        .metadata;
    let metadata = original.metadata_location().unwrap();
    std::fs::write(
        metadata.strip_prefix("file://").unwrap_or(metadata),
        serde_json::to_vec(&replacement).unwrap(),
    )
    .unwrap();
    assert_eq!(read_table(&connector).metadata().uuid(), replacement.uuid());
    assert_failure(
        adapter.execute(req).unwrap(),
        connector_reason::ICEBERG_COMMIT_ERROR,
        "Failed to add files: Target table was replaced",
    );
    let current = read_table(&connector);
    assert_eq!(current.metadata().uuid(), replacement.uuid());
    assert!(current.metadata().current_snapshot().is_none());
    assert_eq!(budget.held.load(Ordering::SeqCst), 0);
}

#[test]
fn a_known_leaf_id_outside_its_bound_ancestry_does_not_produce_pruning_metrics() {
    use arrow::array::StructArray;
    use parquet::arrow::PARQUET_FIELD_ID_META_KEY;
    // Keep all IDs within the assigned range. The physical path 3.2
    // differs from the table's 1.2, so the leaf cannot supply metrics.
    use crate::iceberg::spec::StructType;
    let field = NestedField::optional(
        1,
        "payload",
        Type::Struct(StructType::new(vec![
            NestedField::optional(2, "value", Type::Primitive(PrimitiveType::Long)).into(),
            NestedField::optional(3, "other", Type::Primitive(PrimitiveType::String)).into(),
        ])),
    );
    let (runtime, _warehouse, connector) =
        exact_connector_with_table(FormatVersion::V2, field, vec![], None);
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("unbound-nested.parquet");
    let child = Arc::new(
        Field::new("value", DataType::Int64, true).with_metadata(HashMap::from([(
            PARQUET_FIELD_ID_META_KEY.into(),
            "2".into(),
        )])),
    );
    let fields = arrow::datatypes::Fields::from(vec![child]);
    let outer = Field::new("unrelated", DataType::Struct(fields.clone()), true).with_metadata(
        HashMap::from([(PARQUET_FIELD_ID_META_KEY.into(), "3".into())]),
    );
    let schema = Arc::new(ArrowSchema::new(vec![outer]));
    let input = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::new(StructArray::new(
            fields,
            vec![Arc::new(Int64Array::from(vec![7, 23]))],
            None,
        ))],
    )
    .unwrap();
    let mut writer =
        ArrowWriter::try_new(std::fs::File::create(&file).unwrap(), schema, None).unwrap();
    writer.write(&input).unwrap();
    writer.close().unwrap();

    let budget = Budget::new(8 * 1024 * 1024);
    assert_committed(
        execute(&connector, format!("file://{}", file.display()), &budget),
        1,
        2,
        std::fs::metadata(&file).unwrap().len(),
    );
    let files = live_files(&runtime, &read_table(&connector));
    assert!(!files[0].null_value_counts().contains_key(&2));
    assert!(!files[0].lower_bounds().contains_key(&2));
    assert!(!files[0].upper_bounds().contains_key(&2));
    assert_eq!(budget.held.load(Ordering::SeqCst), 0);
}

#[test]
fn registration_preserves_a_definite_catalog_conflict_without_publishing_files() {
    let (_executor, _warehouse, base) = exact_connector_with_table(
        FormatVersion::V2,
        NestedField::optional(1, "value", Type::Primitive(PrimitiveType::Long)),
        vec![("commit.retry.num-retries".into(), "0".into())],
        None,
    );
    let (connector, sends) = observe_mutation(&base, true);
    let dir = tempfile::tempdir().unwrap();
    let file = external_file(
        &dir.path().join("rows.parquet"),
        vec![Some(5)],
        Some(1),
        None,
    );
    let budget = Budget::new(8 * 1024 * 1024);
    let outcome = execute(&connector, format!("file://{}", file.display()), &budget);
    let ExternalMutationOutcome::KnownUncommitted { failure, .. } = outcome else {
        panic!("expected definite catalog rejection: {outcome:?}");
    };
    assert_eq!(
        failure.failure_fact().reason(),
        connector_reason::COMMIT_TRANSACTION_CONFLICT
    );
    assert_eq!(sends.load(Ordering::SeqCst), 1);
    assert_eq!(budget.held.load(Ordering::SeqCst), 0);
    assert!(file.exists());
    assert!(
        read_table(&connector)
            .metadata()
            .current_snapshot()
            .is_none()
    );
}
