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

//! Explicit cross-process transport proof over an already published read-only warehouse.
use futures::StreamExt;
use novarocks_connector_api::connector::{
    read_stack::{ConnectorReadSplitFacts, ConnectorSplit, SplitWeight},
    *,
};
use novarocks_connector_types::{
    CatalogHandle, ConnectorCodecCategory as Category, ConnectorDecodeLedger,
    ConnectorDecodeLimits, ConnectorEncodedPayload, ConnectorEnvelopeHeader, ConnectorError,
    ConnectorErrorKind, ConnectorName, ConnectorRangeScope, ConnectorTableIdentity,
};
use novarocks_execution_types::{
    AttemptId, MaxWait, OperationKind, PlanNodeId, QueryExecutionId, QueryId, StageId, TaskId,
    TaskIdentity,
};
use novarocks_fs::{FileRangeScope, FileRangeService};
use novarocks_paimon::{
    access::Installation,
    domain::PaimonReadView,
    resources::{PaimonExecutionResources, PaimonRequestControl},
    restore,
    split_source::Source,
    wire::read::PaimonReadWireCodec,
};
use novarocks_proto::connector_read as dto;
use novarocks_rpc_codec::{
    connector_common::encode_connector_payload_message, connector_read::quote_target,
};
use prost::Message;
use std::{
    fs,
    path::Path,
    process::Command,
    sync::Arc,
    time::{Duration, Instant},
};

#[test]
#[ignore = "requires a published Paimon fixture and distinct role credentials"]
fn paimon_split_roundtrip() {
    let manifest: serde_json::Value = serde_json::from_slice(
        &fs::read(std::env::var_os("NOVAROCKS_PAIMON_FIXTURE_MANIFEST").unwrap()).unwrap(),
    )
    .unwrap();
    assert_eq!(manifest["fixture_kind"], "novarocks-paimon-read-v1");
    assert_eq!(manifest["publication_version"], 2);
    assert_eq!(manifest["secret_scan"], "passed");
    assert_eq!(manifest["last_stage"], "schema");
    let config = super::paimon_io::store();
    assert!(config["fe_id"] != config["be_id"]);
    assert!(manifest["catalog"]["endpoint"].as_str() == Some(config["endpoint"].as_str()));
    for (name, expected) in [
        ("append_rename", 2),
        ("split_scale", 4096),
        ("orders_change", 2),
        ("orders_limit", 4),
        ("orders_wide", 4),
        ("mixed_append", 65537),
        ("pk_dynamic", 5),
        ("pk_default", 3),
        ("pk_sequence", 4),
        ("pk_composite", 3),
        ("pk_date_decimal", 3),
        ("pk_first", 2),
        ("pk_partial", 1),
        ("pk_history", 1),
        ("unsupported_dv", 2),
        ("unsupported_orc", 1),
        ("unsupported_avro_data", 1),
        ("unsupported_aggregation", 1),
        ("type_matrix", 2),
        ("negative_time", 2),
        ("schema_evolution", 3),
    ] {
        let dir = tempfile::tempdir().unwrap();
        for role in ["split-fe", "split-be", "split-replay"] {
            let status = Command::new(std::env::current_exe().unwrap())
                .args([
                    "--ignored",
                    "--exact",
                    "deployment_config::catalog_batch::tests::paimon_io::isolated_role",
                ])
                .env("NOVA_PAI2_ROLE", role)
                .env("NOVA_PAI2_PREFIX", name)
                .env("NOVA_PAI2_SIGNAL", dir.path())
                .env(
                    "NOVA_PAI2_WAREHOUSE",
                    manifest["warehouse_uri"].as_str().unwrap(),
                )
                .status()
                .unwrap();
            assert!(status.success() && dir.path().join(role).exists());
        }
        let reference = fs::read(dir.path().join("sdk-rows")).unwrap();
        for worker in ["split-be", "split-replay"] {
            assert_eq!(
                fs::read_to_string(dir.path().join(worker)).unwrap(),
                expected.to_string(),
                "{name} {worker}"
            );
            assert!(
                fs::read(dir.path().join(format!("{worker}-rows"))).unwrap() == reference,
                "{name} {worker} diverged from the unfiltered SDK"
            );
        }
    }
}

fn prices(length: usize) {
    let task = TaskIdentity::new(
        QueryExecutionId::new(QueryId::new(13, 14), AttemptId::new(1).unwrap()).unwrap(),
        StageId::new(1).unwrap(),
        TaskId::new(2).unwrap(),
        novarocks_cluster_types::testkit::worker_process_id(),
    );
    let node = PlanNodeId::new(12).unwrap();
    let wait = MaxWait::default_for(OperationKind::UpdateTask);
    let quote = |limit, count, seal| {
        quote_target(
            task,
            node,
            limit,
            wait,
            127,
            vec![length; count].into_iter(),
            seal,
        )
    };
    let first = quote(usize::MAX, 1, false).unwrap().operation_bytes;
    let all = quote(usize::MAX, 2, true).unwrap().operation_bytes;
    let prefix = quote(first, 2, true).unwrap();
    assert_eq!((prefix.splits, prefix.sealed), (1, false));
    assert!(quote(first - 1, 1, false).is_err());
    let data = quote(all - 1, 2, true).unwrap();
    assert_eq!((data.splits, data.sealed), (2, false));
    assert!(
        quote_target(task, node, first, wait, 129, std::iter::empty(), true)
            .unwrap()
            .sealed
    );
}

fn context() -> ConnectorRequestContext {
    ConnectorRequestContext::try_new(
        Instant::now() + Duration::from_secs(120),
        novarocks_resource_api::stop::StopSource::new().view(),
        novarocks_connector_types::testkit::statement_operation_identity(),
    )
    .unwrap()
}
fn ledger() -> ConnectorDecodeLedger {
    ConnectorDecodeLedger::new(
        ConnectorDecodeLimits::try_new(64 << 20, 256 << 20, 64 << 20, 16 << 20, 64).unwrap(),
    )
}

type Rows = Vec<Vec<Option<String>>>;
fn collect_batch(rows: &mut Rows, batch: arrow::record_batch::RecordBatch) {
    for i in 0..batch.num_rows() {
        rows.push(
            batch
                .columns()
                .iter()
                .map(|a| {
                    (!a.is_null(i))
                        .then(|| arrow::util::display::array_value_to_string(a, i).unwrap())
                })
                .collect(),
        );
    }
}
fn save_rows(dir: &Path, owner: &str, mut rows: Rows) {
    rows.sort_unstable();
    fs::write(
        dir.join(format!("{owner}-rows")),
        serde_json::to_vec(&rows).unwrap(),
    )
    .unwrap();
}

pub(super) async fn exercise(
    role: &str,
    name: &str,
    dir: &Path,
    handle: CatalogHandle,
    install: &Arc<Installation>,
    service: Option<&Arc<FileRangeService>>,
) {
    let codec = PaimonReadWireCodec;
    let header = |category| {
        ConnectorEnvelopeHeader::new(
            ConnectorName::parse("paimon").unwrap(),
            handle.clone(),
            category,
        )
    };
    if role == "split-fe" {
        let view = PaimonReadView::current(
            install.clone(),
            ConnectorTableRequest {
                table: ConnectorTableIdentity {
                    catalog_name: handle.catalog_name().clone(),
                    namespace: "fixture".into(),
                    table: name.into(),
                },
                resolution: ConnectorTableResolution::StrictBaseTable,
                context: context(),
            },
        )
        .await
        .unwrap();
        if name == "orders_limit" {
            restore::check_limit_inputs(install, context(), &view)
                .await
                .unwrap();
        }
        let full = view.without_pushdown().unwrap();
        let mut reference = restore::sdk_reference(install, context(), &full)
            .await
            .unwrap();
        let mut rows = Vec::new();
        while let Some(batch) = reference.next().await {
            collect_batch(&mut rows, batch.unwrap());
        }
        save_rows(dir, "sdk", rows);
        let view_bytes = codec.encode_private(&view).unwrap();
        fs::write(dir.join("view"), &view_bytes).unwrap();
        let mut src = Source::open(install.clone(), view, context()).unwrap();
        let started = Instant::now();
        let mut facts = vec![];
        let mut files = 0;
        let mut bytes = view_bytes.len();
        while !src.finished() {
            let batch = src.batch(2).await.unwrap();
            if facts.is_empty() {
                eprintln!(
                    "first batch {:?}, split peak estimate {} B",
                    started.elapsed(),
                    src.peak_split_bytes()
                );
            }
            for split in batch.splits() {
                let raw = codec.encode_private(split).unwrap();
                bytes += raw.len();
                files += split.file_count();
                eprintln!(
                    "{name} snapshot {} level/delete_count/has_dv in file order: {:?}",
                    split.snapshot_id(),
                    split.file_observations()
                );
                let weight = split.split_weight().raw_value();
                let size = split.retained_size_in_bytes();
                let payload =
                    ConnectorEncodedPayload::new(header(Category::ReadSplit), raw.clone());
                let message = dto::ConnectorSplit {
                    remotely_accessible: true,
                    split_weight_raw: weight,
                    retained_size_in_bytes: size,
                    category: Some(dto::connector_split::Category::Data(dto::DataSplit {
                        connector_payload: Some(encode_connector_payload_message(&payload)),
                    })),
                    ..Default::default()
                };
                prices(message.encoded_len());
                fs::write(dir.join(facts.len().to_string()), raw).unwrap();
                facts.push((weight, size));
            }
        }
        assert!(!facts.is_empty());
        if name == "split_scale" {
            assert!(facts.len() > 1);
        }
        eprintln!("{name} files/splits/early-stop {:?}", src.scan_work());
        src.stop();
        assert_eq!(src.held_split_bytes(), 0);
        eprintln!(
            "{name}, {} splits, {files} files, {bytes} encoded bytes",
            facts.len()
        );
        fs::write(dir.join(role), serde_json::to_vec(&facts).unwrap()).unwrap();
        return;
    }

    let service = service.unwrap();
    let facts: Vec<(u64, u64)> =
        serde_json::from_slice(&fs::read(dir.join("split-fe")).unwrap()).unwrap();
    let view: PaimonReadView = codec
        .decode_private(
            &fs::read(dir.join("view")).unwrap(),
            &mut ConnectorDecodeContext::new(&header(Category::ReadView), &mut ledger()),
        )
        .unwrap();
    let request = context();
    let budget = PaimonExecutionResources::new(
        PaimonRequestControl::from_request(&request),
        ConnectorExecutionResources::from_admitted_ledger(Arc::new(Ledger)),
    )
    .reader_budget()
    .unwrap();
    let mut rows = Vec::new();
    for (i, (weight, size)) in facts.into_iter().enumerate() {
        let facts = ConnectorReadSplitFacts::new(
            true,
            vec![],
            None::<&str>,
            SplitWeight::try_from_raw(weight).unwrap(),
            size,
        );
        let unit = codec
            .decode_split_private(
                &fs::read(dir.join(i.to_string())).unwrap(),
                &facts,
                &mut ConnectorDecodeContext::new(&header(Category::ReadSplit), &mut ledger()),
            )
            .unwrap();
        let scope = ConnectorRangeScope::admitted(1, 2, 1, 3, 4, 0).unwrap();
        let ranges = service.bind(
            FileRangeScope::from_connector(&scope),
            Default::default(),
            Default::default(),
        );
        let mut stream =
            restore::open(install, request.clone(), ranges, &budget, &view, &unit).unwrap();
        while let Some(batch) = stream.next().await {
            collect_batch(&mut rows, batch.unwrap());
        }
    }
    service.close_admission();
    service.drain().await.unwrap();
    assert_eq!(budget.held_bytes(), 0);
    fs::write(dir.join(role), rows.len().to_string()).unwrap();
    save_rows(dir, role, rows);
}

struct Ledger;
struct Reservation(u64);

impl ConnectorReservationBackend for Reservation {
    fn bytes(&self) -> u64 {
        self.0
    }
    fn try_grow(&mut self, bytes: u64) -> Result<(), ConnectorError> {
        self.0 = self
            .0
            .checked_add(bytes)
            .filter(|total| *total <= 256 << 20)
            .ok_or_else(|| ConnectorError::new(ConnectorErrorKind::ResourceExhausted, "budget"))?;
        Ok(())
    }
    fn shrink_to(&mut self, bytes: u64) -> Result<(), ConnectorError> {
        self.0 = bytes;
        Ok(())
    }
}

impl ConnectorResourceLedger for Ledger {
    fn checkpoint(&self) -> Result<ConnectorResourceCheckpoint, ConnectorError> {
        Ok(ConnectorResourceCheckpoint::new(1))
    }
    fn try_reserve(
        &self,
        class: ConnectorResourceClass,
        bytes: u64,
    ) -> Result<Box<dyn ConnectorReservationBackend>, ConnectorError> {
        assert_eq!(class, ConnectorResourceClass::ReaderState);
        let mut hold = Reservation(0);
        hold.try_grow(bytes)?;
        Ok(Box::new(hold))
    }
}
