// SPDX-License-Identifier: Apache-2.0

//! Fixed Iceberg snapshots and binary HMS responses for distributed reads.
use super::hive_scan_fixture::{Reply, field, header, list, strings, text};
use crate::actors::trino_protocol::TrinoClient;
use anyhow::{Context, Result, ensure};
use arrow_array::{Int64Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema as ArrowSchema};
use novarocks_cluster_harness::loopback_s3::{LoopbackS3Fixture, LoopbackS3Object};
use novarocks_iceberg::iceberg::{
    io::FileIO,
    spec::{
        DataContentType, DataFileBuilder, DataFileFormat, ManifestListWriter,
        ManifestWriterBuilder, PartitionSpec, Schema, Struct,
    },
};
use parquet::arrow::ArrowWriter;
use serde_json::{Value, json};
use std::{collections::HashMap, fs, path::Path, sync::Arc};
pub(super) const UUID: &str = "730dfb27-5521-43c3-9d4f-d33fb350eff2";
pub(super) const ROOT: &str = "s3://warehouse/refunds";

pub(super) fn put(store: &LoopbackS3Fixture, key: &str, bytes: Vec<u8>) -> Result<()> {
    store.replace_object_for_test(LoopbackS3Object {
        bucket: "warehouse".into(),
        key: key.into(),
        bytes,
    })
}

pub(super) async fn snapshots(
    store: &LoopbackS3Fixture,
    dir: &Path,
    prefix: &str,
    uuid: &str,
    amounts: &[i64],
) -> Result<()> {
    let root = dir.join(prefix);
    fs::create_dir(&root)?;
    let location = format!("s3://warehouse/{prefix}");
    let io = FileIO::new_with_fs();
    let schema = json!({"type":"struct","schema-id":0,"fields":[{"id":1,"name":"amount","required":false,"type":"long"}]});
    let physical = Arc::new(ArrowSchema::new(vec![
        Field::new("amount", DataType::Int64, true)
            .with_metadata(HashMap::from([("PARQUET:field_id".into(), "1".into())])),
    ]));
    let schema_ref = Arc::new(serde_json::from_value::<Schema>(schema.clone())?);
    let mut metadata = json!({
     "format-version":2,"table-uuid":uuid,"location":location,
     "last-column-id":1,"schemas":[schema],"current-schema-id":0,
     "partition-specs":[{"spec-id":0,"fields":[]}],"default-spec-id":0,"last-partition-id":999,
     "properties":{},"snapshots":[],"snapshot-log":[],"metadata-log":[],
     "sort-orders":[{"order-id":0,"fields":[]}],"default-sort-order-id":0
    });
    let mut manifests = vec![];
    for (index, &amount) in amounts.iter().enumerate() {
        let seq = (index + 1) as i64;
        let id = 100 + seq;
        let ts = 1740000000000_i64 + seq * 1000;
        let data = format!("part{seq}.parquet");
        let mut writer = ArrowWriter::try_new(Vec::new(), physical.clone(), None)?;
        writer.write(&RecordBatch::try_new(
            physical.clone(),
            vec![Arc::new(Int64Array::from(vec![amount]))],
        )?)?;
        let bytes = writer.into_inner()?;
        let file = DataFileBuilder::default()
            .file_path(format!("{location}/{data}"))
            .file_format(DataFileFormat::Parquet)
            .file_size_in_bytes(bytes.len() as u64)
            .record_count(1)
            .partition(Struct::empty())
            .content(DataContentType::Data)
            .build()?;
        put(store, &format!("{prefix}/{data}"), bytes)?;
        let m = format!("manifest{seq}.avro");
        let path = |key: &str| format!("file://{}", root.join(key).display());
        let mut writer = ManifestWriterBuilder::new(
            io.new_output(path(&m))?,
            Some(id),
            schema_ref.clone(),
            PartitionSpec::unpartition_spec(),
        )
        .build_v2_data();
        writer.add_file(file, seq)?;
        let mut manifest = writer.write_manifest_file().await?;
        put(store, &format!("{prefix}/{m}"), fs::read(root.join(&m))?)?;
        manifest.manifest_path = format!("{location}/{m}");
        manifest.sequence_number = seq;
        manifest.min_sequence_number = seq;
        manifests.push(manifest);
        let list_key = format!("list{seq}.avro");
        let parent = (seq == 2).then_some(101_i64);
        let mut list = ManifestListWriter::v2(
            io.new_output(path(&list_key))?.writer().await?,
            id,
            parent,
            seq,
        );
        list.add_manifests(manifests.iter().cloned())?;
        list.close().await?;
        put(
            store,
            &format!("{prefix}/{list_key}"),
            fs::read(root.join(&list_key))?,
        )?;
        let mut snapshot = json!({"snapshot-id":id,"timestamp-ms":ts,"sequence-number":seq,"schema-id":0,
     "manifest-list":format!("{location}/{list_key}"),"summary":{"operation":"append","total-records":seq.to_string()}});
        if let Some(parent) = parent {
            snapshot["parent-snapshot-id"] = json!(parent);
        }
        metadata["last-updated-ms"] = json!(ts);
        metadata["last-sequence-number"] = json!(seq);
        metadata["current-snapshot-id"] = json!(id);
        metadata["refs"] = json!({"main":{"snapshot-id":id,"type":"branch"},"first":{"snapshot-id":101,"type":"tag"}});
        metadata["snapshots"]
            .as_array_mut()
            .context("snapshots")?
            .push(snapshot);
        metadata["snapshot-log"]
            .as_array_mut()
            .context("log")?
            .push(json!({"timestamp-ms":ts,"snapshot-id":id}));
        put(
            store,
            &format!("{prefix}/v{seq}.metadata.json"),
            serde_json::to_vec(&metadata)?,
        )?;
    }
    Ok(())
}

pub(super) const DEFAULT: &str = "accounting_reader";
pub(super) const NAMED: &str = "regional_reader";
pub(super) enum Entry<'a> {
    Iceberg(Option<&'a str>),
    Foreign,
    Absent,
}

pub(super) fn lookup(user: &'static str, name: &str, entry: Entry<'_>) -> Reply {
    let named = user != DEFAULT;
    let method = "get_table_req";
    let catalog = if named { field(4, "east") } else { vec![] };
    let request = [
        header(method, 1, 2),
        vec![12, 0, 1],
        field(1, "sales"),
        field(2, name),
        vec![12, 0, 3, 15, 0, 1, 8, 0, 0, 0, 1, 0, 0, 0, 2, 0],
        catalog,
        vec![0, 0],
    ]
    .concat();
    let mut answer = header(method, 2, 2);
    if matches!(entry, Entry::Absent) {
        answer.extend([12, 0, 2]);
        answer.extend(field(1, "absent"));
        answer.extend([0, 0]);
    } else {
        answer.extend([12, 0, 0, 12, 0, 1]);
        answer.extend(field(1, name));
        answer.extend(field(2, "sales"));
        if let Entry::Iceberg(path) = entry {
            answer.extend([
                13,
                0,
                9,
                11,
                11,
                0,
                0,
                0,
                if path.is_some() { 2 } else { 1 },
            ]);
            answer.extend(text("table_type"));
            answer.extend(text(if named { "iceberg" } else { "ICEBERG" }));
            if let Some(path) = path {
                answer.extend(text("metadata_location"));
                answer.extend(text(path));
            }
        }
        answer.extend(field(12, "EXTERNAL_TABLE"));
        if named {
            answer.extend(field(17, "east"));
        }
        answer.extend([0, 0, 0]);
    }
    Reply {
        tag: user.into(),
        user,
        request,
        answer,
    }
}

pub(super) fn inventory(user: &'static str, db: &str, names: &[&str]) -> Reply {
    let method = "get_table_meta";
    let summary = |name: &str| {
        [
            field(1, "sales"),
            field(2, name),
            field(3, "EXTERNAL_TABLE"),
            vec![0],
        ]
        .concat()
    };
    Reply {
        user,
        tag: "inventory".into(),
        request: [
            header(method, 1, 2),
            field(1, db),
            field(2, "*"),
            strings(3, &[]),
            vec![0],
        ]
        .concat(),
        answer: [
            header(method, 2, 2),
            list(0, 12, &names.iter().map(|s| summary(s)).collect::<Vec<_>>()),
            vec![0],
        ]
        .concat(),
    }
}
pub(super) fn database(user: &'static str, db: &str) -> Reply {
    let method = "get_database";
    let catalog = if user != DEFAULT {
        field(8, "east")
    } else {
        vec![]
    };
    Reply {
        user,
        tag: "database".into(),
        request: [header(method, 1, 2), field(1, db), vec![0]].concat(),
        answer: [
            header(method, 2, 2),
            vec![12, 0, 0],
            field(1, "sales"),
            catalog,
            vec![0, 0],
        ]
        .concat(),
    }
}

pub(super) fn reject(actor: &TrinoClient, sql: &str, expected: &str) -> Result<Value> {
    let pages = actor.execute(sql)?;
    let page = pages.last().context("missing response")?;
    let error = page.json()?["error"].clone();
    ensure!(
        page.next_uri()?.is_none() && error["errorName"] == expected,
        "{sql}: expected {expected}, got {error}"
    );
    if expected == "TABLE_REDIRECTION_ERROR" {
        ensure!(
            error["errorCode"] == 104 && error["errorType"] == "USER_ERROR",
            "wrong redirection failure: {error}"
        );
    }
    Ok(error)
}

pub(super) fn declaration(file: &str) -> crate::scenario::ScenarioDeclaration {
    let mut result = super::hive_scan_fixture::declaration(file);
    result.owned_inputs.push(crate::scenario::definition_input(
        file!(),
        novarocks_test_functional_catalog::InputKind::Container,
    ));
    result
}
