// SPDX-License-Identifier: Apache-2.0

//! A second writer prepares an equality delete on S10 and makes S11 visible at
//! one of two Glue calls. Its Avro and Parquet files bypass NovaRocks entirely.
use super::super::glue_native_lifecycle::Fixtures;
use super::{bytes, key};
use crate::actors::sql::{SqlSession, StatementFailure, expect_error, integer_column};
use anyhow::{Context, Result, ensure};
use novarocks_cluster_harness::loopback_s3::{LoopbackS3Fixture, LoopbackS3Object};
use novarocks_iceberg::iceberg::{
    io::FileIO,
    spec::{
        DataContentType, DataFile, DataFileBuilder, DataFileFormat, FormatVersion, Manifest,
        ManifestList, ManifestListWriter, ManifestWriterBuilder, Operation, Snapshot, Summary,
        TableMetadata,
    },
};
use serde_json::{Value, json};
use std::collections::{HashMap, HashSet};

pub(super) const SOURCE: &str = file!();

fn new_parquet(fixtures: &Fixtures) -> impl Fn() -> bool + Send + 'static {
    let store = fixtures.storage.clone();
    let initial = store
        .object_snapshot_for_test()
        .into_iter()
        .map(|o| o.key)
        .collect::<HashSet<_>>();
    move || {
        store
            .object_snapshot_for_test()
            .into_iter()
            .any(|o| o.key.ends_with(".parquet") && !initial.contains(&o.key))
    }
}

// Hold only the GetTable that reloads the base after the workers produce data.
// Release the service before joining the original Trino client, even on failure.
pub(super) fn cancel_rewrite(
    sql: &mut SqlSession,
    fixtures: &Fixtures,
    name: &str,
    deadline: std::time::Instant,
) -> Result<()> {
    use std::sync::mpsc;
    use std::time::Instant;
    let catalog = || fixtures.state.lock().unwrap();
    let table = catalog().tables[name].clone();
    let updates = catalog().updates.len();
    let written = new_parquet(fixtures);
    let (notify, phase) = mpsc::channel();
    let entered = notify.clone();
    let (release, resume) = mpsc::channel::<()>();
    catalog().interleave = Some(Box::new(move |op, _| {
        if op != "GetTable" || !written() {
            return false;
        }
        if entered.send(true).is_ok() {
            let _ = resume.recv_timeout(deadline.saturating_duration_since(Instant::now()));
        }
        true
    }));
    let pending = sql.submit(format!("ALTER TABLE lake.orders.{name} EXECUTE optimize"))?;
    let cancel = pending.cancel_handle();
    let (observed, cancelled, terminal) = std::thread::scope(|scope| {
        let writer = scope.spawn(move || {
            let outcome = sql.run_pending(pending);
            let _ = notify.send(false);
            outcome
        });
        let observed = phase.recv_timeout(deadline.saturating_duration_since(Instant::now()));
        let cancelled = cancel.delete(deadline);
        drop(release);
        (observed, cancelled, writer.join())
    });
    let terminal = terminal.map_err(|_| anyhow::anyhow!("optimization client panicked"))?;
    let mut state = catalog();
    state.interleave = None;
    ensure!(
        observed?,
        "optimization terminated before the publication barrier: {terminal:?}"
    );
    cancelled?;
    expect_error(
        &terminal.expect_err("cancelled rewrite succeeded"),
        3,
        "USER_CANCELED",
    )?;
    ensure!(
        state.updates.len() == updates && state.tables[name] == table,
        "cancelled rewrite changed the original Glue version"
    );
    Ok(())
}

pub(super) fn run(sql: &mut SqlSession, fixtures: &Fixtures) -> Result<()> {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    sql.execute("SET SESSION lake.collect_extended_statistics_on_write=false")?;
    for (name, op, on_new_spec) in [
        ("destination", "GetTable", true),
        ("stale", "UpdateTable", true),
        ("source", "UpdateTable", false),
    ] {
        let t = format!("lake.orders.{name}");
        sql.execute(format!("CREATE TABLE {t} (id bigint, d integer, amount bigint, padding varchar) WITH (format_version=2, partitioning=ARRAY['bucket(id, 8)'])"))?;
        sql.execute(format!("INSERT INTO {t} VALUES (7, 1, 120, 'a')"))?;
        sql.execute(format!(
            "ALTER TABLE {t} SET PROPERTIES partitioning=ARRAY['d']"
        ))?;
        // Derive the threshold from the actual old file. Keep a larger row
        // in the current partition so only A is selected by the first rewrite.
        let padding = (0..128)
            .map(|_| uuid::Uuid::now_v7().simple().to_string())
            .collect::<String>();
        sql.execute(format!("INSERT INTO {t} VALUES (7, 1, 150, '{padding}')"))?;
        let catalog = || fixtures.state.lock().unwrap();
        let original = catalog().tables[name].clone();
        let (next, limit) =
            runtime.block_on(second_writer(&fixtures.storage, &original, on_new_spec))?;
        let base = catalog().updates.len();
        let written = new_parquet(fixtures);
        let new_head = next.clone();
        catalog().interleave = Some(Box::new(move |operation, tables| {
            if operation != op || !written() {
                return false;
            }
            tables.insert(name.to_owned(), new_head.clone());
            true
        }));
        let optimize = format!("ALTER TABLE {t} EXECUTE optimize(file_size_threshold=>'{limit}B')");
        let failure = sql
            .execute(&optimize)
            .expect_err("rewrite changed equality delete applicability");
        ensure!(
            matches!(&failure, StatementFailure::Trino(error) if error.message.contains("scope of new equality delete")),
            "expected equality conflict for {name}, got {failure}"
        );
        {
            let state = catalog();
            ensure!(state.interleave.is_none() && state.tables[name] == next);
            ensure!(state.updates.len() == base + usize::from(op == "UpdateTable"));
            if op == "UpdateTable" {
                ensure!(state.updates[base]["VersionId"] == original["VersionId"]);
            }
        }
        let expected = if on_new_spec { 120 } else { 150 };
        let query = format!("SELECT amount FROM {t}");
        ensure!(integer_column(&sql.execute(&query)?)? == [expected]);
        sql.execute(optimize)?;
        ensure!(integer_column(&sql.execute(&query)?)? == [expected]);
    }
    sql.execute("RESET SESSION lake.collect_extended_statistics_on_write")?;
    Ok(())
}

fn put(store: &LoopbackS3Fixture, path: &str, bytes: Vec<u8>) -> Result<()> {
    store.replace_object_for_test(LoopbackS3Object {
        bucket: "native".into(),
        key: key(path)?.into(),
        bytes,
    })
}

async fn second_writer(
    store: &LoopbackS3Fixture,
    original: &Value,
    on_new_spec: bool,
) -> Result<(Value, u64)> {
    let location = original["Parameters"]["metadata_location"]
        .as_str()
        .context("S10 location")?;
    let metadata: TableMetadata = serde_json::from_slice(&bytes(store, location)?)?;
    let parent = metadata.current_snapshot().context("S10 snapshot")?;
    let old = ManifestList::parse_with_version(
        &bytes(store, parent.manifest_list())?,
        FormatVersion::V2,
    )?;
    let mut sources = HashMap::<bool, (i32, DataFile)>::new();
    for manifest in old.entries() {
        let spec = manifest.partition_spec_id;
        let manifest = Manifest::parse_avro(&bytes(store, &manifest.manifest_path)?)?;
        for entry in manifest.entries().iter().filter(|e| e.is_alive()) {
            ensure!(entry.data_file().record_count() == 1);
            ensure!(
                sources
                    .insert(
                        spec == metadata.default_partition_spec_id(),
                        (spec, entry.data_file().clone())
                    )
                    .is_none()
            );
        }
    }
    ensure!(sources.len() == 2);
    let limit = sources[&false].1.file_size_in_bytes();
    ensure!(limit < sources[&true].1.file_size_in_bytes());
    let (spec, row) = &sources[&on_new_spec];
    let root = metadata.location();
    let eq = format!("{root}/data/equality.parquet");
    // A legal equality delete can carry additional columns. Reuse the one-row
    // file with its exact field ids and partition, matching only id=7.
    put(store, &eq, bytes(store, row.file_path())?)?;
    let file = DataFileBuilder::default()
        .content(DataContentType::EqualityDeletes)
        .equality_ids(Some(vec![1]))
        .file_format(DataFileFormat::Parquet)
        .file_path(eq)
        .record_count(1)
        .file_size_in_bytes(row.file_size_in_bytes())
        .partition(row.partition().clone())
        .build()?;
    let io = FileIO::new_with_memory();
    let id = i64::try_from(uuid::Uuid::now_v7().as_u128() & (i64::MAX as u128))?.max(1);
    let sequence = metadata.next_sequence_number();
    let mut writer = ManifestWriterBuilder::new(
        io.new_output("/delete.avro")?,
        Some(id),
        metadata.current_schema().clone(),
        metadata
            .partition_spec_by_id(*spec)
            .context("partition spec")?
            .as_ref()
            .clone(),
    )
    .build_v2_deletes();
    writer.add_file(file, sequence)?;
    let mut manifest = writer.write_manifest_file().await?;
    manifest.manifest_path = format!("{root}/metadata/delete.avro");
    put(
        store,
        &manifest.manifest_path,
        io.new_input("/delete.avro")?.read().await?.to_vec(),
    )?;
    let mut list = ManifestListWriter::v2(
        io.new_output("/list.avro")?.writer().await?,
        id,
        Some(parent.snapshot_id()),
        sequence,
    );
    list.add_manifests(std::iter::once(manifest).chain(old.consume_entries()))?;
    list.close().await?;
    let path = format!("{root}/metadata/list.avro");
    put(
        store,
        &path,
        io.new_input("/list.avro")?.read().await?.to_vec(),
    )?;
    let snapshot = Snapshot::builder()
        .with_snapshot_id(id)
        .with_parent_snapshot_id(Some(parent.snapshot_id()))
        .with_sequence_number(sequence)
        .with_timestamp_ms(metadata.last_updated_ms() + 1)
        .with_manifest_list(path)
        .with_summary(Summary {
            operation: Operation::Delete,
            additional_properties: Default::default(),
        })
        .with_schema_id(metadata.current_schema_id())
        .build();
    let next = metadata
        .into_builder(Some(location.to_string()))
        .set_branch_snapshot(snapshot, "main")?
        .build()?
        .metadata;
    let version = original["VersionId"]
        .as_str()
        .context("S10 version")?
        .parse::<usize>()?
        + 1;
    let new_location = format!(
        "{}/metadata/{:05}-{}.metadata.json",
        next.location(),
        version - 1,
        uuid::Uuid::now_v7()
    );
    put(store, &new_location, serde_json::to_vec(&next)?)?;
    let mut table = original.clone();
    table["VersionId"] = json!(version.to_string());
    table["Parameters"]["previous_metadata_location"] = json!(location);
    table["Parameters"]["metadata_location"] = json!(new_location);
    Ok((table, limit))
}
