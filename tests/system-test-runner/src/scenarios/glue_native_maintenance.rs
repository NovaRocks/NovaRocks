// SPDX-License-Identifier: Apache-2.0

//! Compare Trino HTTP completions with independent Glue and object observations.
use super::{
    connector::{require_three_backends, sql_endpoint},
    glue_native_lifecycle::GlueNativeLifecycle,
    mv_uea7::require_preconfigured_catalog,
};
use crate::{
    actors::sql::{
        SqlSession, StatementFailure, TrinoValue, expect_error, expect_update_count, integer_column,
    },
    scenario::{
        Scenario, ScenarioContext, ScenarioDeclaration, ScenarioFeatures, ScenarioLaunchConfig,
    },
};
use anyhow::{Context, Result, ensure};
use novarocks_cluster_harness::loopback_s3::{LoopbackS3Fixture, LoopbackS3Object};
use novarocks_iceberg::iceberg::spec::{
    DataContentType, DataFileFormat, Manifest, ManifestList, TableMetadata,
};
use serde_json::{Value, json};
use std::io::{Read, Write};
use std::{path::Path, time::Instant};

mod concurrency;

#[derive(Default)]
pub(super) struct GlueNativeMaintenance(GlueNativeLifecycle);

impl Scenario for GlueNativeMaintenance {
    fn name(&self) -> &'static str {
        "connector/glue-native-maintenance"
    }
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures::primary("table-maintenance")
    }
    fn declaration(&self) -> ScenarioDeclaration {
        let mut declaration = self.0.declaration();
        declaration.owned_inputs = ScenarioDeclaration::member(file!()).owned_inputs;
        declaration
            .owned_inputs
            .extend(ScenarioDeclaration::member(concurrency::SOURCE).owned_inputs);
        declaration
    }
    fn launch_config_until(&self, root: &Path, deadline: Instant) -> Result<ScenarioLaunchConfig> {
        self.0.launch(root, deadline, true)
    }
    fn teardown(&self) -> Result<()> {
        self.0.teardown()
    }
    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        require_three_backends(context)?;
        let (user, port) = sql_endpoint(context);
        let mut sql = SqlSession::new(&user, port, context.deadline())?;
        require_preconfigured_catalog(&mut sql, "lake", context.deadline())?;
        let fixture = self.0.fixtures.lock().unwrap();
        let fixture = fixture.as_ref().context("missing maintenance fixture")?;
        let catalog = || fixture.state.lock().unwrap();
        let pointer = |name: &str| -> Result<String> {
            Ok(catalog().tables[name]["Parameters"]["metadata_location"]
                .as_str()
                .context("missing Glue pointer")?
                .to_string())
        };
        let object = |path: &str| {
            fixture
                .storage
                .object_snapshot_for_test()
                .into_iter()
                .find(|o| format!("s3://{}/{}", o.bucket, o.key) == path)
        };

        let storage = &fixture.storage;
        let metadata = |name: &str| -> Result<Value> { decode(&bytes(storage, &pointer(name)?)?) };
        sql.execute("CREATE SCHEMA lake.orders")?;
        for version in [2, 3] {
            context.action(format!(
                "compare V{version} row counts, manifests and rewrite output"
            ));
            let name = format!("items{version}");
            let t = format!("lake.orders.{name}");
            sql.execute(format!(
                "CREATE TABLE {t} (id bigint,v varchar) WITH (format_version={version})"
            ))?;
            expect_update_count(
                &sql.execute(format!("INSERT INTO {t} VALUES (1,'a'),(2,'b')"))?,
                2,
            )?;
            catalog().lose_update = true;
            expect_update_count(
                &sql.execute(format!("UPDATE {t} SET v='aa' WHERE id=1"))?,
                1,
            )?;
            let updated = metadata(&name)?;
            ensure!(
                updated["snapshots"]
                    .as_array()
                    .context("missing snapshot chain")?
                    .len()
                    == 3
            );
            check_delete(storage, updated, version)?;
            let before = pointer(&name)?;
            let duplicate = sql.execute(format!("MERGE INTO {t} t USING (SELECT 1 AS id, 'a' AS v UNION ALL SELECT 1,'b') s ON t.id=s.id WHEN MATCHED THEN UPDATE SET v=s.v")).expect_err("duplicate match succeeded");
            expect_error(&duplicate, 119, "MERGE_TARGET_ROW_MULTIPLE_MATCHES")?;
            ensure!(pointer(&name)? == before);
            expect_update_count(&sql.execute(format!("MERGE INTO {t} t USING (SELECT 2 AS id,'bb' AS v UNION ALL SELECT 3,'c') s ON t.id=s.id WHEN MATCHED THEN UPDATE SET v=s.v WHEN NOT MATCHED THEN INSERT (id,v) VALUES (s.id,s.v)"))?, 2)?;
            let ids = if version == 3 {
                let ids =
                    integer_column(&sql.execute(format!("SELECT _row_id FROM {t} ORDER BY id"))?)?;
                ensure!(ids.len() == 3 && ids[0] != ids[1] && ids[1] != ids[2] && ids[0] != ids[2]);
                Some(ids)
            } else {
                None
            };
            context.action(format!(
                "cancel V{version} optimization after output and before publication"
            ));
            concurrency::cancel_rewrite(&mut sql, fixture, &name, context.deadline())?;
            for compact in [false, true] {
                if compact {
                    sql.execute(format!("ALTER TABLE {t} EXECUTE optimize"))?;
                    sql.execute(format!("ALTER TABLE {t} EXECUTE optimize_manifests"))?;
                }
                let values = sql.execute(format!("SELECT v FROM {t} ORDER BY id"))?;
                ensure!(
                    values.rows == ["aa", "bb", "c"].map(|v| vec![TrinoValue::Text(v.into())]),
                    "unexpected rows {values:?}"
                );
                if let Some(ids) = &ids {
                    ensure!(
                        &integer_column(
                            &sql.execute(format!("SELECT _row_id FROM {t} ORDER BY id"))?
                        )? == ids
                    );
                }
            }
            expect_update_count(&sql.execute(format!("DELETE FROM {t} WHERE id=2"))?, 1)?;
            ensure!(
                integer_column(&sql.execute(format!("SELECT id FROM {t} ORDER BY id"))?)? == [1, 3]
            );
            sql.execute(format!("TRUNCATE TABLE {t}"))?;
            ensure!(integer_column(&sql.execute(format!("SELECT count(*) FROM {t}"))?)? == [0]);
        }
        context.action("check independent statistics switches and explicit analysis");
        check_statistics(&mut sql, fixture, &metadata)?;
        context.action("rotate gzip history between conditional expiration and file reclamation");
        sql.execute("CREATE TABLE lake.orders.rotated (id bigint) WITH (max_previous_versions=1,delete_after_commit_enabled=true,extra_properties=MAP(ARRAY['write.metadata.compression-codec'],ARRAY['gzip']))")?;
        sql.execute("INSERT INTO lake.orders.rotated VALUES 1,2")?;
        let retire = metadata("rotated")?;
        let retired_list = current_list(&retire)?;
        sql.execute("TRUNCATE TABLE lake.orders.rotated")?;
        sql.execute("INSERT INTO lake.orders.rotated VALUES 3")?;
        sql.execute("SET SESSION lake.expire_snapshots_min_retention='10d'")?;
        let expire = "ALTER TABLE lake.orders.rotated EXECUTE expire_snapshots";
        ensure!(matches!(
            sql.execute(expire),
            Err(StatementFailure::Trino(_))
        ));
        sql.execute(format!("{expire}(retention_threshold=>'10d')"))?;
        sql.execute("RESET SESSION lake.expire_snapshots_min_retention")?;
        sql.execute("SET SESSION lake.expire_snapshots_min_retention='0s'")?;
        ensure!(matches!(
            sql.execute(format!("{expire}(retain_last=>0)")),
            Err(StatementFailure::Trino(_))
        ));
        let original = pointer("rotated")?;
        let old = bytes(storage, &original)?;
        ensure!(old.starts_with(&[0x1f, 0x8b]));
        let live_list = current_list(&decode(&old)?)?;
        let writer = storage.clone();
        let previous = original.clone();
        catalog().after_update = Some(Box::new(move |table| {
            rotate(&writer, table, &previous, Successor::Normal)
        }));
        catalog().lose_update = true;
        sql.execute(format!(
            "{expire}(retention_threshold=>'0s',retain_last=>1)"
        ))?;
        ensure!(catalog().after_update.is_none());
        ensure!(object(&original).is_none());
        ensure!(
            object(&retired_list).is_none(),
            "expired manifest list remains"
        );
        ensure!(object(&live_list).is_some());
        ensure!(metadata("rotated")?["properties"]["external.writer"] == "advanced");
        ensure!(integer_column(&sql.execute("SELECT id FROM lake.orders.rotated")?)? == [3]);
        context.action("withhold physical deletion on unknown outcomes or unsafe current roots");
        for (name, successor) in [
            ("unknown_expiry", Successor::Forgotten),
            ("new_uuid", Successor::Replacement),
            ("gc_disabled", Successor::Disabled),
            ("unavailable_head", Successor::Missing),
        ] {
            let table = format!("lake.orders.{name}");
            sql.execute(format!(
                "CREATE TABLE {table} (id bigint) WITH (max_previous_versions=1)"
            ))?;
            sql.execute(format!("INSERT INTO {table} VALUES 1"))?;
            let list = current_list(&metadata(name)?)?;
            sql.execute(format!("TRUNCATE TABLE {table}"))?;
            let previous = pointer(name)?;
            let writer = storage.clone();
            catalog().after_update = Some(Box::new(move |entry| {
                rotate(&writer, entry, &previous, successor)
            }));
            catalog().lose_update = matches!(successor, Successor::Forgotten);
            let outcome=sql.execute(format!(
                "ALTER TABLE {table} EXECUTE expire_snapshots(retention_threshold=>'0s',retain_last=>1)"
            ));
            if matches!(successor, Successor::Forgotten) {
                ensure!(
                    matches!(outcome, Err(StatementFailure::Trino(_))),
                    "unknown expiry reported success"
                );
            } else {
                // Failure to clean up a known commit is diagnostic.
                outcome?;
            }
            ensure!(catalog().after_update.is_none());
            ensure!(object(&list).is_some(), "unsafe deletion after {name}");
        }
        sql.execute("RESET SESSION lake.expire_snapshots_min_retention")?;
        let root = metadata("rotated")?["location"]
            .as_str()
            .context("missing location")?
            .to_string();
        let orphan = format!("{root}/data/orphan.parquet");
        storage.replace_object_for_test(LoopbackS3Object {
            bucket: "native".into(),
            key: key(&orphan)?.into(),
            bytes: b"unreferenced".to_vec(),
        })?;
        sql.execute("ALTER TABLE lake.orders.rotated EXECUTE remove_orphan_files")?;
        ensure!(object(&orphan).is_none());
        ensure!(integer_column(&sql.execute("SELECT id FROM lake.orders.rotated")?)? == [3]);
        context.action("validate a concurrent equality delete before preparation and during conditional publication");
        concurrency::run(&mut sql, fixture)?;
        ensure!(!catalog().invalid);
        ensure!(fixture.glue.events().iter().all(|e| e.matched));
        Ok(())
    }
}

fn check_statistics(
    sql: &mut SqlSession,
    fixture: &super::glue_native_lifecycle::Fixtures,
    metadata: &impl Fn(&str) -> Result<Value>,
) -> Result<()> {
    let storage = &fixture.storage;
    sql.execute("SET SESSION lake.collect_extended_statistics_on_write=false")?;
    sql.execute("CREATE TABLE lake.orders.measured (id bigint)")?;
    sql.execute("INSERT INTO lake.orders.measured VALUES 1,2,3")?;
    ensure!(!has_statistics(&metadata("measured")?));
    sql.execute("SET SESSION lake.statistics_enabled=false")?;
    sql.execute("ANALYZE lake.orders.measured")?;
    ensure!(has_statistics(&metadata("measured")?));
    let hidden = sql.execute("SHOW STATS FOR lake.orders.measured")?;
    ensure!(hidden.rows.len() == 2 && hidden.rows[0][0] == TrinoValue::Text("id".into()));
    ensure!(
        hidden
            .rows
            .iter()
            .all(|row| row[1..].iter().all(|v| *v == TrinoValue::Null))
    );
    sql.execute("RESET SESSION lake.collect_extended_statistics_on_write")?;
    sql.execute("INSERT INTO lake.orders.measured VALUES 4")?;
    ensure!(has_statistics(&metadata("measured")?));
    sql.execute("RESET SESSION lake.statistics_enabled")?;
    let visible = sql.execute("SHOW STATS FOR lake.orders.measured")?;
    ensure!(visible.rows[0][2] != TrinoValue::Null && visible.rows[1][4] != TrinoValue::Null);

    sql.execute("SET SESSION orders_native.statistics_enabled=false")?;
    sql.execute("SET SESSION orders_native.collect_extended_statistics_on_write=true")?;
    sql.execute("CREATE TABLE orders_native.orders.copied AS SELECT id FROM lake.orders.measured")?;
    ensure!(has_statistics(&metadata("copied")?));
    for warmed in [false, true] {
        if warmed {
            sql.execute("SET SESSION orders_native.statistics_enabled=false")?;
        }
        let start = storage.request_count();
        check_estimate(sql, false)?;
        let hidden = sql.execute("SHOW STATS FOR orders_native.orders.copied")?;
        ensure!(
            hidden.rows.len() == 2
                && hidden
                    .rows
                    .iter()
                    .all(|row| row[1..].iter().all(|v| *v == TrinoValue::Null))
        );
        let requests = storage.request_log();
        let count = usize::try_from(storage.request_count() - start)?;
        ensure!(count <= requests.len());
        for request in requests.iter().rev().take(count) {
            ensure!(
                !request.path.ends_with(".avro") && !request.path.ends_with(".puffin"),
                "unexpected statistics request {request:?}"
            );
        }
        let independent = sql.execute("SHOW STATS FOR lake.orders.copied")?;
        ensure!(independent.rows[0][2] != TrinoValue::Null);
        sql.execute("RESET SESSION orders_native.statistics_enabled")?;
        check_estimate(sql, true)?;
        ensure!(
            sql.execute("SHOW STATS FOR orders_native.orders.copied")?
                .rows
                == independent.rows
        );
    }
    sql.execute("RESET SESSION orders_native.collect_extended_statistics_on_write")?;
    sql.execute("INSERT INTO orders_native.orders.copied VALUES 5")?;
    ensure!(!has_statistics(&metadata("copied")?));
    sql.execute(
        "CREATE TABLE lake.orders.independent AS SELECT id FROM orders_native.orders.copied",
    )?;
    ensure!(has_statistics(&metadata("independent")?));
    for (name, create) in [
        ("empty_create", "(v bigint)"),
        (
            "empty_copy",
            "AS SELECT id AS v FROM lake.orders.measured WHERE id<0",
        ),
        (
            "all_null",
            "AS SELECT CAST(NULL AS bigint) AS v FROM lake.orders.measured",
        ),
    ] {
        sql.execute(format!("CREATE TABLE orders_native.orders.{name} {create}"))?;
        let original = metadata(name)?;
        ensure!(!has_statistics(&original));
        sql.execute(format!(
            "ANALYZE orders_native.orders.{name} WITH (columns=ARRAY['v'])"
        ))?;
        let analyzed = metadata(name)?;
        let stats = sql.execute(format!("SHOW STATS FOR orders_native.orders.{name}"))?;
        let rows = if name == "all_null" { 4.0 } else { 0.0 };
        ensure!(
            stats.rows[1][4] == TrinoValue::Double(rows),
            "unexpected row count {stats:?}"
        );
        ensure!(original["current-snapshot-id"] == analyzed["current-snapshot-id"]);
        ensure!(
            has_statistics(&analyzed),
            "missing explicit statistics for {name}"
        );
    }

    // An external writer may publish a table with no initial append. Keep
    // its metadata separate from the CREATE snapshot used for comparison.
    let mut empty = metadata("empty_create")?;
    let root = "s3://native/warehouse/orders.db/no_snapshot";
    let path = format!(
        "{root}/metadata/00000-{}.metadata.json",
        uuid::Uuid::now_v7()
    );
    empty["location"] = json!(root);
    empty["table-uuid"] = json!(uuid::Uuid::now_v7().to_string());
    empty["last-sequence-number"] = json!(0);
    for field in [
        "current-snapshot-id",
        "snapshots",
        "snapshot-log",
        "metadata-log",
        "statistics",
        "partition-statistics",
        "refs",
    ] {
        empty
            .as_object_mut()
            .context("table metadata")?
            .remove(field);
    }
    let table: TableMetadata = serde_json::from_value(empty)?;
    ensure!(table.current_snapshot().is_none());
    storage.replace_object_for_test(LoopbackS3Object {
        bucket: "native".into(),
        key: key(&path)?.to_owned(),
        bytes: serde_json::to_vec(&table)?,
    })?;
    let changes = {
        let mut catalog = fixture.state.lock().unwrap();
        let mut entry = catalog.tables["empty_create"].clone();
        entry["Name"] = json!("no_snapshot");
        entry["VersionId"] = json!("1");
        entry["StorageDescriptor"]["Location"] = json!(root);
        entry["Parameters"] = json!({"table_type":"ICEBERG","metadata_location":path});
        catalog.tables.insert("no_snapshot".into(), entry);
        catalog.updates.len()
    };
    sql.execute("ANALYZE orders_native.orders.no_snapshot")?;
    ensure!(fixture.state.lock().unwrap().updates.len() == changes);
    Ok(())
}

fn check_estimate(sql: &mut SqlSession, enabled: bool) -> Result<()> {
    let plan = sql.execute(
        "EXPLAIN WITH SESSION novarocks_explain_detail = 'VERBOSE' \
        SELECT id FROM orders_native.orders.copied",
    )?;
    let has = |text: &str| {
        plan.rows
            .iter()
            .flatten()
            .any(|v| matches!(v,TrinoValue::Text(line) if line.contains(text)))
    };
    ensure!(
        has("Estimates: {rows: 4 (") == enabled,
        "unexpected planning statistics {plan:?}"
    );
    if !enabled {
        ensure!(
            has("Estimates: {rows: ? ("),
            "missing unknown estimate {plan:?}"
        );
    }
    Ok(())
}

fn has_statistics(doc: &Value) -> bool {
    doc["statistics"].as_array().is_some_and(|files| {
        files
            .iter()
            .any(|f| f["snapshot-id"] == doc["current-snapshot-id"])
    })
}

fn current_list(doc: &Value) -> Result<String> {
    Ok(doc["snapshots"]
        .as_array()
        .context("snapshots")?
        .iter()
        .find(|s| s["snapshot-id"] == doc["current-snapshot-id"])
        .context("current snapshot")?["manifest-list"]
        .as_str()
        .context("manifest list")?
        .to_owned())
}

fn key(path: &str) -> Result<&str> {
    path.strip_prefix("s3://native/")
        .context("unexpected bucket")
}

fn bytes(storage: &LoopbackS3Fixture, path: &str) -> Result<Vec<u8>> {
    let key = key(path)?;
    Ok(storage
        .object_snapshot_for_test()
        .into_iter()
        .find(|o| o.bucket == "native" && o.key == key)
        .with_context(|| format!("missing object {path}"))?
        .bytes)
}

fn decode(raw: &[u8]) -> Result<Value> {
    if raw.starts_with(&[0x1f, 0x8b]) {
        let mut decoded = Vec::new();
        flate2::read::GzDecoder::new(raw).read_to_end(&mut decoded)?;
        return Ok(serde_json::from_slice(&decoded)?);
    }
    Ok(serde_json::from_slice(raw)?)
}

fn check_delete(storage: &LoopbackS3Fixture, doc: Value, version: u8) -> Result<()> {
    let metadata: TableMetadata = serde_json::from_value(doc)?;
    ensure!(metadata.format_version() as u8 == version);
    let snapshot = metadata
        .current_snapshot()
        .context("missing current snapshot")?;
    let list = ManifestList::parse_with_version(
        &bytes(storage, snapshot.manifest_list())?,
        metadata.format_version(),
    )?;
    let expected = if version == 2 {
        DataFileFormat::Parquet
    } else {
        DataFileFormat::Puffin
    };
    let mut found = false;
    for file in list.entries() {
        let manifest = Manifest::parse_avro(&bytes(storage, &file.manifest_path)?)?;
        for entry in manifest.entries().iter().filter(|e| e.is_alive()) {
            let data = entry.data_file();
            if data.content_type() == DataContentType::PositionDeletes {
                ensure!(data.file_format() == expected);
                ensure!(!bytes(storage, data.file_path())?.is_empty());
                found = true;
            }
        }
    }
    ensure!(found, "no active deletion file");
    Ok(())
}

#[derive(Clone, Copy)]
enum Successor {
    Normal,
    Forgotten,
    Replacement,
    Disabled,
    Missing,
}

// Apply a metadata-only writer immediately after the successful conditional
// replacement, before the response reaches the original writer.
fn rotate(
    storage: &LoopbackS3Fixture,
    table: &mut Value,
    previous: &str,
    successor: Successor,
) -> Result<()> {
    let current = table["Parameters"]["metadata_location"]
        .as_str()
        .context("M1 pointer")?
        .to_string();
    let mut next = decode(&bytes(storage, &current)?)?;
    ensure!(next["metadata-log"][0]["metadata-file"] == previous);
    let stamp = next["last-updated-ms"].as_i64().context("updated time")?;
    next["metadata-log"] = json!([{"timestamp-ms":stamp,"metadata-file":current}]);
    next["last-updated-ms"] = json!(stamp + 1);
    next["properties"]["external.writer"] = json!("advanced");
    match successor {
        Successor::Normal | Successor::Missing => {}
        Successor::Disabled => next["properties"]["gc.enabled"] = json!("false"),
        Successor::Replacement => {
            next["table-uuid"] = json!(uuid::Uuid::now_v7().to_string());
            next["metadata-log"] = json!([]);
        }
        Successor::Forgotten => next["metadata-log"] = json!([]),
    }
    let version = table["VersionId"]
        .as_str()
        .context("version")?
        .parse::<usize>()?
        + 1;
    let location = format!(
        "{}/{:05}-{}.gz.metadata.json",
        current.rsplit_once('/').context("metadata directory")?.0,
        version - 1,
        uuid::Uuid::now_v7()
    );
    let mut gzip = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
    gzip.write_all(&serde_json::to_vec(&next)?)?;
    storage.replace_object_for_test(LoopbackS3Object {
        bucket: "native".into(),
        key: key(&location)?.to_string(),
        bytes: gzip.finish()?,
    })?;
    if matches!(successor, Successor::Missing) {
        storage.remove_object_for_test("native", key(&location)?)?;
    }
    table["VersionId"] = json!(version.to_string());
    table["Parameters"]["metadata_location"] = json!(location);
    table["Parameters"]["previous_metadata_location"] = json!(current);
    storage.remove_object_for_test("native", key(previous)?)?;
    Ok(())
}
