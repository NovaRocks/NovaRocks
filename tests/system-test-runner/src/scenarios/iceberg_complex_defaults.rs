// SPDX-License-Identifier: Apache-2.0

mod buyers;
mod changes;
mod dates;

use crate::scenario::ScenarioFixture;
use std::path::Path;
use std::sync::Mutex;

use anyhow::{Context, Result, ensure};
use novarocks_cluster_harness::RoleTarget;
use novarocks_cluster_harness::preconfigured_catalog::{
    PreparedRoleCatalogDirectory, RoleCatalogFixture,
};
use novarocks_iceberg::testkit::rest_catalog::{HeldRequest, RestTestCatalog, hold_request};

use crate::actors::sql::{SqlSession, StatementFailure, TrinoValue};
use crate::scenario::{
    Scenario, ScenarioContext, ScenarioDeclaration, ScenarioFeatures, ScenarioLaunchConfig,
};

const CATALOG: &str = "iceberg_complex_defaults";
const TABLE: &str = "iceberg_complex_defaults.defaults.samples";

#[derive(Default)]
pub(super) struct IcebergComplexDefaults {
    catalog: Mutex<Option<RestTestCatalog>>,
    changes: Mutex<Option<[HeldRequest; 2]>>,
}

impl Scenario for IcebergComplexDefaults {
    fn name(&self) -> &'static str {
        "connector/iceberg-complex-defaults"
    }

    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures {
            primary: "iceberg.defaults",
            secondary: &[
                "iceberg.schema",
                "iceberg.publication",
                "statistics",
                "iceberg.read",
                "iceberg.interop",
                "table-function",
                "iceberg.dml",
            ],
        }
    }

    fn declaration(&self) -> ScenarioDeclaration {
        let mut declaration = ScenarioDeclaration::member(file!())
            .with_workers(crate::scenarios::connector::ACCEPTANCE_WORKERS)
            .with_fixture(ScenarioFixture::InProcessRest);
        declaration
            .owned_inputs
            .push(crate::scenario::definition_input(
                changes::SOURCE,
                novarocks_test_functional_catalog::InputKind::Member,
            ));
        buyers::declare(&mut declaration);
        dates::declare(&mut declaration);
        declaration
    }

    fn launch_config(&self, root: &Path) -> Result<ScenarioLaunchConfig> {
        // The stock Java fixture cannot decode collection literals in schema updates.
        let (rename, held_rename) = hold_request(|_| true);
        let (add, held_add) = hold_request(|_| true);
        let catalog = dates::catalog(root, move |request| {
            if request.method == "POST" && request.path() == MAPPED_PATH {
                let commit: serde_json::Value = serde_json::from_slice(&request.body).ok()?;
                // Staged creation also installs a schema. Hold only an ALTER
                // against an existing schema, after the initial empty append.
                if commit["requirements"]
                    .as_array()?
                    .iter()
                    .any(|r| r["type"] == "assert-current-schema-id")
                    && commit["updates"]
                        .as_array()?
                        .iter()
                        .any(|u| u["action"] == "add-schema")
                {
                    return if String::from_utf8_lossy(&request.body).contains("future") {
                        add(request)
                    } else {
                        rename(request)
                    };
                }
            }
            None
        })?;
        *self.changes.lock().unwrap() = Some([held_rename, held_add]);
        let catalogs = [RoleCatalogFixture {
            name: CATALOG.into(),
            properties: [
                ("connector.name".into(), "iceberg".into()),
                ("iceberg.catalog.type".into(), "rest".into()),
                ("iceberg.rest-catalog.uri".into(), catalog.uri()),
                (
                    "iceberg.rest-catalog.warehouse".into(),
                    catalog.warehouse().into(),
                ),
            ]
            .into(),
            extension: None,
            trino_compatible: true,
        }];
        let fe = PreparedRoleCatalogDirectory::prepare(&root.join("defaults-fe"), &catalogs)?;
        let be = PreparedRoleCatalogDirectory::prepare(&root.join("defaults-be"), &catalogs)?;
        let mut launch = ScenarioLaunchConfig::default();
        fe.apply_to_overlay(&mut launch.config_overlay, RoleTarget::Fe);
        be.apply_to_overlay(&mut launch.config_overlay, RoleTarget::AllBe);
        let mut owner = self.catalog.lock().expect("complex defaults fixture lock");
        ensure!(owner.is_none(), "complex defaults fixture already active");
        *owner = Some(catalog);
        Ok(launch)
    }

    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        super::connector::require_three_backends(context)?;
        let mut sql =
            SqlSession::new(context.sql_user(), context.trino_port(), context.deadline())?;
        for statement in [
            format!("CREATE SCHEMA {CATALOG}.defaults"),
            format!("CREATE TABLE {TABLE} (id INTEGER, name VARCHAR) WITH (format_version = 3)"),
            format!("INSERT INTO {TABLE} VALUES (1, 'alice'), (2, 'bob')"),
        ] {
            sql.execute(&statement).with_context(|| statement)?;
        }
        {
            let active = self.catalog.lock().unwrap();
            add_collection_defaults(active.as_ref().context("missing REST fixture")?)?;
        }
        let select = format!("SELECT id, name, tags, counts FROM {TABLE} ORDER BY id");
        let expected_row = |id, name: &str| {
            vec![
                TrinoValue::Integer(id),
                TrinoValue::Text(name.into()),
                TrinoValue::Array(Vec::new()),
                TrinoValue::Map(Vec::new()),
            ]
        };
        let mut expected = vec![expected_row(1, "alice"), expected_row(2, "bob")];
        let existing = sql.execute(&select)?;
        ensure!(existing.rows == expected, "initial defaults: {existing:?}");
        let types: Vec<_> = existing
            .columns
            .iter()
            .map(|column| column.type_name.as_str())
            .collect();
        ensure!(
            types
                == [
                    "integer",
                    "varchar",
                    "array(integer)",
                    "map(varchar, integer)"
                ],
            "unexpected default column types: {types:?}"
        );

        sql.execute(format!(
            "INSERT INTO {TABLE} (id, name) VALUES (3, 'charlie')"
        ))?;
        expected.push(expected_row(3, "charlie"));
        let written = sql.execute(select)?;
        ensure!(written.rows == expected, "write defaults: {written:?}");
        for statement in [
            format!("ALTER TABLE {TABLE} ADD COLUMN score INTEGER DEFAULT 7"),
            format!("INSERT INTO {TABLE} (id, score) VALUES (4, NULL)"),
            format!("ALTER TABLE {TABLE} RENAME COLUMN score TO rating"),
            format!("ALTER TABLE {TABLE} ALTER COLUMN rating SET DATA TYPE BIGINT"),
            format!("INSERT INTO {TABLE} (id) VALUES (5)"),
        ] {
            sql.execute(&statement).with_context(|| statement)?;
        }
        let ratings = sql.execute(format!(
            "SELECT rating FROM {TABLE} WHERE id >= 3 ORDER BY id"
        ))?;
        ensure!(
            ratings.columns[0].type_name == "bigint"
                && ratings.rows
                    == [
                        vec![TrinoValue::Integer(7)],
                        vec![TrinoValue::Null],
                        vec![TrinoValue::Integer(7)]
                    ],
            "promoted initial, explicit null and omitted write: {ratings:?}"
        );
        sql.execute(format!("DROP TABLE {TABLE}"))?;
        let active = self.catalog.lock().unwrap();
        let catalog = active.as_ref().context("missing REST fixture")?;
        let changes = self
            .changes
            .lock()
            .unwrap()
            .take()
            .context("missing DDL barriers")?;
        verify_mapped_defaults(catalog, &mut sql, changes)?;
        context.action(
            "verified Iceberg defaults and two schema conflicts with external ID-less appends",
        );
        changes::verify(&mut sql)?;
        context.action("verified change windows through CTAS, replacement, INSERT and MERGE");
        buyers::verify(&mut sql)?;
        context.action(
            "verified nested field defaults and DATE evolution with external ORC and Parquet",
        );
        dates::verify(&mut sql)?;
        context.action("verified v3 DATE reads, overflow and manifest bounds for ORC and Parquet");
        Ok(())
    }

    fn teardown(&self) -> Result<()> {
        if let Some(catalog) = self
            .catalog
            .lock()
            .expect("complex defaults fixture lock")
            .take()
        {
            let warehouse = catalog.path().to_path_buf();
            drop(catalog);
            ensure!(!warehouse.try_exists()?, "REST test warehouse was retained");
        }
        Ok(())
    }
}

const SAMPLES_PATH: &str = "/v1/namespaces/defaults/tables/samples";
const MAPPED_PATH: &str = "/v1/namespaces/defaults/tables/mapped";
const MAPPED: &str = "iceberg_complex_defaults.defaults.mapped";
const MAPPING: &str = "schema.name-mapping.default";

/// An independent writer with no field IDs. File two already contains the
/// bytes 42 under a name that readers are meant to ignore.
async fn external_append(catalog: &RestTestCatalog, id: i64) -> Result<serde_json::Value> {
    use arrow_array::{ArrayRef, Int32Array, RecordBatch};
    use novarocks_iceberg::iceberg::{
        io::FileIO,
        spec::{
            DataContentType, DataFileBuilder, DataFileFormat, ManifestList, ManifestListWriter,
            ManifestWriterBuilder, Struct,
        },
    };
    use parquet::arrow::ArrowWriter;
    use serde_json::json;
    use std::sync::Arc;
    let (_, metadata) = catalog.load_table("defaults", "mapped").await;
    let columns: Vec<(&str, ArrayRef)> = if id == 1 {
        vec![("A", Arc::new(Int32Array::from(vec![7])))]
    } else {
        vec![
            ("b", Arc::new(Int32Array::from(vec![8]))),
            ("future", Arc::new(Int32Array::from(vec![42]))),
        ]
    };
    let batch = RecordBatch::try_from_iter(columns)?;
    let mut writer = ArrowWriter::try_new(Vec::new(), batch.schema(), None)?;
    writer.write(&batch)?;
    let bytes = writer.into_inner()?;
    let io = FileIO::new_with_fs();
    let root = metadata.location();
    let path = format!("{root}/legacy-{id}.parquet");
    let data = DataFileBuilder::default()
        .content(DataContentType::Data)
        .file_format(DataFileFormat::Parquet)
        .file_path(path.clone())
        .partition(Struct::empty())
        .record_count(1)
        .file_size_in_bytes(bytes.len() as u64)
        .build()?;
    io.new_output(&path)?.write(bytes.into()).await?;
    let mut manifest = ManifestWriterBuilder::new(
        io.new_output(format!("{root}/legacy-{id}.avro"))?,
        Some(id),
        metadata.current_schema().clone(),
        metadata.default_partition_spec().as_ref().clone(),
    )
    .build_v2_data();
    let sequence = metadata.next_sequence_number();
    manifest.add_file(data, sequence)?;
    let list_path = format!("{root}/legacy-list-{id}.avro");
    let parent = metadata.current_snapshot_id();
    let mut list = ManifestListWriter::v2(
        io.new_output(&list_path)?.writer().await?,
        id,
        parent,
        sequence,
    );
    list.add_manifests(std::iter::once(manifest.write_manifest_file().await?))?;
    if let Some(previous) = metadata.current_snapshot() {
        let raw = io.new_input(previous.manifest_list())?.read().await?;
        let prior = ManifestList::parse_with_version(&raw, metadata.format_version())?;
        list.add_manifests(prior.consume_entries().into_iter())?;
    }
    list.close().await?;
    let mut snapshot = json!({"snapshot-id":id,"sequence-number":sequence,"timestamp-ms":metadata.last_updated_ms()+1,
        "schema-id":metadata.current_schema_id(),"manifest-list":list_path,"summary":{"operation":"append"}});
    let mut updates = Vec::new();
    if let Some(previous) = parent {
        snapshot["parent-snapshot-id"] = json!(previous);
    }
    if id == 1 {
        updates.push(json!({"action":"set-properties","updates":{(MAPPING):r#"[{"field-id":1,"names":["a"]}]"#}}));
    }
    updates.push(json!({"action":"add-snapshot","snapshot":snapshot}));
    updates.push(
        json!({"action":"set-snapshot-ref","ref-name":"main","type":"branch","snapshot-id":id}),
    );
    let request = json!({"requirements":[
        {"type":"assert-current-schema-id","current-schema-id":metadata.current_schema_id()},
        {"type":"assert-ref-snapshot-id","ref":"main","snapshot-id":parent}
    ],"updates":updates});
    Ok(request)
}

/// SQL has no literal for a collection default, so another writer adds them.
fn add_collection_defaults(catalog: &RestTestCatalog) -> Result<()> {
    use serde_json::json;
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    let (_, metadata) = runtime.block_on(catalog.load_table("defaults", "samples"));
    let mut schema = serde_json::to_value(metadata.current_schema().as_ref())?;
    let next = metadata.last_column_id() + 1;
    let empty_map = json!({"keys": [], "values": []});
    schema["fields"]
        .as_array_mut()
        .context("schema fields")?
        .extend([
            json!({"id": next, "name": "tags", "required": false,
                "type": {"type": "list", "element-id": next + 1, "element": "int",
                    "element-required": false},
                "initial-default": [], "write-default": []}),
            json!({"id": next + 2, "name": "counts", "required": false,
                "type": {"type": "map", "key-id": next + 3, "key": "string",
                    "value-id": next + 4, "value": "int", "value-required": false},
                "initial-default": empty_map, "write-default": empty_map}),
        ]);
    let request = json!({
        "requirements": [{"type": "assert-current-schema-id",
            "current-schema-id": metadata.current_schema_id()}],
        "updates": [{"action": "add-schema", "schema": schema},
            {"action": "set-current-schema", "schema-id": -1}],
    });
    let status = runtime.block_on(commit_external(catalog, SAMPLES_PATH, &request))?;
    ensure!(status == 200, "adding collection defaults: {status}");
    Ok(())
}

async fn commit_external(
    catalog: &RestTestCatalog,
    path: &str,
    request: &serde_json::Value,
) -> Result<u16> {
    Ok(reqwest::Client::builder()
        .no_proxy()
        .build()?
        .post(format!("{}{path}", catalog.uri()))
        .json(request)
        .send()
        .await?
        .status()
        .as_u16())
}

fn verify_mapped_defaults(
    catalog: &RestTestCatalog,
    sql: &mut SqlSession,
    changes: [HeldRequest; 2],
) -> Result<()> {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    sql.execute(format!(
        "CREATE TABLE {MAPPED} (a INTEGER) WITH (format_version=2)"
    ))?;
    for (mut barrier, (id, ddl)) in changes.into_iter().zip([
        (1, "RENAME COLUMN a TO b"),
        (2, "ADD COLUMN future INTEGER"),
    ]) {
        let statement = format!("ALTER TABLE {MAPPED} {ddl}");
        let append = runtime.block_on(external_append(catalog, id))?;
        std::thread::scope(|scope| -> Result<()> {
            let mut session = sql.clone();
            let stmt = &statement;
            let waiting = scope.spawn(move || session.execute(stmt));
            runtime.block_on(barrier.reached());
            let result = runtime.block_on(commit_external(catalog, MAPPED_PATH, &append));
            barrier.release();
            ensure!(result? == 200, "external append {id} failed");
            let failure = waiting
                .join()
                .expect("schema change client")
                .expect_err("concurrent append");
            ensure!(
                matches!(failure, StatementFailure::Trino(_)),
                "unexpected DDL failure: {failure}"
            );
            Ok(())
        })?;
        let responses = catalog.responses_to("POST", MAPPED_PATH);
        ensure!(
            responses.last().is_some_and(|(_, status)| *status == 409),
            "stale edit did not conflict"
        );
        let (_, current) = runtime.block_on(catalog.load_table("defaults", "mapped"));
        ensure!(
            current.current_snapshot_id() == Some(id),
            "lost external snapshot {id}"
        );
        if id == 1 {
            // The external writer supplied only the lowercase alias for physical A.
            for predicate in ["", " WHERE a = 7"] {
                let rows = sql
                    .execute(format!("SELECT a FROM {MAPPED}{predicate}"))?
                    .rows;
                ensure!(
                    rows == [vec![TrinoValue::Integer(7)]],
                    "external Parquet binding: {rows:?}"
                );
            }
            sql.execute(format!("ALTER TABLE {MAPPED} EXECUTE create_tag(name => 'before_rename', replace => false, if_not_exists => false)"))?;
            sql.execute(format!("CREATE BRANCH retained IN TABLE {MAPPED}"))?;
            sql.execute(&statement)?;
        } else {
            let mapping: serde_json::Value = serde_json::from_str(&current.properties()[MAPPING])?;
            ensure!(
                mapping[0]["names"] == serde_json::json!(["a", "b"]),
                "unexpected mapping {mapping}"
            );
            let failure = sql
                .execute(&statement)
                .expect_err("cannot expose ignored future=42");
            ensure!(
                matches!(&failure,StatementFailure::Trino(e) if e.error_name=="NOT_SUPPORTED"),
                "unsafe addition: {failure}"
            );
            let (_, after) = runtime.block_on(catalog.load_table("defaults", "mapped"));
            ensure!(
                after.current_schema_id() == current.current_schema_id()
                    && after.properties() == current.properties(),
                "failed addition changed schema or mapping"
            );
        }
    }
    let stale = runtime.block_on(external_append(catalog, 3))?;
    sql.execute(format!("ALTER TABLE {MAPPED} ADD COLUMN fee INTEGER"))?;
    ensure!(
        runtime.block_on(commit_external(catalog, MAPPED_PATH, &stale))? == 409,
        "append prepared against an earlier schema was accepted"
    );
    let rows = sql.execute(format!("SELECT b,fee FROM {MAPPED} ORDER BY b"))?;
    ensure!(
        rows.rows
            == [
                vec![TrinoValue::Integer(7), TrinoValue::Null],
                vec![TrinoValue::Integer(8), TrinoValue::Null]
            ],
        "rebound ignored bytes: {rows:?}"
    );
    sql.execute(format!(
        "ALTER TABLE {MAPPED} EXECUTE optimize(file_size_threshold => '1MB')"
    ))?;
    let (_, compacted) = runtime.block_on(catalog.load_table("defaults", "mapped"));
    ensure!(
        compacted.current_snapshot_id() != Some(2),
        "expected a compaction snapshot"
    );
    for name in ["a", "future"] {
        let failure = sql
            .execute(format!("ALTER TABLE {MAPPED} ADD COLUMN {name} INTEGER"))
            .expect_err("retained path");
        ensure!(
            matches!(&failure, StatementFailure::Trino(e) if e.error_name=="NOT_SUPPORTED"),
            "reused {name}: {failure}"
        );
    }
    for snapshot in ["1", "'before_rename'", "'retained'"] {
        let old = sql.execute(format!(
            "SELECT * FROM {MAPPED} FOR VERSION AS OF {snapshot}"
        ))?;
        ensure!(
            old.rows.len() == 1 && old.rows[0][0] == TrinoValue::Integer(7),
            "retained path at {snapshot}: {old:?}"
        );
    }
    ensure!(
        sql.execute(format!("SELECT b,fee FROM {MAPPED} ORDER BY b"))?
            .rows
            == rows.rows,
        "compaction changed mapped values"
    );
    sql.execute(format!("DROP TABLE {MAPPED}"))?;
    Ok(())
}
