// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file distributed
// with this work for additional information regarding copyright ownership.
// The ASF licenses this file to you under the Apache License, Version 2.0.

//! Explicit acceptance scenarios with independent REST/wire side effects.
pub(super) mod wire;
use super::mv_recovery::control_plan::{self, FeLaunchIntent};
use super::mv_recovery::protobuf_bytes_field;
use super::mv_uea7::require_preconfigured_catalog;
use super::mv_uea7::{
    ManagedMvRestFixture, assert_rows, execute, require_three_backends,
    select_catalog_and_namespace,
};
use super::mv_uea7::{mv_public_error, mv_response_needs_cancel, mv_response_with_cleanup};
use super::mv_uea7_storage::assert_full_refresh_snapshots;
use crate::actors::sql::{self, SqlSession, StatementFailure};
use crate::scenario::{Scenario, ScenarioContext, ScenarioFeatures, ScenarioLaunchConfig};
use crate::scenario::{ScenarioDeclaration, ScenarioFixture, ScenarioObservation};
use anyhow::{Context, Result, bail, ensure};
use novarocks_cluster_harness::TestClusterOwner;
use novarocks_cluster_harness::test_sessions::ClusterTestSessionPlan;
use novarocks_cluster_harness::{RoleFile, RoleTarget};
use reqwest::blocking::Client;
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::{
    Mutex,
    atomic::{AtomicU64, Ordering},
};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};
use wire::{Graph, Marker, RECORD, ROOT, Record, Version};

const NS: &str = "ns";

pub(super) fn install_document_diagnostics(
    root: &Path,
    launch: &mut ScenarioLaunchConfig,
) -> Result<()> {
    // Use the existing FE file-log owner, isolated under this scenario's
    // collected artifacts. Public SQL errors never carry document keys.
    let diagnostics = root.join("connector-diagnostics");
    fs::create_dir_all(&diagnostics)?;
    let path = diagnostics
        .canonicalize()?
        .join("mv-document-consistent.log");
    launch.config_overlay.set(
        RoleTarget::Fe,
        RoleFile::Config,
        "log.path",
        path.to_string_lossy().into_owned(),
    );
    Ok(())
}

pub(super) struct DocumentDiagnostics {
    diagnostic_path: PathBuf,
    prior_diagnostics: String,
}

impl DocumentDiagnostics {
    pub(super) fn capture(context: &ScenarioContext) -> Result<Self> {
        let diagnostic_path = context
            .scenario_root()
            .join("connector-diagnostics/mv-document-consistent.log");
        let prior_diagnostics = fs::read_to_string(&diagnostic_path).with_context(|| {
            format!("read original FE warning log {}", diagnostic_path.display())
        })?;
        Ok(Self {
            diagnostic_path,
            prior_diagnostics,
        })
    }

    pub(super) fn require_corruption(
        self,
        context: &mut ScenarioContext,
        failure: &StatementFailure,
        key: &str,
        case: &str,
    ) -> Result<()> {
        let Self {
            diagnostic_path,
            prior_diagnostics,
        } = self;
        let public = mv_public_error(failure)?;
        ensure!(
            public.error_code == 0
                && public.error_name == "GENERIC_USER_ERROR"
                && public.error_type == "USER_ERROR",
            "document corruption changed its original Data failure: {public:?}"
        );
        let error = &public.message;
        context.action(format!("corruption {case} rejected: {error}"));
        ensure!(
            error.contains("[query.execution.invalid_data]") && !error.contains("novarocks.doc."),
            "current corruption lost its public invalid-data category or exposed a private document key: {error}"
        );
        let diagnostics = fs::read_to_string(&diagnostic_path).with_context(|| {
            format!("read original FE warning log {}", diagnostic_path.display())
        })?;
        let current = diagnostics
            .strip_prefix(&prior_diagnostics)
            .context("original FE warning log rotated during one corruption request")?;
        let exact_key = format!("document_key={key:?}");
        ensure!(
            current.lines().any(|line| {
                line.contains("Iceberg keyed document corruption")
                    && line.split_whitespace().any(|field| field == exact_key)
                    && [
                        "connector_kind=CorruptData",
                        "failure_class=Data",
                        "failure_domain=4",
                        "failure_code=9",
                    ]
                    .iter()
                    .all(|expected| line.split_whitespace().any(|field| field == *expected))
            }),
            "current corruption lost its exact original document key or typed Connector corruption fact in {}",
            diagnostic_path.display()
        );
        Ok(())
    }
}

#[derive(Clone, Copy)]
enum Kind {
    Expiry,
    Consistent,
    Keyed,
}
struct Documents {
    kind: Kind,
    fixture: Mutex<Option<ManagedMvRestFixture>>,
}
pub fn scenarios() -> Vec<Box<dyn Scenario>> {
    [Kind::Expiry, Kind::Consistent, Kind::Keyed]
        .into_iter()
        .map(|kind| {
            Box::new(Documents {
                kind,
                fixture: Mutex::new(None),
            }) as Box<dyn Scenario>
        })
        .collect()
}
impl Documents {
    fn catalog(&self) -> &'static str {
        match self.kind {
            Kind::Expiry => "uea7_expiry",
            Kind::Consistent => "uea7_consistent",
            Kind::Keyed => "uea7_keyed",
        }
    }
}
impl Scenario for Documents {
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures::primary("mv.storage")
    }

    fn declaration(&self) -> ScenarioDeclaration {
        ScenarioDeclaration::container(file!())
            .with_fixture(match self.kind {
                Kind::Expiry => ScenarioFixture::PrivateRestWithSpark,
                Kind::Consistent => ScenarioFixture::PrivateAggregateRest,
                Kind::Keyed => ScenarioFixture::PrivateRest,
            })
            .with_programs(if matches!(self.kind, Kind::Expiry) {
                &["python3"]
            } else {
                &[]
            })
            .with_environment(crate::scenarios::declarations::DOCKER_ENVIRONMENT)
            .with_workers(3)
            .with_heavy(crate::scenarios::declarations::CONNECTOR_FIXTURE)
            .with_observation(ScenarioObservation::Prelaunch(
                "Authorize the selected document publication phase",
            ))
    }

    fn name(&self) -> &'static str {
        match self.kind {
            Kind::Expiry => "mv/document-expiry-channel",
            Kind::Consistent => "mv/document-consistent-read",
            Kind::Keyed => "mv/document-keyed-writes",
        }
    }
    fn is_explicit_stage(&self) -> bool {
        true
    }
    fn launch_config_until(&self, root: &Path, deadline: Instant) -> Result<ScenarioLaunchConfig> {
        let start = match self.kind {
            Kind::Expiry => ManagedMvRestFixture::start_with_spark_unbound,
            Kind::Consistent => ManagedMvRestFixture::start_with_selected_storage,
            Kind::Keyed => ManagedMvRestFixture::start_unbound,
        };
        let (fixture, mut launch) = start(root, deadline)?.launch_recorded(root, self.catalog())?;
        if matches!(self.kind, Kind::Consistent) {
            install_document_diagnostics(root, &mut launch)?;
        }
        let mut slot = self
            .fixture
            .lock()
            .map_err(|_| anyhow::anyhow!("MV document fixture lock poisoned"))?;
        ensure!(slot.is_none(), "document fixture initialized twice");
        *slot = Some(fixture);
        Ok(launch)
    }
    fn test_session_plan(
        &self,
        _: &ScenarioLaunchConfig,
        root: &Path,
        cluster_size: usize,
        deadline: Instant,
    ) -> Result<Option<ClusterTestSessionPlan>> {
        let mut grants = Vec::new();
        let selections: &[(&str, &str, bool)] = match self.kind {
            Kind::Expiry => &[
                ("a", "a-initial", false),
                ("a", "a-orphans", false),
                ("b_main", "b-main", true),
                ("b_move", "b-move", true),
                ("b_delete", "b-delete", true),
                ("d", "d-layout", true),
                ("e", "e-rollback", true),
            ],
            Kind::Consistent => &[("history", "history-diagnostic", false)],
            Kind::Keyed => &[],
        };
        for (table, token, barrier) in selections {
            grants.push(control_plan::document_expiry(
                token,
                self.catalog(),
                NS,
                table,
                token,
                barrier.then(|| root.join(token)).as_deref(),
            ));
        }
        if matches!(self.kind, Kind::Consistent) {
            grants.push(control_plan::index_first(root, "document-consistent")?);
        }
        let launch = if grants.is_empty() {
            FeLaunchIntent::Ordinary
        } else {
            FeLaunchIntent::MvActions(grants)
        };
        control_plan::plan(cluster_size, deadline, vec![launch]).map(Some)
    }
    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        if matches!(self.kind, Kind::Consistent) {
            control_plan::before_first_scan(context, "document-consistent", |context| {
                self.run_documents(context)
            })
        } else {
            self.run_documents(context)
        }
    }
    fn teardown(&self) -> Result<()> {
        if let Some(mut fixture) = self
            .fixture
            .lock()
            .map_err(|_| anyhow::anyhow!("MV document fixture lock poisoned"))?
            .take()
        {
            fixture.shutdown()?;
        }
        Ok(())
    }
}

impl Documents {
    fn run_documents(&self, context: &mut ScenarioContext) -> Result<()> {
        require_three_backends(context)?;
        let (rest, spark) = {
            let fixture = self
                .fixture
                .lock()
                .map_err(|_| anyhow::anyhow!("MV document fixture lock poisoned"))?;
            let f = fixture.as_ref().context("document fixture missing")?;
            (
                f.rest_uri().to_owned(),
                if matches!(self.kind, Kind::Expiry) {
                    Some((
                        f.rest_fixture()?.workspace_root().to_owned(),
                        f.rest_fixture()?.runtime_env_file()?,
                    ))
                } else {
                    None
                },
            )
        };
        let catalog = self.catalog();
        let mut conn = connect(context)?;
        require_preconfigured_catalog(&mut conn, catalog, context.deadline())?;
        execute(
            context,
            &mut conn,
            "create document namespace",
            &format!("CREATE SCHEMA {catalog}.{NS}"),
        )?;
        select_catalog_and_namespace(context, &mut conn, catalog)?;
        execute(
            context,
            &mut conn,
            "create row-lineage document source",
            "CREATE TABLE orders (k1 INT, v2 BIGINT) WITH (format_version = 3)",
        )?;
        execute(
            context,
            &mut conn,
            "seed document source",
            "INSERT INTO orders VALUES (1, 10), (2, 20)",
        )?;
        match self.kind {
            Kind::Expiry => {
                let (workspace, env) = spark.context("missing Spark inputs")?;
                run_expiry(context, &mut conn, catalog, &rest, &workspace, &env)?;
            }
            Kind::Consistent => self.run_consistent(context, &mut conn, catalog, &rest)?,
            Kind::Keyed => run_keyed(context, &mut conn, &rest)?,
        }
        drop(conn);
        Ok(())
    }
}

pub(super) fn load_metadata(
    context: &ScenarioContext,
    rest: &str,
    namespace: &str,
    table: &str,
) -> Result<Value> {
    let response = client(context)?
        .get(table_url(rest, namespace, table))
        .send()?
        .error_for_status()?;
    let loaded: Value = response.json()?;
    Ok(loaded
        .get("metadata")
        .context("REST load lacks metadata")?
        .clone())
}
/// Follow the catalog's exact current V pointer. Base tables and independently
/// captured storage names use the explicit raw table reader.
pub(super) fn current_mv_storage_name(
    context: &ScenarioContext,
    rest: &str,
    namespace: &str,
    view: &str,
) -> Result<String> {
    let url = format!(
        "{}/v1/namespaces/{namespace}/views/{view}",
        rest.trim_end_matches('/')
    );
    let loaded: Value = client(context)?
        .get(url)
        .send()?
        .error_for_status()?
        .json()?;
    let metadata = loaded.get("metadata").context("REST V has no metadata")?;
    let current = metadata["current-version-id"]
        .as_i64()
        .context("V has no current version id")?;
    let mut current_versions = metadata["versions"]
        .as_array()
        .context("V has no version list")?
        .iter()
        .filter(|version| version["version-id"].as_i64() == Some(current));
    let version = current_versions
        .next()
        .context("Current V version is missing")?;
    ensure!(
        current_versions.next().is_none(),
        "Current V version repeats"
    );
    let storage = version["storage-table"]
        .as_object()
        .context("V has no storage pointer")?;
    ensure!(
        storage.get("catalog").is_none_or(Value::is_null)
            && storage.get("namespace") == Some(&json!([namespace])),
        "V storage pointer leaves its test namespace"
    );
    let name = storage
        .get("name")
        .and_then(Value::as_str)
        .context("V storage pointer has no name")?;
    ensure!(
        name.strip_prefix("__novarocks_mv_storage_").is_some_and(
            |suffix| suffix.len() == 32 && suffix.bytes().all(|byte| byte.is_ascii_hexdigit())
        ),
        "expected an original private result table"
    );
    Ok(name.to_owned())
}

pub(super) fn load_mv_storage_metadata(
    context: &ScenarioContext,
    rest: &str,
    namespace: &str,
    view: &str,
) -> Result<Value> {
    let exact = current_mv_storage_name(context, rest, namespace, view)?;
    load_metadata(context, rest, namespace, &exact)
}
fn connect(context: &mut ScenarioContext) -> Result<SqlSession> {
    SqlSession::new(context.sql_user(), context.trino_port(), context.deadline())
        .map_err(Into::into)
}
fn client(context: &ScenarioContext) -> Result<Client> {
    Ok(Client::builder()
        .no_proxy()
        .timeout(
            context
                .remaining("document REST operation")?
                .min(Duration::from_secs(30)),
        )
        .build()?)
}
fn table_url(rest: &str, namespace: &str, table: &str) -> String {
    format!(
        "{}/v1/namespaces/{namespace}/tables/{table}",
        rest.trim_end_matches('/')
    )
}
pub(super) fn commit_updates(
    context: &ScenarioContext,
    rest: &str,
    namespace: &str,
    table: &str,
    base: &Value,
    updates: Vec<Value>,
    label: &str,
) -> Result<Value> {
    let mut requirements = vec![
        json!({"type":"assert-table-uuid","uuid":base["table-uuid"]}),
        json!({"type":"assert-ref-snapshot-id","ref":"main","snapshot-id":base["current-snapshot-id"].as_i64().filter(|id|*id!=-1)}),
    ];
    if updates
        .iter()
        .any(|update| update["action"].as_str() == Some("add-schema"))
    {
        requirements.push(json!({"type":"assert-current-schema-id","current-schema-id":base["current-schema-id"]}));
        requirements.push(json!({"type":"assert-last-assigned-field-id","last-assigned-field-id":base["last-column-id"]}));
    }
    let request = json!({"requirements":requirements,"updates":updates});
    let evidence = artifact(context, label)?;
    fs::write(
        evidence.join("before.json"),
        serde_json::to_vec_pretty(base)?,
    )?;
    fs::write(
        evidence.join("request.json"),
        serde_json::to_vec_pretty(&request)?,
    )?;
    let response = client(context)?
        .post(table_url(rest, namespace, table))
        .json(&request)
        .send()?;
    let status = response.status();
    let body = response.text()?;
    fs::write(
        evidence.join("response.status"),
        format!("{}\n", status.as_u16()),
    )?;
    fs::write(evidence.join("response.body"), &body)?;
    ensure!(
        status.is_success(),
        "external document mutation {label} returned {status}: {body}"
    );
    let after = load_metadata(context, rest, namespace, table)?;
    fs::write(
        evidence.join("after.json"),
        serde_json::to_vec_pretty(&after)?,
    )?;
    Ok(after)
}
static ARTIFACT_ORDINAL: AtomicU64 = AtomicU64::new(0);
fn artifact(context: &ScenarioContext, label: &str) -> Result<PathBuf> {
    let parent = context.scenario_root().join("document-evidence");
    fs::create_dir_all(&parent)?;
    let dir = parent.join(format!(
        "{:04}-{label}",
        ARTIFACT_ORDINAL.fetch_add(1, Ordering::SeqCst)
    ));
    fs::create_dir(&dir)?;
    Ok(dir)
}
fn save_graph(context: &ScenarioContext, label: &str, metadata: &Value) -> Result<Graph> {
    let graph = Graph::from_metadata(metadata)?;
    let dir = artifact(context, label)?;
    fs::write(
        dir.join("metadata.json"),
        serde_json::to_vec_pretty(metadata)?,
    )?;
    fs::write(
        dir.join("oracle.json"),
        serde_json::to_vec_pretty(
            &json!({"definition":graph.definition,"interpretation":graph.interpretation,"mapping":graph.mapping,"binding":graph.binding,"current":graph.current,"private_bytes":graph.private_bytes,"record_bytes":graph.record_bytes,"diagnostics":graph.diagnostics}),
        )?,
    )?;
    Ok(graph)
}
fn create_mv(context: &mut ScenarioContext, conn: &mut SqlSession, name: &str) -> Result<()> {
    execute(
        context,
        conn,
        "create isolated document MV",
        &format!("CREATE MATERIALIZED VIEW {name} AS SELECT k1, v2 FROM orders"),
    )
}
fn refresh(context: &mut ScenarioContext, conn: &mut SqlSession, name: &str) -> Result<()> {
    execute(
        context,
        conn,
        "ordinary document MV refresh",
        &format!("REFRESH MATERIALIZED VIEW {name}"),
    )
}
fn repartition(
    context: &mut ScenarioContext,
    conn: &mut SqlSession,
    name: &str,
    buckets: u32,
) -> Result<()> {
    execute(
        context,
        conn,
        "publish a distinct document interpretation",
        &format!(
            "ALTER MATERIALIZED VIEW {name} SET PROPERTIES partitioning = ARRAY['bucket(k1, {buckets})']"
        ),
    )
}
fn expiry_sql(catalog: &str, table: &str, token: &str, keep: usize) -> String {
    format!(
        r#"CALL {catalog}.system.novarocks_mv_document_expiry("table" => '{NS}.{table}', keep_last => {keep}, token => '{token}')"#
    )
}
fn expire(
    context: &mut ScenarioContext,
    conn: &mut SqlSession,
    catalog: &str,
    table: &str,
    token: &str,
    keep: usize,
) -> Result<()> {
    execute(
        context,
        conn,
        "finite document expiry channel",
        &expiry_sql(catalog, table, token, keep),
    )
}
fn current_record(metadata: &Value) -> Result<Record> {
    let graph = Graph::from_metadata(metadata)?;
    graph
        .snapshots
        .iter()
        .find(|(id, _)| Some(*id) == graph.current)
        .and_then(|(_, p)| p.clone())
        .context("current MV lacks P")
}
fn snapshot_ids(metadata: &Value) -> Result<BTreeSet<i64>> {
    metadata["snapshots"]
        .as_array()
        .context("metadata has no snapshots")?
        .iter()
        .map(|s| s["snapshot-id"].as_i64().context("snapshot lacks ID"))
        .collect()
}
fn exact_private_after_prune(before: &Graph, after: &Graph) -> Result<()> {
    for (key, value) in &before.properties {
        match after.properties.get(key) {
            Some(actual) => ensure!(actual == value, "expiry rewrote retained private key {key}"),
            None => ensure!(
                key.starts_with("novarocks.doc.v2.rev."),
                "expiry removed non-version private key {key}"
            ),
        }
    }
    ensure!(
        after
            .properties
            .keys()
            .all(|key| before.properties.contains_key(key)),
        "expiry invented private properties"
    );
    Ok(())
}
fn reintroduce_closure(graph: &Graph) -> BTreeMap<String, String> {
    graph
        .versions
        .values()
        .map(|v| (v.key(), v.encoded().expect("validated version")))
        .chain([(ROOT.into(), graph.binding.clone())])
        .collect()
}
fn current_refresh_state(metadata: &Value) -> Result<&str> {
    let head = metadata["current-snapshot-id"]
        .as_i64()
        .context("S has no main")?;
    metadata["snapshots"]
        .as_array()
        .context("S has no snapshots")?
        .iter()
        .find(|snapshot| snapshot["snapshot-id"].as_i64() == Some(head))
        .and_then(|snapshot| snapshot["summary"]["refresh-state"].as_str())
        .context("current P has no standard refresh-state")
}
enum FixturePublication<'a> {
    Paired { record: &'a str, standard: &'a str },
    StandardOnly(&'a str),
}

fn append_zero(
    context: &ScenarioContext,
    rest: &str,
    table: &str,
    base: &Value,
    publication: Option<FixturePublication<'_>>,
    properties: BTreeMap<String, String>,
    extra: Vec<Value>,
) -> Result<Value> {
    let snapshots = base["snapshots"].as_array().context("no snapshots")?;
    let parent = base["current-snapshot-id"]
        .as_i64()
        .context("zero-file commit needs a parent")?;
    let old = snapshots
        .iter()
        .find(|s| s["snapshot-id"].as_i64() == Some(parent))
        .context("parent snapshot missing")?;
    let id = snapshot_ids(base)?
        .last()
        .copied()
        .context("no snapshot ID")?
        .checked_add(1)
        .context("snapshot ID overflow")?;
    let timestamp = snapshots
        .iter()
        .map(|s| {
            s["timestamp-ms"]
                .as_u64()
                .context("snapshot timestamp missing")
        })
        .collect::<Result<Vec<_>>>()?
        .into_iter()
        .max()
        .context("no snapshot timestamp")?
        .max(
            base["last-updated-ms"]
                .as_u64()
                .context("table timestamp missing")?,
        )
        .checked_add(1)
        .context("timestamp overflow")?;
    let mut summary = serde_json::Map::from_iter([
        ("operation".into(), json!("append")),
        ("added-data-files".into(), json!("0")),
        ("added-delete-files".into(), json!("0")),
        ("added-records".into(), json!("0")),
    ]);
    for (key, value) in old["summary"]
        .as_object()
        .context("parent summary missing")?
    {
        if key.starts_with("total-") {
            summary.insert(key.clone(), value.clone());
        }
    }
    match publication {
        Some(FixturePublication::Paired { record, standard }) => {
            wire::record(record)?;
            summary.insert(RECORD.into(), json!(record));
            summary.insert("refresh-state".into(), json!(standard));
        }
        Some(FixturePublication::StandardOnly(standard)) => {
            summary.insert("refresh-state".into(), json!(standard));
        }
        None => {}
    }
    let sequence = base["last-sequence-number"]
        .as_i64()
        .context("table sequence number missing")?
        .checked_add(1)
        .context("sequence number overflow")?;
    let schema_updates: Vec<_> = extra
        .iter()
        .filter(|update| update["action"].as_str() == Some("set-current-schema"))
        .collect();
    ensure!(
        schema_updates.len() <= 1,
        "ambiguous snapshot schema update"
    );
    let schema_id = schema_updates
        .first()
        .map_or(&base["current-schema-id"], |update| &update["schema-id"])
        .as_i64()
        .filter(|id| *id >= 0)
        .context("zero-file snapshot needs an exact schema ID")?;
    let mut snapshot = json!({"snapshot-id":id,"parent-snapshot-id":parent,"sequence-number":sequence,"timestamp-ms":timestamp,"manifest-list":old["manifest-list"],"summary":summary,"schema-id":schema_id});
    match base["format-version"]
        .as_u64()
        .context("table format version missing")?
    {
        2 => {}
        3 => {
            let first_row_id = base["next-row-id"]
                .as_u64()
                .context("v3 table next row ID missing")?;
            snapshot["first-row-id"] = json!(first_row_id);
            snapshot["added-rows"] = json!(0);
        }
        version => bail!("unsupported external zero-file snapshot format: {version}"),
    }
    let mut updates = extra;
    if !properties.is_empty() {
        updates.push(json!({"action":"set-properties","updates":properties}));
    }
    updates.push(json!({"action":"add-snapshot","snapshot":snapshot}));
    updates.push(
        json!({"action":"set-snapshot-ref","ref-name":"main","type":"branch","snapshot-id":id}),
    );
    commit_updates(
        context,
        rest,
        NS,
        table,
        base,
        updates,
        "external-zero-file-publication",
    )
}

fn publish_reordered_schema(
    context: &ScenarioContext,
    rest: &str,
    table: &str,
    base: &Value,
) -> Result<Value> {
    let current_schema_id = base["current-schema-id"]
        .as_i64()
        .context("current schema ID missing")?;
    let schemas = base["schemas"]
        .as_array()
        .context("table schemas missing")?;
    let next_schema_id = schemas
        .iter()
        .map(|schema| schema["schema-id"].as_i64().context("schema ID missing"))
        .collect::<Result<Vec<_>>>()?
        .into_iter()
        .max()
        .context("no table schema")?
        .checked_add(1)
        .context("schema ID overflow")?;
    let next_version = i32::try_from(next_schema_id).context("schema version exceeds i32")?;
    let mut schema = schemas
        .iter()
        .find(|schema| schema["schema-id"].as_i64() == Some(current_schema_id))
        .cloned()
        .context("current schema missing")?;
    schema["schema-id"] = json!(next_schema_id);
    let fields = schema["fields"]
        .as_array_mut()
        .context("schema fields missing")?;
    ensure!(fields.len() >= 2, "schema reorder needs two fields");
    fields.reverse();

    let graph = Graph::from_metadata(base)?;
    let interpretation = &graph.versions[&graph.interpretation];
    let mut content = interpretation.bytes()?;
    let target = protobuf_bytes_field(&content, 9)?;
    let schema_version = protobuf_bytes_field(&content[target.clone()], 2)?;
    ensure!(
        schema_version.len() == 4,
        "schema version is not four bytes"
    );
    let range = target.start + schema_version.start..target.start + schema_version.end;
    let observed_version = i32::from_le_bytes(content[range.clone()].try_into()?);
    ensure!(
        i64::from(observed_version) == current_schema_id,
        "L schema version differs from observed physical schema"
    );
    content[range].copy_from_slice(&next_version.to_le_bytes());
    let new_l = Version::new(
        &interpretation.owner,
        &interpretation.name,
        interpretation.format.clone(),
        interpretation.refs.clone(),
        &content,
    )?;
    let binding = &graph.versions[&graph.binding];
    let mut refs = binding.refs.clone();
    let interpretation_ref = refs
        .iter_mut()
        .find(|reference| reference.rel == "interpretation")
        .context("B is missing the interpretation relationship")?;
    interpretation_ref.id = new_l.id.clone();
    let new_b = Version::new(
        &binding.owner,
        &binding.name,
        binding.format.clone(),
        refs,
        &binding.bytes()?,
    )?;
    let p = current_record(base)?;
    let frame = wire::record_frame(&new_b.id, &p.payload);
    let properties = BTreeMap::from([
        (new_l.key(), new_l.encoded()?),
        (new_b.key(), new_b.encoded()?),
        (ROOT.into(), new_b.id.clone()),
    ]);
    let last_column_id = base["last-column-id"]
        .as_i64()
        .context("last column ID missing")?;
    let published = append_zero(
        context,
        rest,
        table,
        base,
        Some(FixturePublication::Paired {
            record: &frame,
            standard: current_refresh_state(base)?,
        }),
        properties,
        vec![
            json!({"action":"add-schema","schema":schema.clone(),"last-column-id":last_column_id}),
            json!({"action":"set-current-schema","schema-id":next_schema_id}),
        ],
    )?;
    let actual = Graph::from_metadata(&published)?;
    let published_schema = published["schemas"]
        .as_array()
        .context("published schemas missing")?
        .iter()
        .find(|schema| schema["schema-id"].as_i64() == Some(next_schema_id))
        .context("published schema missing")?;
    ensure!(
        published["current-schema-id"].as_i64() == Some(next_schema_id)
            && published_schema["fields"] == schema["fields"]
            && published["last-column-id"] == base["last-column-id"]
            && published["partition-specs"] == base["partition-specs"]
            && published["default-spec-id"] == base["default-spec-id"]
            && published["next-row-id"] == base["next-row-id"]
            && actual.interpretation == new_l.id
            && actual.binding == new_b.id
            && actual.definition == graph.definition
            && new_l.id != graph.interpretation
            && new_b.id != graph.binding,
        "external schema publication did not install the exact distinct L/B closure"
    );
    Ok(published)
}

fn simulate_old_layout(
    context: &ScenarioContext,
    rest: &str,
    table: &str,
    current: &Value,
    old: &Value,
    restore_default_spec: bool,
) -> Result<Value> {
    let graph = Graph::from_metadata(old)?;
    let p = current_record(old)?;
    let frame = wire::record_frame(&graph.binding, &p.payload);
    let mut extra = Vec::new();
    if restore_default_spec {
        let id = old["default-spec-id"]
            .as_i64()
            .context("old partition spec missing")?;
        extra.push(json!({"action":"set-default-spec","spec-id":id}));
        let schema = old["current-schema-id"]
            .as_i64()
            .context("old schema missing")?;
        extra.push(json!({"action":"set-current-schema","schema-id":schema}));
    }
    append_zero(
        context,
        rest,
        table,
        current,
        Some(FixturePublication::Paired {
            record: &frame,
            standard: current_refresh_state(old)?,
        }),
        reintroduce_closure(&graph),
        extra,
    )
}

struct HeldExpiry {
    actor: Option<JoinHandle<std::result::Result<(), StatementFailure>>>,
    trigger: PathBuf,
    cancel: novarocks_test_trino_client::CancelHandle,
    deadline: Instant,
}
impl HeldExpiry {
    fn start(
        context: &mut ScenarioContext,
        catalog: &str,
        table: &str,
        token: &str,
    ) -> Result<Self> {
        let dir = context.scenario_root().join(token);
        fs::create_dir_all(&dir)?;
        let trigger = dir.join("mv-document-expiry-planned.trigger");
        fs::write(&trigger, format!("token={token}\n"))?;
        let deadline = context.deadline();
        let sql = expiry_sql(catalog, table, token, 1);
        let prepared = (|| -> Result<_> {
            let conn = connect(context)?;
            let pending = conn.submit(&sql)?;
            Ok((conn, pending))
        })();
        let (mut conn, pending) = match prepared {
            Ok(original) => original,
            Err(primary) => {
                return control_plan::with_cleanup(
                    Err(primary),
                    fs::remove_file(&trigger).map_err(Into::into),
                );
            }
        };
        let cancel = pending.cancel_handle();
        let actor = thread::Builder::new()
            .name("mv-document-expiry-sql".into())
            .spawn(move || conn.run_pending(pending).map(|_| ()));
        let actor = match actor {
            Ok(actor) => actor,
            Err(primary) => {
                let removed = fs::remove_file(&trigger).map_err(anyhow::Error::from);
                let cancelled = cancel.delete(deadline).map_err(anyhow::Error::from);
                return control_plan::with_cleanup(
                    Err(primary.into()),
                    control_plan::with_cleanup(removed, cancelled),
                );
            }
        };
        let mut held = Self {
            actor: Some(actor),
            trigger,
            cancel,
            deadline,
        };
        let marker = format!(
            "{} token={token}",
            novarocks_observation_markers::MV_DOCUMENT_EXPIRY_PLANNED
        );
        loop {
            if context.handle().fe_log_contents()?.contains(&marker) {
                break;
            }
            if held.actor.as_ref().is_some_and(|a| a.is_finished()) {
                match held.release()? {
                    Ok(()) => bail!("expiry succeeded before its planning barrier"),
                    Err(primary) => {
                        return Err(anyhow::Error::new(primary)
                            .context("expiry failed before its planning barrier"));
                    }
                }
            }
            context.remaining("wait for expiry planning barrier")?;
            thread::sleep(Duration::from_millis(20));
        }
        Ok(held)
    }
    fn release(&mut self) -> Result<std::result::Result<(), StatementFailure>> {
        let removed = if self.trigger.exists() {
            fs::remove_file(&self.trigger).map_err(anyhow::Error::from)
        } else {
            Ok(())
        };
        let actor = self.actor.take().context("expiry actor already joined")?;
        // A failed release must still cancel before joining the same actor.
        let before_join = if removed.is_err() {
            self.cancel
                .delete(self.deadline)
                .map_err(anyhow::Error::from)
        } else {
            Ok(())
        };
        let joined = actor
            .join()
            .map_err(|_| anyhow::anyhow!("expiry SQL actor panicked"));
        let after_join =
            if removed.is_ok() && joined.as_ref().map_or(true, mv_response_needs_cancel) {
                self.cancel
                    .delete(self.deadline)
                    .map_err(anyhow::Error::from)
            } else {
                Ok(())
            };
        let cleanup = control_plan::with_cleanup(
            removed,
            control_plan::with_cleanup(before_join, after_join),
        );
        match joined {
            Ok(response) => mv_response_with_cleanup(response, cleanup),
            Err(primary) => match cleanup {
                Ok(()) => Err(primary),
                Err(cleanup) => Err(primary.context(format!("expiry SQL cleanup: {cleanup:#}"))),
            },
        }
    }
}
impl Drop for HeldExpiry {
    fn drop(&mut self) {
        let removed = if self.trigger.exists() {
            fs::remove_file(&self.trigger).map_err(anyhow::Error::from)
        } else {
            Ok(())
        };
        if let Some(actor) = self.actor.take() {
            let cancel_before_join = !actor.is_finished();
            let before_join = if cancel_before_join {
                self.cancel
                    .delete(self.deadline)
                    .map_err(anyhow::Error::from)
            } else {
                Ok(())
            };
            let joined = actor
                .join()
                .map_err(|_| anyhow::anyhow!("expiry SQL actor panicked"));
            let after_join =
                if !cancel_before_join && joined.as_ref().map_or(true, mv_response_needs_cancel) {
                    self.cancel
                        .delete(self.deadline)
                        .map_err(anyhow::Error::from)
                } else {
                    Ok(())
                };
            let cleanup = control_plan::with_cleanup(
                removed,
                control_plan::with_cleanup(before_join, after_join),
            );
            let result = match joined {
                Ok(response) => mv_response_with_cleanup(response, cleanup)
                    .and_then(|response| response.map_err(anyhow::Error::from)),
                Err(primary) => match cleanup {
                    Ok(()) => Err(primary),
                    Err(cleanup) => {
                        Err(primary.context(format!("expiry SQL cleanup: {cleanup:#}")))
                    }
                },
            };
            if let Err(error) = result {
                eprintln!("Original expiry SQL actor cleanup failed: {error:#}");
            }
        } else if let Err(error) = removed {
            eprintln!("Original expiry trigger cleanup failed: {error:#}");
        }
    }
}

fn require_uncommitted(
    result: std::result::Result<(), StatementFailure>,
    label: &str,
) -> Result<()> {
    let error = result
        .err()
        .with_context(|| format!("expiry accepted {label}"))?;
    let public_error = mv_public_error(&error)?;
    ensure!(
        public_error
            .message
            .contains("MV document expiry did not commit"),
        "expiry failed before a definite rejected commit for {label}: {error}"
    );
    Ok(())
}

fn run_keyed(context: &mut ScenarioContext, conn: &mut SqlSession, rest: &str) -> Result<()> {
    create_mv(context, conn, "keyed")?;
    let keyed_storage = current_mv_storage_name(context, rest, NS, "keyed")?;
    refresh(context, conn, "keyed")?;
    repartition(context, conn, "keyed", 2)?;
    let before = load_metadata(context, rest, NS, &keyed_storage)?;
    let graph = save_graph(context, "before-late-marker", &before)?;
    let marker = Marker::late()?;
    let after = commit_updates(
        context,
        rest,
        NS,
        &keyed_storage,
        &before,
        vec![json!({"action":"set-properties","updates":{(marker.key()):marker.encoded()?}})],
        "late-third-party-marker",
    )?;
    let actual = save_graph(context, "after-late-marker", &after)?;
    let mut expected = graph.properties.clone();
    expected.insert(marker.key(), marker.encoded()?);
    ensure!(
        actual.properties == expected
            && before["snapshots"] == after["snapshots"]
            && actual.binding == graph.binding,
        "late marker changed unrelated keys, P, L2 or snapshots"
    );
    assert_rows(
        context,
        conn,
        "SELECT k1,v2 FROM keyed ORDER BY k1",
        &[(1, 10), (2, 20)],
        "read MV with late foreign marker",
    )?;
    execute(
        context,
        conn,
        "advance keyed source",
        "INSERT INTO orders VALUES (3,30)",
    )?;
    refresh(context, conn, "keyed")?;
    let refreshed = save_graph(
        context,
        "late-marker-after-refresh",
        &load_metadata(context, rest, NS, &keyed_storage)?,
    )?;
    ensure!(
        refreshed.properties.get(&marker.key()) == Some(&marker.encoded()?),
        "ordinary publication removed foreign marker"
    );
    assert_rows(
        context,
        conn,
        "SELECT k1,v2 FROM keyed ORDER BY k1",
        &[(1, 10), (2, 20), (3, 30)],
        "refresh with foreign marker publishes new rows",
    )?;
    Ok(())
}

fn run_expiry(
    context: &mut ScenarioContext,
    conn: &mut SqlSession,
    catalog: &str,
    rest: &str,
    workspace: &Path,
    env: &Path,
) -> Result<()> {
    // a: channel pruning, outside snapshot removal, and exact reintroduction.
    create_mv(context, conn, "a")?;
    let a_storage = current_mv_storage_name(context, rest, NS, "a")?;
    refresh(context, conn, "a")?;
    let a1 = load_metadata(context, rest, NS, &a_storage)?;
    repartition(context, conn, "a", 2)?;
    let a2 = load_metadata(context, rest, NS, &a_storage)?;
    // An external schema reorder preserves field identities and independently
    // publishes a third distinct L/B closure for the expiry check.
    let a3 = publish_reordered_schema(context, rest, &a_storage, &a2)?;
    assert_rows(
        context,
        conn,
        "SELECT k1,v2 FROM a ORDER BY k1",
        &[(1, 10), (2, 20)],
        "read exact externally published third interpretation",
    )?;
    let before = save_graph(context, "a-before-expiry", &a3)?;
    let first_graph = Graph::from_metadata(&a1)?;
    expire(context, conn, catalog, "a", "a-initial", 2)?;
    let pruned = load_metadata(context, rest, NS, &a_storage)?;
    let after = save_graph(context, "a-after-expiry", &pruned)?;
    ensure!(
        snapshot_ids(&pruned)?
            == [
                a2["current-snapshot-id"]
                    .as_i64()
                    .context("repartition head missing")?,
                a3["current-snapshot-id"]
                    .as_i64()
                    .context("external head missing")?,
            ]
            .into_iter()
            .collect(),
        "expiry did not retain precisely the two newest snapshots"
    );
    ensure!(
        !after.versions.contains_key(&first_graph.binding),
        "expiry retained unreferenced old binding"
    );
    let binding_closure = |graph: &Graph| {
        graph.versions[&graph.binding]
            .refs
            .iter()
            .map(|reference| reference.id.clone())
            .chain(std::iter::once(graph.binding.clone()))
            .collect::<Vec<_>>()
    };
    let second_graph = Graph::from_metadata(&a2)?;
    let expected: BTreeSet<_> = binding_closure(&before)
        .into_iter()
        .chain(binding_closure(&second_graph))
        .collect();
    ensure!(
        after.versions.keys().cloned().collect::<BTreeSet<_>>() == expected,
        "expiry did not collect exactly the old unreferenced B/L/M closure"
    );
    exact_private_after_prune(&before, &after)?;
    let old = a2["current-snapshot-id"]
        .as_i64()
        .context("a2 head missing")?;
    let external = commit_updates(
        context,
        rest,
        NS,
        &a_storage,
        &pruned,
        vec![json!({"action":"remove-snapshots","snapshot-ids":[old]})],
        "external-snapshot-only-removal",
    )?;
    ensure!(
        external["properties"] == pruned["properties"],
        "external snapshot removal touched properties"
    );
    expire(context, conn, catalog, "a", "a-orphans", 1)?;
    let orphan_pruned = load_metadata(context, rest, NS, &a_storage)?;
    let orphan_graph = save_graph(context, "a-orphan-versions-collected", &orphan_pruned)?;
    let expected: BTreeSet<_> = binding_closure(&before).into_iter().collect();
    ensure!(
        orphan_graph
            .versions
            .keys()
            .cloned()
            .collect::<BTreeSet<_>>()
            == expected,
        "orphan pass did not retain exactly the current B/L/M closure"
    );
    let a2_graph = Graph::from_metadata(&a2)?;
    ensure!(
        !orphan_graph.versions.contains_key(&a2_graph.binding),
        "next expiry retained externally orphaned binding"
    );
    let restored = simulate_old_layout(context, rest, &a_storage, &orphan_pruned, &a1, true)?;
    let restored_graph = save_graph(context, "a-old-layout-reintroduced", &restored)?;
    ensure!(
        restored["current-schema-id"] == a1["current-schema-id"]
            && restored["default-spec-id"] == a1["default-spec-id"],
        "old layout publication did not restore its exact schema and partition spec"
    );
    for (key, value) in reintroduce_closure(&first_graph) {
        ensure!(
            restored_graph.properties.get(&key) == Some(&value),
            "reintroduced version differs from exact prior bytes: {key}"
        );
    }
    assert_rows(
        context,
        conn,
        "SELECT k1,v2 FROM a ORDER BY k1",
        &[(1, 10), (2, 20)],
        "read exact reintroduced old layout",
    )?;
    // b: advancing main, moving a tag and deleting a tag all race the frozen plan.
    for (table, token, action) in [
        ("b_main", "b-main", "main"),
        ("b_move", "b-move", "move"),
        ("b_delete", "b-delete", "delete"),
    ] {
        create_mv(context, conn, table)?;
        let storage = current_mv_storage_name(context, rest, NS, table)?;
        refresh(context, conn, table)?;
        let first = load_metadata(context, rest, NS, &storage)?;
        repartition(context, conn, table, 2)?;
        let middle = load_metadata(context, rest, NS, &storage)?;
        let middle_head = middle["current-snapshot-id"]
            .as_i64()
            .context("ref-race middle snapshot missing")?;
        let mut before = append_zero(
            context,
            rest,
            &storage,
            &middle,
            Some(FixturePublication::Paired {
                record: &current_record(&middle)?.frame,
                standard: current_refresh_state(&middle)?,
            }),
            BTreeMap::new(),
            vec![],
        )?;
        let head = before["current-snapshot-id"]
            .as_i64()
            .context("ref-race current snapshot missing")?;
        let carrier = before["snapshots"]
            .as_array()
            .context("ref-race snapshots missing")?
            .iter()
            .find(|snapshot| snapshot["snapshot-id"].as_i64() == Some(head))
            .context("ref-race carrier missing")?;
        let middle_graph = Graph::from_metadata(&middle)?;
        let before_graph = Graph::from_metadata(&before)?;
        ensure!(
            snapshot_ids(&before)?.len() == 5
                && head != middle_head
                && carrier["parent-snapshot-id"].as_i64() == Some(middle_head)
                && before_graph.versions == middle_graph.versions
                && before_graph.roots == middle_graph.roots
                && current_record(&before)?.frame == current_record(&middle)?.frame
                && before_graph.properties == middle_graph.properties,
            "ref-race setup did not create an unreferenced snapshot with the original P"
        );
        if action != "main" {
            before = commit_updates(
                context,
                rest,
                NS,
                &storage,
                &before,
                vec![
                    json!({"action":"set-snapshot-ref","ref-name":"observed","type":"tag","snapshot-id":first["current-snapshot-id"]}),
                ],
                "create-observed-tag",
            )?;
        }
        ensure!(
            before["refs"]
                .as_object()
                .context("ref-race refs missing")?
                .values()
                .all(|reference| reference["snapshot-id"].as_i64() != Some(middle_head)),
            "ref-race middle snapshot is protected, so expiry would have no effect"
        );
        let mut held = HeldExpiry::start(context, catalog, table, token)?;
        let raced = match action {
            "main" => append_zero(
                context,
                rest,
                &storage,
                &before,
                Some(FixturePublication::Paired {
                    record: &current_record(&before)?.frame,
                    standard: current_refresh_state(&before)?,
                }),
                BTreeMap::new(),
                vec![],
            )?,
            "move" => commit_updates(
                context,
                rest,
                NS,
                &storage,
                &before,
                vec![
                    json!({"action":"set-snapshot-ref","ref-name":"observed","type":"tag","snapshot-id":before["current-snapshot-id"]}),
                ],
                "move-observed-tag",
            )?,
            _ => commit_updates(
                context,
                rest,
                NS,
                &storage,
                &before,
                vec![json!({"action":"remove-snapshot-ref","ref-name":"observed"})],
                "delete-observed-tag",
            )?,
        };
        let result = held.release()?;
        require_uncommitted(result, &format!("changed observed {action}"))?;
        let final_table = load_metadata(context, rest, NS, &storage)?;
        ensure!(
            snapshot_ids(&final_table)? == snapshot_ids(&raced)?
                && final_table["properties"] == raced["properties"],
            "ref race expiry removed snapshots or properties"
        );
        save_graph(context, "ref-race-rejected", &final_table)?;
    }
    // c: Spark removes every record-bearing snapshot after one unrecorded append.
    create_mv(context, conn, "c")?;
    let c_storage = current_mv_storage_name(context, rest, NS, "c")?;
    refresh(context, conn, "c")?;
    repartition(context, conn, "c", 2)?;
    let c = load_metadata(context, rest, NS, &c_storage)?;
    let graph = Graph::from_metadata(&c)?;
    let bare = append_zero(context, rest, &c_storage, &c, None, BTreeMap::new(), vec![])?;
    spark_expire(context, workspace, env, &c_storage)?;
    let c_after = load_metadata(context, rest, NS, &c_storage)?;
    ensure!(
        snapshot_ids(&c_after)?.len() == 1
            && c_after["current-snapshot-id"] == bare["current-snapshot-id"],
        "Spark expiry did not retain only unrecorded current snapshot"
    );
    for key in [
        ROOT.to_owned(),
        format!("novarocks.doc.v2.rev.{}", graph.binding),
        format!("novarocks.doc.v2.rev.{}", graph.interpretation),
        format!("novarocks.doc.v2.rev.{}", graph.mapping),
    ] {
        ensure!(
            c_after["properties"][&key] == c["properties"][&key],
            "Spark removed root/current semantic closure key {key}"
        );
    }
    fs::write(
        artifact(context, "spark-expiry-current-root-retained")?.join("metadata.json"),
        serde_json::to_vec_pretty(&c_after)?,
    )?;
    // d: a new publication restores the old binding while expiry is held.
    create_mv(context, conn, "d")?;
    let d_storage = current_mv_storage_name(context, rest, NS, "d")?;
    refresh(context, conn, "d")?;
    let d1 = load_metadata(context, rest, NS, &d_storage)?;
    repartition(context, conn, "d", 2)?;
    let d2 = load_metadata(context, rest, NS, &d_storage)?;
    let mut held = HeldExpiry::start(context, catalog, "d", "d-layout")?;
    let restored = simulate_old_layout(context, rest, &d_storage, &d2, &d1, false)?;
    require_uncommitted(held.release()?, "changed-main old-binding publication")?;
    let d_after = load_metadata(context, rest, NS, &d_storage)?;
    ensure!(
        d_after["properties"] == restored["properties"]
            && snapshot_ids(&d_after)? == snapshot_ids(&restored)?,
        "rejected expiry changed the reintroduced closure"
    );
    save_graph(context, "old-layout-race-rejected", &d_after)?;
    // e / D15: re-reference, then external rollback to the frozen main.
    create_mv(context, conn, "e")?;
    let e_storage = current_mv_storage_name(context, rest, NS, "e")?;
    refresh(context, conn, "e")?;
    let e1 = load_metadata(context, rest, NS, &e_storage)?;
    repartition(context, conn, "e", 2)?;
    let e2 = load_metadata(context, rest, NS, &e_storage)?;
    let mut held = HeldExpiry::start(context, catalog, "e", "e-rollback")?;
    let reintroduced = simulate_old_layout(context, rest, &e_storage, &e2, &e1, false)?;
    commit_updates(
        context,
        rest,
        NS,
        &e_storage,
        &reintroduced,
        vec![
            json!({"action":"set-snapshot-ref","ref-name":"main","type":"branch","snapshot-id":e2["current-snapshot-id"]}),
        ],
        "rollback-after-reintroduction",
    )?;
    held.release()?
        .map_err(anyhow::Error::from)
        .context("D15 expiry unexpectedly rejected restored observed main")?;
    let e_after = load_metadata(context, rest, NS, &e_storage)?;
    let e_graph = save_graph(context, "rollback-history-diagnostic", &e_after)?;
    ensure!(
        !snapshot_ids(&e_after)?.contains(
            &e1["current-snapshot-id"]
                .as_i64()
                .context("e1 lacks main")?
        ) && snapshot_ids(&e_after)?.contains(
            &reintroduced["current-snapshot-id"]
                .as_i64()
                .context("reintroduced history lacks ID")?
        ),
        "D15 expiry did not remove its frozen selection while retaining the rolled-back snapshot"
    );
    ensure!(
        !e_graph.diagnostics.is_empty(),
        "rolled-back referencing snapshot did not expose history diagnostic"
    );
    assert_rows(
        context,
        conn,
        "SELECT k1,v2 FROM e ORDER BY k1",
        &[(1, 10), (2, 20)],
        "D15 current data remains readable",
    )?;
    execute(
        context,
        conn,
        "advance source before D15 repair",
        "INSERT INTO orders VALUES (3,30)",
    )?;
    refresh(context, conn, "e")?;
    let repaired = save_graph(
        context,
        "rollback-root-repaired",
        &load_metadata(context, rest, NS, &e_storage)?,
    )?;
    ensure!(
        repaired.properties.get(ROOT) == Some(&repaired.binding),
        "next refresh did not repair root to current B"
    );
    Ok(())
}

#[cfg(unix)]
fn spark_expire(
    context: &ScenarioContext,
    workspace: &Path,
    env: &Path,
    table: &str,
) -> Result<()> {
    use novarocks_test_support::ManagedCommand;
    use std::os::unix::fs::OpenOptionsExt;
    let dir = artifact(context, "spark-expire-snapshots")?;
    let sql = dir.join("expire.sql");
    fs::write(
        &sql,
        format!(
            "CALL ice_rest_mv.system.expire_snapshots(table => '{NS}.{table}', older_than => TIMESTAMP '2999-01-01 00:00:00', retain_last => 1);\n"
        ),
    )?;
    let repository = Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .and_then(Path::parent)
        .context("system runner repository root")?;
    let mut command = ManagedCommand::new(repository.join("docker/iceberg-rest/spark-sql.sh"));
    command
        .arg(&sql)
        .env("NOVA_ENV_REST_ENV_FILE", env)
        .env("NOVAROCKS_WORKSPACE_ROOT", workspace);
    fs::write(
        dir.join("command.json"),
        serde_json::to_vec_pretty(
            &json!({"program":repository.join("docker/iceberg-rest/spark-sql.sh"),"arguments":[sql],"environment_locators":{"NOVA_ENV_REST_ENV_FILE":env,"NOVAROCKS_WORKSPACE_ROOT":workspace}}),
        )?,
    )?;
    let out = novarocks_test_support::capture_command_until(
        command,
        fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(dir.join("stdout.log"))?,
        fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(dir.join("stderr.log"))?,
        context.deadline(),
    )?;
    fs::write(
        dir.join("exit.json"),
        serde_json::to_vec_pretty(
            &json!({"exit":out.output.status.code(),"timed_out":out.timed_out,"failures":out.failures}),
        )?,
    )?;
    ensure!(
        out.output.status.success() && !out.timed_out && out.failures.is_empty(),
        "Spark snapshot expiry failed; retained outputs at {}",
        dir.display()
    );
    out.release_diagnostics()?;
    Ok(())
}
#[cfg(not(unix))]
fn spark_expire(_: &ScenarioContext, _: &Path, _: &Path, _: &str) -> Result<()> {
    bail!("Spark expiry process ownership requires Unix")
}

impl Documents {
    fn audit(
        &self,
    ) -> Result<Vec<novarocks_cluster_harness::recording_rest_catalog::RecordedRestRequest>> {
        self.fixture
            .lock()
            .map_err(|_| anyhow::anyhow!("document fixture lock poisoned"))?
            .as_ref()
            .context("missing document fixture")?
            .recorded_requests()
    }
    fn assert_refs_since(&self, start: usize, table: &str) -> Result<()> {
        let audit = self.audit()?;
        let path = format!("/v1/namespaces/{NS}/tables/{table}");
        let loads: Vec<_> = audit[start..]
            .iter()
            .filter(|r| {
                r.method == "GET" && r.path_and_query.split('?').next() == Some(path.as_str())
            })
            .collect();
        ensure!(
            !loads.is_empty(),
            "product operation emitted no recorded table load"
        );
        ensure!(
            loads.iter().all(|r| r
                .path_and_query
                .split('?')
                .nth(1)
                .is_some_and(|query| query.split('&').any(|p| p == "snapshots=refs"))),
            "ordinary MV path loaded full history: {loads:?}"
        );
        Ok(())
    }
    fn run_consistent(
        &self,
        context: &mut ScenarioContext,
        conn: &mut SqlSession,
        catalog: &str,
        rest: &str,
    ) -> Result<()> {
        for case in ["tamper", "missing_m", "missing_b", "unknown", "bad_record"] {
            create_mv(context, conn, case)?;
            let storage = current_mv_storage_name(context, rest, NS, case)?;
            refresh(context, conn, case)?;
            let before = load_metadata(context, rest, NS, &storage)?;
            let graph = Graph::from_metadata(&before)?;
            let (key, updates) = match case {
                "tamper" => {
                    let v = &graph.versions[&graph.interpretation];
                    let mut value = v.encoded()?;
                    value.push(' ');
                    (
                        v.key(),
                        vec![json!({"action":"set-properties","updates":{(v.key()):value}})],
                    )
                }
                "missing_m" | "missing_b" => {
                    let id = if case == "missing_m" {
                        &graph.mapping
                    } else {
                        &graph.binding
                    };
                    let key = format!("novarocks.doc.v2.rev.{id}");
                    (
                        key.clone(),
                        vec![json!({"action":"remove-properties","removals":[key]})],
                    )
                }
                "unknown" => {
                    let key = "novarocks.doc.v2.unrecognized.invalid".to_string();
                    (
                        key.clone(),
                        vec![json!({"action":"set-properties","updates":{(key):"unknown"}})],
                    )
                }
                _ => {
                    let bad = append_zero(
                        context,
                        rest,
                        &storage,
                        &before,
                        None,
                        BTreeMap::new(),
                        vec![],
                    )?;
                    let id = bad["current-snapshot-id"]
                        .as_i64()
                        .context("bare snapshot missing")?;
                    let mut snapshot = bad["snapshots"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .find(|s| s["snapshot-id"].as_i64() == Some(id))
                        .unwrap()
                        .clone();
                    snapshot["snapshot-id"] = json!(id + 1);
                    snapshot["parent-snapshot-id"] = json!(id);
                    snapshot["sequence-number"] =
                        json!(bad["last-sequence-number"].as_i64().unwrap_or(0) + 1);
                    snapshot["summary"][RECORD] = json!("2.-.!");
                    let changed = commit_updates(
                        context,
                        rest,
                        NS,
                        &storage,
                        &bad,
                        vec![
                            json!({"action":"add-snapshot","snapshot":snapshot}),
                            json!({"action":"set-snapshot-ref","ref-name":"main","type":"branch","snapshot-id":id+1}),
                        ],
                        "malformed-current-record",
                    )?;
                    let _ = changed;
                    (RECORD.into(), vec![])
                }
            };
            if !updates.is_empty() {
                commit_updates(
                    context,
                    rest,
                    NS,
                    &storage,
                    &before,
                    updates,
                    "corrupt-current-closure",
                )?;
            }
            let frozen = load_metadata(context, rest, NS, &storage)?;
            let diagnostics = DocumentDiagnostics::capture(context)?;
            let failure = conn
                .execute(format!("REFRESH MATERIALIZED VIEW {case}"))
                .expect_err("corrupt current documents must refuse refresh");
            diagnostics.require_corruption(context, &failure, &key, case)?;
            conn.execute(format!(
                "SET SESSION {catalog}.incremental_refresh_enabled = false"
            ))?;
            for command in ["EXPLAIN REFRESH", "REFRESH"] {
                let error = conn
                    .execute(format!("{command} MATERIALIZED VIEW {case}"))
                    .expect_err("disabling incremental refresh must not bypass corrupt documents");
                ensure!(
                    mv_public_error(&error)?
                        .message
                        .contains("[query.execution.invalid_data]")
                );
            }
            conn.execute(format!(
                "RESET SESSION {catalog}.incremental_refresh_enabled"
            ))?;
            let after = load_metadata(context, rest, NS, &storage)?;
            ensure!(
                after == frozen
                    && snapshot_ids(&after)? == snapshot_ids(&frozen)?
                    && after["current-snapshot-id"] == frozen["current-snapshot-id"],
                "corruption rejection committed a snapshot"
            );
        }
        create_mv(context, conn, "half_pair")?;
        refresh(context, conn, "half_pair")?;
        let half_storage = current_mv_storage_name(context, rest, NS, "half_pair")?;
        let intact = load_metadata(context, rest, NS, &half_storage)?;
        let frozen = append_zero(
            context,
            rest,
            &half_storage,
            &intact,
            Some(FixturePublication::StandardOnly(current_refresh_state(
                &intact,
            )?)),
            BTreeMap::new(),
            Vec::new(),
        )?;
        ensure!(
            frozen["properties"][ROOT] == intact["properties"][ROOT],
            "fixture changed the independently trusted B root",
        );
        for sql in [
            "SELECT k1, v2 FROM half_pair",
            "EXPLAIN REFRESH MATERIALIZED VIEW half_pair",
            "REFRESH MATERIALIZED VIEW half_pair",
        ] {
            let failure = conn
                .execute(sql)
                .expect_err("native MV must refuse a partial publication");
            let public = mv_public_error(&failure)?;
            ensure!(
                public.message.contains("matching private publication"),
                "partial publication lost its original diagnostic: {public:?}",
            );
        }
        conn.execute(format!(
            "SET SESSION {catalog}.incremental_refresh_enabled = false"
        ))?;
        for command in ["EXPLAIN REFRESH", "REFRESH"] {
            let error = conn
                .execute(format!("{command} MATERIALIZED VIEW half_pair"))
                .expect_err("a partial publication must block full refresh");
            ensure!(
                mv_public_error(&error)?
                    .message
                    .contains("matching private publication")
            );
        }
        conn.execute(format!(
            "RESET SESSION {catalog}.incremental_refresh_enabled"
        ))?;
        assert_rows(
            context,
            conn,
            "SELECT k1, v2 FROM orders ORDER BY k1",
            &[(1, 10), (2, 20)],
            "an ordinary query can skip a malformed MV candidate",
        )?;
        ensure!(
            load_metadata(context, rest, NS, &half_storage)? == frozen,
            "read or automatic refresh modified the partially published native table",
        );
        execute(
            context,
            conn,
            "remove the damaged object using the independent V/S/B identity",
            "DROP MATERIALIZED VIEW half_pair",
        )?;
        create_mv(context, conn, "half_pair")?;
        refresh(context, conn, "half_pair")?;
        let replacement = current_mv_storage_name(context, rest, NS, "half_pair")?;
        assert_rows(
            context,
            conn,
            "SELECT k1, v2 FROM half_pair ORDER BY k1",
            &[(1, 10), (2, 20)],
            "read the newly created publication",
        )?;
        let repaired = load_metadata(context, rest, NS, &replacement)?;
        let head = repaired["current-snapshot-id"]
            .as_i64()
            .context("replacement lacks S.main")?;
        ensure!(
            repaired["table-uuid"] != frozen["table-uuid"]
                && repaired["current-snapshot-id"] != frozen["current-snapshot-id"],
            "new publication did not use an independent S",
        );
        let summary = repaired["snapshots"]
            .as_array()
            .context("replacement S has no history")?
            .iter()
            .find(|snapshot| snapshot["snapshot-id"].as_i64() == Some(head))
            .context("replacement S.main is not retained")?["summary"]
            .clone();
        let rebuilt = wire::record(
            summary[RECORD]
                .as_str()
                .context("replacement did not write P")?,
        )?;
        let counts = novarocks_cluster_harness::mv_snapshot_oracle::compact_publication(
            &rebuilt.payload,
            false,
        )?;
        ensure!(
            novarocks_cluster_harness::mv_snapshot_oracle::RefreshState::from_summary(&summary)?
                .is_some()
                && counts.rows == 2,
            "replacement did not publish the expected complete result",
        );

        create_mv(context, conn, "history")?;
        let history_storage = current_mv_storage_name(context, rest, NS, "history")?;
        refresh(context, conn, "history")?;
        let old = load_metadata(context, rest, NS, &history_storage)?;
        let old_graph = Graph::from_metadata(&old)?;
        repartition(context, conn, "history", 2)?;
        let current = load_metadata(context, rest, NS, &history_storage)?;
        let missing = format!("novarocks.doc.v2.rev.{}", old_graph.interpretation);
        let broken = commit_updates(
            context,
            rest,
            NS,
            &history_storage,
            &current,
            vec![json!({"action":"remove-properties","removals":[missing]})],
            "historical-only-version-missing",
        )?;
        let diagnostics = save_graph(context, "history-only-diagnostic", &broken)?;
        ensure!(
            !diagnostics.diagnostics.is_empty(),
            "missing old L was not classified as historical diagnostic"
        );
        assert_rows(
            context,
            conn,
            "SELECT k1,v2 FROM history ORDER BY k1",
            &[(1, 10), (2, 20)],
            "historical-only gap preserves current service",
        )?;
        let start = self.audit()?.len();
        expire(context, conn, catalog, "history", "history-diagnostic", 1)?;
        let audit = self.audit()?;
        let table_path = format!("/v1/namespaces/{NS}/tables/{history_storage}");
        ensure!(
            audit[start..]
                .iter()
                .any(|r| r.method == "GET" && r.path_and_query == table_path),
            "expiry never used a Full table load"
        );
        create_mv(context, conn, "stable")?;
        let stable_storage = current_mv_storage_name(context, rest, NS, "stable")?;
        let mut first_ordinary = None;
        for n in 0..300 {
            execute(
                context,
                conn,
                "advance source for ordinary continuous refresh",
                &format!("INSERT INTO orders VALUES ({}, {})", 1000 + n, n),
            )?;
            let start = self.audit()?.len();
            refresh(context, conn, "stable")?;
            if n == 0 || n == 299 {
                let audit = self.audit()?;
                let path = format!("/v1/namespaces/{NS}/tables/{stable_storage}");
                let requests: Vec<_> = audit[start..]
                    .iter()
                    .filter(|r| r.path_and_query.split('?').next() == Some(path.as_str()))
                    .collect();
                let (publication, loads) = requests
                    .iter()
                    .position(|r| r.method == "POST")
                    .map(|index| requests.split_at(index))
                    .context("ordinary refresh never published S")?;
                let full: Vec<_> = loads
                    .iter()
                    .filter(|r| {
                        r.method == "GET"
                            && (r.path_and_query == path
                                || r.path_and_query == format!("{path}?snapshots=all"))
                    })
                    .collect();
                fs::write(
                    context
                        .scenario_root()
                        .join(format!("stable-refresh-{n}.json")),
                    serde_json::to_vec_pretty(
                        &json!({"before":publication,"publication_and_finish":loads,"full":full.len()}),
                    )?,
                )?;
                ensure!(
                    publication.iter().any(|r| r.method == "GET")
                        && publication.iter().filter(|r| r.method == "GET").all(|r| r
                            .path_and_query
                            .split('?')
                            .nth(1)
                            .is_some_and(|q| q.split('&').any(|p| p == "snapshots=refs"))),
                    "ordinary S reads before publication must use refs: {publication:?}"
                );
                ensure!(
                    full.len() == 1 && loads.iter().filter(|r| r.method == "POST").count() == 1,
                    "expected one maintenance observation with no candidates after the ordinary publication: {loads:?}"
                );
            }
            if n % 25 == 0 {
                let observed = save_graph(
                    context,
                    if n == 0 {
                        "continuous-refresh-first"
                    } else {
                        "continuous-refresh-progress"
                    },
                    &load_metadata(context, rest, NS, &stable_storage)?,
                )?;
                if n == 0 {
                    first_ordinary = Some((observed.private_bytes, observed.binding));
                }
            }
        }
        let stable = load_metadata(context, rest, NS, &stable_storage)?;
        let graph = save_graph(context, "continuous-refresh-300", &stable)?;
        let start = self.audit()?.len();
        let counted = conn.execute("SELECT COUNT(*) FROM stable")?;
        self.assert_refs_since(start, &stable_storage)?;
        ensure!(
            counted.columns.len() == 1
                && counted.columns[0].type_signature.raw_type == "bigint"
                && counted.columns[0].type_signature.arguments.is_empty(),
            "document COUNT lost its declared bigint"
        );
        let count = Some(u64::try_from(sql::single_integer(&counted)?)?);
        ensure!(
            count == Some(302),
            "300-refresh output lost source rows: {count:?}"
        );
        let current = current_record(&stable)?;
        let logical_rows = graph.record_logical_rows(&current)?;
        ensure!(
            logical_rows == count,
            "publication logical rows differ from the complete MV: P={logical_rows:?} actual={count:?}"
        );
        let (first_private_bytes, first_binding) =
            first_ordinary.context("first ordinary refresh graph is missing")?;
        ensure!(
            graph.private_bytes == first_private_bytes,
            "ordinary refreshes grew private properties: first={first_private_bytes}, final={}",
            graph.private_bytes
        );
        let snapshots = stable["snapshots"]
            .as_array()
            .context("refresh snapshots missing")?;
        let table_uuid = stable["table-uuid"]
            .as_str()
            .context("refresh table UUID missing")?;
        ensure!(
            graph.record_bytes.len() == 300 && snapshots.len() == graph.snapshots.len(),
            "300 refreshes must retain exactly one original publication per refresh"
        );
        let source = load_metadata(context, rest, NS, "orders")?;
        let source_uuid = source["table-uuid"]
            .as_str()
            .context("continuous refresh source has no table UUID")?;
        ensure!(
            graph.record_iceberg_source_uuids(&current)? == [source_uuid],
            "the ordinary binding names another source table"
        );
        let mut source_by_id = BTreeMap::new();
        for snapshot in source["snapshots"]
            .as_array()
            .context("continuous refresh source has no snapshot history")?
        {
            let id = snapshot["snapshot-id"]
                .as_i64()
                .context("source history contains a snapshot without its ID")?;
            ensure!(
                source_by_id.insert(id, snapshot).is_none(),
                "source history repeats snapshot {id}"
            );
        }
        let mut source_id = source["current-snapshot-id"]
            .as_i64()
            .context("continuous refresh source has no Current")?;
        ensure!(
            source["refs"]["main"]["snapshot-id"].as_i64() == Some(source_id),
            "source Current differs from its main ref"
        );
        let mut source_endpoints = Vec::with_capacity(300);
        for _ in 0..300 {
            let snapshot = source_by_id
                .get(&source_id)
                .with_context(|| format!("source main history lacks snapshot {source_id}"))?;
            ensure!(
                snapshot["summary"]["operation"] == "append"
                    && snapshot["summary"]["added-records"].as_str() == Some("1"),
                "source snapshot {source_id} is not one original insertion"
            );
            source_endpoints.push(source_id);
            source_id = snapshot["parent-snapshot-id"]
                .as_i64()
                .context("source snapshot has no original parent")?;
        }
        source_endpoints.reverse();
        fs::write(
            artifact(context, "continuous-refresh-source")?.join("metadata.json"),
            serde_json::to_vec_pretty(&source)?,
        )?;
        let mut previous = None;
        let mut publications = BTreeSet::new();
        let mut sessions = BTreeSet::new();
        let mut history = snapshots.iter().zip(&graph.snapshots);
        for (index, source_to) in source_endpoints.into_iter().enumerate() {
            let (snapshot, (id, record)) = history
                .next()
                .with_context(|| format!("continuous refresh {index} has no snapshot"))?;
            let (publication, id, record) = if let Some(record) = record {
                ensure!(
                    snapshot["summary"]["operation"] == "append"
                        && snapshot["parent-snapshot-id"].as_i64() == previous,
                    "continuous append {index} did not extend its original parent"
                );
                (snapshot, id, record)
            } else {
                let (append, (id, Some(record))) = history
                    .next()
                    .with_context(|| format!("continuous FULL refresh {index} has no append"))?
                else {
                    bail!("continuous FULL refresh {index} did not publish its append");
                };
                assert_full_refresh_snapshots(table_uuid, previous, snapshot, append)
                    .with_context(|| format!("continuous FULL refresh {index}"))?;
                (append, id, record)
            };
            let session = publication["summary"]["novarocks.write.session.v1"]
                .as_str()
                .context("continuous refresh is missing its write session")?;
            let rows = index as u64 + 3;
            ensure!(
                record.binding.as_deref() == Some(first_binding.as_str())
                    && publications.insert(record.frame.as_str())
                    && sessions.insert(session)
                    && graph.record_logical_rows(record)? == Some(rows)
                    && publication["summary"]["total-records"]
                        .as_str()
                        .and_then(|value| value.parse::<u64>().ok())
                        == Some(rows),
                "refresh {index} must publish a newly written record of the first binding with the exact row total"
            );
            let watermark = graph.record_snapshot_watermarks(record)?;
            ensure!(
                watermark == [Some(source_to)],
                "refresh {index} preserved {watermark:?} instead of original source To {source_to}"
            );
            previous = Some(*id);
        }
        ensure!(
            history.next().is_none() && previous == graph.current,
            "all 300 refresh publications must form a chain ending at main"
        );
        for label in ["storage-property-changed", "storage-property-repeated"] {
            let start = self.audit()?.len();
            execute(
                context,
                conn,
                "alter Iceberg storage property on the exact MV",
                "ALTER MATERIALIZED VIEW stable SET PROPERTIES gc_enabled = false",
            )?;
            self.assert_refs_since(start, &stable_storage)?;
            let final_meta = load_metadata(context, rest, NS, &stable_storage)?;
            let changed = save_graph(context, label, &final_meta)?;
            ensure!(
                final_meta["properties"]["gc.enabled"] == "false"
                    && changed.snapshots == graph.snapshots
                    && changed.current == graph.current
                    && changed.slots[wire::CONFIG].content_revision()?
                        == graph.slots[wire::CONFIG].content_revision()?
                    && changed.roots == graph.roots
                    && changed.versions == graph.versions,
                "storage SET changed the MV publication, immutable documents or configuration"
            );
        }
        fs::write(
            artifact(context, "rest-load-mode-audit")?.join("requests.json"),
            serde_json::to_vec_pretty(&self.audit()?)?,
        )?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn document_scenarios_are_registered_explicit_and_unique() {
        let all = super::super::all();
        for name in [
            "mv/document-expiry-channel",
            "mv/document-consistent-read",
            "mv/document-keyed-writes",
        ] {
            let matching: Vec<_> = all.iter().filter(|s| s.name() == name).collect();
            assert_eq!(matching.len(), 1);
            assert!(matching[0].is_explicit_stage());
        }
    }
    #[test]
    fn finite_expiry_grants_distinguish_tokens_on_same_mv() {
        let a = control_plan::document_expiry("one", "ice", "ns", "a", "first", None);
        let b = control_plan::document_expiry("two", "ice", "ns", "a", "second", None);
        assert_eq!(a.parameters["action"], "document-expiry");
        assert_ne!(a.parameters["token"], b.parameters["token"]);
        assert!(a.parameters.get("directory").is_none());
    }
}
