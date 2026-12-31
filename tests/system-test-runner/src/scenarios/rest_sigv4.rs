// SPDX-License-Identifier: Apache-2.0
//! Exercise the catalog and object-store protocols through the deployed roles.

use super::{
    connector::{ACCEPTANCE_WORKERS, require_three_backends, sql_endpoint},
    mv_uea7::{install_role_local_catalogs, require_preconfigured_catalog},
};
use crate::actors::sql::{SqlSession, integer_column};
use crate::scenario::{
    Scenario, ScenarioContext, ScenarioDeclaration, ScenarioEnv, ScenarioEnvRequirement,
    ScenarioFeatures, ScenarioLaunchConfig,
};
use anyhow::{Context, Result, ensure};
use novarocks_cluster_harness::{
    aws_emulator::{AwsEmulator, RESULT_ENV},
    loopback_s3::{LoopbackS3Config, LoopbackS3Fixture},
    preconfigured_catalog::RoleCatalogFixture,
    rest_sigv4::{Authorization, Reply, Request, RestSigV4, SigningKey, TABLE_TOKEN},
};
use novarocks_iceberg::iceberg::{
    TableUpdate,
    spec::{FormatVersion, PartitionSpec, SortOrder, TableMetadata, TableMetadataBuilder},
};
use serde_json::{Value, json};
use std::{
    collections::HashMap,
    path::Path,
    sync::{Arc, Mutex},
    time::Instant,
};

#[derive(Default)]
struct Catalog {
    tables: HashMap<String, TableMetadata>,
    stages: HashMap<String, TableMetadata>,
    version: usize,
    deletes: Vec<(String, bool)>,
    creates: Vec<(String, bool)>,
    writes: Vec<(String, Authorization)>,
    pages: usize,
    exchanges: usize,
    throttled: bool,
}

fn document(table: &TableMetadata, version: usize, staged: bool) -> Value {
    let mut doc = json!({"metadata":table,"config":{"token":TABLE_TOKEN}});
    if !staged {
        doc["metadata-location"] = json!(format!(
            "{}/metadata/{version:05}.metadata.json",
            table.location()
        ));
    }
    doc
}

fn catalog_authorization(name: &str) -> Result<Authorization> {
    match name {
        "retry" => Ok(Authorization::None),
        "lost" | "refused" => Ok(Authorization::User),
        _ => anyhow::bail!("unexpected test table"),
    }
}

impl Catalog {
    fn handle(&mut self, req: &Request) -> Result<Reply> {
        ensure!(!req.delegated);
        let method = req.method.as_str();
        if req.path == "/iceberg/v1/config" {
            ensure!(method == "GET" && req.authorization == Authorization::None);
            ensure!(
                req.query
                    .contains(&("warehouse".into(), "123456789012".into()))
            );
            return Ok(Reply::json(
                200,
                json!({"defaults":{"prefix":"old"},"overrides":{"prefix":"account"},"idempotency-key-lifetime":"PT1H"}),
            ));
        }
        if req.path == "/iceberg/v1/oauth/tokens" {
            ensure!(req.user.as_ref().is_some_and(|u| u.catalog == "delegated"));
            ensure!(req.actor == Authorization::None);
            self.exchanges += 1;
            return Ok(Reply::user_token());
        }
        let path = req
            .path
            .strip_prefix("/iceberg/v1/account/")
            .context("invalid prefix")?;
        if path == "namespaces" && method == "GET" {
            return Ok(Reply::json(200, json!({"namespaces":[["sales"]]})));
        }
        if path == "namespaces/sales" && method == "GET" {
            return Ok(Reply::json(
                200,
                json!({"namespace":["sales"],"properties":{"location":"s3://signed/warehouse"}}),
            ));
        }
        if path == "namespaces/sales/views" && method == "GET" {
            return Ok(Reply::json(200, json!({"identifiers":[]})));
        }
        if path == "namespaces/sales/tables" {
            if method == "GET" {
                let mut ids = self
                    .tables
                    .keys()
                    .map(|name| json!({"namespace":["sales"],"name":name}))
                    .collect::<Vec<_>>();
                ids.sort_by_key(|item| item.to_string());
                self.pages += 1;
                let token = req
                    .query
                    .iter()
                    .find(|(key, _)| key == "pageToken")
                    .map(|(_, value)| value.as_str())
                    .context("expected paged table listing")?;
                if !token.is_empty() {
                    ensure!(token == "next +%" && ids.len() > 1);
                    return Ok(Reply::json(200, json!({"identifiers":&ids[1..]})));
                }
                if ids.len() > 1 {
                    return Ok(Reply::json(
                        200,
                        json!({"identifiers":&ids[..1],"next-page-token":"next +%"}),
                    ));
                }
                return Ok(Reply::json(200, json!({"identifiers":ids})));
            }
            ensure!(method == "POST" && req.has_key);
            let body = req.json().context("missing create body")?;
            let name = body["name"].as_str().context("missing table name")?;
            let stage = body["stage-create"] == true;
            ensure!(req.authorization == catalog_authorization(name)?);
            if name == "retry" && !self.throttled {
                self.throttled = true;
                return Ok(Reply::empty(429).retry_after("1"));
            }
            self.creates.push((name.into(), stage));
            if name == "refused" {
                return Ok(Reply::empty(403));
            }
            let location = if let Some(path) = body["location"].as_str() {
                ensure!(stage);
                path.to_string()
            } else {
                ensure!(!stage);
                format!("s3://signed/server/{name}")
            };
            let mut props: HashMap<String, String> =
                serde_json::from_value(body["properties"].clone())?;
            ensure!(props.remove("format-version").as_deref() == Some("2"));
            let meta = TableMetadataBuilder::new(
                serde_json::from_value(body["schema"].clone())?,
                PartitionSpec::unpartition_spec(),
                SortOrder::unsorted_order(),
                location,
                FormatVersion::V2,
                props,
            )?
            .build()?
            .metadata;
            let response = document(&meta, self.version, stage);
            if stage {
                self.stages.insert(name.to_string(), meta);
            } else {
                self.tables.insert(name.to_string(), meta);
            }
            return Ok(Reply::json(200, response).applied());
        }
        if path.starts_with("namespaces/sales/views/") {
            return Ok(Reply::empty(404));
        }
        let name = req.table().context("unexpected catalog path")?;
        match method {
            "HEAD" | "GET" => Ok(match self.tables.get(&name) {
                None => Reply::empty(404),
                Some(_) if method == "HEAD" => Reply::empty(204),
                Some(table) => Reply::json(200, document(table, self.version, false)),
            }),
            "POST" => {
                ensure!(req.has_key);
                let body = req.json().context("missing commit body")?;
                let staged = self.stages.contains_key(&name);
                let meta = self
                    .stages
                    .get(&name)
                    .or_else(|| self.tables.get(&name))
                    .context("no creation")?;
                let updates = body["updates"].as_array().context("missing updates")?;
                let mut builder = meta.clone().into_builder(None);
                // A staged transaction also sends its initialization. Those
                // definitions already correspond to the staged response.
                for change in updates {
                    if staged
                        && matches!(
                            change["action"].as_str(),
                            Some(
                                "assign-uuid"
                                    | "upgrade-format-version"
                                    | "add-schema"
                                    | "set-current-schema"
                                    | "add-spec"
                                    | "set-default-spec"
                                    | "add-sort-order"
                                    | "set-default-sort-order"
                                    | "set-location"
                            )
                        )
                    {
                        continue;
                    }
                    let update: TableUpdate = serde_json::from_value(change.clone())?;
                    builder = update.apply(builder)?;
                }
                let table = builder.build()?.metadata;
                self.version += 1;
                self.writes.push((name.clone(), req.authorization));
                let doc = document(&table, self.version, false);
                self.stages.remove(&name);
                self.tables.insert(name.clone(), table);
                let reply = Reply::json(200, doc).applied();
                Ok(if name == "lost" && req.attempt == 1 {
                    reply.lose_reply()
                } else {
                    reply
                })
            }
            "DELETE" => {
                ensure!(req.authorization == catalog_authorization(&name)?);
                let purge = req
                    .query
                    .iter()
                    .any(|(k, v)| k == "purgeRequested" && v == "true");
                ensure!(purge || req.query.is_empty());
                self.deletes.push((name.clone(), purge));
                if name == "retry" && purge {
                    return Ok(Reply::empty(403));
                }
                ensure!(self.tables.remove(&name).is_some());
                Ok(Reply::empty(204).applied())
            }
            _ => Ok(Reply::reject()),
        }
    }
}

struct Fixtures {
    catalog: RestSigV4,
    state: Arc<Mutex<Catalog>>,
    storage: LoopbackS3Fixture,
    root: std::path::PathBuf,
}

#[derive(Default)]
pub(super) struct SignedCatalog(Mutex<Option<Fixtures>>);

impl Scenario for SignedCatalog {
    fn name(&self) -> &'static str {
        "connector/rest-sigv4"
    }
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures::primary("iceberg.rest")
    }
    fn declaration(&self) -> ScenarioDeclaration {
        ScenarioDeclaration::member(file!())
            .with_workers(ACCEPTANCE_WORKERS)
            .with_environment(&[ScenarioEnv::new(
                RESULT_ENV,
                "file-content",
                ScenarioEnvRequirement::Optional,
                "AWS Emulator receipt for independent Glue REST discovery",
            )])
    }

    fn launch_config_until(&self, root: &Path, deadline: Instant) -> Result<ScenarioLaunchConfig> {
        if let Some(receipt) = std::env::var_os(RESULT_ENV) {
            let mut service = AwsEmulator::start(
                root,
                Path::new(&receipt),
                deadline.saturating_duration_since(Instant::now()),
            )?;
            let probe = service.probe_glue_rest(root);
            service.finish()?;
            probe?;
        }
        let state = Arc::new(Mutex::new(Catalog::default()));
        let observer = state.clone();
        let catalog = RestSigV4::start(
            "us-east-1",
            "glue",
            vec![SigningKey::new(1, "rest-id", "rest-secret", None)],
            move |req| {
                observer
                    .lock()
                    .unwrap()
                    .handle(req)
                    .unwrap_or_else(|_| Reply::reject())
            },
        )?;
        let mut config = LoopbackS3Config::for_access_key("rest-id");
        config.max_objects *= 4;
        let storage = LoopbackS3Fixture::start(config)?;
        let mut launch = ScenarioLaunchConfig::default();
        for env in [
            &mut launch.child_environment.fe,
            &mut launch.child_environment.be,
        ] {
            env.insert("FIXTURE_REST_ID".into(), "rest-id".into());
            env.insert("FIXTURE_REST_SECRET".into(), "rest-secret".into());
            env.insert("AWS_EC2_METADATA_DISABLED".into(), "true".into());
        }
        let uri = format!("{}/iceberg", catalog.endpoint());
        let catalogs = [("signed", "NONE", "true"), ("delegated", "USER", "false")].map(
            |(name, session, server)| RoleCatalogFixture {
                name: name.into(),
                properties: [
                    ("connector.name", "iceberg"),
                    ("iceberg.catalog.type", "rest"),
                    ("iceberg.rest-catalog.uri", uri.as_str()),
                    ("iceberg.rest-catalog.warehouse", "123456789012"),
                    ("iceberg.rest-catalog.security", "SIGV4"),
                    ("iceberg.rest-catalog.signing-name", "glue"),
                    ("iceberg.rest-catalog.session", session),
                    (
                        "iceberg.rest-catalog.server-assigned-table-location-enabled",
                        server,
                    ),
                    ("iceberg.extended-statistics.collect-on-write", "false"),
                    ("fs.s3.enabled", "true"),
                    ("s3.region", "us-east-1"),
                    ("s3.endpoint", storage.endpoint()),
                    ("s3.path-style-access", "true"),
                    ("s3.aws-access-key", "${ENV:FIXTURE_REST_ID}"),
                    ("s3.aws-secret-key", "${ENV:FIXTURE_REST_SECRET}"),
                ]
                .into_iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect(),
                extension: None,
                trino_compatible: true,
            },
        );
        install_role_local_catalogs(root, &mut launch, &catalogs)?;
        *self.0.lock().unwrap() = Some(Fixtures {
            catalog,
            state,
            storage,
            root: root.into(),
        });
        Ok(launch)
    }

    fn run(&self, cx: &mut ScenarioContext) -> Result<()> {
        require_three_backends(cx)?;
        let (user, port) = sql_endpoint(cx);
        let mut sql = SqlSession::new(&user, port, cx.deadline())?;
        require_preconfigured_catalog(&mut sql, "signed", cx.deadline())?;
        let fixtures = self.0.lock().unwrap();
        let f = fixtures.as_ref().context("missing REST fixture")?;
        cx.action("retry a throttled immediate create and load the visible table");
        sql.execute("CREATE TABLE signed.sales.retry AS SELECT BIGINT '7' AS id")?;
        ensure!(integer_column(&sql.execute("SELECT id FROM signed.sales.retry")?)? == [7]);
        {
            let state = f.state.lock().unwrap();
            ensure!(state.throttled && state.exchanges == 0);
            ensure!(state.tables["retry"].location() == "s3://signed/server/retry");
            ensure!(state.creates == [("retry".into(), false)]);
        }
        cx.action("stage with user delegation and retrieve a lost commit by its original key");
        sql.execute("CREATE TABLE delegated.sales.lost AS SELECT BIGINT '9' AS id")?;
        ensure!(integer_column(&sql.execute("SELECT id FROM delegated.sales.lost")?)? == [9]);
        ensure!(f.catalog.events().iter().any(|e| e.replayed));
        sql.execute("SHOW TABLES FROM delegated.sales")?;
        {
            let state = f.state.lock().unwrap();
            ensure!(state.exchanges > 0 && state.pages >= 2);
            ensure!(
                state.tables["lost"]
                    .location()
                    .starts_with("s3://signed/warehouse/lost-")
            );
            ensure!(state.creates.contains(&("lost".into(), true)));
            ensure!(
                state
                    .writes
                    .iter()
                    .filter(|(name, _)| name == "lost")
                    .count()
                    == 1
            );
            ensure!(
                state
                    .writes
                    .iter()
                    .all(|(_, grant)| *grant == Authorization::Table)
            );
        }
        cx.action("check stage rejection and distinguish purge from catalog-only removal");
        ensure!(
            sql.execute("CREATE TABLE delegated.sales.refused (id bigint)")
                .is_err()
        );
        ensure!(
            f.state
                .lock()
                .unwrap()
                .creates
                .iter()
                .filter(|(name, _)| name == "refused")
                .map(|(_, stage)| *stage)
                .collect::<Vec<_>>()
                == [true]
        );
        let objects = f.storage.object_snapshot_for_test();
        ensure!(!objects.is_empty());
        ensure!(sql.execute("DROP TABLE signed.sales.retry").is_err());
        ensure!(integer_column(&sql.execute("SELECT id FROM signed.sales.retry")?)? == [7]);
        sql.execute("CALL signed.system.unregister_table('sales','retry')")?;
        sql.execute("DROP TABLE delegated.sales.lost")?;
        let state = f.state.lock().unwrap();
        ensure!(state.tables.is_empty());
        ensure!(
            state.deletes
                == [
                    ("retry".into(), true),
                    ("retry".into(), false),
                    ("lost".into(), true)
                ]
        );
        // The controlled service accepts purge without actually removing any objects.
        ensure!(f.storage.object_snapshot_for_test() == objects);
        Ok(())
    }

    fn teardown(&self) -> Result<()> {
        if let Some(mut f) = self.0.lock().unwrap().take() {
            f.catalog.shutdown()?;
            std::fs::write(
                f.root.join("signed-requests.json"),
                serde_json::to_vec_pretty(&f.catalog.events())?,
            )?;
            f.catalog.finish()?;
        }
        Ok(())
    }
}
