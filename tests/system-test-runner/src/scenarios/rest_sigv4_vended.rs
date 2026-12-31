// SPDX-License-Identifier: Apache-2.0
//! A signed REST service and an independent object endpoint with disjoint keys.
use super::{
    connector::{ACCEPTANCE_WORKERS, require_three_backends, sql_endpoint},
    mv_uea7::{install_role_local_catalogs, require_preconfigured_catalog},
    rest_sigv4::{commit_metadata, create_metadata},
};
use crate::actors::sql::{
    SqlSession, StatementFailure, expect_error, expect_update_count, integer_column,
};
use crate::scenario::{
    Scenario, ScenarioContext, ScenarioDeclaration, ScenarioFeatures, ScenarioLaunchConfig,
};
use anyhow::{Context, Result, ensure};
use novarocks_cluster_harness::{
    aws_protocol::Principal,
    loopback_s3::{LoopbackS3Config, LoopbackS3Fixture},
    preconfigured_catalog::RoleCatalogFixture,
    rest_sigv4::{Authorization, Reply, Request, RestSigV4, SigningKey},
};
use novarocks_iceberg::iceberg::spec::TableMetadata;
use serde_json::{Value, json};
use std::{
    collections::HashMap,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::Instant,
};

const ACCOUNT: &str = "123456789012";
const WAREHOUSE: &str = "123456789012:s3tablescatalog/orders-bucket";
const TABLE_ROOT: &str = "s3://orders--table-s3";
const FE: Principal = Principal::Known(1);
const BE: Principal = Principal::Known(2);

#[derive(Default)]
struct Catalog {
    tables: HashMap<String, TableMetadata>,
    staged: HashMap<String, TableMetadata>,
    requests: Vec<(String, Principal)>,
    updates: Vec<(String, bool)>,
    reject_worker: bool,
    reject_commit: bool,
    rejected_commits: usize,
    rejected: usize,
    changed_identity: bool,
    version: usize,
}

fn grant(name: &str, location: &str) -> Value {
    json!({"prefix":location, "config":{
        "s3.access-key-id":format!("file-{name}"),
        "s3.secret-access-key":"temporary-secret", "s3.session-token":"session",
        "client.refresh-credentials-enabled":"false"
    }})
}

fn document(
    table: &TableMetadata,
    version: usize,
    name: &str,
    stage: bool,
    include: bool,
) -> Value {
    let mut response = json!({"metadata":table});
    if !stage {
        response["metadata-location"] = json!(format!(
            "{}/metadata/{version}.metadata.json",
            table.location()
        ));
    }
    if include {
        response["storage-credentials"] = json!([grant(name, table.location())]);
        if !matches!(name, "orders" | "missing" | "empty") {
            response["config"] =
                json!({"client.refresh-credentials-endpoint":format!("v1/files/{name}")});
        }
    }
    response
}

impl Catalog {
    fn respond(&mut self, req: &Request) -> Result<Reply> {
        ensure!(req.delegated);
        let path = req
            .path
            .strip_prefix("/iceberg/v1/")
            .context("unexpected route")?;
        self.requests.push((path.to_owned(), req.principal));
        if path == "oauth/tokens" {
            ensure!(
                req.user
                    .as_ref()
                    .is_some_and(|user| user.catalog == "source_lake")
            );
            return Ok(Reply::user_token());
        }
        if path == "config" {
            ensure!(req.principal == FE && req.authorization == Authorization::None);
            let warehouse = req
                .query
                .iter()
                .find(|(key, _)| key == "warehouse")
                .context("missing warehouse")?;
            let prefix = match warehouse.1.as_str() {
                ACCOUNT => "ordinary",
                WAREHOUSE => "buckets",
                _ => anyhow::bail!("unknown warehouse"),
            };
            return Ok(Reply::json(
                200,
                json!({"defaults":{},"overrides":{"prefix":prefix},"idempotency-key-lifetime":"PT1H"}),
            ));
        }
        if let Some(name) = path.strip_prefix("files/") {
            ensure!(req.method == "GET" && req.authorization == Authorization::None);
            if self.reject_worker && req.principal == BE {
                self.rejected += 1;
                return Ok(Reply::empty(403));
            }
            let table = self
                .staged
                .get(name)
                .or_else(|| self.tables.get(name))
                .context("unknown file grant")?;
            return Ok(Reply::json(
                200,
                json!({"storage-credentials":[grant(name,table.location())]}),
            ));
        }
        let (prefix, resource) = path.split_once('/').context("missing catalog prefix")?;
        ensure!(matches!(prefix, "ordinary" | "buckets"));
        if resource == "namespaces" && req.method == "GET" {
            return Ok(Reply::json(200, json!({"namespaces":[["sales"]]})));
        }
        if resource == "namespaces/sales/views" && req.method == "GET" {
            return Ok(Reply::json(200, json!({"identifiers":[]})));
        }
        if resource == "namespaces/sales" && req.method == "GET" {
            return Ok(Reply::json(
                200,
                json!({"namespace":["sales"],"properties":{"location":"s3://signed/ordinary"}}),
            ));
        }
        if resource.starts_with("namespaces/sales/views/") {
            return Ok(Reply::empty(404));
        }
        if resource == "namespaces/sales/tables" {
            ensure!(req.method == "POST" && req.has_key && req.principal == FE);
            let body = req.json().context("missing create")?;
            let name = body["name"].as_str().context("missing name")?;
            let staged = body["stage-create"] == true;
            ensure!(staged == matches!(name, "staged" | "missing" | "empty" | "occupied"));
            ensure!(
                req.authorization
                    == if matches!(name, "orders" | "denied" | "swapped" | "incomplete") {
                        Authorization::User
                    } else {
                        Authorization::None
                    }
            );
            let root = if staged {
                body["location"]
                    .as_str()
                    .context("missing stage location")?
                    .to_string()
            } else if prefix == "buckets" {
                format!("{TABLE_ROOT}/")
            } else {
                format!("s3://signed/ordinary/{name}")
            };
            let table = create_metadata(&body, root)?;
            let mut answer = document(&table, self.version, name, staged, staged);
            if name == "staged" {
                // Both roles must independently use the endpoint on the unpublished table.
                answer
                    .as_object_mut()
                    .unwrap()
                    .remove("storage-credentials");
            }
            if name == "incomplete" {
                answer["config"] = json!({"s3.access-key-id":"incomplete"});
            }
            let destination = if staged {
                &mut self.staged
            } else {
                &mut self.tables
            };
            ensure!(destination.insert(name.into(), table).is_none());
            return Ok(Reply::json(200, answer).applied());
        }
        let name = req.table().context("missing table name")?;
        ensure!(
            req.authorization
                == if matches!(name, "orders" | "denied" | "swapped" | "incomplete") {
                    Authorization::User
                } else {
                    Authorization::None
                }
        );
        match req.method.as_str() {
            "GET" | "HEAD" => {
                ensure!(!self.staged.contains_key(&name));
                let Some(table) = self.tables.get(&name) else {
                    return Ok(Reply::empty(404));
                };
                if req.method == "HEAD" {
                    return Ok(Reply::empty(204));
                }
                if name == "denied" {
                    return Ok(Reply::empty(403));
                }
                let mut response = document(table, self.version, &name, false, true);
                if name == "swapped" {
                    self.changed_identity = true;
                    response["metadata"]["table-uuid"] =
                        json!("25d165dd-7202-4982-9c8c-4ad7c4ecbb0b");
                }
                Ok(Reply::json(200, response))
            }
            "POST" => {
                ensure!(req.principal == FE && req.has_key);
                let body = req.json().context("missing commit")?;
                let staged = self.staged.contains_key(&name);
                let meta = self
                    .staged
                    .get(&name)
                    .or_else(|| self.tables.get(&name))
                    .context("missing commit base")?;
                let statistics = body["updates"]
                    .as_array()
                    .context("missing updates")?
                    .iter()
                    .any(|update| update["action"] == "set-statistics");
                if prefix == "buckets" {
                    ensure!(!statistics);
                    if self.reject_commit {
                        self.rejected_commits += 1;
                        return Ok(Reply::empty(403));
                    }
                }
                let lose_reply =
                    name == "daily" && !self.updates.iter().any(|(target, _)| target == &name);
                self.updates.push((name.clone(), statistics));
                let table = commit_metadata(meta, &body, staged)?;
                self.version += 1;
                let response = document(&table, self.version, &name, false, true);
                self.staged.remove(&name);
                self.tables.insert(name, table);
                let reply = Reply::json(200, response).applied();
                Ok(if lose_reply {
                    reply.lose_reply()
                } else {
                    reply
                })
            }
            "DELETE" => {
                ensure!(
                    req.principal == FE
                        && req
                            .query
                            .iter()
                            .any(|(key, value)| key == "purgeRequested" && value == "true")
                );
                if prefix == "ordinary" {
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
    service: RestSigV4,
    catalog: Arc<Mutex<Catalog>>,
    storage: LoopbackS3Fixture,
    root: PathBuf,
}
#[derive(Default)]
pub(super) struct SignedVending(Mutex<Option<Fixtures>>);

impl Scenario for SignedVending {
    fn name(&self) -> &'static str {
        "connector/rest-sigv4-vended"
    }
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures::primary("iceberg.rest")
    }
    fn declaration(&self) -> ScenarioDeclaration {
        ScenarioDeclaration::member(file!()).with_workers(ACCEPTANCE_WORKERS)
    }
    fn launch_config_until(&self, root: &Path, _deadline: Instant) -> Result<ScenarioLaunchConfig> {
        let catalog = Arc::new(Mutex::new(Catalog::default()));
        let state = Arc::clone(&catalog);
        let service = RestSigV4::start(
            "us-east-1",
            "glue",
            vec![
                SigningKey::new(1, "catalog-fe", "fe-secret", None),
                SigningKey::new(2, "catalog-be", "be-secret", None),
            ],
            move |req| {
                state
                    .lock()
                    .unwrap()
                    .respond(req)
                    .unwrap_or_else(|_| Reply::reject())
            },
        )?;
        let mut config = LoopbackS3Config::for_access_key("file-orders");
        config.max_objects *= 8;
        let storage = LoopbackS3Fixture::start(config)?;
        storage.allow_test_principals(&[
            "file-orders",
            "file-daily",
            "file-staged",
            "file-empty",
            "file-occupied",
        ]);
        let mut launch = ScenarioLaunchConfig::default();
        for (env, id, secret) in [
            (&mut launch.child_environment.fe, "catalog-fe", "fe-secret"),
            (&mut launch.child_environment.be, "catalog-be", "be-secret"),
        ] {
            env.insert("GLUE_TEST_KEY".into(), id.into());
            env.insert("GLUE_TEST_SECRET".into(), secret.into());
            env.insert("AWS_EC2_METADATA_DISABLED".into(), "true".into());
        }
        let uri = format!("{}/iceberg", service.endpoint());
        let catalogs = [
            ("source_lake", "USER", "true", ACCOUNT),
            ("target_lake", "NONE", "true", WAREHOUSE),
            ("ordinary", "NONE", "false", ACCOUNT),
        ]
        .map(|(name, session, server, warehouse)| RoleCatalogFixture {
            name: name.into(),
            properties: [
                ("connector.name", "iceberg"),
                ("iceberg.catalog.type", "rest"),
                ("iceberg.rest-catalog.uri", uri.as_str()),
                ("iceberg.rest-catalog.warehouse", warehouse),
                ("iceberg.rest-catalog.security", "SIGV4"),
                ("iceberg.rest-catalog.signing-name", "glue"),
                ("iceberg.rest-catalog.session", session),
                (
                    "iceberg.rest-catalog.server-assigned-table-location-enabled",
                    server,
                ),
                ("iceberg.rest-catalog.vended-credentials-enabled", "true"),
                ("fs.s3.enabled", "true"),
                ("s3.region", "us-east-1"),
                ("s3.endpoint", storage.endpoint()),
                ("s3.path-style-access", "true"),
                ("s3.aws-access-key", "${ENV:GLUE_TEST_KEY}"),
                ("s3.aws-secret-key", "${ENV:GLUE_TEST_SECRET}"),
            ]
            .into_iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect(),
            extension: None,
            trino_compatible: true,
        });
        install_role_local_catalogs(root, &mut launch, &catalogs)?;
        *self.0.lock().unwrap() = Some(Fixtures {
            service,
            catalog,
            storage,
            root: root.into(),
        });
        Ok(launch)
    }

    fn run(&self, cx: &mut ScenarioContext) -> Result<()> {
        require_three_backends(cx)?;
        let (user, port) = sql_endpoint(cx);
        let mut sql = SqlSession::new(&user, port, cx.deadline())?;
        require_preconfigured_catalog(&mut sql, "source_lake", cx.deadline())?;
        let fixtures = self.0.lock().unwrap();
        let f = fixtures.as_ref().context("missing signed service")?;
        cx.action("acquire the first file grant by UUID after a metadata-only CREATE");
        expect_update_count(&sql.execute("CREATE TABLE source_lake.sales.orders AS SELECT * FROM (VALUES (1, 10), (1, 20), (2, 40)) AS t(order_day, amount)")?,3)?;
        cx.action("read the original USER table and write the S3 Tables root through independent credentials");
        expect_update_count(&sql.execute("CREATE TABLE target_lake.sales.daily AS SELECT order_day, sum(amount) AS total FROM source_lake.sales.orders GROUP BY order_day")?,2)?;
        ensure!(
            integer_column(
                &sql.execute("SELECT total FROM target_lake.sales.daily ORDER BY order_day")?
            )? == [30, 40]
        );
        expect_update_count(
            &sql.execute("INSERT INTO target_lake.sales.daily VALUES (3, 50)")?,
            1,
        )?;
        ensure!(f.service.events().iter().filter(|e| e.replayed).count() == 1);
        expect_error(
            &sql.execute("ANALYZE target_lake.sales.daily").unwrap_err(),
            13,
            "NOT_SUPPORTED",
        )?;
        cx.action("reject publication after a file write without deleting table-bucket objects");
        let before = f.storage.request_log().len();
        f.catalog.lock().unwrap().reject_commit = true;
        ensure!(matches!(
            sql.execute("INSERT INTO target_lake.sales.daily VALUES (4, 60)"),
            Err(StatementFailure::Trino(_))
        ));
        f.catalog.lock().unwrap().reject_commit = false;
        let attempted = f.storage.request_log();
        let written: Vec<_> = attempted[before..]
            .iter()
            .filter(|r| r.path.contains("orders--table-s3") && r.method == "PUT" && r.status < 300)
            .collect();
        ensure!(!written.is_empty());
        // Observe each known key from outside the client's authorization.
        let retained = f.storage.object_snapshot_for_test();
        for write in written {
            ensure!(
                retained
                    .iter()
                    .any(|object| write.path.trim_start_matches('/')
                        == format!("{}/{}", object.bucket, object.key))
            );
        }
        cx.action("refuse an occupied explicit location using only the new table grant");
        let before = f.storage.request_log().len();
        ensure!(matches!(
            sql.execute("CREATE TABLE ordinary.sales.occupied (id bigint) WITH (location = 's3://signed/ordinary/orders')"),
            Err(StatementFailure::Trino(_))
        ));
        let listed = f.storage.request_log();
        ensure!(
            listed.len() > before
                && listed[before..]
                    .iter()
                    .all(
                        |request| request.credential_key_id.as_deref() == Some("file-occupied")
                            && request.method == "GET"
                            && request.status == 200
                    )
        );
        cx.action("obtain a staged grant without loading an unpublished name");
        expect_update_count(
            &sql.execute("CREATE TABLE ordinary.sales.staged AS SELECT BIGINT '7' AS id")?,
            1,
        )?;
        cx.action("commit an empty staged table with only its coordinator grant");
        sql.execute("CREATE TABLE ordinary.sales.empty (id bigint)")?;
        ensure!(matches!(
            sql.execute("CREATE TABLE ordinary.sales.missing AS SELECT 8 AS id"),
            Err(StatementFailure::Trino(_))
        ));
        cx.action("keep a visible table after refusal and stop worker I/O after grant denial");
        ensure!(matches!(
            sql.execute("CREATE TABLE source_lake.sales.denied (id bigint)"),
            Err(StatementFailure::Trino(_))
        ));
        cx.action("refuse a changed UUID and never repair an incomplete initial grant");
        let before = f.storage.request_count();
        for name in ["swapped", "incomplete"] {
            ensure!(matches!(
                sql.execute(&format!(
                    "CREATE TABLE source_lake.sales.{name} (id bigint)"
                )),
                Err(StatementFailure::Trino(_))
            ));
        }
        ensure!(f.storage.request_count() == before);
        f.catalog.lock().unwrap().reject_worker = true;
        ensure!(matches!(
            sql.execute("SELECT total FROM target_lake.sales.daily"),
            Err(StatementFailure::Trino(_))
        ));
        f.catalog.lock().unwrap().reject_worker = false;
        ensure!(
            integer_column(
                &sql.execute("SELECT total FROM target_lake.sales.daily ORDER BY order_day")?
            )? == [30, 40, 50]
        );
        ensure!(matches!(
            sql.execute("DROP TABLE ordinary.sales.staged"),
            Err(StatementFailure::Trino(_))
        ));
        sql.execute("DROP TABLE target_lake.sales.daily")?;
        let state = f.catalog.lock().unwrap();
        ensure!(state.rejected_commits == 1);
        ensure!(state.changed_identity && state.tables["swapped"].current_snapshot().is_none());
        ensure!(state.tables["incomplete"].current_snapshot().is_none());
        ensure!(state.staged.contains_key("occupied"));
        for principal in [FE, BE] {
            ensure!(
                state
                    .requests
                    .iter()
                    .any(|(path, who)| path == "files/staged" && *who == principal)
            );
        }
        ensure!(state.tables["empty"].current_snapshot().is_some());
        ensure!(state.tables["denied"].current_snapshot().is_none());
        ensure!(state.staged.contains_key("missing") && state.rejected > 0);
        ensure!(!state.tables.contains_key("daily") && state.tables.contains_key("staged"));
        ensure!(
            state
                .updates
                .iter()
                .any(|(name, stats)| name == "orders" && *stats)
        );
        ensure!(
            state
                .updates
                .iter()
                .filter(|(name, _)| name == "daily")
                .count()
                == 2
        );
        ensure!(
            state
                .requests
                .iter()
                .any(|(path, who)| path.ends_with("/tables/orders") && *who == BE)
        );
        ensure!(
            state
                .requests
                .iter()
                .any(|(path, who)| path == "files/daily" && *who == BE)
        );
        let requests = f.storage.request_log();
        for request in &requests {
            let id = request
                .credential_key_id
                .as_deref()
                .context("unsigned file operation")?;
            ensure!(id.starts_with("file-"));
            if request.path.contains("orders--table-s3") {
                ensure!(id == "file-daily" && request.method != "DELETE");
                ensure!(
                    !request
                        .path
                        .trim_end_matches('/')
                        .ends_with("orders--table-s3")
                );
                ensure!(!request.path.ends_with(".puffin"));
            }
        }
        for (key, method) in [
            ("file-orders", "GET"),
            ("file-daily", "PUT"),
            ("file-staged", "PUT"),
        ] {
            ensure!(
                requests
                    .iter()
                    .any(|r| r.credential_key_id.as_deref() == Some(key)
                        && r.method == method
                        && r.status < 300)
            );
        }
        Ok(())
    }

    fn teardown(&self) -> Result<()> {
        if let Some(mut f) = self.0.lock().unwrap().take() {
            f.service.shutdown()?;
            let events = f.service.events();
            std::fs::write(
                f.root.join("vended-requests.json"),
                serde_json::to_vec_pretty(&events)?,
            )?;
            let catalog = f.catalog.lock().unwrap();
            std::fs::write(
                f.root.join("vended-effects.json"),
                serde_json::to_vec_pretty(&json!({
                    "requests":catalog.requests,"commits":catalog.updates,"denials":catalog.rejected,
                    "objects":f.storage.request_log().iter().map(|r|(&r.method,r.status,r.path.contains("orders--table-s3"))).collect::<Vec<_>>()
                }))?,
            )?;
            f.service.finish()?;
        }
        Ok(())
    }
}
