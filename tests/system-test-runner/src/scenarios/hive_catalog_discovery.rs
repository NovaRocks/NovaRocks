// SPDX-License-Identifier: Apache-2.0

//! Discovery uses the same prepared HMS inventory before and after denied writes.
// The protocol fixture owner verifies all HMS objects, ETags and sizes at retirement.
use super::{
    catalog_manifest_pages::read_static_catalogs,
    connector::require_three_backends,
    hive_hms::{self, Service},
    show_metadata_type_signatures::query,
};
use crate::{
    actors::trino_protocol::TrinoClient,
    scenario::{
        Scenario, ScenarioContext, ScenarioDeclaration, ScenarioEnv, ScenarioFeatures,
        ScenarioLaunchConfig,
    },
};
use anyhow::{Context, Result, ensure};
use novarocks_cluster_harness::{
    RoleFile, RoleTarget,
    preconfigured_catalog::{PreparedRoleCatalogDirectory, RoleCatalogFixture},
};
use serde_json::{Value, json};
use std::{collections::BTreeMap, fs, path::Path, sync::Mutex};

const ENDPOINT: ScenarioEnv =
    ScenarioEnv::required_value("AWS_S3_ENDPOINT", "prepared Hive MinIO endpoint");
const ACCESS: ScenarioEnv =
    ScenarioEnv::required_value("AWS_S3_ACCESS_KEY_ID", "prepared Hive MinIO access key");
const SECRET: ScenarioEnv =
    ScenarioEnv::required_value("AWS_S3_SECRET_ACCESS_KEY", "prepared Hive MinIO secret");

#[derive(Default)]
pub(super) struct Discovery(Mutex<Vec<Service>>);

impl Scenario for Discovery {
    fn name(&self) -> &'static str {
        "connector/hive-catalog-discovery"
    }
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures::primary("catalog.listing")
    }
    fn is_explicit_stage(&self) -> bool {
        true
    }
    fn declaration(&self) -> ScenarioDeclaration {
        hive_hms::declaration(file!()).with_environment(&[ENDPOINT, ACCESS, SECRET])
    }
    fn bind_run_inputs(
        &self,
        inspect: &mut dyn FnMut(&str) -> Result<(String, String)>,
    ) -> Result<Value> {
        let (services, binding) = hive_hms::bind_matrix(inspect)?;
        let endpoint = ENDPOINT.read()?;
        ensure!(
            services
                .iter()
                .all(|service| endpoint == service.prepared.endpoints.s3_host.as_str()),
            "unexpected Hive MinIO endpoint"
        );
        *self.0.lock().unwrap() = services;
        Ok(binding)
    }
    fn launch_config(&self, root: &Path) -> Result<ScenarioLaunchConfig> {
        let services = self.0.lock().unwrap();
        let mut launch = ScenarioLaunchConfig::default();
        let mut catalogs = vec![];
        for (key, input) in [("HIVE_ACCESS", ACCESS), ("HIVE_SECRET", SECRET)] {
            let value = input
                .read()?
                .into_string()
                .ok()
                .context("expected UTF-8 MinIO credentials")?;
            for role in [
                &mut launch.child_environment.fe,
                &mut launch.child_environment.be,
            ] {
                role.insert(key.into(), value.clone());
            }
        }
        for (i, service) in services.iter().enumerate() {
            for named in [false, true] {
                let input = &service.prepared;
                let mut properties = BTreeMap::from([
                    ("connector.name".into(), "hive".into()),
                    (
                        "hive.metastore.uri".into(),
                        input.endpoints.hms_host.clone(),
                    ),
                    ("hive.metastore.username".into(), "hive".into()),
                    ("fs.s3.enabled".into(), "true".into()),
                    ("s3.region".into(), "us-east-1".into()),
                    ("s3.endpoint".into(), input.endpoints.s3_host.clone()),
                    ("s3.path-style-access".into(), "true".into()),
                    ("s3.aws-access-key".into(), "${ENV:HIVE_ACCESS}".into()),
                    ("s3.aws-secret-key".into(), "${ENV:HIVE_SECRET}".into()),
                    (
                        "hive.timestamp-precision".into(),
                        if named {
                            "MICROSECONDS"
                        } else {
                            "MILLISECONDS"
                        }
                        .into(),
                    ),
                ]);
                if named {
                    properties.insert(
                        "hive.metastore.thrift.catalog-name".into(),
                        input.catalogs["hive_named"].catalog.clone(),
                    );
                }
                catalogs.push(RoleCatalogFixture {
                    name: alias(i, named),
                    trino_compatible: true,
                    extension: None,
                    properties,
                });
            }
        }
        ensure!(!catalogs.is_empty(), "Missing bound Hive inputs");
        let prepared =
            PreparedRoleCatalogDirectory::prepare(&root.join("catalog-input"), &catalogs)?;
        for target in [
            RoleTarget::Fe,
            RoleTarget::Be(0),
            RoleTarget::Be(1),
            RoleTarget::Be(2),
        ] {
            prepared.apply_to_overlay(&mut launch.config_overlay, target);
        }
        let rules = root.join("visibility.json");
        fs::write(
            &rules,
            serde_json::to_vec(&json!({
                "tables":[
                    {"user":"limited","table":"orders","privileges":["SELECT"],"columns":[{"name":"amount","allow":false}]},
                    {"user":"limited","schema":"sales_.*","privileges":[]},
                    {"privileges":["SELECT","INSERT","OWNERSHIP"]}
                ]
            }))?,
        )?;
        let policy = root.join("visibility.properties");
        fs::write(
            &policy,
            format!(
                "access-control.name=file\nsecurity.config-file={}\n",
                rules.display()
            ),
        )?;
        launch.config_overlay.set(
            RoleTarget::Fe,
            RoleFile::Config,
            "access-control.config-files",
            policy.display().to_string(),
        );
        Ok(launch)
    }
    fn run(&self, cx: &mut ScenarioContext) -> Result<()> {
        require_three_backends(cx)?;
        let services = std::mem::take(&mut *self.0.lock().unwrap());
        ensure!(!services.is_empty(), "Missing bound Hive services");
        let names: Vec<_> = (0..services.len())
            .flat_map(|i| [alias(i, false), alias(i, true)])
            .collect();
        for (index, worker) in cx.handle().launched_worker_topology()?.iter().enumerate() {
            let manifest = read_static_catalogs(cx, index, worker.verified_process_id()?, &names)?;
            ensure!(manifest.handles().len() == names.len());
        }
        let client = |user| {
            TrinoClient::new(
                cx.trino_port(),
                user,
                cx.deadline(),
                &cx.scenario_root().join(user),
            )
        };
        let full = client("reader")?;
        let limited = client("limited")?;
        for (i, service) in services.iter().enumerate() {
            let schema = &service.prepared.schema;
            for named in [false, true] {
                let catalog = alias(i, named);
                let db = format!("{catalog}.{schema}");
                let tables = format!("SHOW TABLES FROM {db}");
                let all = [
                    json!(["flat_orders"]),
                    json!(["orders"]),
                    json!(["projected_orders"]),
                    json!(["refunds"]),
                    json!(["scalar_orders"]),
                ];
                ensure!(query(&full, &tables)?.1 == all);
                ensure!(query(&limited, &tables)?.1 == [json!(["orders"])]);
                let columns = format!(
                    "SELECT column_name,data_type FROM {catalog}.information_schema.columns WHERE table_schema='{schema}' AND table_name='orders' ORDER BY ordinal_position"
                );
                ensure!(
                    query(&full, &columns)?.1
                        == [
                            json!(["user_id", "bigint"]),
                            json!(["amount", "bigint"]),
                            json!(["ds", "date"])
                        ]
                );
                ensure!(
                    query(&limited, &columns)?.1
                        == [json!(["user_id", "bigint"]), json!(["ds", "date"])]
                );
                let show = format!("SHOW SESSION LIKE '{catalog}.timestamp_precision'");
                let default = if named {
                    "MICROSECONDS"
                } else {
                    "MILLISECONDS"
                };
                let mut override_user = full.with_session(&[(
                    "X-Trino-Session",
                    &format!("{catalog}.timestamp_precision=NANOSECONDS"),
                )]);
                let rows = query(&override_user, &show)?.1;
                ensure!(rows.len() == 1 && rows[0][1] == "NANOSECONDS" && rows[0][2] == default);
                let reset = override_user
                    .execute(&format!("RESET SESSION {catalog}.timestamp_precision"))?;
                let terminal = reset.last().context("No RESET terminal page")?;
                terminal.assert_success()?;
                override_user.apply_effects(terminal)?;
                ensure!(query(&override_user, &show)?.1[0][1] == default);
                reject(&limited, &format!("SELECT * FROM {db}.refunds"))?;
                reject(&full, &format!("DESCRIBE {db}.refunds"))?;
                let flat = format!("SELECT count(*),count(note),sum(amount) FROM {db}.flat_orders");
                let expected = if named {
                    json!([2, 1, 110])
                } else {
                    json!([3, 1, 14])
                };
                ensure!(query(&full, &flat)?.1 == [expected]);
                reject(&limited, &flat)?;
                let today =
                    format!("SELECT sum(amount) FROM {db}.orders WHERE ds=DATE '2026-01-01'");
                let total = if named { 400 } else { 35 };
                ensure!(query(&full, &today)?.1 == [json!([total])]);
                reject(&limited, &today)?;
                let scan = reject(&full, &format!("SELECT sum(amount) FROM {db}.orders"))?;
                ensure!(scan["errorName"] == "NOT_SUPPORTED", "{scan}");
                reject(
                    &full,
                    &format!("INSERT INTO {db}.flat_orders VALUES (5,'test')"),
                )?;
                reject(&full, &format!("DROP TABLE {db}.orders"))?;
                ensure!(query(&full, &tables)?.1 == all);
            }
        }
        Ok(())
    }
}
fn alias(i: usize, named: bool) -> String {
    format!("hive{i}{}", if named { "_named" } else { "" })
}
fn reject(actor: &TrinoClient, sql: &str) -> Result<Value> {
    let pages = actor.execute(sql)?;
    let result = pages.last().context("No rejection page")?.json()?;
    ensure!(result["error"].is_object(), "Unexpected success for {sql}");
    Ok(result["error"].clone())
}
