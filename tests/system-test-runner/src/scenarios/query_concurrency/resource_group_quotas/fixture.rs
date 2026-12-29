// SPDX-License-Identifier: Apache-2.0

use super::file_resource_groups::configuration;
use super::{REQUIRED_BACKENDS, ScenarioContext, ScenarioLaunchConfig};
use crate::failures::{self, Source};
use anyhow::{Context, Result, ensure};
use novarocks_cluster_harness::preconfigured_catalog::{
    PreparedRoleCatalogDirectory, RoleCatalogFixture, role_directory_digest,
};
use novarocks_cluster_harness::{RoleTarget, TestClusterOwner, role_template_digest};
use novarocks_iceberg::testkit::rest_catalog::RestTestCatalog;
use std::{collections::BTreeSet, fs, path::Path};
use tempfile::TempDir;

pub(super) const SOURCE: &str = file!();

// The metered sources are distinct roots, with two places and only one
// initial user. Provisioning and cleanup never touch those balances.
// The distributed probe measured about 200 ms and 3,009,423 bytes.
// At 20 ms/s and 256 KiB/s that leaves several whole recovery rounds
// after returning the holder. Never tune these inputs during a run.
const GROUPS: &str = r#"{
  "cpuQuotaPeriod":"250ms",
  "physicalDataScanQuotaPeriod":"1s",
  "rootGroups":[
    {"name":"meter_cpu","hardConcurrencyLimit":2,"maxQueued":1,"hardCpuLimit":"5ms"},
    {"name":"meter_scan","hardConcurrencyLimit":2,"maxQueued":1,"hardPhysicalDataScanLimit":"256kB"},
    {"name":"private_${part}","hardConcurrencyLimit":2,"hardCpuLimit":"1e20ms"},
    {"name":"control","hardConcurrencyLimit":2,"maxQueued":1}
  ],
  "selectors":[
    {"source":"meter_cpu","group":"meter_cpu"},
    {"source":"meter_scan","group":"meter_scan"},
    {"source":"overflow-(?<part>.*)","group":"private_${part}"},
    {"group":"control"}
  ]
}"#;

pub(super) struct Fixture {
    roles: TempDir,
    catalog: RestTestCatalog,
}

impl Fixture {
    pub(super) fn new(root: &Path) -> Result<Self> {
        Ok(Self {
            roles: tempfile::tempdir_in(root)?,
            catalog: RestTestCatalog::start(),
        })
    }

    pub(super) fn prepare(&self, root: &Path) -> Result<ScenarioLaunchConfig> {
        let roles = self.roles.path();
        let template = configuration::template(roles, GROUPS)?;
        fs::write(
            root.join("role-template.sha256"),
            format!("{}\n", role_template_digest(&template)?),
        )?;
        let mut launch = ScenarioLaunchConfig {
            role_template_dir: Some(template),
            ..Default::default()
        };
        crate::scenarios::connector::apply_reader_cache(&mut launch.config_overlay);
        let catalogs = [RoleCatalogFixture {
            name: "quota_iceberg".into(),
            properties: [
                ("connector.name".into(), "iceberg".into()),
                ("iceberg.catalog.type".into(), "rest".into()),
                ("iceberg.rest-catalog.uri".into(), self.catalog.uri()),
                (
                    "iceberg.rest-catalog.warehouse".into(),
                    self.catalog.warehouse().into(),
                ),
            ]
            .into(),
            extension: None,
            trino_compatible: true,
        }];
        let fe = PreparedRoleCatalogDirectory::prepare(&roles.join("catalog-fe"), &catalogs)?;
        fe.apply_to_overlay(&mut launch.config_overlay, RoleTarget::Fe);
        for index in 0..REQUIRED_BACKENDS {
            let be = PreparedRoleCatalogDirectory::prepare(
                &roles.join(format!("catalog-be-{index}")),
                &catalogs,
            )?;
            ensure!(
                be.sha256() == fe.sha256(),
                "BE[{index}] catalog differs from FE"
            );
            be.apply_to_overlay(&mut launch.config_overlay, RoleTarget::Be(index));
        }
        fs::write(root.join("catalog.sha256"), fe.sha256())?;
        Ok(launch)
    }

    pub(super) fn close(self) -> Result<()> {
        let warehouse = self.catalog.path().to_owned();
        drop(self.catalog);
        let catalog = (|| {
            ensure!(!warehouse.try_exists()?, "REST test warehouse still exists");
            Ok(())
        })();
        failures::combine(
            catalog,
            self.roles.close().map_err(Into::into),
            Source::Cleanup.at("quota role directories"),
        )
    }
}

pub(super) fn verify(context: &mut ScenarioContext) -> Result<()> {
    let workers = context.handle().launched_worker_topology()?;
    let ids: BTreeSet<_> = workers
        .iter()
        .filter_map(|row| row.process_id.as_deref())
        .collect();
    ensure!(
        ids.len() == REQUIRED_BACKENDS,
        "expected three distinct live Workers: {ids:?}"
    );
    let config: serde_json::Value =
        serde_json::from_slice(context.effective_launch_config_evidence().artifact_bytes())?;
    for index in 0..REQUIRED_BACKENDS {
        use crate::scenarios::connector::{FILE_CACHE_BYTES, FILE_CACHE_KEY};
        let worker = config["semantics"]["roles"]
            .as_array()
            .context("roles")?
            .iter()
            .find(|r| r["role"] == "worker" && r["backend_index"] == index)
            .context("worker role")?;
        ensure!(
            crate::scenario::effective_unsigned(worker, FILE_CACHE_KEY)? == FILE_CACHE_BYTES,
            "BE[{index}] did not start with the file cache budget"
        );
    }
    let builds = context.handle().build_information_evidence()?;
    let captures = builds
        .as_array()
        .context("missing role build information")?;
    let launches = context.handle().actual_role_launches();
    ensure!(
        launches.len() == REQUIRED_BACKENDS + 1 && captures.len() == launches.len(),
        "incomplete role launch evidence"
    );
    let expected = fs::read_to_string(context.scenario_root().join("catalog.sha256"))?;
    for (index, launch) in launches.iter().enumerate() {
        let ready = launch.ready.as_ref().context("missing role ready record")?;
        let directory = &ready.etc_dir;
        ensure!(
            role_directory_digest(directory)? == ready.configuration_sha256
                && PreparedRoleCatalogDirectory::digest(directory)? == expected,
            "role configuration changed for {}",
            launch.role
        );
        let name = if index == 0 {
            let groups = fs::read_to_string(directory.join("groups.json"))?;
            ensure!(groups == GROUPS, "FE resource groups changed");
            fs::write(context.scenario_root().join("groups.json"), groups)?;
            "fe".to_owned()
        } else {
            ensure!(
                workers[index - 1].process_id.as_deref() == Some(ready.process_id.as_str()),
                "BE[{}] process changed after launch",
                index - 1
            );
            format!("be-{}", index - 1)
        };
        let expected_capture = format!("{name}.build-info.json");
        let capture = captures
            .iter()
            .find(|c| c["launch_capture"] == expected_capture)
            .context("missing original role build information")?;
        let version = capture["build_info"]["node_version"]
            .as_str()
            .context("role omitted node version")?;
        ensure!(
            !version.is_empty()
                && workers
                    .iter()
                    .all(|worker| worker.node_version.as_deref() == Some(version)),
            "{name} launch version differs from worker topology"
        );
        context.action(format!(
            "{name} process={} version={version} configuration={}",
            ready.process_id, ready.configuration_sha256
        ));
    }
    Ok(())
}
