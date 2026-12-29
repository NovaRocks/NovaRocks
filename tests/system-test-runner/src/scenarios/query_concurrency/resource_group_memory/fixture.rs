// SPDX-License-Identifier: Apache-2.0

use super::*;
use novarocks_cluster_harness::{
    RoleTarget,
    preconfigured_catalog::{PreparedRoleCatalogDirectory, RoleCatalogFixture},
};
use novarocks_iceberg::testkit::rest_catalog::RestTestCatalog;
use std::fs;
use tempfile::TempDir;

pub(super) const SOURCE: &str = file!();
pub(super) struct Fixture {
    roles: TempDir,
    catalogs: [RestTestCatalog; 3],
}

impl Fixture {
    pub(super) fn new(root: &Path) -> Result<Self> {
        Ok(Self {
            roles: tempfile::tempdir_in(root)?,
            catalogs: std::array::from_fn(|_| RestTestCatalog::start()),
        })
    }
    pub(super) fn prepare(&self) -> Result<ScenarioLaunchConfig> {
        let roles = self.roles.path();
        let groups = serde_json::json!({
            "rootGroups":[{"name":"batch","hardConcurrencyLimit":3,"maxQueued":2,"softMemoryLimit":format!("{LIMIT}B"),"jmxExport":true},
                {"name":"control","hardConcurrencyLimit":3,"maxQueued":2}],
            "selectors":[{"source":"batch","group":"batch"},{"group":"control"}]
        });
        let template = file_resource_groups::configuration::template(roles, &groups.to_string())?;
        let mut launch = ScenarioLaunchConfig {
            role_template_dir: Some(template),
            ..Default::default()
        };
        let catalogs = self
            .catalogs
            .iter()
            .zip(["memory_a", "memory_b", "memory_c"])
            .map(|(catalog, name)| RoleCatalogFixture {
                name: name.into(),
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
            })
            .collect::<Vec<_>>();
        PreparedRoleCatalogDirectory::prepare(&roles.join("catalog-fe"), &catalogs)?
            .apply_to_overlay(&mut launch.config_overlay, RoleTarget::Fe);
        for (i, catalog) in catalogs.iter().enumerate() {
            PreparedRoleCatalogDirectory::prepare(
                &roles.join(format!("catalog-be-{i}")),
                std::slice::from_ref(catalog),
            )?
            .apply_to_overlay(&mut launch.config_overlay, RoleTarget::Be(i));
        }
        Ok(launch)
    }
    pub(super) fn close(self) -> Result<()> {
        let paths = self.catalogs.each_ref().map(|c| c.path().to_owned());
        drop(self.catalogs);
        self.roles.close()?;
        for path in paths {
            ensure!(!path.try_exists()?, "memory warehouse was not removed");
        }
        Ok(())
    }
}

pub(super) fn restart(context: &mut ScenarioContext) -> Result<()> {
    let launches = context.handle().actual_role_launches();
    let fe = launches[0].ready.as_ref().context("missing coordinator")?;
    let dir = fe.etc_dir.clone();
    let previous = fe.process_id.clone();
    let workers = launches
        .iter()
        .skip(1)
        .map(|r| r.ready.as_ref().unwrap().process_id.clone())
        .collect::<Vec<_>>();
    let json = fs::read(dir.join("groups.json"))?;
    context.handle().restart_fe_with_after_exit_hook(&mut || {
        fs::remove_file(dir.join("resource-groups.properties"))?;
        Ok(())
    })?;
    let next = context.handle().actual_role_launches();
    ensure!(
        next[0]
            .ready
            .as_ref()
            .context("missing successor")?
            .process_id
            != previous
            && fs::read(dir.join("groups.json"))? == json,
        "coordinator did not restart with just the JSON"
    );
    ensure!(
        next.iter()
            .skip(1)
            .map(|r| r.ready.as_ref().unwrap().process_id.clone())
            .eq(workers),
        "Worker membership changed"
    );
    Ok(())
}
