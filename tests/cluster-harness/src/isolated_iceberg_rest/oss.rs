// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

//! Private MV catalogs use the role's own ECS identity and a fresh subtree
//! below the task's OSS root. The independent file oracle uses the SDK.
use super::{
    FIXTURE_DOCKER_TIMEOUT, LocalWarehouseRestFixture, OssRestStorage, controlled_command,
    repository_root, run_managed_command_until, unique_fixture_id,
};
use anyhow::{Context, Result, ensure};
use std::{
    env, fs,
    path::{Path, PathBuf},
    process::Command,
    time::Instant,
};

#[derive(Clone, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OssConfig {
    kind: String,
    pub bucket: String,
    pub region: String,
    pub role_name: String,
    root_prefix: String,
}

#[derive(Clone)]
pub struct OssWarehouse {
    pub config: OssConfig,
    pub warehouse: String,
    config_path: PathBuf,
    python: PathBuf,
    deadline: Instant,
}

impl OssConfig {
    pub fn selected() -> Result<bool> {
        match env::var("NOVA_ENV_OBJECT_STORE_KIND") {
            Ok(kind) if kind == "aliyun-oss" => Ok(true),
            Ok(kind) if kind == "minio" => Ok(false),
            Err(env::VarError::NotPresent) => Ok(false),
            _ => anyhow::bail!("invalid private fixture storage kind"),
        }
    }

    fn load() -> Result<(Self, PathBuf, PathBuf)> {
        let config_path = PathBuf::from(env::var("NOVA_ENV_OBJECT_STORE_CONFIG")?);
        let python = PathBuf::from(env::var("NOVA_OSS_OPS_PYTHON")?);
        ensure!(
            python.is_absolute() && python.is_file() && config_path.is_absolute(),
            "private OSS fixture requires absolute SDK and config paths"
        );
        let config: Self = serde_json::from_slice(&fs::read(&config_path)?)?;
        ensure!(
            config.kind == "aliyun-oss"
                && config.role_name == env::var("NOVA_OSS_ROLE_NAME")?
                && config.region == env::var("NOVA_OSS_REGION")?,
            "OSS role or region differs from the selected fixture"
        );
        ensure!(
            config
                .root_prefix
                .trim_end_matches('/')
                .split('/')
                .all(|part| !matches!(part, "" | "." | "..")
                    && !part.contains(['?', '#', '%', '*', '\\'])),
            "invalid OSS fixture root"
        );
        Ok((config, config_path, python))
    }

    /// Read-only inspection of a runner-owned prefix. The SDK checks every
    /// path against the task root and consumes every page before returning.
    pub fn prefix_has_files(prefix: &str, deadline: Instant) -> Result<bool> {
        let (_, config_path, python) = Self::load()?;
        let mut command = sdk_command(&python, &config_path)?;
        command.args(["list", "--uri", prefix]);
        let output = run_managed_command_until(command, deadline)?;
        ensure!(
            output.status.success(),
            "OSS fixture LIST failed for {prefix}"
        );
        let listing: Listing = serde_json::from_slice(&output.stdout)?;
        listing.has_files(prefix)
    }

    pub fn check_inputs() -> Result<()> {
        Self::load().map(drop)
    }
}

#[derive(serde::Deserialize)]
struct Listing {
    ok: bool,
    objects: Vec<ListedObject>,
}

#[derive(serde::Deserialize)]
struct ListedObject {
    uri: String,
}

impl Listing {
    fn has_files(&self, prefix: &str) -> Result<bool> {
        ensure!(self.ok, "OSS fixture LIST failed for {prefix}");
        let mut found = false;
        for object in &self.objects {
            ensure!(
                object.uri.starts_with(prefix),
                "unexpected object outside {prefix}"
            );
            found |= !object.uri.ends_with('/');
        }
        Ok(found)
    }
}

fn sdk_command(python: &Path, config_path: &Path) -> Result<Command> {
    let mut command = controlled_command(python);
    command
        .arg(repository_root()?.join("docker/iceberg-rest/oss_ops.py"))
        .arg("--config")
        .arg(config_path);
    Ok(command)
}

/// One SQL fixture object. The REST namespace guard selects the location
/// and the SDK enforces the task prefix on both operations.
pub struct OssFixtureObject {
    config_path: PathBuf,
    python: PathBuf,
    location: String,
    deadline: Instant,
}

impl OssFixtureObject {
    pub fn put(location: &str, bytes: &[u8], deadline: Instant) -> Result<Self> {
        let (_, config_path, python) = OssConfig::load()?;
        put_object(
            sdk_command(&python, &config_path)?,
            location,
            bytes,
            deadline,
        )?;
        Ok(Self {
            config_path,
            python,
            location: location.to_owned(),
            deadline,
        })
    }

    pub fn exists(&self) -> Result<bool> {
        object_exists(
            sdk_command(&self.python, &self.config_path)?,
            &self.location,
            self.deadline,
        )
    }
}

fn object_exists(command: Command, location: &str, deadline: Instant) -> Result<bool> {
    observe_object(command, "stat", location, deadline)?["exists"]
        .as_bool()
        .context("missing OSS existence fact")
}

fn observe_object(
    mut command: Command,
    action: &str,
    location: &str,
    deadline: Instant,
) -> Result<serde_json::Value> {
    command.args([action, "--uri", location]);
    let output = run_managed_command_until(command, deadline)?;
    ensure!(
        output.status.success(),
        "private OSS {action} failed: {}",
        String::from_utf8_lossy(&output.stdout)
    );
    let result: serde_json::Value = serde_json::from_slice(&output.stdout)?;
    ensure!(result["ok"] == true, "missing OSS {action} acknowledgement");
    Ok(result)
}

fn put_object(mut command: Command, location: &str, bytes: &[u8], deadline: Instant) -> Result<()> {
    let directory = tempfile::tempdir()?;
    let file = directory.path().join("object");
    fs::write(&file, bytes)?;
    command
        .args(["put", "--uri", location, "--input"])
        .arg(file);
    let output = run_managed_command_until(command, deadline)?;
    ensure!(
        output.status.success(),
        "private OSS object write failed: {}",
        String::from_utf8_lossy(&output.stdout)
    );
    Ok(())
}

impl OssWarehouse {
    pub fn start(
        root: &Path,
        deadline: Instant,
        view_storage: bool,
    ) -> Result<(Self, LocalWarehouseRestFixture)> {
        let (config, config_path, python) = OssConfig::load()?;
        let warehouse = format!(
            "s3://{}/{}/system/{}/warehouse",
            config.bucket,
            config.root_prefix.trim_end_matches('/'),
            unique_fixture_id(root)
        );
        let rest = LocalWarehouseRestFixture::start_oss(
            root,
            view_storage,
            deadline,
            OssRestStorage {
                warehouse_uri: &warehouse,
                region: &config.region,
                role: &config.role_name,
            },
        )?;
        Ok((
            Self {
                config,
                warehouse,
                config_path,
                python,
                deadline,
            },
            rest,
        ))
    }

    fn command(&self) -> Result<Command> {
        sdk_command(&self.python, &self.config_path)
    }

    fn check_location(&self, location: &str) -> Result<()> {
        ensure!(
            location.starts_with(&format!("{}/", self.warehouse)),
            "object outside this scenario warehouse"
        );
        Ok(())
    }

    pub fn write(&self, location: &str, bytes: &[u8]) -> Result<()> {
        self.check_location(location)?;
        put_object(self.command()?, location, bytes, self.deadline)
    }

    pub fn read(&self, location: &str) -> Result<Option<Vec<u8>>> {
        self.check_location(location)?;
        let directory = tempfile::tempdir()?;
        let file = directory.path().join("object");
        let mut command = self.command()?;
        command
            .args(["get", "--uri", location, "--output"])
            .arg(&file);
        let output = run_managed_command_until(command, self.deadline)?;
        if !output.status.success()
            && serde_json::from_slice::<serde_json::Value>(&output.stdout)?["status"] == 404
        {
            return Ok(None);
        }
        ensure!(
            output.status.success(),
            "private OSS object read failed: {}",
            String::from_utf8_lossy(&output.stdout)
        );
        Ok(Some(fs::read(file)?))
    }

    fn observe(&self, action: &str, location: &str) -> Result<serde_json::Value> {
        self.check_location(location)?;
        observe_object(self.command()?, action, location, self.deadline)
    }

    pub fn exists(&self, location: &str) -> Result<bool> {
        self.check_location(location)?;
        object_exists(self.command()?, location, self.deadline)
    }

    pub fn delete(&self, location: &str) -> Result<()> {
        ensure!(
            !location.ends_with('/') && self.exists(location)?,
            "fixture deletion requires an existing object"
        );
        self.observe("delete", location)?;
        Ok(())
    }

    pub fn table_files(&self, table_location: &str) -> Result<std::collections::BTreeSet<String>> {
        self.list_table_files(table_location, false)
    }

    pub fn metadata_files(
        &self,
        table_location: &str,
    ) -> Result<std::collections::BTreeSet<String>> {
        self.list_table_files(table_location, true)
    }

    fn list_table_files(
        &self,
        table_location: &str,
        metadata_only: bool,
    ) -> Result<std::collections::BTreeSet<String>> {
        let table = table_location.trim_end_matches('/');
        self.check_location(table)?;
        let prefix = if metadata_only {
            format!("{table}/metadata/")
        } else {
            format!("{table}/")
        };
        // The scoped SDK command follows all continuation tokens, including empty pages.
        let listing = self.observe("list", &prefix)?;
        let mut files = std::collections::BTreeSet::new();
        for item in listing["objects"]
            .as_array()
            .context("missing OSS object list")?
        {
            let uri = item["uri"].as_str().context("missing OSS object URI")?;
            let relative = uri
                .strip_prefix(&prefix)
                .context("OSS returned an object outside the requested prefix")?;
            if !metadata_only || (!relative.contains('/') && relative.ends_with(".metadata.json")) {
                files.insert(uri.into());
            }
        }
        Ok(files)
    }

    pub fn cleanup(&self) -> Result<()> {
        let (parent, _) = self
            .warehouse
            .rsplit_once('/')
            .context("missing private OSS root")?;
        let mut command = self.command()?;
        command.args([
            "cleanup-directories",
            "--uri",
            parent,
            "--directories",
            &serde_json::to_string(&[&self.warehouse])?,
        ]);
        let output = run_managed_command_until(command, Instant::now() + FIXTURE_DOCKER_TIMEOUT)?;
        ensure!(
            output.status.success(),
            "private OSS cleanup failed: {}",
            String::from_utf8_lossy(&output.stdout)
        );
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn staging_list_checks_every_object_and_distinguishes_directory_markers() {
        let prefix = "s3://bucket/task/staging/";
        let check = |json: &str| serde_json::from_str::<Listing>(json)?.has_files(prefix);
        assert!(!check(r#"{"ok":true,"objects":[{"uri":"s3://bucket/task/staging/"}]}"#).unwrap());
        assert!(
            check(r#"{"ok":true,"objects":[{"uri":"s3://bucket/task/staging/nested/file"}]}"#)
                .unwrap()
        );
        assert!(check(r#"{"ok":false,"objects":[]}"#).is_err());
        assert!(check(r#"{"ok":true}"#).is_err());
        assert!(check(r#"{"ok":true,"objects":[{"uri":"s3://bucket/task/staging/file"},{"uri":"s3://bucket/task/staging-other/file"}]}"#).is_err());
    }
}
