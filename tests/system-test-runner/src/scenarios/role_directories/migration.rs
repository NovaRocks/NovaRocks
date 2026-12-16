// Licensed to the Apache Software Foundation (ASF) under one or more
// contributor license agreements. See the NOTICE file for additional
// information. Licensed under the Apache License, Version 2.0.

//! Applies and verifies migration changes on copies of the Trino role files.

use std::fs;
use std::path::{Component, Path, PathBuf};

use anyhow::{Context, Result, bail, ensure};
use novarocks_cluster_harness::preconfigured_catalog::java_properties;
use novarocks_cluster_harness::{CrossProcessCluster, PublishedRoleDirectories};
use serde_json::Value;
use sha2::{Digest, Sha256};

use super::{BTreeMap, BTreeSet, ManagedCommand, OpenOptions, capture_command_until, save};
use crate::actors::sql::{SqlSession, integer_column};
use crate::scenario::{ScenarioContext, ScenarioLaunchConfig};

const SECRET_ENV: &str = "NOVAROCKS_INTERNAL_COMMUNICATION_SHARED_SECRET";

type Allowed = BTreeMap<PathBuf, BTreeSet<String>>;
type Snapshot = BTreeMap<PathBuf, Option<Vec<u8>>>;

struct MigratedRole {
    directory: PathBuf,
    original: Snapshot,
    allowed: Allowed,
}

pub(super) struct PreparedMigration {
    root: PathBuf,
    template: PathBuf,
    roles: Vec<MigratedRole>,
}

#[derive(serde::Serialize)]
struct StockRole {
    etc_dir: PathBuf,
    files: BTreeMap<String, String>,
}

#[derive(serde::Serialize)]
pub(super) struct StockRoleManifest {
    schema_version: u8,
    roles: BTreeMap<&'static str, StockRole>,
}

impl StockRoleManifest {
    pub(super) fn verify_mount(&self, instance: &str, observed: &Path) -> Result<()> {
        let role = self.roles.get(instance).context("unknown stock role")?;
        ensure!(
            role.etc_dir == observed,
            "stock role {instance} mounted a different input"
        );
        ensure!(
            file_hashes(&snapshot(observed)?)? == role.files,
            "stock role {instance} mount inputs changed"
        );
        Ok(())
    }

    pub(super) fn verify_receipt(&self, path: &Path, receipt: &Value) -> Result<()> {
        let binding = &receipt["migrated_role_manifest"];
        let digest = format!("{:x}", Sha256::digest(fs::read(path)?));
        ensure!(
            binding["path"] == super::path_text(path)? && binding["sha256"] == digest,
            "stock Trino receipt did not bind the exact migration manifest"
        );
        for (instance, role) in &self.roles {
            let mounted = &receipt["instances"][instance];
            let digest = format!("{:x}", Sha256::digest(serde_json::to_vec(&role.files)?));
            ensure!(
                mounted["sha256"] == digest,
                "stock role {instance} receipt did not bind the exact file inventory"
            );
        }
        Ok(())
    }

    pub(super) fn verify_files(&self) -> Result<()> {
        for (instance, role) in &self.roles {
            self.verify_mount(instance, &role.etc_dir)?;
        }
        Ok(())
    }
}

pub(super) fn prepare_handwritten(
    context: &ScenarioContext,
    root: &Path,
    deployment: &PublishedRoleDirectories,
) -> Result<(PreparedMigration, StockRoleManifest, PathBuf)> {
    let [be0, be1, be2] = deployment.backends.as_slice() else {
        bail!("handwritten migration requires three original BE directories");
    };
    // The first worker is also the BE template. Stock Trino binds all three
    // individual worker directories, preserving their authored identities.
    let roles = [
        ("coordinator", "fe", deployment.coordinator.as_path()),
        ("worker0", "be", be0.as_path()),
        ("worker1", "worker1", be1.as_path()),
        ("worker2", "worker2", be2.as_path()),
    ];
    let migration = prepare(context, root, "handwritten-migration", roles, true)?;
    let worker_input = snapshot(&migration.roles[1].directory)?;
    let environment = with_environment_edits(Allowed::new(), false);
    for worker in &migration.roles[2..] {
        check_snapshot(&worker_input, &worker.directory, &environment)
            .context("worker roles must share the handwritten input outside launch bindings")?;
    }
    let roles = roles
        .into_iter()
        .zip(&migration.roles)
        .map(|((instance, _, _), role)| {
            let etc_dir = role.directory.canonicalize()?;
            let files = file_hashes(&snapshot(&etc_dir)?)?;
            Ok((instance, StockRole { etc_dir, files }))
        })
        .collect::<Result<_>>()?;
    let manifest = StockRoleManifest {
        schema_version: 2,
        roles,
    };
    let name = "stock-role-inputs.json";
    save(&migration.root, name, &manifest)?;
    let manifest_path = migration.root.join(name).canonicalize()?;
    Ok((migration, manifest, manifest_path))
}

pub(super) fn prepare_helm(
    context: &ScenarioContext,
    root: &Path,
    sources: [&Path; 2],
) -> Result<PreparedMigration> {
    prepare(
        context,
        root,
        "helm-migration",
        [
            ("coordinator", "fe", sources[0]),
            ("worker", "be", sources[1]),
        ],
        false,
    )
}

fn prepare<'a>(
    context: &ScenarioContext,
    root: &Path,
    label: &str,
    sources: impl IntoIterator<Item = (&'static str, &'static str, &'a Path)>,
    handwritten: bool,
) -> Result<PreparedMigration> {
    let work = root.join(label);
    fs::create_dir(&work)?;
    let template = work.join("role-template");
    fs::create_dir(&template)?;
    let mut roles = Vec::new();
    for (instance, destination, source) in sources {
        let role = if instance == "coordinator" {
            "coordinator"
        } else {
            "worker"
        };
        let directory = template.join(destination);
        copy_tree(source, &directory)?;
        if handwritten {
            // Give the witness a Trino-only plugin and resource configuration;
            // the migration report supplies the only allowed changes.
            edit(
                &directory,
                Path::new("node.properties"),
                "plugin.dir",
                Some("/usr/lib/trino/plugin"),
            )?;
            edit(
                &directory,
                Path::new("config.properties"),
                "query.max-memory",
                Some("20GB"),
            )?;
            edit(
                &directory,
                Path::new("config.properties"),
                "internal-communication.shared-secret",
                None,
            )?;
            edit(
                &directory,
                Path::new("log.properties"),
                "io.trino",
                Some("INFO"),
            )?;
        }
        let original = snapshot(&directory)?;
        let report = print_rejected(context, &work, instance, role, &directory)?;
        let changes = report["roles"][0]["required_changes"]
            .as_array()
            .with_context(|| format!("{instance} migration report has no required changes"))?;
        let deletion = |key: &str| {
            changes
                .iter()
                .any(|change| change["key"] == key && change["action"] == "delete-key")
        };
        ensure!(
            deletion("plugin.dir"),
            "{instance} {label} did not report the plugin deletion"
        );
        ensure!(
            deletion("query.max-memory") == (role == "worker"),
            "{instance} {label} did not preserve role-specific query memory enforcement"
        );
        if !handwritten {
            for catalog in ["tpch", "tpcds"] {
                ensure!(
                    changes
                        .iter()
                        .any(|change| change["catalog"] == catalog
                            && change["action"] == "skip-catalog"),
                    "{instance} {label} did not report the required skip of {catalog}"
                );
            }
        }
        let allowed = apply_changes(&directory, changes, role == "coordinator")?;
        check_snapshot(&original, &directory, &allowed)?;
        if handwritten {
            ensure!(
                fs::read(source.join("node.properties"))?
                    == fs::read(directory.join("node.properties"))?,
                "stock role {instance} must preserve the authored node identity and location"
            );
        }
        roles.push(MigratedRole {
            directory,
            original,
            allowed,
        });
    }
    Ok(PreparedMigration {
        root: work,
        template,
        roles,
    })
}

impl PreparedMigration {
    pub(super) fn launch(
        &self,
        context: &ScenarioContext,
        label: &str,
        handwritten_address: Option<&str>,
    ) -> Result<CrossProcessCluster> {
        let mut launch = ScenarioLaunchConfig {
            role_template_dir: Some(self.template.clone()),
            ..Default::default()
        };
        if let Some(address) = handwritten_address {
            for vars in [
                &mut launch.child_environment.fe,
                &mut launch.child_environment.be,
            ] {
                vars.insert("NOVA_TRINO_NODE_ADDRESS".into(), address.to_owned());
            }
        }
        let mut peer = context.launch_peer_cluster(label, launch)?;
        let verified = (|| -> Result<()> {
            let report: Value =
                serde_json::from_slice(peer.effective_launch_config_evidence().artifact_bytes())?;
            save(&self.root, "prepared.json", &report)?;
            let roles = report["semantics"]["roles"]
                .as_array()
                .context("expected prepared NovaRocks roles")?;
            ensure!(roles.len() == 4, "migration requires 1FE+3BE");
            for (index, row) in roles.iter().enumerate() {
                let effective = &row["effective_config"]["roles"][0];
                let document = &row["effective_config"];
                ensure!(
                    document["outcome"] == "prepared",
                    "migration left role {index} unprepared"
                );
                let path = Path::new(
                    effective["etc_dir"]
                        .as_str()
                        .context("prepared role directory")?,
                );
                ensure!(
                    effective["properties"]
                        .as_array()
                        .context("prepared role properties")?
                        .iter()
                        .any(|row| row["key"] == "io.trino"
                            && row["value"]["state"] == "accepted-no-effect"),
                    "accepted logger setting is absent from role {index} report"
                );
                let gaps = effective["missing_default_protections"]
                    .as_array()
                    .context("role protection gaps")?;
                ensure!(
                    gaps.iter().any(|gap| gap["key"] == "query.max-memory"
                        && gap["owner"] == "novarocks-memory")
                        == (index != 0),
                    "whole-query memory protection differs from role {index}"
                );
                if index == 0 {
                    let memory = effective["properties"]
                        .as_array()
                        .context("prepared role properties")?
                        .iter()
                        .find(|row| row["key"] == "query.max-memory")
                        .context("missing coordinator query memory protection")?;
                    ensure!(
                        memory["protection"]["status"] == "satisfied"
                            && memory["line"].is_number()
                            && memory["file"] == "config.properties"
                            && memory["protection"]["actual"]["bytes"].is_u64(),
                        "configured coordinator memory protection was lost in migration"
                    );
                }
                let source = &self.roles[usize::from(index != 0)];
                let allowed = with_environment_edits(source.allowed.clone(), index == 0);
                check_snapshot(&source.original, path, &allowed)?;
            }
            let mut sql = SqlSession::new(
                peer.sql_user(),
                peer.runtime().fe_trino_port,
                context.deadline(),
            )?;
            let result = sql.execute("SELECT 484")?;
            ensure!(
                integer_column(&result)? == [484],
                "migrated cluster returned an unexpected row"
            );
            Ok(())
        })();
        if let Err(error) = verified {
            let stopped = peer.shutdown();
            return Err(error.context(format!("migration cluster cleanup: {stopped:?}")));
        }
        Ok(peer)
    }
}

fn file_hashes(snapshot: &Snapshot) -> Result<BTreeMap<String, String>> {
    snapshot
        .iter()
        .filter_map(|(path, content)| content.as_ref().map(|bytes| (path, bytes)))
        .map(|(path, bytes)| {
            Ok((
                super::path_text(path)?.to_owned(),
                format!("{:x}", Sha256::digest(bytes)),
            ))
        })
        .collect()
}

fn print_rejected(
    context: &ScenarioContext,
    work: &Path,
    instance: &str,
    role: &str,
    path: &Path,
) -> Result<Value> {
    let mut command = ManagedCommand::new(context.server_binary());
    command
        .args(["run", "--etc-dir"])
        .arg(path)
        .args(["--print-config", "--format", "json"]);
    let deadline = context.deadline();
    command.observe_group_exit_until(deadline);
    let log = |kind: &str| {
        OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .open(work.join(format!("{instance}.unmigrated.{kind}")))
    };
    let captured = capture_command_until(command, log("json")?, log("stderr")?, deadline)?;
    ensure!(
        captured.group_exit_observed()
            && !captured.timed_out
            && captured.failures.is_empty()
            && captured.output.status.code() == Some(1),
        "{role} unmigrated input did not return a configuration rejection"
    );
    let report: Value = serde_json::from_slice(&captured.output.stdout)?;
    ensure!(
        report["schema_version"] == 2 && report["outcome"] == "rejected",
        "unmigrated role did not emit a rejected document"
    );
    captured.release_diagnostics()?;
    Ok(report)
}

fn apply_changes(root: &Path, changes: &[Value], coordinator: bool) -> Result<Allowed> {
    let environment = with_environment_edits(Allowed::new(), coordinator);
    let mut allowed = Allowed::new();
    let mut skips = BTreeSet::new();
    for row in changes {
        let key = row["key"].as_str().context("required change key")?;
        let file = Path::new(row["file"].as_str().context("required change path")?);
        ensure!(
            file.components()
                .all(|component| matches!(component, Component::Normal(_))),
            "required changes must address files inside the migration directory"
        );
        match row["action"].as_str() {
            Some("delete-key") => {
                edit(root, file, key, None)?;
                allowed.entry(file.into()).or_default().insert(key.into());
            }
            Some("add-key") if key == "internal-communication.shared-secret" => {
                edit(root, file, key, Some(&format!("${{ENV:{SECRET_ENV}}}")))?;
                allowed.entry(file.into()).or_default().insert(key.into());
            }
            Some("add-key") if environment.get(file).is_some_and(|keys| keys.contains(key)) => {
                // The harness supplies the actual per-process port or endpoint.
            }
            Some("skip-catalog") => {
                skips.insert(
                    row["catalog"]
                        .as_str()
                        .context("required skip catalog spelling")?,
                );
            }
            _ => bail!("unsupported migration change: {row}"),
        }
    }
    if !skips.is_empty() {
        let file = Path::new("novarocks.properties");
        let key = "novarocks.catalog.skip-catalogs";
        edit(root, file, key, Some(&serde_json::to_string(&skips)?))?;
        allowed.entry(file.into()).or_default().insert(key.into());
    }
    Ok(allowed)
}

fn with_environment_edits(mut allowed: Allowed, coordinator: bool) -> Allowed {
    let mut extend = |file: &str, keys: &[&str]| {
        allowed
            .entry(file.into())
            .or_default()
            .extend(keys.iter().map(|&key| key.into()));
    };
    extend(
        "node.properties",
        &[
            "node.id",
            "node.environment",
            "node.data-dir",
            "node.internal-address",
            "node.bind-ip",
        ],
    );
    extend(
        "config.properties",
        &[
            "http-server.http.port",
            "discovery.uri",
            "internal-communication.shared-secret",
            "log.path",
        ],
    );
    extend(
        "novarocks.properties",
        &["novarocks.internal-communication.transport"],
    );
    if coordinator {
        extend("novarocks.properties", &["novarocks.state-store.path"]);
    } else {
        extend(
            "novarocks.properties",
            &[
                "novarocks.internal-communication.control-port",
                "novarocks.internal-communication.port",
            ],
        );
    }
    allowed
}

fn edit(root: &Path, file: &Path, key: &str, value: Option<&str>) -> Result<()> {
    let path = root.join(file);
    let bytes = match fs::read(&path) {
        Ok(bytes) => bytes,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Vec::new(),
        Err(error) => return Err(error.into()),
    };
    let mut kept = preserved_lines(&bytes, &BTreeSet::from([key.to_owned()]));
    if let Some(value) = value {
        if !kept.is_empty() && !kept.ends_with(b"\n") {
            kept.push(b'\n');
        }
        kept.extend_from_slice(java_properties(&[(key.into(), value.into())].into()).as_bytes());
    }
    fs::write(path, kept)?;
    Ok(())
}

fn preserved_lines(bytes: &[u8], allowed: &BTreeSet<String>) -> Vec<u8> {
    bytes
        .split_inclusive(|&byte| byte == b'\n')
        .filter(|line| {
            let trimmed = line.trim_ascii_start();
            let name = trimmed
                .split(|byte| byte.is_ascii_whitespace() || matches!(byte, b'=' | b':'))
                .next()
                .unwrap_or_default();
            !std::str::from_utf8(name).is_ok_and(|name| allowed.contains(name))
        })
        .flatten()
        .copied()
        .collect()
}

fn copy_tree(source: &Path, destination: &Path) -> Result<()> {
    fs::create_dir(destination)?;
    for (path, bytes) in snapshot(source)? {
        if let Some(bytes) = bytes {
            fs::write(destination.join(path), bytes)?;
        } else {
            fs::create_dir(destination.join(path))?;
        }
    }
    Ok(())
}

fn snapshot(root: &Path) -> Result<Snapshot> {
    fn walk(root: &Path, dir: &Path, output: &mut Snapshot) -> Result<()> {
        for entry in fs::read_dir(dir)? {
            let entry = entry?;
            let path = entry.path();
            let kind = entry.file_type()?;
            let relative = path.strip_prefix(root)?.to_path_buf();
            if kind.is_dir() {
                output.insert(relative, None);
                walk(root, &path, output)?;
            } else {
                ensure!(kind.is_file(), "non-regular role input {}", path.display());
                output.insert(relative, Some(fs::read(path)?));
            }
        }
        Ok(())
    }
    let mut output = Snapshot::new();
    walk(root, root, &mut output)?;
    Ok(output)
}

fn check_snapshot(expected: &Snapshot, current: &Path, allowed: &Allowed) -> Result<()> {
    let actual = snapshot(current)?;
    for file in expected.keys().chain(actual.keys()) {
        let before = expected.get(file);
        let after = actual.get(file);
        if let Some(keys) = allowed.get(file) {
            ensure!(
                before != Some(&None) && after != Some(&None),
                "property file became a directory: {}",
                file.display()
            );
            let filtered = |bytes: Option<&Option<Vec<u8>>>| {
                preserved_lines(
                    bytes.and_then(|value| value.as_deref()).unwrap_or_default(),
                    keys,
                )
            };
            ensure!(
                filtered(before) == filtered(after),
                "unrelated lines changed in {}",
                file.display()
            );
        } else {
            ensure!(
                before == after,
                "unrelated role entry changed: {}",
                file.display()
            );
        }
    }
    Ok(())
}
