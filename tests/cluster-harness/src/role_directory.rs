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

use std::{
    collections::BTreeMap,
    fs,
    path::{Path, PathBuf},
};

use anyhow::{Context, Result, bail, ensure};
use toml::Value;

use crate::{
    ClusterProcessRole, LaunchProfile,
    preconfigured_catalog::{java_properties, launcher_property_value},
    role_catalog_directory, stage_role_catalogs,
};

pub(crate) fn write_role_directory(
    runtime_dir: &Path,
    role: ClusterProcessRole,
    index: usize,
    rendered: &str,
    catalog_source: Option<&Path>,
    profile: LaunchProfile,
) -> Result<(PathBuf, Option<PathBuf>)> {
    let rendered: toml::Table = toml::from_str(rendered)?;
    let directory = role_catalog_directory(runtime_dir, role, index);
    fs::create_dir_all(directory.parent().context("role directory parent")?)?;
    fs::create_dir(&directory).context("create exclusive role directory")?;
    if let Some(source) = catalog_source {
        stage_role_catalogs(&directory, source)?;
    }
    let mut config = BTreeMap::new();
    let mut sidecar = BTreeMap::new();
    let trust = table(&rendered, "native_trust")?;
    let transport = table(trust, "transport")?;
    let server = table(&rendered, "server")?;
    let cluster = table(&rendered, "cluster")?;
    let log = log_path(runtime_dir, role, &rendered, profile)?;
    let state = logical_state_config(role, &rendered)?;
    let fe = role == ClusterProcessRole::Fe;

    config.insert("coordinator".to_owned(), fe.to_string());
    config.insert(
        "http-server.http.port".to_owned(),
        scalar(server, "http_port")?,
    );
    if fe {
        config.insert(
            "node-scheduler.include-coordinator".to_owned(),
            "false".to_owned(),
        );
    }
    config.insert(
        "internal-communication.shared-secret".to_owned(),
        scalar(trust, "shared_secret")?,
    );
    if let Some(catalog) = rendered.get("catalog") {
        render_catalog(
            &mut config,
            &mut sidecar,
            catalog.as_table().context("expected catalog table")?,
        )?;
    }
    if let Some(path) = log.as_ref() {
        config.insert("log.path".to_owned(), path_text(path)?.to_owned());
    }

    sidecar.insert(
        "novarocks.internal-communication.port".to_owned(),
        scalar(server, "grpc_port")?,
    );
    if let Some(control) = server.get("control_grpc_port") {
        sidecar.insert(
            "novarocks.internal-communication.control-port".to_owned(),
            scalar_value(control)?,
        );
    }
    let mode = scalar(transport, "mode")?;
    sidecar.insert(
        "novarocks.internal-communication.transport".to_owned(),
        if mode == "disabled" {
            "h2c".to_owned()
        } else {
            mode
        },
    );
    for name in [
        "certificate_chain_path",
        "private_key_path",
        "trust_roots_path",
    ] {
        if let Some(value) = transport.get(name) {
            sidecar.insert(
                format!(
                    "novarocks.internal-communication.tls.{}",
                    name.replace('_', "-")
                ),
                scalar_value(value)?,
            );
        }
    }
    for name in [
        "frontend_endpoint",
        "advertise_port",
        "advertise_control_port",
    ] {
        if let Some(value) = cluster.get(name) {
            sidecar.insert(
                format!(
                    "novarocks.internal-communication.{}",
                    name.replace('_', "-")
                ),
                scalar_value(value)?,
            );
        }
    }
    for key in [
        "heartbeat_interval_ms",
        "heartbeat_timeout_retries",
        "backend_announce_lease_ttl_ms",
        "backend_announce_interval_ms",
        "backend_announce_initial_backoff_ms",
        "backend_announce_max_backoff_ms",
    ] {
        if let Some(value) = cluster.get(key) {
            sidecar.insert(
                format!("novarocks.cluster.{}", key.replace('_', "-")),
                scalar_value(value)?,
            );
        }
    }
    for key in ["frontend_drain_timeout_ms", "frontend_cleanup_timeout_ms"] {
        if let Some(value) = server.get(key) {
            sidecar.insert(
                format!("novarocks.server.{}", key.replace('_', "-")),
                scalar_value(value)?,
            );
        }
    }
    if fe {
        let client = table(&rendered, "standalone_server")?;
        sidecar.insert(
            "novarocks.local-client.port".to_owned(),
            scalar(client, "trino_port")?,
        );
        for (name, key) in [
            ("user", "novarocks.local-client.user"),
            (
                "trino_default_time_zone",
                "novarocks.local-client.default-time-zone",
            ),
        ] {
            if let Some(value) = client.get(name) {
                sidecar.insert(key.to_owned(), scalar_value(value)?);
            }
        }
        for (name, key) in [
            ("trino_client_timeout_ms", "query.client.timeout"),
            ("trino_query_max_length", "query.max-length"),
            ("trino_query_max_run_time_ms", "query.max-run-time"),
            ("trino_max_recursion_depth", "max-recursion-depth"),
            ("trino_enable_dynamic_filtering", "enable-dynamic-filtering"),
        ] {
            if let Some(value) = client.get(name) {
                let spelling = scalar_value(value)?;
                let value = if name.ends_with("_ms") {
                    format!("{spelling}ms")
                } else {
                    spelling
                };
                config.insert(key.to_owned(), value);
            }
        }
    }
    if let Some(state) = state {
        insert_properties(&mut sidecar, "novarocks.state-store", &state)?;
    }
    if let Some(application) = rendered.get("application") {
        insert_properties(
            &mut sidecar,
            "novarocks.application",
            application
                .as_table()
                .context("expected application table")?,
        )?;
    }
    if let Some(runtime) = rendered.get("runtime") {
        let mut runtime = runtime
            .as_table()
            .context("expected runtime table")?
            .clone();
        if let Some(memory) = runtime.get_mut("memory").and_then(Value::as_table_mut) {
            if let Some(headroom) = memory.remove("headroom_bytes") {
                config.insert(
                    "memory.heap-headroom-per-node".to_owned(),
                    format!("{}B", scalar_value(&headroom)?),
                );
            }
            if let Some(node_limit) = memory.remove("trino_query_max_memory_per_node") {
                config.insert(
                    "query.max-memory-per-node".to_owned(),
                    scalar_value(&node_limit)?,
                );
            }
        }
        insert_properties(&mut sidecar, "novarocks.runtime", &runtime)?;
    }

    let instance = if fe {
        "fe".to_owned()
    } else {
        format!("be-{index}")
    };
    let data_dir = runtime_dir.join("data").join(&instance);
    fs::create_dir_all(&data_dir)?;
    let name = scalar(trust, "deployment_id")?;
    let bind = scalar(server, "host")?;
    let advertised = scalar(cluster, "advertise_host")?;
    let node = format!(
        "node.id={instance}\nnode.environment={name}\nnode.bind-ip={bind}\nnode.internal-address={advertised}\nnode.data-dir={}\n",
        launcher_property_value(path_text(&data_dir)?),
    );
    fs::write(
        directory.join("config.properties"),
        java_properties(&config),
    )?;
    fs::write(directory.join("node.properties"), node)?;
    fs::write(
        directory.join("novarocks.properties"),
        java_properties(&sidecar),
    )?;

    let levels = log_levels(&rendered)?;
    if !levels.is_empty() {
        fs::write(directory.join("log.properties"), java_properties(&levels))?;
    }

    Ok((directory, log))
}

fn logical_state_config(
    role: ClusterProcessRole,
    root: &toml::Table,
) -> Result<Option<toml::Table>> {
    if role == ClusterProcessRole::Be {
        return Ok(None);
    }
    let mut state = table(root, "state_store")?.clone();
    ensure!(
        state.remove("provider").as_ref().and_then(Value::as_str) == Some("sqlite"),
        "the FE harness requires its own local SQLite StateStore"
    );
    Ok(Some(state))
}

fn render_catalog(
    config: &mut BTreeMap<String, String>,
    sidecar: &mut BTreeMap<String, String>,
    catalog: &toml::Table,
) -> Result<()> {
    for (key, value) in catalog {
        match key.as_str() {
            "management" => {
                config.insert("catalog.management".to_owned(), scalar_value(value)?);
            }
            "store" => {
                config.insert("catalog.store".to_owned(), scalar_value(value)?);
            }
            "config_dir" => {
                let directory = scalar_value(value)?;
                ensure!(
                    directory == "catalog",
                    "role catalogs must be bound to their frozen role directory"
                );
                config.insert("catalog.config-dir".to_owned(), "etc/catalog".to_owned());
            }
            "skip_catalogs" => {
                let names = value.as_array().context("expected catalog skip list")?;
                let names = names
                    .iter()
                    .map(|value| value.as_str().context("catalog skip entry is not a string"))
                    .collect::<Result<Vec<_>>>()?;
                sidecar.insert(
                    "novarocks.catalog.skip-catalogs".to_owned(),
                    serde_json::to_string(&names)?,
                );
            }
            "disabled_catalogs" => {
                let names = value.as_array().context("expected disabled catalog list")?;
                let names = names
                    .iter()
                    .map(|value| {
                        value
                            .as_str()
                            .context("disabled catalog entry is not a string")
                    })
                    .collect::<Result<Vec<_>>>()?;
                config.insert("catalog.disabled-catalogs".to_owned(), names.join(","));
            }
            _ => bail!("unknown harness catalog setting {key}"),
        }
    }
    Ok(())
}

fn log_path(
    runtime: &Path,
    role: ClusterProcessRole,
    root: &toml::Table,
    profile: LaunchProfile,
) -> Result<Option<PathBuf>> {
    if let Some(value) = root
        .get("log")
        .and_then(Value::as_table)
        .and_then(|log| log.get("path"))
    {
        let configured = PathBuf::from(
            value
                .as_str()
                .context("harness log.path must be a string")?,
        );
        return Ok(Some(if configured.is_absolute() {
            configured
        } else {
            runtime.join(configured)
        }));
    }
    if let Some(directory) = root.get("sys_log_dir").and_then(Value::as_str) {
        return Ok(Some(runtime.join(directory).join("novarocks.INFO")));
    }
    Ok(
        (role == ClusterProcessRole::Fe && profile == LaunchProfile::FaultScenario)
            .then(|| runtime.join("fe-server-log/novarocks.INFO")),
    )
}

fn log_levels(root: &toml::Table) -> Result<BTreeMap<String, String>> {
    let Some(filter) = root.get("log_filter").or_else(|| root.get("log_level")) else {
        return Ok(BTreeMap::new());
    };
    let mut levels = BTreeMap::new();
    let filter = filter
        .as_str()
        .context("harness log filter must be a string")?;
    for directive in filter.split(',') {
        let (target, level) = directive.split_once('=').unwrap_or(("", directive));
        levels.insert(target.to_owned(), level.to_ascii_uppercase());
    }
    Ok(levels)
}

fn insert_properties(
    output: &mut BTreeMap<String, String>,
    prefix: &str,
    table: &toml::Table,
) -> Result<()> {
    for (key, value) in table {
        let name = format!("{prefix}.{}", key.replace('_', "-"));
        if let Some(table) = value.as_table() {
            insert_properties(output, &name, table)?;
        } else {
            output.insert(name, scalar_value(value)?);
        }
    }
    Ok(())
}

fn scalar_value(value: &Value) -> Result<String> {
    match value {
        Value::String(value) => Ok(value.to_owned()),
        Value::Integer(value) => Ok(value.to_string()),
        Value::Float(value) => Ok(value.to_string()),
        Value::Boolean(value) => Ok(value.to_string()),
        _ => bail!("expected one scalar harness setting"),
    }
}

fn path_text(path: &Path) -> Result<&str> {
    path.to_str().context("harness path must be UTF-8")
}

fn scalar(root: &toml::Table, name: &str) -> Result<String> {
    scalar_value(
        root.get(name)
            .with_context(|| format!("missing harness setting {name}"))?,
    )
}

fn table<'a>(root: &'a toml::Table, name: &str) -> Result<&'a toml::Table> {
    root.get(name)
        .and_then(Value::as_table)
        .with_context(|| format!("missing harness table {name}"))
}
