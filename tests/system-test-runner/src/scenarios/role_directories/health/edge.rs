// Licensed to the Apache Software Foundation (ASF) under one or more
// contributor license agreements. See the NOTICE file for additional
// information. Licensed under the Apache License, Version 2.0.

use std::collections::BTreeMap;
use std::fs;
use std::io::{BufRead, BufReader};
use std::net::{Ipv4Addr, TcpStream};
use std::path::Path;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, ensure};
use novarocks_cluster_harness::build_novarocks_command;
use novarocks_cluster_harness::resource_registration::register;
use novarocks_failpoint::observation_marker::READY;
use novarocks_test_support::{ManagedProcess, ReadyMarker, ReservedTcpPort};
use serde_json::json;
use sha2::{Digest, Sha256};

use crate::scenarios::role_directories::verify_info_fields;

use super::{
    Prepared, listener_inode, path_text, run_probe, save, split_http, split_probe_sections,
};

const EDGE_PROBE: &str = r#"
set -eu
readlink /proc/self/ns/net
probe() {
    printf '\036%s\n' "$1"
    shift
    curl --noproxy '*' --silent --show-error --include --max-time 3 "$@"
}
probe info "$1/v1/info"
probe info-head --request HEAD --ignore-content-length --header 'Connection: close' "$1/v1/info"
probe info-again "$1/v1/info"
for method in GET HEAD; do
    head=()
    if [[ "$method" == HEAD ]]; then head=(--ignore-content-length --header 'Connection: close'); fi
    for format in default legacy json; do
        args=()
        url="$1/metrics"
        if [[ "$format" == legacy ]]; then args=(--header 'Accept: text/plain; version=0.0.4'); fi
        if [[ "$format" == json ]]; then url+='?type=json'; fi
        probe "$method-$format" --request "$method" "${head[@]}" "${args[@]}" --header 'X-Trino-User: observer' "$url"
    done
done
"#;

pub(super) fn verify(prepared: &Prepared, binary: &Path, image: &str, version: &str) -> Result<()> {
    crate::scenario::check_scenario_deadline(prepared.deadline)?;
    let root = prepared.root.join("bind-edge");
    let etc = root.join("etc");
    let data = root.join("data");
    fs::create_dir(&root)?;
    fs::create_dir(&etc)?;
    fs::create_dir(&data)?;

    let data_port = ReservedTcpPort::new()?;
    let control_port = ReservedTcpPort::new()?;
    let inactive_coordinator = ReservedTcpPort::new()?;
    let bind: Ipv4Addr = prepared.deployment.advertise_host.parse()?;
    let source = prepared.nova_role_mount.join("roles/worker0");
    let copied = copy_role_files(
        prepared,
        &source,
        &etc,
        &[
            (
                "config.properties",
                &[
                    ("http-server.http.port", Some("0")),
                    (
                        "discovery.uri",
                        Some(&format!("http://127.0.0.1:{}", inactive_coordinator.port())),
                    ),
                    (
                        "http-server.authentication.allow-insecure-over-http",
                        Some("false"),
                    ),
                ],
            ),
            (
                "node.properties",
                &[
                    ("node.id", None),
                    ("node.bind-ip", Some(&bind.to_string())),
                    ("node.data-dir", Some(path_text(&data)?)),
                ],
            ),
            (
                "novarocks.properties",
                &[
                    (
                        "novarocks.internal-communication.port",
                        Some(&data_port.port().to_string()),
                    ),
                    (
                        "novarocks.internal-communication.control-port",
                        Some(&control_port.port().to_string()),
                    ),
                ],
            ),
        ],
    )?;
    save(&root, "role-files.json", &copied)?;
    save(
        &root,
        "launch-inputs.json",
        &json!({
            "role": "worker",
            "binary": binary,
            "role_directory": etc,
            "http_configured_port": 0,
            "http_bind_ip": bind.to_string(),
            "allow_insecure_over_http": false,
            "node_id": null,
            "native_data_port": data_port.port(),
            "native_control_port": control_port.port(),
        }),
    )?;

    let mut registration = register(
        &prepared.root,
        "role-health",
        "bindedge",
        "Original BE process for dynamic port and restricted HTTP policy",
    )?;
    let mut command = build_novarocks_command(binary, &etc);
    command
        .env("NOVA_TRINO_NODE_ADDRESS", bind.to_string())
        .current_dir(&root)
        .terminate_at(
            prepared.deadline,
            prepared.deadline + Duration::from_secs(20),
        );
    data_port.release();
    control_port.release();
    let mut process = ManagedProcess::spawn(
        "cfg-3f restricted BE".to_owned(),
        command,
        ReadyMarker::StdoutContains(READY.to_owned()),
        prepared.deadline.saturating_duration_since(Instant::now()),
        root.join("be.log"),
    )?;

    let attempts = verify_live(prepared, &root, binary, image, version, bind, &process);
    // Keep the unused appointment reserved until the probe BE has actually exited.
    let cleanup = (|| -> Result<()> {
        process.request_termination()?;
        let status =
            process.wait_for_successful_exit_until(Instant::now() + Duration::from_secs(20))?;
        ensure!(
            process.cleanup_settled(),
            "the original BE exit was not observed"
        );
        save(
            &root,
            "be-exit.json",
            &json!({"pid": process.pid(), "exit": status.code()}),
        )
    })();
    let settlement = registration.settle(&cleanup);
    match (attempts, cleanup, settlement) {
        (attempts, Ok(()), Ok(())) => attempts,
        (attempts, cleanup, settlement) => anyhow::bail!(
            "restricted BE probe did not settle: probe={attempts:?}, cleanup={cleanup:?}, settlement={settlement:?}"
        ),
    }
}

fn verify_live(
    prepared: &Prepared,
    root: &Path,
    binary: &Path,
    image: &str,
    version: &str,
    bind: Ipv4Addr,
    process: &ManagedProcess,
) -> Result<()> {
    let pid = process.pid();
    let ready =
        process
            .stdout_log_source()
            .with_bounded_snapshot_reader(1024 * 1024, |reader, _| {
                for line in BufReader::new(reader).lines() {
                    let line = line?;
                    if line.starts_with(&format!("{READY} role=worker ")) {
                        return Ok(line);
                    }
                }
                anyhow::bail!("restricted BE published no bound HTTP address")
            })?;
    let fields: BTreeMap<_, _> = ready
        .split_ascii_whitespace()
        .filter_map(|field| field.split_once('='))
        .collect();
    let port = fields
        .get("http_port")
        .context("BE READY HTTP port")?
        .parse::<u16>()?;
    let node_id = *fields.get("node_id").context("BE READY node ID")?;
    let network = fs::read_link(format!("/proc/{pid}/ns/net"))?;
    let executable = fs::read_link(format!("/proc/{pid}/exe"))?;
    ensure!(
        port != 0
            && fields.get("pid").context("BE READY PID")?.parse::<u32>()? == pid
            && executable == binary
            && !node_id.is_empty()
            && !prepared.installation_ids.values().any(|id| id == node_id),
        "restricted BE did not publish its own generated identity, binary, and actual port"
    );
    let inode = listener_inode(pid, bind, port)?;
    let loopback = match TcpStream::connect((Ipv4Addr::LOCALHOST, port)) {
        Ok(_) => {
            anyhow::bail!("the restricted BE's published HTTP port unexpectedly accepted loopback")
        }
        Err(error) => error,
    };
    ensure!(
        loopback.kind() == std::io::ErrorKind::ConnectionRefused,
        "local probe failed without establishing non-loopback bind: {loopback}",
    );
    let base = format!("http://{bind}:{port}");
    let body = run_probe(
        prepared,
        "edge",
        "bridge",
        None,
        image,
        &[EDGE_PROBE, "edge", &base],
    )?;
    let (external_network, responses) = split_probe_sections(&body);
    ensure!(
        external_network.trim().starts_with("net:[")
            && external_network.trim() != path_text(&network)?,
        "restricted BE probe shared the host's network namespace"
    );

    let public = split_http(
        responses
            .get("info")
            .context("anonymous restricted-BE info")?,
        200,
    )?;
    let initial_uptime = verify_info_fields(
        public.1,
        node_id,
        version,
        &prepared.deployment.environment,
        false,
    )?;
    let head = split_http(
        responses
            .get("info-head")
            .context("anonymous restricted-BE info HEAD")?,
        200,
    )?;
    ensure!(
        head.1.is_empty(),
        "restricted BE accepted HEAD but sent a body"
    );
    let repeated = split_http(
        responses
            .get("info-again")
            .context("repeated anonymous restricted-BE info")?,
        200,
    )?;
    let repeated_uptime = verify_info_fields(
        repeated.1,
        node_id,
        version,
        &prepared.deployment.environment,
        false,
    )?;
    ensure!(
        repeated_uptime >= initial_uptime,
        "restricted BE uptime went backwards"
    );
    for method in ["GET", "HEAD"] {
        for format in ["default", "legacy", "json"] {
            let name = format!("{method}-{format}");
            let (_, body) = split_http(
                responses
                    .get(name.as_str())
                    .with_context(|| format!("missing restricted BE {name} response"))?,
                403,
            )?;
            if method == "HEAD" {
                ensure!(body.is_empty(), "restricted BE sent a metrics HEAD body");
            }
        }
    }
    ensure!(
        process.is_running()?,
        "original restricted BE exited while observing its HTTP policy"
    );
    save(
        root,
        "bound-probe.json",
        &json!({
            "ready": ready,
            "pid": pid,
            "executable": executable,
            "installation_id": node_id,
            "actual_http_port": port,
            "listener_socket_inode": inode,
            "role_network_namespace": network,
            "client_network_namespace": external_network.trim(),
            "loopback_error_kind": format!("{:?}", loopback.kind()),
        }),
    )
}

type PropertyEdits<'a> = &'a [(&'a str, Option<&'a str>)];

fn copy_role_files(
    prepared: &Prepared,
    source: &Path,
    destination: &Path,
    edits: &[(&str, PropertyEdits<'_>)],
) -> Result<BTreeMap<String, String>> {
    let mut fingerprints = BTreeMap::new();
    for (path, sha) in &prepared.original_files {
        let Ok(relative) = Path::new(path).strip_prefix("roles/worker0") else {
            continue;
        };
        let mut bytes = fs::read(source.join(relative))?;
        ensure!(
            format!("{:x}", Sha256::digest(&bytes)) == *sha,
            "clone source {path} differs from the frozen publication"
        );
        if let Some((_, changes)) = edits.iter().find(|(name, _)| Path::new(name) == relative) {
            let original = std::str::from_utf8(&bytes)?;
            let mut updated = String::new();
            for line in original.lines() {
                if !line
                    .split_once('=')
                    .is_some_and(|(key, _)| changes.iter().any(|(name, _)| key.trim() == *name))
                {
                    updated.push_str(line);
                    updated.push('\n');
                }
            }
            for (name, value) in *changes {
                if let Some(value) = value {
                    updated.push_str(&format!("{name}={value}\n"));
                }
            }
            bytes = updated.into_bytes();
        }
        let target = destination.join(relative);
        fs::create_dir_all(target.parent().context("restricted BE config parent")?)?;
        fs::write(target, &bytes)?;
        fingerprints.insert(
            path_text(relative)?.to_owned(),
            format!("{:x}", Sha256::digest(bytes)),
        );
    }
    ensure!(
        edits
            .iter()
            .all(|(file, _)| fingerprints.contains_key(*file)),
        "role publication omitted a required input file"
    );
    Ok(fingerprints)
}
