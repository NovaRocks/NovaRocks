// Licensed to the Apache Software Foundation (ASF) under one or more
// contributor license agreements. See the NOTICE file for additional
// information. Licensed under the Apache License, Version 2.0.

//! Runs the official Trino probe against the four NovaRocks processes only.

use std::fs::{self, OpenOptions};
use std::net::Ipv4Addr;
use std::path::Path;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail, ensure};
use novarocks_cluster_harness::TestClusterOwner;
use novarocks_cluster_harness::process_resources::ProcessLaunchIdentity;
use novarocks_cluster_harness::reference_inputs::ReferenceInput;
use novarocks_cluster_harness::resource_registration::register;
use novarocks_test_functional_catalog::{InputKind, OwnedInput};
use novarocks_test_support::{CapturedCommandOutcome, ManagedCommand, capture_command_until};
use serde_json::json;

use super::{
    INSTANCES, Prepared, RoleDirectories, observed_versions, path_text, primary_ports,
    read_only_mount, save, split_http, verify_files, verify_info,
};
use crate::scenario::{
    Scenario, ScenarioContext, ScenarioDeclaration, ScenarioFeatures, ScenarioHost,
    ScenarioLaunchConfig,
};

mod edge;

const TRINO_HEALTH_CHECK: &str = "/usr/lib/trino/bin/health-check";
// trinodb/trino e2d50bb733e193607c44be84ad80ce2430ba1d01, core/docker/bin/health-check.
const TRINO_HEALTH_SHA256: &str =
    "537918f6a5e7cee2d37feb707d67bde83a8467b5058a13e16de4de65d27b9e1e";
const RUN_LABEL: &str = "org.novarocks.test.role-health";

const LOCALHOST_PROBE: &str = r#"
set -eu
readlink /proc/self/ns/net
sha256sum "$1" /etc/trino/config.properties
printf '\036before\n'
curl --noproxy '*' --silent --show-error --include --max-time 3 "http://localhost:$2/v1/info"
status=0
"$1" || status=$?
printf '\036health-exit\n%s\n' "$status"
if (( status != 0 )); then exit "$status"; fi
printf '\036after\n'
exec curl --noproxy '*' --silent --show-error --include --max-time 3 "http://localhost:$2/v1/info"
"#;

const EXTERNAL_PROBE: &str = r#"
set -eu
readlink /proc/self/ns/net
probe() {
    printf '\036%s\n' "$1"
    shift
    curl --noproxy '*' --silent --show-error --include --max-time 3 "$@"
}
probe info "$1/v1/info"
probe info-head --request HEAD --ignore-content-length --header 'Connection: close' "$1/v1/info"
probe metrics-anonymous --output /dev/null --dump-header - "$1/metrics"
probe metrics-user --output /dev/null --dump-header - --header 'X-Trino-User: observer' "$1/metrics"
"#;

#[derive(Default)]
pub(in crate::scenarios) struct RoleHealthTrino484(RoleDirectories);

impl Scenario for RoleHealthTrino484 {
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures::primary("role.health")
    }

    fn name(&self) -> &'static str {
        "deployment/role-health-trino-484"
    }

    fn is_explicit_stage(&self) -> bool {
        true
    }

    fn declaration(&self) -> ScenarioDeclaration {
        let mut declaration = super::role_declaration(ScenarioDeclaration::member(file!()))
            .with_host(ScenarioHost::LINUX)
            .with_references(&[ReferenceInput::TrinoImage]);
        declaration.owned_inputs.extend([
            OwnedInput {
                path: "tests/system-test-runner/src/scenarios/role_directories.rs".into(),
                kind: InputKind::Container,
            },
            OwnedInput {
                path: "tests/system-test-runner/src/scenarios/role_directories/health/edge.rs"
                    .into(),
                kind: InputKind::Member,
            },
        ]);
        declaration
    }

    fn check_static_run_inputs(&self, _: usize) -> Result<()> {
        let roles = super::read_role_publication()
            .context("published role directories and read-only mounts")?
            .roles;
        for directory in std::iter::once(&roles.coordinator).chain(&roles.backends) {
            ensure!(
                read_only_mount(directory)?,
                "role health requires read-only coordinator and worker role directories"
            );
        }
        Ok(())
    }

    fn launch_config_until(&self, root: &Path, deadline: Instant) -> Result<ScenarioLaunchConfig> {
        if !cfg!(target_os = "linux") {
            bail!(
                "Trino localhost health checks require Linux process and network namespace evidence"
            );
        }
        self.0.launch_config_until(root, deadline)
    }

    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        let slot = self
            .0
            .prepared
            .lock()
            .map_err(|_| anyhow::anyhow!("role health scenario lock poisoned"))?;
        let prepared = slot
            .as_ref()
            .context("missing prepared role health publication")?;
        let declared = context
            .reference()
            .trino_image
            .as_ref()
            .context("missing pinned Trino image")?;
        let image_observation = docker(
            prepared,
            &prepared.root,
            "declared-reference-image",
            &[
                "image",
                "inspect",
                "--format",
                "{{.Id}}",
                declared.bound_id()?,
            ],
            false,
        )?;
        let image = check_command(&image_observation, "resolve the actual reference image")?
            .trim()
            .to_owned();
        ensure!(
            super::valid_image_id(&image) && declared.bound_id()? == image,
            "reference image ID does not match the supplied binding",
        );
        let versions = observed_versions(context)?;
        let roles = context.recheck_live_process_launch_identities()?;
        ensure!(roles.len() == INSTANCES.len(), "health requires 1FE+3BE");
        let binary = context.primary_binary().canonicalize()?;

        for ((instance, role), port) in INSTANCES
            .into_iter()
            .zip(roles.iter())
            .zip(primary_ports(&prepared.deployment.runtime))
        {
            let live = role.ready.as_ref().context("missing live role identity")?;
            let relative = Path::new("roles").join(instance);
            let config_path = relative.join("config.properties");
            let config_sha = prepared
                .original_files
                .get(path_text(&config_path)?)
                .context("no config.properties identity in the fixed publication")?;
            let executable = fs::read_link(format!("/proc/{}/exe", role.pid))?;
            let network = fs::read_link(format!("/proc/{}/ns/net", role.pid))?;
            ensure!(
                executable == binary
                    && live.http_port == Some(port)
                    && live.etc_dir == prepared.nova_role_mount.join(&relative)
                    && live.installation_node_id == prepared.installation_ids[instance]
                    && live.environment == prepared.deployment.environment
                    && read_only_mount(&live.etc_dir)?,
                "{instance} diverged from its exact executable, endpoint or read-only role publication"
            );
            let inode = listener_inode(role.pid, Ipv4Addr::UNSPECIFIED, port)?;
            let mount = format!(
                "type=bind,src={},dst=/etc/trino,readonly",
                path_text(&live.etc_dir)?,
            );
            let port_arg = port.to_string();
            let local = run_probe(
                prepared,
                instance,
                "host",
                Some(mount.as_str()),
                &image,
                &[LOCALHOST_PROBE, "health", TRINO_HEALTH_CHECK, &port_arg],
            )?;
            let (identity, responses) = split_probe_sections(&local);
            let lines: Vec<_> = identity.lines().collect();
            ensure!(
                lines.len() == 3
                    && lines[0] == path_text(&network)?
                    && lines[1].split_ascii_whitespace().next() == Some(TRINO_HEALTH_SHA256)
                    && lines[2].split_ascii_whitespace().next() == Some(config_sha.as_str()),
                "{instance} official probe used a different network namespace, script or config"
            );
            let script_exit = responses
                .get("health-exit")
                .context("missing original Trino script exit")?
                .trim()
                .parse::<i32>()?;
            ensure!(
                script_exit == 0,
                "{instance} Trino script exited with {script_exit}"
            );
            let before = verify_info(
                prepared,
                &versions,
                instance,
                split_http(
                    responses
                        .get("before")
                        .context("missing pre-script HTTP probe")?,
                    200,
                )?
                .1,
            )?;
            let after = verify_info(
                prepared,
                &versions,
                instance,
                split_http(
                    responses
                        .get("after")
                        .context("missing post-script HTTP probe")?,
                    200,
                )?
                .1,
            )?;
            ensure!(
                after >= before,
                "{instance} uptime went backwards across the script"
            );

            let base = format!("http://{}:{port}", prepared.deployment.advertise_host);
            let external = run_probe(
                prepared,
                instance,
                "bridge",
                None,
                &image,
                &[EXTERNAL_PROBE, "external", &base],
            )?;
            let (external_network, responses) = split_probe_sections(&external);
            ensure!(
                external_network.trim().starts_with("net:[")
                    && external_network.trim() != path_text(&network)?,
                "{instance} externally addressed requests used the server network namespace"
            );
            let body = split_http(responses.get("info").context("missing external info")?, 200)?.1;
            let external_uptime = verify_info(prepared, &versions, instance, body)?;
            let (_, head_body) = split_http(
                responses
                    .get("info-head")
                    .context("missing external info HEAD")?,
                200,
            )?;
            ensure!(
                external_uptime >= after && head_body.is_empty(),
                "{instance} external info disagreed with localhost uptime or sent a HEAD body"
            );
            split_http(
                responses
                    .get("metrics-anonymous")
                    .context("missing anonymous metrics response")?,
                401,
            )?;
            split_http(
                responses
                    .get("metrics-user")
                    .context("missing authenticated metrics response")?,
                200,
            )?;
            save(
                &prepared.root,
                &format!("health-{instance}.json"),
                &json!({
                    "launch": role,
                    "image_id": image,
                    "health_script": TRINO_HEALTH_CHECK,
                    "health_script_sha256": TRINO_HEALTH_SHA256,
                    "health_script_exit": script_exit,
                    "config_properties_sha256": config_sha,
                    "executable": executable,
                    "localhost_endpoint": format!("http://localhost:{port}/v1/info"),
                    "listener_socket_inode": inode,
                    "server_network_namespace": network,
                    "off_node_network_namespace": external_network.trim(),
                    "node_version": versions[instance],
                    "external_endpoint": base,
                }),
            )?;
        }
        ensure!(
            context.recheck_live_process_launch_identities()? == roles,
            "role identity changed while the Trino scripts were probing the cluster"
        );
        verify_files(&prepared.nova_role_mount, &prepared.original_files)?;
        context.action(
            "Observed the official Trino 484 script exit successfully for each of the four exact NovaRocks role processes",
        );
        verify_restart(prepared, context, &image, &versions, &roles[1])?;
        context.shutdown()?;
        context.action("Observed the original and replacement NovaRocks role processes exit");
        edge::verify(prepared, &binary, &image, &versions[INSTANCES[1]])?;
        context.action("Verified the published port of a non-loopback BE and its disabled HTTP self-reporting policy");
        Ok(())
    }
}

fn verify_restart(
    prepared: &Prepared,
    context: &mut ScenarioContext,
    image: &str,
    versions: &std::collections::BTreeMap<&str, String>,
    prior: &ProcessLaunchIdentity,
) -> Result<()> {
    let previous_process_id = context.handle().worker_process_id(0)?;
    let original_start = Instant::now();
    let deadline = context.deadline();
    context.handle().restart_be_until(0, deadline)?;
    let replacement_process_id = context.handle().worker_process_id(0)?;
    let current = context.recheck_live_process_launch_identities()?;
    let replacement = current
        .get(1)
        .context("missing replacement BE launch identity")?;
    let live = replacement
        .ready
        .as_ref()
        .context("missing replacement BE ready identity")?;
    let expected_id = &prepared.installation_ids[INSTANCES[1]];
    let port = prepared.deployment.runtime.be[0].http;
    ensure!(
        replacement_process_id != previous_process_id
            && (replacement.pid, &replacement.process_start_token)
                != (prior.pid, &prior.process_start_token)
            && live.installation_node_id == *expected_id
            && live.http_port == Some(port)
            && live.etc_dir == prepared.deployment.backends[0],
        "the replacement BE did not keep its installation identity and publish a new process"
    );
    let inode = listener_inode(replacement.pid, Ipv4Addr::UNSPECIFIED, port)?;
    let base = format!("http://{}:{port}", prepared.deployment.advertise_host);
    let output = run_probe(
        prepared,
        "b0r",
        "bridge",
        None,
        image,
        &[EXTERNAL_PROBE, "restart", &base],
    )?;
    let elapsed = original_start.elapsed().as_millis();
    let (_, responses) = split_probe_sections(&output);
    let (_, body) = split_http(
        responses.get("info").context("replacement BE HTTP info")?,
        200,
    )?;
    let uptime = verify_info(prepared, versions, INSTANCES[1], body)?;
    ensure!(
        uptime <= elapsed,
        "replacement uptime {uptime}ms started before the observed replacement operation ({elapsed}ms)"
    );
    save(
        &prepared.root,
        "be0-restart-health.json",
        &json!({
            "prior": prior,
            "prior_native_id": previous_process_id.to_string(),
            "replacement": replacement,
            "replacement_native_id": replacement_process_id.to_string(),
            "listener_socket_inode": inode,
            "uptime_ms": uptime,
            "max_elapsed_ms_from_restart": elapsed,
        }),
    )
}

fn listener_inode(pid: u32, bind: Ipv4Addr, port: u16) -> Result<u64> {
    let sockets = fs::read_dir(format!("/proc/{pid}/fd"))?
        .filter_map(|entry| fs::read_link(entry.ok()?.path()).ok())
        .filter_map(|target| {
            target
                .to_str()?
                .strip_prefix("socket:[")?
                .strip_suffix(']')?
                .parse::<u64>()
                .ok()
        })
        .collect::<std::collections::BTreeSet<_>>();
    let endpoint = format!("{:08X}:{port:04X}", u32::from_ne_bytes(bind.octets()));
    let table = fs::read_to_string(format!("/proc/{pid}/net/tcp"))?;
    let matches: Vec<_> = table
        .lines()
        .skip(1)
        .filter_map(|row| {
            let fields: Vec<_> = row.split_ascii_whitespace().collect();
            if fields.get(1) == Some(&endpoint.as_str()) && fields.get(3) == Some(&"0A") {
                fields.get(9)?.parse::<u64>().ok()
            } else {
                None
            }
        })
        .filter(|inode| sockets.contains(inode))
        .collect();
    ensure!(
        matches.len() == 1,
        "PID {pid} did not own exactly one TCP listener on {bind}:{port}"
    );
    Ok(matches[0])
}

fn split_probe_sections(output: &str) -> (&str, std::collections::BTreeMap<&str, &str>) {
    let mut sections = output.split('\u{1e}');
    let identity = sections.next().unwrap_or_default();
    (
        identity,
        sections
            .filter_map(|section| section.split_once('\n'))
            .collect(),
    )
}

fn run_probe(
    prepared: &Prepared,
    instance: &str,
    network: &str,
    mount: Option<&str>,
    image: &str,
    probe: &[&str],
) -> Result<String> {
    let purpose = format!("{instance}{network}");
    let network_suffix = match network {
        "host" => "h",
        "bridge" => "b",
        _ => bail!("unexpected Trino probe network {network}"),
    };
    let name = format!("{}_{}{}", prepared.scope, instance, network_suffix).replace('_', "-");
    let label = format!("{RUN_LABEL}={name}");
    let root = prepared.root.join(&purpose);
    fs::create_dir(&root)?;
    let mut registration = register(
        &prepared.root,
        "role-health",
        &purpose,
        "Exact named and labelled Trino image probe container",
    )?;
    let mut created_id = None;
    let outcome = (|| -> Result<String> {
        let mut args = vec![
            "container",
            "create",
            "--pull",
            "never",
            "--name",
            &name,
            "--label",
            &label,
            "--network",
            network,
            "--no-healthcheck",
            "--env",
            "NO_PROXY=localhost,127.0.0.1,::1",
            "--env",
            "no_proxy=localhost,127.0.0.1,::1",
        ];
        if let Some(mount) = mount {
            args.extend(["--mount", mount]);
        }
        args.extend(["--entrypoint", "/bin/bash", image, "-c"]);
        args.extend_from_slice(probe);
        let created = docker(prepared, &root, "create", &args, false)?;
        let identity = check_command(&created, "create probe container")?.trim();
        ensure!(
            valid_container_id(identity),
            "Docker did not return a full probe identity"
        );
        let identity = created_id.insert(identity.to_owned()).as_str();
        let ran = docker(
            prepared,
            &root,
            "start",
            &["start", "--attach", identity],
            false,
        )?;
        let state = docker(
            prepared,
            &root,
            "state",
            &[
                "container",
                "inspect",
                "--format",
                "{{.Image}}|{{.HostConfig.NetworkMode}}|{{.State.Status}}|{{.State.ExitCode}}",
                identity,
            ],
            true,
        )?;
        ensure!(
            check_command(&state, "inspect exited probe container")?.trim()
                == format!("{image}|{network}|exited|0"),
            "Trino probe did not actually exit successfully in the declared image and namespace"
        );
        check_command(&ran, "run original probe").map(ToOwned::to_owned)
    })();

    let cleanup = cleanup_probe(prepared, &root, &name, &label, created_id.as_deref());
    let settlement = registration.settle(&cleanup);
    match (outcome, cleanup, settlement) {
        (Ok(output), Ok(()), Ok(())) => Ok(output),
        (Err(error), Ok(()), Ok(())) => Err(error),
        (outcome, cleanup, settlement) => bail!(
            "role health probe {name} failed or did not settle: probe={:?}, cleanup={cleanup:?}, settlement={settlement:?}",
            outcome.err(),
        ),
    }
}

fn valid_container_id(value: &str) -> bool {
    value.len() == 64 && value.bytes().all(|b| b.is_ascii_hexdigit())
}

fn cleanup_probe(
    prepared: &Prepared,
    root: &Path,
    name: &str,
    label: &str,
    created_id: Option<&str>,
) -> Result<()> {
    let name_filter = format!("name=^/{name}$");
    let label_filter = format!("label={label}");
    let find = |operation| {
        docker(
            prepared,
            root,
            operation,
            &[
                "container",
                "ls",
                "--all",
                "--no-trunc",
                "--filter",
                &name_filter,
                "--filter",
                &label_filter,
                "--format",
                "{{.ID}}",
            ],
            true,
        )
    };
    let found = find("discover-cleanup")?;
    let found = check_command(&found, "find owned probe container")?.trim();
    if !found.is_empty() {
        ensure!(
            valid_container_id(found) && created_id.is_none_or(|id| id == found),
            "refusing to remove a different probe container"
        );
        let removed = docker(
            prepared,
            root,
            "remove",
            &["container", "rm", "-f", found],
            true,
        )?;
        check_command(&removed, "remove exact probe container")?;
    }
    let after = find("verify-cleanup")?;
    ensure!(
        check_command(&after, "verify probe cleanup")?
            .trim()
            .is_empty(),
        "the exact probe container still exists after cleanup"
    );
    Ok(())
}

fn docker(
    prepared: &Prepared,
    root: &Path,
    operation: &str,
    args: &[&str],
    cleanup: bool,
) -> Result<CapturedCommandOutcome> {
    let directory = root.join(operation);
    fs::create_dir(&directory)?;
    save(&directory, "command.json", &args)?;
    let new_log = |name: &str| {
        OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .open(directory.join(name))
    };
    let mut command = ManagedCommand::new("docker");
    command.args(args);
    let deadline = if cleanup {
        Instant::now() + Duration::from_secs(30)
    } else {
        let complete = prepared.deadline + Duration::from_secs(20);
        command.terminate_at(prepared.deadline, complete);
        complete
    };
    command.observe_group_exit_until(deadline);
    let output = capture_command_until(
        command,
        new_log("stdout.log")?,
        new_log("stderr.log")?,
        deadline,
    )?;
    save(
        &directory,
        "exit.json",
        &json!({
            "exit": output.output.status.code(),
            "timed_out": output.timed_out,
            "group_exit_observed": output.group_exit_observed(),
            "failures": output.failures,
        }),
    )?;
    Ok(output)
}

fn check_command<'a>(captured: &'a CapturedCommandOutcome, label: &str) -> Result<&'a str> {
    ensure!(
        captured.group_exit_observed()
            && !captured.timed_out
            && captured.failures.is_empty()
            && captured.output.status.success(),
        "{label} failed, status {}; retained command evidence: {}",
        captured.output.status,
        captured.diagnostic_root().display(),
    );
    Ok(std::str::from_utf8(&captured.output.stdout)?)
}
