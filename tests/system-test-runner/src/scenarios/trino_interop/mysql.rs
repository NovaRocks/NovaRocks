// Licensed to the Apache Software Foundation (ASF) under one or more
// contributor license agreements. See the NOTICE file for additional
// information. Licensed under the Apache License, Version 2.0.

use crate::actors::trino_protocol::TrinoClient;
use crate::scenario::ScenarioContext;
use anyhow::{Context, Result, ensure};
use novarocks_cluster_harness::process_resources::{
    ProcessLaunchIdentity, recheck_process_launch_identity,
};
use serde::Serialize;
use serde_json::{Value, json};
use std::collections::BTreeSet;
use std::fs;
use std::io::ErrorKind;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::path::Path;
use std::time::Instant;

#[derive(Debug, PartialEq, Eq, PartialOrd, Ord, Serialize)]
struct Listener {
    address: SocketAddr,
    inode: u64,
}

pub(super) fn run<T>(
    context: &mut ScenarioContext,
    deadline: Instant,
    client: impl FnOnce() -> Result<T>,
) -> Result<T> {
    let root = context.scenario_root().join("mysql-listener-evidence");
    fs::create_dir(&root)?;
    let runtime = context.handle().runtime();
    let loopback = IpAddr::V4(Ipv4Addr::LOCALHOST);
    let expected = [
        ("sql", SocketAddr::new(loopback, runtime.fe_trino_port)),
        (
            "management",
            SocketAddr::new(loopback, runtime.fe_http_port),
        ),
    ];
    let original = context.process_launch_identities().0.clone();
    ensure!(
        context.process_ids().coordinator == original.pid,
        "managed coordinator PID differs from its frozen launch identity"
    );
    let actor = TrinoClient::new(
        context.trino_port(),
        context.sql_user(),
        deadline,
        &root.join("trino-http"),
    )?
    .with_session(&[("x-trino-source", "trc9-mysql-listener-positive-control")]);
    positive_control(&actor, &root.join("trino-before.json"))?;
    observe_coordinator(&original, &expected, &root.join("coordinator-before.json"))?;
    let action = client();
    let after = (|| {
        observe_coordinator(&original, &expected, &root.join("coordinator-after.json"))?;
        positive_control(&actor, &root.join("trino-after.json"))
    })();
    match (action, after) {
        (Ok(value), Ok(())) => {
            context.action("Verified original coordinator SQL and management listeners before and after the MySQL client action");
            Ok(value)
        }
        (Err(error), Ok(())) | (Ok(_), Err(error)) => Err(error),
        (Err(primary), Err(observation)) => Err(primary.context(format!(
            "post-client coordinator observation failed: {observation:#}"
        ))),
    }
}

fn positive_control(actor: &TrinoClient, evidence: &Path) -> Result<()> {
    let pages = actor
        .execute("SELECT 1 AS listener_probe")?
        .iter()
        .map(|page| page.assert_success())
        .collect::<Result<Vec<Value>>>()?;
    let rows = pages
        .iter()
        .filter_map(|page| page["data"].as_array())
        .flatten()
        .collect::<Vec<_>>();
    let terminal = pages
        .last()
        .context("Trino positive control omitted terminal response")?;
    ensure!(
        rows == [&json!([1])] && terminal["stats"]["state"] == "FINISHED",
        "Trino positive control did not finish and return one row containing 1"
    );
    fs::write(
        evidence,
        serde_json::to_vec_pretty(&json!({
            "endpoint": actor.base(),
            "query_id": terminal["id"],
            "pages": pages.len(),
            "state": terminal["stats"]["state"],
            "rows": rows,
        }))?,
    )?;
    Ok(())
}

fn observe_coordinator(
    original: &ProcessLaunchIdentity,
    expected: &[(&str, SocketAddr)],
    evidence: &Path,
) -> Result<()> {
    recheck_process_launch_identity(original)?;
    let proc = format!("/proc/{}", original.pid);
    let network = fs::read_link(format!("{proc}/ns/net"))?;
    ensure!(
        network == fs::read_link("/proc/self/ns/net")?,
        "original coordinator and Trino positive control are in different network namespaces"
    );
    let sockets = socket_inodes(Path::new(&proc).join("fd").as_path())?;
    let mut listeners = read_listeners(&fs::read_to_string(format!("{proc}/net/tcp"))?, &sockets)?;
    listeners.extend(read_listeners(
        &fs::read_to_string(format!("{proc}/net/tcp6"))?,
        &sockets,
    )?);
    listeners.sort_unstable();
    recheck_process_launch_identity(original)?;
    ensure!(
        network == fs::read_link(format!("{proc}/ns/net"))?,
        "original coordinator network namespace changed during LISTEN observation"
    );
    fs::write(
        evidence,
        serde_json::to_vec_pretty(&json!({
            "coordinator": original,
            "network_namespace": network,
            "declared_listeners": expected,
            "actual_listeners": listeners,
        }))?,
    )?;
    let addresses: BTreeSet<_> = listeners.iter().map(|listener| listener.address).collect();
    ensure!(
        listeners.len() == expected.len()
            && addresses == expected.iter().map(|(_, address)| *address).collect(),
        "original coordinator TCP LISTEN addresses differ from its SQL and management deployment: {listeners:?}"
    );
    Ok(())
}

fn socket_inodes(fds: &Path) -> Result<BTreeSet<u64>> {
    let mut inodes = BTreeSet::new();
    for entry in fs::read_dir(fds)? {
        let target = match fs::read_link(entry?.path()) {
            Ok(target) => target,
            // Unrelated transient file descriptors can close during observation.
            Err(error) if error.kind() == ErrorKind::NotFound => continue,
            Err(error) => return Err(error).context("read original coordinator file descriptor"),
        };
        let Some(inode) = target
            .to_str()
            .and_then(|target| target.strip_prefix("socket:["))
            .and_then(|target| target.strip_suffix(']'))
        else {
            continue;
        };
        inodes.insert(inode.parse().context("invalid coordinator socket inode")?);
    }
    Ok(inodes)
}

fn read_listeners(table: &str, sockets: &BTreeSet<u64>) -> Result<Vec<Listener>> {
    let mut listeners = Vec::new();
    for line in table.lines().skip(1) {
        let fields = line.split_whitespace().collect::<Vec<_>>();
        let Some(state) = fields.get(3) else {
            anyhow::bail!("incomplete original namespace TCP row");
        };
        if *state != "0A" {
            continue;
        }
        let inode = fields
            .get(9)
            .context("LISTEN row omitted its socket inode")?
            .parse()
            .context("invalid LISTEN socket inode")?;
        if sockets.contains(&inode) {
            listeners.push(Listener {
                address: proc_address(fields[1])?,
                inode,
            });
        }
    }
    Ok(listeners)
}

fn proc_address(value: &str) -> Result<SocketAddr> {
    let (address, port) = value
        .split_once(':')
        .context("LISTEN row omitted address or port")?;
    ensure!(
        matches!(address.len(), 8 | 32) && address.bytes().all(|byte| byte.is_ascii_hexdigit()),
        "invalid Linux LISTEN address {address}"
    );
    // /proc displays each u32 in native order, including all four IPv6 words.
    let mut bytes = [0; 16];
    let (words, _) = bytes.as_chunks_mut::<4>();
    for (index, out) in words.iter_mut().take(address.len() / 8).enumerate() {
        let word = u32::from_str_radix(&address[index * 8..(index + 1) * 8], 16)?;
        out.copy_from_slice(&word.to_ne_bytes());
    }
    let ip = if address.len() == 8 {
        IpAddr::V4(Ipv4Addr::new(bytes[0], bytes[1], bytes[2], bytes[3]))
    } else {
        IpAddr::V6(Ipv6Addr::from(bytes))
    };
    Ok(SocketAddr::new(ip, u16::from_str_radix(port, 16)?))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reads_only_owned_tcp_listeners_with_original_addresses() {
        let v4 = u32::from_ne_bytes([127, 0, 0, 1]);
        let v6 = u32::from_ne_bytes([0, 0, 0, 1]);
        let table = format!(
            "header\n0: {v4:08X}:4242 0 0A 0 0 0 0 0 11\n1: {v4:08X}:4243 0 01 0 0 0 0 0 22\n\
             2: {v4:08X}:4244 0 0A 0 0 0 0 0 33\n3: 000000000000000000000000{v6:08X}:4245 0 0A 0 0 0 0 0 44"
        );
        let listeners = read_listeners(&table, &BTreeSet::from([11, 22, 44])).unwrap();
        assert_eq!(
            listeners,
            vec![
                Listener {
                    address: "127.0.0.1:16962".parse().unwrap(),
                    inode: 11
                },
                Listener {
                    address: "[::1]:16965".parse().unwrap(),
                    inode: 44
                }
            ]
        );
    }
}
