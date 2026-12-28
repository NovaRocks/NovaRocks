// Licensed to the Apache Software Foundation (ASF) under one or more
// contributor license agreements. See the NOTICE file for additional
// information. Licensed under the Apache License, Version 2.0.

//! Operating system facts that tie an HTTP address to one exact role process.

use std::net::Ipv4Addr;
use std::path::PathBuf;

use anyhow::{Context, Result, ensure};

#[cfg(target_os = "linux")]
pub(super) fn executable(pid: u32) -> Result<PathBuf> {
    std::fs::read_link(format!("/proc/{pid}/exe"))
        .with_context(|| format!("read the executable of PID {pid}"))
}

#[cfg(target_os = "macos")]
pub(super) fn executable(pid: u32) -> Result<PathBuf> {
    use std::os::unix::ffi::OsStrExt;

    let mut bytes = [0u8; libc::PROC_PIDPATHINFO_MAXSIZE as usize];
    // SAFETY: the buffer is writable for the length passed with it.
    let length = unsafe {
        libc::proc_pidpath(
            i32::try_from(pid)?,
            bytes.as_mut_ptr().cast(),
            bytes.len() as u32,
        )
    };
    if length <= 0 {
        return Err(std::io::Error::last_os_error())
            .with_context(|| format!("read the executable of PID {pid}"));
    }
    Ok(std::ffi::OsStr::from_bytes(&bytes[..length as usize]).into())
}

/// Identify the one IPv4 socket on which `pid` listens at `bind:port`.
#[cfg(target_os = "linux")]
pub(super) fn listener(pid: u32, bind: Ipv4Addr, port: u16) -> Result<String> {
    use std::fs;

    let sockets = fs::read_dir(format!("/proc/{pid}/fd"))?
        .filter_map(|entry| fs::read_link(entry.ok()?.path()).ok())
        .filter_map(|target| target.to_str().map(ToOwned::to_owned))
        .collect::<std::collections::BTreeSet<_>>();
    let endpoint = format!("{:08X}:{port:04X}", u32::from_ne_bytes(bind.octets()));
    let table = fs::read_to_string(format!("/proc/{pid}/net/tcp"))?;
    let matches = table
        .lines()
        .skip(1)
        .filter_map(|row| {
            let fields: Vec<_> = row.split_ascii_whitespace().collect();
            (fields.get(1) == Some(&endpoint.as_str()) && fields.get(3) == Some(&"0A"))
                .then(|| fields.get(9).map(|inode| format!("socket:[{inode}]")))
                .flatten()
        })
        .filter(|socket| sockets.contains(socket))
        .collect();
    only_listener(matches, pid, bind, port)
}

#[cfg(target_os = "macos")]
pub(super) fn listener(pid: u32, bind: Ipv4Addr, port: u16) -> Result<String> {
    let output = std::process::Command::new("/usr/sbin/lsof")
        .args(["-nP", "-a", "-p", &pid.to_string()])
        .args([&format!("-i4TCP:{port}"), "-sTCP:LISTEN", "-Fn"])
        .output()
        .context("list the listeners of a role process")?;
    let matches = lsof_listeners(std::str::from_utf8(&output.stdout)?, bind, port);
    only_listener(matches, pid, bind, port)
}

/// Read `lsof -Fn` records: `f<descriptor>` followed by `n<address>`.
#[cfg(target_os = "macos")]
fn lsof_listeners(output: &str, bind: Ipv4Addr, port: u16) -> Vec<String> {
    let endpoint = if bind.is_unspecified() {
        format!("n*:{port}")
    } else {
        format!("n{bind}:{port}")
    };
    let mut descriptor = "";
    let mut matches = Vec::new();
    for line in output.lines() {
        if let Some(value) = line.strip_prefix('f') {
            descriptor = value;
        } else if line == endpoint {
            matches.push(format!("fd:{descriptor}"));
        }
    }
    matches
}

fn only_listener(mut matches: Vec<String>, pid: u32, bind: Ipv4Addr, port: u16) -> Result<String> {
    ensure!(
        matches.len() == 1,
        "PID {pid} did not own exactly one TCP listener on {bind}:{port}"
    );
    Ok(matches.remove(0))
}

#[cfg(test)]
mod tests {
    use std::net::{Ipv4Addr, TcpListener};

    use super::{executable, listener};

    #[test]
    fn a_listener_belongs_to_its_process_and_exact_address() {
        let pid = std::process::id();
        for (bind, other) in [
            (Ipv4Addr::LOCALHOST, Ipv4Addr::UNSPECIFIED),
            (Ipv4Addr::UNSPECIFIED, Ipv4Addr::LOCALHOST),
        ] {
            let socket = TcpListener::bind((bind, 0)).unwrap();
            let port = socket.local_addr().unwrap().port();
            assert!(!listener(pid, bind, port).unwrap().is_empty());
            assert!(listener(pid, other, port).is_err());
            assert!(listener(std::os::unix::process::parent_id(), bind, port).is_err());
            drop(socket);
            assert!(listener(pid, bind, port).is_err());
        }
    }

    #[test]
    fn a_process_reports_its_own_executable() {
        assert_eq!(
            executable(std::process::id())
                .unwrap()
                .canonicalize()
                .unwrap(),
            std::env::current_exe().unwrap().canonicalize().unwrap()
        );
    }
}
