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

mod process_identity;

use std::ffi::OsString;
use std::fs::{self, File, OpenOptions};
use std::io::{self, BufRead, BufReader, Read, Write};
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
use std::os::unix::fs::OpenOptionsExt;
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::Duration;

use anyhow::{Context, Result, bail, ensure};

use crate::deployment_config::process_data_dir;
use crate::launch::{self, LaunchAction, LaunchArgs, LaunchLocation, ResolvedServerLaunch};

use process_identity::Identity;

pub(crate) const BACKGROUND_ENTRY: &str = "__launcher-background";

pub(crate) fn dispatch(
    args: LaunchArgs,
    original: &[String],
    background: bool,
    run: impl FnOnce(ResolvedServerLaunch) -> Result<()>,
) -> Result<i32> {
    let location = LaunchLocation::observe()?;
    log_action(&args, &location);
    match args.action {
        LaunchAction::Stop | LaunchAction::Kill | LaunchAction::Status if !background => {
            let pid_file = control_pid_file(&args, &location)?;
            let instance = Instance::new(pid_file);
            match args.action {
                LaunchAction::Status => instance.status(),
                LaunchAction::Stop => {
                    instance.stop(libc::SIGTERM)?;
                    Ok(0)
                }
                LaunchAction::Kill => Ok(i32::from(!instance.stop(libc::SIGKILL)?)),
                _ => unreachable!(),
            }
        }
        LaunchAction::Start | LaunchAction::Restart if !background => {
            start_background(original)?;
            Ok(0)
        }
        LaunchAction::Run
        | LaunchAction::Start
        | LaunchAction::Restart
        | LaunchAction::AllInOne => {
            let mut observations = launch::role_observations(&args, &location);
            let action = args.action;
            let options = InstanceOptions::new(&args, &location);
            ensure!(
                background == matches!(action, LaunchAction::Start | LaunchAction::Restart),
                "Invalid background launcher action"
            );
            if action == LaunchAction::Restart {
                let path = if args.pid_file.is_some() || args.data_dir.is_some() {
                    control_pid_file(&args, &location)?
                } else {
                    let data = observations[0].observe_restart_data_dir(&location)?;
                    default_pid_file(&data)
                };
                Instance::new(path).stop(libc::SIGTERM)?;
            }
            let resolved = launch::prepare_launch(args, &location, &mut observations)?;
            let role = match &resolved {
                ResolvedServerLaunch::Fe(role) | ResolvedServerLaunch::Be(role) => role,
                ResolvedServerLaunch::AllInOne { .. } => {
                    run(resolved)?;
                    return Ok(0);
                }
            };
            let instance = Instance::new(options.pid_file(&role.data_dir));
            let claim = instance.claim()?;
            if background {
                redirect_background(&options, &role.data_dir, &claim.identity)?;
            }
            let result = run(resolved);
            let cleanup = instance.retire(&claim.identity);
            claim.finished(result, cleanup)?;
            Ok(0)
        }
        _ => bail!("Invalid background launcher action"),
    }
}

pub(crate) fn log_action(args: &LaunchArgs, location: &LaunchLocation) {
    if !args.verbose {
        return;
    }
    let display = |path: &Path| location.cwd.join(path).display().to_string();
    if args.action == LaunchAction::AllInOne {
        if let (Some(coordinator), Some(worker)) = (&args.coordinator_etc_dir, &args.worker_etc_dir)
        {
            eprintln!(
                "{:?} coordinator-etc-dir={:?} worker-etc-dir={:?}",
                args.action,
                display(coordinator),
                display(worker)
            );
        }
    } else {
        eprintln!(
            "{:?} etc-dir={:?} data-dir={:?} pid-file={:?}",
            args.action,
            location.etc_dir(args.etc_dir.as_deref()),
            args.data_dir.as_deref().map(display),
            args.pid_file.as_deref().map(display),
        );
    }
}

struct InstanceOptions {
    pid_file: Option<PathBuf>,
    launcher_log: Option<PathBuf>,
    server_log: Option<PathBuf>,
}

impl InstanceOptions {
    fn new(args: &LaunchArgs, location: &LaunchLocation) -> Self {
        let absolute = |path: &PathBuf| location.cwd.join(path);
        Self {
            pid_file: args.pid_file.as_ref().map(absolute),
            launcher_log: args.launcher_log_file.as_ref().map(absolute),
            server_log: args.server_log_file.as_ref().map(absolute),
        }
    }

    fn pid_file(&self, data_dir: &Path) -> PathBuf {
        self.pid_file
            .clone()
            .unwrap_or_else(|| default_pid_file(data_dir))
    }
}

fn control_pid_file(args: &LaunchArgs, location: &LaunchLocation) -> Result<PathBuf> {
    if let Some(path) = &args.pid_file {
        return Ok(location.cwd.join(path));
    }
    let etc_dir = location.etc_dir(args.etc_dir.as_deref());
    let data_dir = process_data_dir(location, &etc_dir, args.data_dir.as_deref())?;
    Ok(default_pid_file(&data_dir))
}

fn default_pid_file(data_dir: &Path) -> PathBuf {
    data_dir.join("var/run/launcher.pid")
}

fn start_background(original: &[String]) -> Result<()> {
    let path = std::env::current_exe().context("locate the background launcher executable")?;
    let mut command = Command::new(path);
    command
        .arg(BACKGROUND_ENTRY)
        .args(original)
        .stdin(Stdio::null())
        .stdout(Stdio::piped());
    // SAFETY: the callback only invokes setsid and constructs an error from errno.
    unsafe {
        command.pre_exec(|| {
            if libc::setsid() < 0 {
                return Err(io::Error::last_os_error());
            }
            Ok(())
        });
    }
    let mut child = command
        .spawn()
        .context("spawn background NovaRocks process")?;
    let mut response = String::new();
    let stdout = child
        .stdout
        .take()
        .context("capture launcher startup acknowledgement")?;
    let mut acknowledgement = BufReader::new(stdout).take(32);
    let received = acknowledgement.read_line(&mut response);
    if received.is_ok() && response.trim_end().parse::<u32>().ok() == Some(child.id()) {
        println!("{}", child.id());
        return Ok(());
    }
    drop(acknowledgement);
    let status = child
        .wait()
        .context("reap the unsuccessful background launcher")?;
    received.context("read launcher startup acknowledgement")?;
    bail!("Background launcher exited before reporting its PID ({status})");
}

fn redirect_background(
    options: &InstanceOptions,
    data_dir: &Path,
    identity: &Identity,
) -> Result<()> {
    let launcher = options
        .launcher_log
        .clone()
        .unwrap_or_else(|| data_dir.join("var/log/launcher.log"));
    let server = options
        .server_log
        .clone()
        .unwrap_or_else(|| data_dir.join("var/log/server.log"));
    ensure!(
        launcher != server,
        "Launcher and server log paths must differ"
    );
    fs::create_dir_all(parent(&launcher)?)
        .with_context(|| format!("create launcher log directory for {}", launcher.display()))?;
    let log = OpenOptions::new()
        .create(true)
        .append(true)
        .open(&launcher)
        .with_context(|| format!("open launcher log {}", launcher.display()))?;

    // SAFETY: stdout is the inherited pipe to the parent launcher. fcntl returns a fresh fd.
    let acknowledgement = unsafe { libc::fcntl(libc::STDOUT_FILENO, libc::F_DUPFD_CLOEXEC, 3) };
    if acknowledgement == -1 {
        return Err(io::Error::last_os_error()).context("retain launcher startup pipe");
    }
    // SAFETY: this descriptor is new and owned by this process.
    let acknowledgement = unsafe { OwnedFd::from_raw_fd(acknowledgement) };
    for target in [libc::STDOUT_FILENO, libc::STDERR_FILENO] {
        // SAFETY: log is open and target is a fixed standard stream descriptor.
        if unsafe { libc::dup2(log.as_raw_fd(), target) } == -1 {
            return Err(io::Error::last_os_error()).context("redirect background standard streams");
        }
    }
    writeln!(File::from(acknowledgement), "{}", identity.pid)
        .context("acknowledge the registered background PID")
}

struct Instance {
    pid_file: PathBuf,
    lock_file: PathBuf,
}

impl Instance {
    fn new(pid_file: PathBuf) -> Self {
        let mut lock = OsString::from(pid_file.as_os_str());
        lock.push(".lock");
        Self {
            pid_file,
            lock_file: PathBuf::from(lock),
        }
    }

    fn lock(&self, starting: bool) -> Result<Option<File>> {
        let directory = parent(&self.pid_file)?;
        if starting {
            fs::create_dir_all(directory)
                .with_context(|| format!("create PID directory {}", directory.display()))?;
        } else if !self.lock_file.try_exists()? && !self.pid_file.try_exists()? {
            return Ok(None);
        }
        // The lock inode persists across instances. Removing it while another opener is
        // blocked could split the instance into two unrelated exclusive locks.
        let file = OpenOptions::new()
            .write(true)
            .create(true)
            .mode(0o600)
            .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
            .truncate(false)
            .open(&self.lock_file)
            .with_context(|| format!("open launcher lock {}", self.lock_file.display()))?;
        ensure!(
            file.metadata()?.is_file(),
            "Launcher lock must be a regular file: {}",
            self.lock_file.display()
        );
        file.lock()
            .with_context(|| format!("lock launcher instance {}", self.pid_file.display()))?;
        Ok(Some(file))
    }

    fn read(&self) -> Result<Option<Identity>> {
        let mut file = match OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
            .open(&self.pid_file)
        {
            Ok(file) => file,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(error) => {
                return Err(error)
                    .with_context(|| format!("open PID record {}", self.pid_file.display()));
            }
        };
        ensure!(
            file.metadata()?.is_file(),
            "PID record must be a regular file: {}",
            self.pid_file.display()
        );
        let mut bytes = Vec::new();
        file.read_to_end(&mut bytes)
            .with_context(|| format!("read PID record {}", self.pid_file.display()))?;
        serde_json::from_slice(&bytes)
            .with_context(|| {
                format!(
                    "Cannot confirm the process identity in {}",
                    self.pid_file.display()
                )
            })
            .map(Some)
    }

    fn claim(&self) -> Result<Claim<'_>> {
        let _lock = self
            .lock(true)?
            .expect("starting creates the instance lock");
        if let Some(existing) = self.read()?
            && existing.is_live()?
        {
            bail!("Instance is already running as {}", existing.pid);
        }
        let identity = Identity::current()?;
        let mut path = self.pid_file.as_os_str().to_os_string();
        path.push(format!(".{}.tmp", uuid::Uuid::now_v7()));
        let path = PathBuf::from(path);
        let mut staged = OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&path)?;
        let write = (|| -> Result<()> {
            serde_json::to_writer(&mut staged, &identity)?;
            fs::rename(&path, &self.pid_file)?;
            Ok(())
        })();
        if write.is_err() {
            let _ = fs::remove_file(&path);
        }
        write.with_context(|| format!("publish PID record {}", self.pid_file.display()))?;
        Ok(Claim {
            instance: self,
            identity,
            retired: false,
        })
    }

    fn status(&self) -> Result<i32> {
        if let Some(_lock) = self.lock(false)?
            && let Some(record) = self.read()?
            && record.is_live()?
        {
            println!("Running as {}", record.pid);
            return Ok(0);
        }
        println!("Not running");
        Ok(3)
    }

    fn stop(&self, signal: libc::c_int) -> Result<bool> {
        let target = {
            let Some(_lock) = self.lock(false)? else {
                return Ok(false);
            };
            let Some(record) = self.read()? else {
                return Ok(false);
            };
            if !record.is_live()? {
                self.remove_record()?;
                return Ok(false);
            }
            record
                .signal(signal)
                .with_context(|| format!("signal process {}", record.pid))?;
            record
        };
        // Release the operation lock while waiting, so an explicit kill can end
        // a process that is still draining after TERM.
        while target.is_live()? {
            std::thread::sleep(Duration::from_millis(25));
        }
        self.retire(&target)?;
        Ok(true)
    }

    fn retire(&self, identity: &Identity) -> Result<()> {
        if let Some(_lock) = self.lock(false)?
            && self.read()?.as_ref() == Some(identity)
        {
            self.remove_record()?;
        }
        Ok(())
    }

    fn remove_record(&self) -> Result<()> {
        match fs::remove_file(&self.pid_file) {
            Ok(()) => Ok(()),
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
            Err(error) => {
                Err(error).with_context(|| format!("retire PID record {}", self.pid_file.display()))
            }
        }
    }
}

struct Claim<'a> {
    instance: &'a Instance,
    identity: Identity,
    retired: bool,
}

impl Claim<'_> {
    fn finished(mut self, result: Result<()>, cleanup: Result<()>) -> Result<()> {
        self.retired = cleanup.is_ok();
        match (result, cleanup) {
            (Ok(()), cleanup) => cleanup,
            (Err(error), Ok(())) => Err(error),
            (Err(error), Err(cleanup)) => Err(error.context(cleanup)),
        }
    }
}

impl Drop for Claim<'_> {
    fn drop(&mut self) {
        if !self.retired
            && let Err(error) = self.instance.retire(&self.identity)
        {
            eprintln!("{error:#}");
        }
    }
}

fn parent(path: &Path) -> Result<&Path> {
    path.parent()
        .with_context(|| format!("Path has no parent: {}", path.display()))
}
