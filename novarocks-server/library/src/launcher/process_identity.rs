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

use std::io;

use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(super) struct Identity {
    pub(super) pid: u32,
    started: u64,
    #[cfg(target_os = "macos")]
    micros: u64,
    #[cfg(target_os = "linux")]
    boot: String,
}

impl Identity {
    pub(super) fn current() -> io::Result<Self> {
        Self::observe(std::process::id())?
            .ok_or_else(|| io::Error::other("Cannot observe launcher process identity"))
    }

    pub(super) fn is_live(&self) -> io::Result<bool> {
        Ok(Self::observe(self.pid)?.as_ref() == Some(self))
    }

    fn os_pid(pid: u32) -> io::Result<libc::pid_t> {
        libc::pid_t::try_from(pid)
            .ok()
            .filter(|pid| *pid > 0)
            .ok_or_else(|| io::Error::other("Invalid launcher PID"))
    }

    #[cfg(target_os = "macos")]
    fn observe(pid: u32) -> io::Result<Option<Self>> {
        use std::mem::{MaybeUninit, size_of};

        let os_pid = Self::os_pid(pid)?;
        let mut info = MaybeUninit::<libc::proc_bsdinfo>::uninit();
        let size = size_of::<libc::proc_bsdinfo>() as libc::c_int;
        // SAFETY: libproc writes at most size bytes into the supplied buffer.
        let written = unsafe {
            libc::proc_pidinfo(
                os_pid,
                libc::PROC_PIDTBSDINFO,
                0,
                info.as_mut_ptr().cast(),
                size,
            )
        };
        if written <= 0 {
            let error = io::Error::last_os_error();
            return if error.raw_os_error() == Some(libc::ESRCH) {
                Ok(None)
            } else {
                Err(error)
            };
        }
        if written != size {
            return Err(io::Error::other(
                "Process identity response has an unexpected size",
            ));
        }
        // SAFETY: libproc returned the size of a fully initialized proc_bsdinfo.
        let info = unsafe { info.assume_init() };
        if info.pbi_pid != pid {
            return Err(io::Error::other(
                "Process identity response has a different PID",
            ));
        }
        Ok((info.pbi_status != libc::SZOMB).then_some(Self {
            pid,
            started: info.pbi_start_tvsec,
            micros: info.pbi_start_tvusec,
        }))
    }

    #[cfg(target_os = "linux")]
    fn observe(pid: u32) -> io::Result<Option<Self>> {
        Self::os_pid(pid)?;
        let stat = match std::fs::read(format!("/proc/{pid}/stat")) {
            Ok(stat) => stat,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(error),
        };
        // The command name itself may include spaces, parentheses or non-UTF-8 bytes.
        let tail = stat
            .iter()
            .rposition(|b| *b == b')')
            .and_then(|end| std::str::from_utf8(&stat[end + 1..]).ok())
            .ok_or_else(|| io::Error::other("Malformed procfs process identity"))?;
        let mut fields = tail.split_ascii_whitespace();
        let state = fields
            .next()
            .ok_or_else(|| io::Error::other("Missing process state"))?;
        if matches!(state, "Z" | "X" | "x") {
            return Ok(None);
        }
        // Field 22 is starttime in clock ticks since boot. The iterator now starts at field 4.
        let started = fields
            .nth(18)
            .and_then(|text| text.parse().ok())
            .ok_or_else(|| io::Error::other("Missing process start time"))?;
        let boot = std::fs::read_to_string("/proc/sys/kernel/random/boot_id")?;
        Ok(Some(Self {
            pid,
            started,
            boot: boot.trim().to_owned(),
        }))
    }

    #[cfg(target_os = "macos")]
    pub(super) fn signal(&self, signal: libc::c_int) -> io::Result<()> {
        if !self.is_live()? {
            return Ok(());
        }
        // SAFETY: the launcher has validated both the PID and its recorded birth identity.
        signal_result(unsafe { libc::kill(Self::os_pid(self.pid)?, signal) })
    }

    #[cfg(target_os = "linux")]
    pub(super) fn signal(&self, signal: libc::c_int) -> io::Result<()> {
        use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};

        // Open before checking the birth identity so a later PID reuse cannot change the
        // target of the signal, even if the verified process exits between these operations.
        // SAFETY: pidfd_open takes a validated PID and zero flags.
        let fd = unsafe { libc::syscall(libc::SYS_pidfd_open, Self::os_pid(self.pid)?, 0u32) };
        if fd < 0 {
            return signal_result(-1);
        }
        // SAFETY: pidfd_open returned a new file descriptor owned by this launcher.
        let fd = unsafe { OwnedFd::from_raw_fd(fd as libc::c_int) };
        if !self.is_live()? {
            return Ok(());
        }
        // SAFETY: the fd and signal are valid and the kernel accepts null siginfo.
        let result = unsafe {
            libc::syscall(
                libc::SYS_pidfd_send_signal,
                fd.as_raw_fd(),
                signal,
                std::ptr::null::<libc::siginfo_t>(),
                0u32,
            )
        };
        signal_result(result as libc::c_int)
    }
}

fn signal_result(result: libc::c_int) -> io::Result<()> {
    if result == 0 {
        return Ok(());
    }
    let error = io::Error::last_os_error();
    if error.raw_os_error() == Some(libc::ESRCH) {
        Ok(())
    } else {
        Err(error)
    }
}
