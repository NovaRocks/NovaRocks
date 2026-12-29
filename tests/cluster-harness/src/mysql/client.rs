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

//! One supervised native connection per action. The mysql CLI encodes
//! cells in batch mode, including embedded line and field separators.
use anyhow::{Context, Result, bail, ensure};
use novarocks_test_support::{ManagedCommand, capture_command_until_cancelled};
use std::io::Write;
use std::path::PathBuf;
use std::process::Output;
use std::sync::Arc;
use std::time::{Duration, Instant};

pub(super) type Run = Arc<dyn Fn(ManagedCommand, Instant) -> Result<Vec<u8>> + Send + Sync>;

pub(super) fn capture(
    command: ManagedCommand,
    deadline: Instant,
    cancelled: impl Fn() -> bool,
) -> Result<Vec<u8>> {
    let outcome = capture_command_until_cancelled(
        command,
        tempfile::tempfile()?,
        tempfile::tempfile()?,
        deadline,
        cancelled,
    )?;
    ensure!(
        !outcome.timed_out && outcome.failures.is_empty(),
        "MySQL fixture command did not complete (timeout={}, diagnostics={}): {}",
        outcome.timed_out,
        outcome.diagnostic_root().display(),
        outcome.failures.join("; ")
    );
    outcome.release_diagnostics()?;
    checked_stdout(outcome.output)
}

pub(super) fn checked_stdout(output: Output) -> Result<Vec<u8>> {
    ensure!(
        output.status.success(),
        "MySQL fixture command exited with {}: {}",
        output.status,
        String::from_utf8(output.stderr).context("invalid UTF-8 in MySQL command error")?
    );
    Ok(output.stdout)
}

#[derive(Clone)]
pub(super) struct Client {
    pub run: Run,
    pub adapter: PathBuf,
    pub workspace: PathBuf,
    pub container_id: String,
    pub timeout: Duration,
}

impl Client {
    pub fn execute(
        &self,
        account: &str,
        database: &str,
        sql: &str,
        deadline: Instant,
    ) -> Result<Vec<u8>> {
        let mut input = tempfile::NamedTempFile::new_in(&self.workspace)?;
        input.write_all(sql.as_bytes())?;
        let mut command = ManagedCommand::new("python3");
        command
            .arg(&self.adapter)
            .arg(input.path())
            .arg(&self.container_id)
            .arg(account)
            .arg(database);
        (self.run)(command, deadline)
            .with_context(|| format!("MySQL native client {account} on {database}"))
    }
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct NativeRows {
    pub columns: Vec<String>,
    pub rows: Vec<Vec<String>>,
}

impl NativeRows {
    pub(super) fn decode(output: &[u8]) -> Result<Self> {
        let body = output
            .strip_suffix(b"\n")
            .context("missing or incomplete MySQL result")?;
        let mut lines = body.split(|&b| b == b'\n').map(|line| {
            line.split(|&b| b == b'\t')
                .map(decode_field)
                .collect::<Result<Vec<_>>>()
        });
        let columns = lines.next().context("missing MySQL column names")??;
        let rows = lines.collect::<Result<Vec<_>>>()?;
        ensure!(
            rows.iter().all(|row| row.len() == columns.len()),
            "MySQL row width differs from its header"
        );
        Ok(Self { columns, rows })
    }
}

fn decode_field(bytes: &[u8]) -> Result<String> {
    let mut field = Vec::with_capacity(bytes.len());
    let mut bytes = bytes.iter().copied();
    while let Some(byte) = bytes.next() {
        field.push(if byte == b'\\' {
            match bytes.next() {
                Some(b'0') => 0,
                Some(b't') => b'\t',
                Some(b'n') => b'\n',
                Some(b'\\') => b'\\',
                other => bail!("invalid MySQL batch escape: {other:?}"),
            }
        } else {
            byte
        });
    }
    String::from_utf8(field).context("invalid UTF-8 in MySQL result")
}
