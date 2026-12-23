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

//! Neutral exact statement-to-execution evidence for finite owner transports.
//!
//! Reading this record grants no control. Each domain must independently
//! validate its session grant, token, process, action and once budget.
use crate::session::invalid;
use novarocks_cluster_types::WorkerProcessId;
use novarocks_execution_types::{AttemptId, QueryExecutionId, QueryId};
use serde::{Deserialize, Serialize};
use std::io::{self, Write};
use std::path::Path;

mod task_observation;
pub use task_observation::{TaskObservationFact, TaskObservationKind, TaskObservationRecord};

/// Reported only by the coordinator admitting the selected Task feedback.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum FeedbackRejection {
    ContractDigest,
    ForeignAttempt,
}

#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct RejectedFeedback {
    pub publisher: String,
    pub reason: FeedbackRejection,
}

/// The first transition out of a selected replay rendezvous.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ReplayExit {
    Matched,
    ActionEnded,
    AuthorizationEnded,
    Closed,
    RolledBack,
}

const MAX_BINDING_BYTES: usize = 4096;

// Both typed writers validate and serialize their own envelope before this I/O.
fn publish_private_record(path: &Path, bytes: &[u8]) -> io::Result<()> {
    let mut options = std::fs::OpenOptions::new();
    options.create_new(true).write(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    // These bindings live only for the running test session. The hard link
    // publishes complete bytes without replacing an existing record. Waiting
    // for crash durability here serializes unrelated FE test submissions.
    static NEXT_STAGING: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
    let staging = path.with_extension(format!(
        "private-record-{}-{}",
        std::process::id(),
        NEXT_STAGING.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
    ));
    let mut file = options.open(&staging)?;
    let publication = file
        .write_all(bytes)
        .and_then(|()| std::fs::hard_link(&staging, path));
    drop(file);
    let cleanup = std::fs::remove_file(&staging);
    publication?;
    cleanup
}
fn read_private_record(path: &Path) -> io::Result<Vec<u8>> {
    use std::io::Read;
    let metadata = std::fs::symlink_metadata(path)?;
    if !metadata.is_file() || metadata.len() > MAX_BINDING_BYTES as u64 {
        return Err(invalid(
            "exact statement binding must be a bounded private file",
        ));
    }
    let mut options = std::fs::OpenOptions::new();
    options.read(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::{MetadataExt, OpenOptionsExt};
        if metadata.mode() & 0o077 != 0 {
            return Err(invalid("exact statement binding is not private"));
        }
        options.custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK);
    }
    let file = options.open(path)?;
    if !file.metadata()?.is_file() {
        return Err(invalid("exact statement binding is not a regular file"));
    }
    let mut bytes = Vec::new();
    file.take(MAX_BINDING_BYTES as u64 + 1)
        .read_to_end(&mut bytes)?;
    if bytes.len() > MAX_BINDING_BYTES {
        return Err(invalid("exact statement binding exceeds byte bound"));
    }
    Ok(bytes)
}

/// An optional Exchange probe refinement within an already-authorized action.
pub fn exchange_probe_selector_path(
    root: &Path,
    backend_index: usize,
    statement_run_token: &str,
) -> std::path::PathBuf {
    root.join(format!("be-{backend_index}.i4-probe.{statement_run_token}"))
}

#[cfg(novarocks_dev_controls)]
pub fn read_exchange_probe_selector(path: &Path) -> io::Result<[u32; 3]> {
    let selection: [u32; 3] = serde_json::from_slice(&read_private_record(path)?)
        .map_err(|_| invalid("invalid private Exchange probe selector"))?;
    if selection[0] == 0 || selection[1] == 0 || i32::try_from(selection[2]).is_err() {
        return Err(invalid(
            "Exchange probe selector has invalid stage or node identity",
        ));
    }
    Ok(selection)
}

/// Private evidence paths are derived from the original role's statement
/// binding. Reading them grants no observation or execution authority.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum NodeExecutionObservationRecord {
    Abandoned,
    TerminationCompleted,
}

impl NodeExecutionObservationRecord {
    pub const fn marker(self) -> &'static str {
        use novarocks_observation_markers::{
            NODE_EXECUTION_ABANDONED, NODE_EXECUTION_TERMINATION_COMPLETED,
        };
        match self {
            Self::Abandoned => NODE_EXECUTION_ABANDONED,
            Self::TerminationCompleted => NODE_EXECUTION_TERMINATION_COMPLETED,
        }
    }

    fn path(self, binding: &Path) -> std::path::PathBuf {
        binding.with_extension(match self {
            Self::Abandoned => "node-execution-abandoned",
            Self::TerminationCompleted => "node-execution-terminated",
        })
    }

    fn validate_line(self, line: &str) -> io::Result<()> {
        let valid = line
            .strip_prefix(self.marker())
            .and_then(|fields| fields.strip_prefix(' '))
            .and_then(|fields| fields.strip_suffix('\n'))
            .is_some_and(|fields| !fields.is_empty() && !fields.contains(['\n', '\r']));
        if !valid || !line.is_ascii() || line.len() > MAX_BINDING_BYTES {
            return Err(invalid("invalid private NodeExecution observation line"));
        }
        Ok(())
    }

    pub fn read_private(self, binding: &Path) -> io::Result<String> {
        let bytes = read_private_record(&self.path(binding))?;
        let line = String::from_utf8(bytes)
            .map_err(|_| invalid("NodeExecution observation is not UTF-8"))?;
        self.validate_line(&line)?;
        Ok(line)
    }

    #[cfg(novarocks_dev_controls)]
    pub fn write_private(self, binding: &Path, line: &str) -> io::Result<()> {
        self.validate_line(line)?;
        publish_private_record(&self.path(binding), line.as_bytes())
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct StatementExecutionBinding {
    pub schema_version: u32,
    pub target_session_id: String,
    pub statement_run_token: String,
    pub backend_index: usize,
    pub worker_process_id: String,
    pub query_id_hi: i64,
    pub query_id_lo: i64,
    pub attempt_id: u64,
}
impl StatementExecutionBinding {
    pub fn new(
        target_session_id: String,
        statement_run_token: String,
        backend_index: usize,
        process: WorkerProcessId,
        execution: QueryExecutionId,
    ) -> io::Result<Self> {
        let binding = Self {
            schema_version: 1,
            target_session_id,
            statement_run_token,
            backend_index,
            worker_process_id: process.to_string(),
            query_id_hi: execution.query_id().high(),
            query_id_lo: execution.query_id().low(),
            attempt_id: execution.attempt_id().get(),
        };
        binding.validate()?;
        Ok(binding)
    }
    pub fn execution(&self) -> io::Result<QueryExecutionId> {
        QueryExecutionId::new(
            QueryId::new(self.query_id_hi, self.query_id_lo),
            AttemptId::new(self.attempt_id)
                .map_err(|_| invalid("invalid nominated attempt identity"))?,
        )
        .map_err(|_| invalid("invalid nominated query execution identity"))
    }
    pub fn process(&self) -> io::Result<WorkerProcessId> {
        self.worker_process_id
            .parse()
            .map_err(|_| invalid("invalid nominated backend process identity"))
    }
    pub fn validate(&self) -> io::Result<()> {
        fn bounded_id(id: &str) -> bool {
            !id.is_empty()
                && id.len() <= 256
                && id
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
        }
        if self.schema_version != 1
            || !bounded_id(&self.target_session_id)
            || !bounded_id(&self.statement_run_token)
        {
            return Err(invalid("invalid nominated statement binding envelope"));
        }
        self.execution()?;
        self.process()?;
        Ok(())
    }
    /// Exclusive publication: another generation cannot replace an old nomination.
    pub fn write_private(&self, path: &Path) -> io::Result<()> {
        self.validate()?;
        let bytes =
            serde_json::to_vec(self).map_err(|_| invalid("encode exact statement binding"))?;
        if bytes.len() > MAX_BINDING_BYTES {
            return Err(invalid("exact statement binding exceeds byte bound"));
        }
        publish_private_record(path, &bytes)
    }
    #[cfg(novarocks_dev_controls)]
    pub fn read_private(path: &Path) -> io::Result<Self> {
        let bytes = read_private_record(path)?;
        let binding: Self = serde_json::from_slice(&bytes)
            .map_err(|_| invalid("invalid exact statement binding"))?;
        binding.validate()?;
        Ok(binding)
    }
}

/// The receiver narrows a selected statement to exactly one live scan queue.
/// This is evidence of a consumed grant, never a grant of its own.
#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct StatementSplitBinding {
    pub statement: StatementExecutionBinding,
    pub stage_id: u32,
    pub task_id: u32,
    pub plan_node_id: i32,
}

impl StatementSplitBinding {
    pub fn validate(&self) -> io::Result<()> {
        self.statement.validate()?;
        novarocks_execution_types::StageId::new(self.stage_id)
            .map_err(|_| invalid("invalid scan stage"))?;
        novarocks_execution_types::TaskId::new(self.task_id)
            .map_err(|_| invalid("invalid scan task"))?;
        novarocks_execution_types::PlanNodeId::new(self.plan_node_id)
            .map_err(|_| invalid("invalid scan node"))?;
        Ok(())
    }

    pub fn write_private(&self, path: &Path) -> io::Result<()> {
        self.validate()?;
        let bytes = serde_json::to_vec(self).map_err(|_| invalid("encode exact scan binding"))?;
        if bytes.len() > MAX_BINDING_BYTES {
            return Err(invalid("scan binding exceeds byte bound"));
        }
        publish_private_record(path, &bytes)
    }
}

/// Narrowing evidence from the FE's original frozen writer manifest.
/// This record grants no action; the role must still claim its exact grant.
#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct StatementTaskBinding {
    pub statement: StatementExecutionBinding,
    pub stage_id: u32,
    pub task_id: u32,
    pub remote_destination_process_id: String,
}
impl StatementTaskBinding {
    pub fn new(
        statement: StatementExecutionBinding,
        stage: novarocks_execution_types::StageId,
        task: novarocks_execution_types::TaskId,
        remote_destination: WorkerProcessId,
    ) -> io::Result<Self> {
        let selected = Self {
            statement,
            stage_id: stage.get(),
            task_id: task.get(),
            remote_destination_process_id: remote_destination.to_string(),
        };
        selected.validate()?;
        Ok(selected)
    }
    fn validate(&self) -> io::Result<()> {
        self.statement.validate()?;
        novarocks_execution_types::StageId::new(self.stage_id)
            .map_err(|_| invalid("invalid selected stage"))?;
        novarocks_execution_types::TaskId::new(self.task_id)
            .map_err(|_| invalid("invalid selected task"))?;
        let destination: WorkerProcessId = self
            .remote_destination_process_id
            .parse()
            .map_err(|_| invalid("invalid selected remote destination"))?;
        if destination == self.statement.process()? {
            return Err(invalid("selected writer destination is not remote"));
        }
        Ok(())
    }
    pub fn write_private(&self, path: &Path) -> io::Result<()> {
        self.validate()?;
        let bytes = serde_json::to_vec(self).map_err(|_| invalid("encode exact Task binding"))?;
        if bytes.len() > MAX_BINDING_BYTES {
            return Err(invalid("exact Task binding exceeds byte bound"));
        }
        publish_private_record(path, &bytes)
    }
    #[cfg(novarocks_dev_controls)]
    pub fn read_private(path: &Path) -> io::Result<Self> {
        let bytes = read_private_record(path)?;
        let selected: Self =
            serde_json::from_slice(&bytes).map_err(|_| invalid("invalid exact Task binding"))?;
        selected.validate()?;
        Ok(selected)
    }
}

/// Exact FE statement nomination carried only in the existing local request scope.
/// This is evidence, not authority. A connector validates its own finite grant and
/// freezes the target before operations start; it never adopts a later generation.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct StatementWorkNomination {
    pub target_session_id: String,
    pub statement_run_token: String,
    pub coordinator_process_id: String,
    pub session_key: u64,
    pub statement_generation: u64,
}
impl StatementWorkNomination {
    pub fn coordinator_process(&self) -> io::Result<novarocks_cluster_types::CoordinatorProcessId> {
        self.coordinator_process_id
            .parse()
            .map_err(|_| invalid("invalid nominated coordinator process identity"))
    }
    pub fn validate(&self) -> io::Result<()> {
        let identifier = |id: &str| {
            !id.is_empty()
                && id.len() <= 256
                && id
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
        };
        if !identifier(&self.target_session_id)
            || !identifier(&self.statement_run_token)
            || self.session_key == 0
            || self.statement_generation == 0
        {
            return Err(invalid("invalid exact statement work nomination"));
        }
        self.coordinator_process()?;
        Ok(())
    }
}

/// Immutable FE request input captured before a StatementToken exists.
/// This data grants no control and never invents a statement or execution.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct StatementInputNomination {
    pub target_session_id: String,
    pub target_launch_id: String,
    pub statement_run_token: String,
    pub coordinator_process_id: String,
    pub session_key: u64,
    pub sql_sha256: [u8; 32],
}
impl StatementInputNomination {
    pub fn coordinator_process(&self) -> io::Result<novarocks_cluster_types::CoordinatorProcessId> {
        self.coordinator_process_id
            .parse()
            .map_err(|_| invalid("invalid statement input coordinator process identity"))
    }
    pub fn validate(&self) -> io::Result<()> {
        let identifier = |id: &str| {
            !id.is_empty()
                && id.len() <= 256
                && id
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.'))
        };
        if !identifier(&self.target_session_id)
            || !identifier(&self.target_launch_id)
            || !identifier(&self.statement_run_token)
            || self.session_key == 0
        {
            return Err(invalid("invalid exact statement input nomination"));
        }
        self.coordinator_process()?;
        Ok(())
    }
    /// The domain separately compares actual input with its frozen SQL digest.
    /// The existing work record has no digest or launch field to infer.
    pub fn validate_statement(&self, statement: &StatementWorkNomination) -> io::Result<()> {
        self.validate()?;
        statement.validate()?;
        if self.target_session_id != statement.target_session_id
            || self.statement_run_token != statement.statement_run_token
            || self.coordinator_process_id != statement.coordinator_process_id
            || self.session_key != statement.session_key
        {
            return Err(invalid(
                "actual statement does not extend its exact input nomination",
            ));
        }
        Ok(())
    }
}

/// Mechanical output of one authenticated role Hello; it grants no action.
#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct RoleProcessReceipt {
    pub schema_version: u32,
    pub session_id: String,
    pub launch_id: String,
    pub role: crate::session::SessionRole,
    pub process_id: String,
}
impl RoleProcessReceipt {
    pub fn from_hello(
        declaration: &crate::session::SessionDeclaration,
        process_id: String,
    ) -> io::Result<Self> {
        let receipt = Self {
            schema_version: 1,
            session_id: declaration.session_id.clone(),
            launch_id: declaration.launch_id.clone(),
            role: declaration.role,
            process_id,
        };
        receipt.validate()?;
        Ok(receipt)
    }
    pub fn validate(&self) -> io::Result<()> {
        let id = |s: &str| {
            !s.is_empty()
                && s.len() <= 128
                && s.bytes()
                    .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
        };
        if self.schema_version != 1 || !id(&self.session_id) || !id(&self.launch_id) {
            return Err(invalid("invalid authenticated role receipt envelope"));
        }
        match self.role {
            crate::session::SessionRole::Coordinator => {
                self.process_id
                    .parse::<novarocks_cluster_types::CoordinatorProcessId>()
                    .map_err(|_| invalid("invalid role receipt coordinator process"))?;
            }
            crate::session::SessionRole::Worker => {
                self.worker_process()?;
            }
        }
        Ok(())
    }
    pub fn worker_process(&self) -> io::Result<WorkerProcessId> {
        if self.role != crate::session::SessionRole::Worker {
            return Err(invalid("role receipt does not name a backend"));
        }
        self.process_id
            .parse()
            .map_err(|_| invalid("invalid role receipt backend process"))
    }
    pub fn write_private(&self, path: &Path) -> io::Result<()> {
        self.validate()?;
        let bytes =
            serde_json::to_vec(self).map_err(|_| invalid("encode authenticated role receipt"))?;
        if bytes.len() > MAX_BINDING_BYTES {
            return Err(invalid("authenticated role receipt exceeds its bound"));
        }
        publish_private_record(path, &bytes)
    }
    pub fn read_private(path: &Path) -> io::Result<Self> {
        use std::io::Read;
        let meta = std::fs::symlink_metadata(path)?;
        if !meta.is_file() || meta.len() > MAX_BINDING_BYTES as u64 {
            return Err(invalid("role receipt is not a bounded regular file"));
        }
        let mut options = std::fs::OpenOptions::new();
        options.read(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::{MetadataExt, OpenOptionsExt};
            if meta.mode() & 0o077 != 0 {
                return Err(invalid("role receipt is not private"));
            }
            options.custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK);
        }
        let file = options.open(path)?;
        let opened = file.metadata()?;
        if !opened.is_file() || opened.len() > MAX_BINDING_BYTES as u64 {
            return Err(invalid("role receipt is not a bounded regular file"));
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            if opened.mode() & 0o077 != 0 {
                return Err(invalid("role receipt is not private"));
            }
        }
        let mut bytes = Vec::new();
        file.take(MAX_BINDING_BYTES as u64 + 1)
            .read_to_end(&mut bytes)?;
        if bytes.len() > MAX_BINDING_BYTES {
            return Err(invalid("role receipt exceeds its bound"));
        }
        let receipt: Self = serde_json::from_slice(&bytes)
            .map_err(|_| invalid("invalid authenticated role receipt"))?;
        receipt.validate()?;
        Ok(receipt)
    }
}

#[cfg(all(test, unix, novarocks_dev_controls))]
mod tests;
