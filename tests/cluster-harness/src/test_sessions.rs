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

//! Consumer-owned finite role launch intents. No domain policy is inferred from a scenario name.
use anyhow::{Context, Result, bail, ensure};
use novarocks_dev_controls::liveness::RunnerSession;
use novarocks_dev_controls::session::{DomainGrant, SessionDeclaration, SessionRole};
use novarocks_dev_controls::target_binding::RoleProcessReceipt;
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, VecDeque};
use std::fs::{self, File};
use std::io::Read;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::Mutex;
use std::time::{Duration, Instant};

use novarocks_dev_controls::target_binding::{ReplayExit, StatementExecutionBinding};

struct SelectedObservation<'a> {
    binding: StatementExecutionBinding,
    path: PathBuf,
    grant: &'a DomainGrant,
}

/// Both records are immutable. Readers can see either file first.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct NativeFaultEvidence {
    pub binding: Option<StatementExecutionBinding>,
    pub hit: bool,
    pub exit: Option<ReplayExit>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd)]
pub enum RoleSlot {
    Coordinator,
    Backend(usize),
}
impl RoleSlot {
    fn role(self) -> SessionRole {
        match self {
            Self::Coordinator => SessionRole::Coordinator,
            Self::Backend(_) => SessionRole::Worker,
        }
    }
    fn label(self) -> String {
        match self {
            Self::Coordinator => "fe".into(),
            Self::Backend(index) => format!("be-{index}"),
        }
    }
}

#[derive(Clone, Debug)]
pub struct RoleLaunchReference {
    pub session_id: String,
    pub process_receipt: PathBuf,
}

/// Progress of one original reserved launch, never a process-exit receipt.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RoleLaunchProgress {
    Reserved,
    Issued,
    RetiredUnissued,
}

struct ActiveLaunch {
    runner: RunnerSession,
    grants: Vec<DomainGrant>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct SelectedRpcFault {
    index: usize,
    action: String,
    token: String,
    session_id: String,
    launch_id: String,
    grant_id: String,
    process_id: String,
    root: PathBuf,
}
struct ClosedRoleLaunch {
    session_id: String,
    result: Result<(), String>,
}

struct LaunchIntent {
    reference: RoleLaunchReference,
    declaration_path: PathBuf,
    declaration: SessionDeclaration,
    required_capabilities: Vec<(String, String)>,
    authorized: bool,
    ordinary: bool,
}

// Design: ADR-0174 (docs/adr/ADR-0174-test-capabilities-and-finite-role-authorization.md)
/// One absolute clock and a finite predeclared queue for each actual role launch.
/// Construct this before starting any role, including slots needed after a restart.
pub struct ClusterTestSessionPlan {
    pub(crate) descending_data_ports: bool,
    private_directory: Option<tempfile::TempDir>,
    deadline: Instant,
    intents: BTreeMap<RoleSlot, VecDeque<LaunchIntent>>,
    // Only original references move here after leaving the pending queue.
    // Issued includes ordinary launches and does not claim a process started.
    launch_progress: Vec<(RoleSlot, RoleLaunchReference, RoleLaunchProgress)>,
    transports: BTreeMap<String, PathBuf>,
    active: BTreeMap<RoleSlot, ActiveLaunch>,
    selected_rpc: Mutex<BTreeMap<(usize, String, String), SelectedRpcFault>>,
    closed_roles: BTreeMap<RoleSlot, Vec<ClosedRoleLaunch>>,
    frozen: bool,
}
impl std::fmt::Debug for ClusterTestSessionPlan {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ClusterTestSessionPlan")
            .field("roles", &self.intents.keys())
            .field("frozen", &self.frozen)
            .finish_non_exhaustive()
    }
}
impl ClusterTestSessionPlan {
    pub fn new(deadline: Instant) -> Result<Self> {
        ensure!(
            deadline > Instant::now(),
            "test session original deadline expired"
        );
        // macOS Unix sockets have a small path bound; do not use a possibly long worktree path.
        let mut private_directory_builder = tempfile::Builder::new();
        private_directory_builder.prefix("nr-g2-");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            private_directory_builder.permissions(fs::Permissions::from_mode(0o700));
        }
        let private_directory = private_directory_builder.tempdir_in("/tmp")?;
        Ok(Self {
            private_directory: Some(private_directory),
            descending_data_ports: false,
            deadline,
            intents: BTreeMap::new(),
            launch_progress: Vec::new(),
            transports: BTreeMap::new(),
            active: BTreeMap::new(),
            selected_rpc: Mutex::new(BTreeMap::new()),
            closed_roles: BTreeMap::new(),
            frozen: false,
        })
    }
    /// Assign reserved Worker port triples in descending Data port order at launch.
    pub fn with_descending_data_ports(mut self) -> Self {
        self.descending_data_ports = true;
        self
    }
    pub fn deadline(&self) -> Instant {
        self.deadline
    }
    /// Allocate an ordinary private transport directory before grants are frozen.
    /// Its presence conveys no authority; each product owner still requires its exact grant.
    pub fn reserve_transport(&mut self, name: &str) -> Result<PathBuf> {
        ensure!(!self.frozen, "cannot extend test transports after launch");
        ensure!(
            !name.is_empty()
                && name.len() <= 64
                && name
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-'),
            "invalid private transport name"
        );
        if let Some(path) = self.transports.get(name) {
            return Ok(path.clone());
        }
        let path = self
            .private_directory
            .as_ref()
            .expect("live private session directory")
            .path()
            .join(name);
        fs::create_dir(&path)?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(&path, fs::Permissions::from_mode(0o700))?;
        }
        self.transports.insert(name.to_owned(), path.clone());
        Ok(path)
    }
    pub(crate) fn transport(&self, name: &str) -> Option<&Path> {
        self.transports.get(name).map(PathBuf::as_path)
    }

    pub fn fresh_domain_secret(&self) -> Result<String> {
        ensure!(
            !self.frozen,
            "cannot allocate domain credentials after launch"
        );
        let key = rcgen::KeyPair::generate()?;
        Ok(format!("{:x}", Sha256::digest(key.serialize_der())))
    }
    /// Reserve all role session identities before any cross-role grant refers to them.
    pub fn reserve_launch(&mut self, role: RoleSlot) -> Result<RoleLaunchReference> {
        ensure!(
            !self.frozen,
            "cannot extend a test session plan after launch"
        );
        ensure!(
            self.intents.values().map(VecDeque::len).sum::<usize>() < 64,
            "test session plan exceeds its launch bound"
        );
        let generation = self.intents.get(&role).map_or(0, VecDeque::len);
        let label = format!("{}-{generation}", role.label());
        let key = rcgen::KeyPair::generate()?;
        let secret = format!("{:x}", Sha256::digest(key.serialize_der()));
        let session_id = format!("{label}-{}", &secret[..16]);
        let socket = self
            .private_directory
            .as_ref()
            .expect("live private session directory")
            .path()
            .join(format!("{label}.sock"));
        let reference = RoleLaunchReference {
            session_id: session_id.clone(),
            process_receipt: socket.with_extension("process.json"),
        };
        let lifetime_millis = u64::try_from(
            self.deadline
                .saturating_duration_since(Instant::now())
                .as_millis(),
        )
        .context("test session lifetime overflow")?;
        ensure!(
            lifetime_millis > 0,
            "test session original deadline expired"
        );
        let declaration = SessionDeclaration {
            schema_version: 1,
            session_id,
            launch_id: format!("launch-{label}-{}", &secret[16..32]),
            role: role.role(),
            lifetime_millis,
            liveness_socket: socket,
            handshake_secret: secret,
            domain_grants: vec![],
        };
        self.intents
            .entry(role)
            .or_default()
            .push_back(LaunchIntent {
                reference: reference.clone(),
                declaration_path: self
                    .private_directory
                    .as_ref()
                    .expect("live private session directory")
                    .path()
                    .join(format!("{label}.json")),
                declaration,
                required_capabilities: vec![],
                authorized: false,
                ordinary: false,
            });
        Ok(reference)
    }
    pub fn authorize_launch(
        &mut self,
        reference: &RoleLaunchReference,
        mut grants: Vec<DomainGrant>,
        required_capabilities: Vec<(String, String)>,
    ) -> Result<()> {
        ensure!(!self.frozen, "cannot change grants after launch");
        for grant in grants
            .iter_mut()
            .filter(|grant| grant.domain == "statement-observation")
        {
            let dir = self.reserve_transport("diagnostics")?;
            let socket = dir
                .join(
                    reference
                        .process_receipt
                        .file_stem()
                        .context("missing launch identifier")?,
                )
                .with_extension("sock");
            grant
                .parameters
                .as_object_mut()
                .context("invalid statement observation grant")?
                .insert("diagnostic_socket".into(), serde_json::to_value(socket)?);
        }
        let intent = self
            .intents
            .values_mut()
            .flat_map(|queue| queue.iter_mut())
            .find(|intent| {
                intent.reference.session_id == reference.session_id
                    && intent.reference.process_receipt == reference.process_receipt
            })
            .context("unknown reserved role launch")?;
        ensure!(!intent.authorized, "role launch grants were already frozen");
        let mut declaration = intent.declaration.clone();
        declaration.domain_grants = grants;
        declaration.validate_envelope()?;
        let mut required_capabilities = required_capabilities;
        require_role_controls(
            declaration.role,
            &declaration.domain_grants,
            &mut required_capabilities,
        );
        for (owner, capability) in &required_capabilities {
            ensure!(
                !owner.is_empty() && !capability.is_empty(),
                "invalid required build capability"
            );
        }
        intent.declaration = declaration;
        intent.required_capabilities = required_capabilities;
        intent.authorized = true;
        Ok(())
    }
    /// A reserved normal successor carries no product authority. Its actual
    /// binary is still checked before spawn, and the slot cannot be reused.
    pub fn authorize_ordinary_launch(&mut self, reference: &RoleLaunchReference) -> Result<()> {
        self.authorize_uncontrolled_launch(reference, vec![])
    }
    /// Freeze a launch with no role session. Compiled capabilities are facts,
    /// and required capabilities can be checked without granting actions.
    pub fn authorize_uncontrolled_launch(
        &mut self,
        reference: &RoleLaunchReference,
        required_capabilities: Vec<(String, String)>,
    ) -> Result<()> {
        ensure!(
            required_capabilities
                .iter()
                .all(|(owner, capability)| !owner.is_empty() && !capability.is_empty()),
            "invalid required build capability"
        );
        ensure!(!self.frozen, "cannot change grants after launch");
        let intent = self
            .intents
            .values_mut()
            .flat_map(|queue| queue.iter_mut())
            .find(|intent| {
                intent.reference.session_id == reference.session_id
                    && intent.reference.process_receipt == reference.process_receipt
            })
            .context("unknown reserved uncontrolled role launch")?;
        ensure!(!intent.authorized, "role launch was already authorized");
        intent.ordinary = true;
        intent.required_capabilities = required_capabilities;
        intent.authorized = true;
        Ok(())
    }
    /// Observe only this plan's exact original slot. Unknown references fail.
    pub fn role_launch_progress(
        &self,
        role: RoleSlot,
        reference: &RoleLaunchReference,
    ) -> Result<RoleLaunchProgress> {
        ensure!(self.frozen, "role launch progress requires a frozen plan");
        let matches = |original: &RoleLaunchReference| {
            original.session_id == reference.session_id
                && original.process_receipt == reference.process_receipt
        };
        if self
            .intents
            .get(&role)
            .is_some_and(|queue| queue.iter().any(|intent| matches(&intent.reference)))
        {
            return Ok(RoleLaunchProgress::Reserved);
        }
        self.launch_progress
            .iter()
            .find(|(original_role, original, _)| *original_role == role && matches(original))
            .map(|(_, _, progress)| *progress)
            .context("unknown original role launch progress")
    }

    /// Retire exactly one never-issued intent; preserve all issued role owners.
    /// Private frozen declarations remain evidence, not reusable permissions.
    pub fn retire_unissued_role_launch(
        &mut self,
        role: RoleSlot,
        reference: &RoleLaunchReference,
    ) -> Result<()> {
        ensure!(self.frozen, "role launch retirement requires a frozen plan");
        let queue = self
            .intents
            .get_mut(&role)
            .context("unknown original role")?;
        let index = queue
            .iter()
            .position(|intent| {
                intent.reference.session_id == reference.session_id
                    && intent.reference.process_receipt == reference.process_receipt
            })
            .context("role launch is unknown, already issued or already retired")?;
        let intent = queue
            .remove(index)
            .expect("exact pending role intent exists");
        self.launch_progress.push((
            role,
            intent.reference.clone(),
            RoleLaunchProgress::RetiredUnissued,
        ));
        drop(intent);
        Ok(())
    }

    fn take_next_launch(&mut self, role: RoleSlot) -> Result<LaunchIntent> {
        let intent = self
            .intents
            .get_mut(&role)
            .and_then(VecDeque::pop_front)
            .context("role restart exceeds frozen launch slots")?;
        self.launch_progress
            .push((role, intent.reference.clone(), RoleLaunchProgress::Issued));
        Ok(intent)
    }

    pub fn declare_launch(
        &mut self,
        role: RoleSlot,
        grants: Vec<DomainGrant>,
        required_capabilities: Vec<(String, String)>,
    ) -> Result<RoleLaunchReference> {
        let reference = self.reserve_launch(role)?;
        self.authorize_launch(&reference, grants, required_capabilities)?;
        Ok(reference)
    }
    /// Non-secret evidence derived from the actual frozen intent data.
    pub fn planned_launch_summaries(&self) -> Value {
        Value::Array(
            self.intents
                .iter()
                .flat_map(|(role, intents)| {
                    intents.iter().map(move |intent|
            serde_json::json!({"role":role.label(),"session_id":intent.reference.session_id,
                "process_receipt":intent.reference.process_receipt,"ordinary":intent.ordinary,
                "grants":intent.declaration.domain_grants.iter().map(|grant| {
                    let mut summary = serde_json::json!({"domain":grant.domain,"grant_id":grant.grant_id,
                        "action":grant.parameters.get("action")});
                    if let Some(enabled) = grant.parameters.get("hold_terminal_status_until_replay").and_then(Value::as_bool) {
                        summary["hold_terminal_status_until_replay"] = Value::Bool(enabled);
                    }
                    summary
                }).collect::<Vec<_>>()})
        )
                })
                .collect(),
        )
    }
    pub fn validate_selected_intents(&self, cluster_size: usize) -> Result<()> {
        for (role, intents) in &self.intents {
            ensure!(
                !matches!(role, RoleSlot::Backend(index) if *index >= cluster_size),
                "test session backend label outside launched topology"
            );
            for intent in intents {
                ensure!(
                    intent.authorized,
                    "reserved role launch has no accepted finite grants"
                );
                if !intent.ordinary {
                    intent.declaration.validate_envelope()?;
                    ensure!(
                        serde_json::to_vec(&intent.declaration)?.len()
                            <= novarocks_dev_controls::session::MAX_DECLARATION_BYTES,
                        "selected role declaration exceeds its bounded input size"
                    );
                }
            }
        }
        Ok(())
    }
    pub(crate) fn validate_and_freeze(&mut self, cluster_size: usize) -> Result<()> {
        ensure!(!self.frozen, "test session plan already launched");
        ensure!(
            !self.intents.is_empty(),
            "test session plan has no explicit role intents"
        );
        ensure!(
            self.deadline > Instant::now(),
            "test session original deadline expired"
        );
        self.validate_selected_intents(cluster_size)?;
        self.frozen = true;
        // Persist all selected inputs before checking binaries or starting any role.
        // Later restarts consume these exact documents; they cannot extend grants.
        for intent in self.intents.values().flat_map(|queue| queue.iter()) {
            if !intent.ordinary {
                intent.declaration.write_private(&intent.declaration_path)?;
            }
            let mut options = fs::OpenOptions::new();
            options.write(true).create_new(true);
            #[cfg(unix)]
            {
                use std::os::unix::fs::OpenOptionsExt;
                options.mode(0o600);
            }
            let mut required =
                options.open(intent.declaration_path.with_extension("capabilities.json"))?;
            std::io::Write::write_all(
                &mut required,
                &serde_json::to_vec(&intent.required_capabilities)?,
            )?;
        }
        Ok(())
    }
    pub(crate) fn prepare_launch(
        &mut self,
        role: RoleSlot,
        binary: &Path,
        evidence: &Path,
        caller_deadline: Instant,
    ) -> Result<Option<PathBuf>> {
        ensure!(
            self.frozen,
            "test session plan must be frozen before launch"
        );
        let deadline = caller_deadline.min(self.deadline);
        ensure!(
            deadline > Instant::now(),
            "role launch original deadline expired"
        );
        self.end_role(role)?;
        let Some(queue) = self.intents.get_mut(&role) else {
            check_binary(binary, false, &[], deadline, evidence)?;
            return Ok(None);
        };
        let intent = queue
            .front()
            .context("role restart exceeds its predeclared launch intents")?;
        check_binary(
            binary,
            !intent.ordinary,
            &intent.required_capabilities,
            deadline,
            evidence,
        )?;
        let intent = self.take_next_launch(role)?;
        if intent.ordinary {
            return Ok(None);
        }
        let grants = intent.declaration.domain_grants.clone();
        // The operation deadline bounds this startup; the role retains the original
        // scenario lifetime for its already-declared subsequent work.
        let runner = RunnerSession::start_until(intent.declaration, self.deadline)?;
        ensure!(
            runner.process_receipt_path() == intent.reference.process_receipt,
            "runner receipt differs from frozen role intent"
        );
        self.active.insert(role, ActiveLaunch { runner, grants });
        Ok(Some(intent.declaration_path))
    }
    pub fn process_receipt(&self, role: RoleSlot) -> Result<Option<RoleProcessReceipt>> {
        self.active
            .get(&role)
            .map(|active| {
                RoleProcessReceipt::read_private(&active.runner.process_receipt_path())
                    .map_err(Into::into)
            })
            .transpose()
    }
    /// Validate this finite MV action against the current authenticated FE
    /// launch. Planned declarations and an observation's self-report are not
    /// substitutes for the active process receipt.
    #[cfg(test)]
    fn mv_document_expiry_binding(
        &self,
        grant_id: &str,
        catalog: &str,
        namespace: &str,
        mv: &str,
        directory: &Path,
    ) -> Result<RoleProcessReceipt> {
        ensure!(
            Instant::now() < self.deadline,
            "MV expiry observation original deadline expired"
        );
        let active = self
            .active
            .get(&RoleSlot::Coordinator)
            .context("MV expiry observation has no active FE session")?;
        let mut matching = active
            .grants
            .iter()
            .filter(|grant| grant.domain == "mv" && grant.grant_id == grant_id);
        let grant = matching
            .next()
            .context("MV expiry observation grant is not active on this FE")?;
        ensure!(
            matching.next().is_none(),
            "ambiguous active MV expiry observation grant"
        );
        ensure!(
            grant.parameters
                == serde_json::json!({"action":"document-expiry","token":"expiry-proof","catalog":catalog,"namespace":namespace,"mv":mv,"directory":directory}),
            "MV expiry observation does not match its exact declared action/target/directory"
        );
        let process = active
            .runner
            .bound_process()?
            .context("MV expiry observation precedes authenticated FE Hello")?;
        let receipt = self
            .process_receipt(RoleSlot::Coordinator)?
            .context("MV expiry observation has no current FE process receipt")?;
        ensure!(
            receipt.role == SessionRole::Coordinator
                && receipt.session_id == active.runner.declaration().session_id
                && receipt.launch_id == active.runner.declaration().launch_id
                && receipt.process_id == process,
            "MV expiry observation receipt differs from the current authenticated FE launch"
        );
        Ok(receipt)
    }

    pub fn domain_secret(&self, role: RoleSlot, domain: &str, key: &str) -> Result<Option<String>> {
        // Authentication material remains private and is never part of evidence.
        let Some(active) = self.active.get(&role) else {
            return Ok(None);
        };
        let mut selected = None;
        for grant in active.grants.iter().filter(|grant| grant.domain == domain) {
            if let Some(secret) = grant.parameters.get(key).and_then(Value::as_str) {
                ensure!(
                    selected.is_none(),
                    "ambiguous role domain authentication material"
                );
                selected = Some(secret.to_owned());
            }
        }
        Ok(selected)
    }
    fn selected_rpc_fault(
        &self,
        index: usize,
        action: &str,
        token: &str,
    ) -> Result<(&ActiveLaunch, &DomainGrant)> {
        ensure!(
            Instant::now() < self.deadline,
            "Action observation original deadline expired"
        );
        let active = self
            .active
            .get(&RoleSlot::Backend(index))
            .context("selected Action has no active backend session")?;
        let mut matching = active.grants.iter().filter(|grant| {
            grant.domain == "native"
                && grant.parameters.get("action").and_then(Value::as_str) == Some(action)
                && grant
                    .parameters
                    .get("statement_run_token")
                    .and_then(Value::as_str)
                    == Some(token)
                && grant
                    .parameters
                    .get("backend_index")
                    .and_then(Value::as_u64)
                    == Some(index as u64)
        });
        let grant = matching
            .next()
            .context("Action was not declared for this exact target")?;
        ensure!(matching.next().is_none(), "ambiguous Action target");
        ensure!(
            grant
                .parameters
                .get("target_session_id")
                .and_then(Value::as_str)
                == Some(active.runner.declaration().session_id.as_str()),
            "Action names another backend session"
        );
        Ok((active, grant))
    }
    pub(crate) fn validate_rpc_fault_target(
        &self,
        index: usize,
        action: &str,
        token: &str,
    ) -> Result<()> {
        let (active, grant) = self.selected_rpc_fault(index, action, token)?;
        let process_id = active
            .runner
            .bound_process()?
            .context("Action selection precedes authenticated role Hello")?;
        let receipt = RoleProcessReceipt::read_private(&active.runner.process_receipt_path())?;
        ensure!(
            receipt.session_id == active.runner.declaration().session_id
                && receipt.launch_id == active.runner.declaration().launch_id
                && receipt.process_id == process_id,
            "Action selection differs from authenticated role receipt"
        );
        receipt.worker_process()?;
        let root = PathBuf::from(
            grant
                .parameters
                .get("root")
                .and_then(Value::as_str)
                .context("Action lacks its private transport")?,
        );
        ensure!(root.is_absolute(), "Action transport is not absolute");
        let selected = SelectedRpcFault {
            index,
            action: action.into(),
            token: token.into(),
            session_id: receipt.session_id,
            launch_id: receipt.launch_id,
            process_id,
            grant_id: grant.grant_id.clone(),
            root,
        };
        let key = (index, action.to_owned(), token.to_owned());
        let mut selections = self
            .selected_rpc
            .lock()
            .map_err(|_| anyhow::anyhow!("Action selection lock failed"))?;
        if let Some(original) = selections.get(&key) {
            ensure!(
                original == &selected,
                "Action selection cannot redirect to a successor role"
            );
        } else {
            ensure!(
                selections.len() < 4096,
                "Action selections exceed the finite launch/grant bound"
            );
            selections.insert(key, selected);
        }
        Ok(())
    }
    pub(crate) fn publish_i4_probe_selector(
        &self,
        index: usize,
        token: &str,
        probe: [u32; 3],
    ) -> Result<()> {
        let action = "exchange-deliver-before-rpc-hold";
        self.validate_rpc_fault_target(index, action, token)?;
        let selection = self.original_rpc_selection(index, action, token)?;
        let path = novarocks_dev_controls::target_binding::exchange_probe_selector_path(
            &selection.root,
            index,
            token,
        );
        publish_private_action_json(&path, &serde_json::to_value(probe)?)
    }

    pub(crate) fn activate_deferred_rpc_fault(
        &self,
        index: usize,
        action: &str,
        token: &str,
    ) -> Result<()> {
        ensure!(
            action == "task-execution-failure-after-visible-prefix",
            "Action has no deferred activation contract"
        );
        let selected = self.original_rpc_selection(index, action, token)?;
        // Recheck the authenticated original role; no retargeting to a successor.
        self.validate_rpc_fault_target(index, action, token)?;
        let path = selected.root.join(format!(
            "be-{index}.rpc-fault-{action}.{token}.execution.json"
        ));
        ensure!(
            read_private_action_json(&path.with_extension("retired.json"))?.is_none()
                && read_private_action_json(&path.with_extension("end.json"))?.is_none(),
            "deferred action was already ended"
        );
        let value = read_private_action_json(&path)?
            .context("deferred action has no real execution binding")?;
        let binding: novarocks_dev_controls::target_binding::StatementExecutionBinding =
            serde_json::from_value(value.clone())?;
        binding.validate()?;
        ensure!(
            binding.target_session_id == selected.session_id
                && binding.statement_run_token == selected.token
                && binding.backend_index == selected.index
                && binding.worker_process_id == selected.process_id,
            "deferred activation differs from original selected process/statement"
        );
        publish_private_action_json(&path.with_extension("enable.json"), &value)
    }

    pub(crate) fn rpc_fault_hit(&self, index: usize, action: &str, token: &str) -> Result<bool> {
        // Existing consumers poll missing files even at the end of a session.
        Ok(self.read_rpc_evidence(index, action, token, false)?.hit)
    }

    pub(crate) fn read_rpc_evidence(
        &self,
        index: usize,
        action: &str,
        token: &str,
        observe_exit: bool,
    ) -> Result<NativeFaultEvidence> {
        let selected = self.original_rpc_selection(index, action, token)?;
        if observe_exit {
            // Reject a successor launch even if the original private files remain.
            self.validate_rpc_fault_target(index, action, token)?;
        }
        let path = selected.root.join(format!(
            "be-{index}.rpc-fault-{action}.{token}.execution.json"
        ));
        let hit = read_private_action_json(&path.with_extension("hit.json"))?;
        let exit = if observe_exit {
            read_private_action_json(&path.with_extension("exit.json"))?
        } else {
            None
        };
        if !observe_exit && hit.is_none() {
            return Ok(NativeFaultEvidence::default());
        }
        let mut evidence = NativeFaultEvidence::default();
        if hit.is_some() || exit.is_some() {
            let binding = read_private_action_json(&path)?
                .context("Action receipt lacks its execution binding")?;
            for (event, record) in [("hit", hit), ("exit", exit)] {
                let Some(record) = record else { continue };
                let object = record
                    .as_object()
                    .context("Action receipt must be an object")?;
                ensure!(
                    object.len() == 7 + usize::from(event == "exit")
                        && record["schema_version"] == 1
                        && record["event"] == event
                        && record["domain"] == "native"
                        && record["action"] == action
                        && record["grant_id"] == selected.grant_id
                        && record["launch_id"] == selected.launch_id
                        && record["binding"] == binding,
                    "Action {event} conflicts with its selected grant or execution"
                );
                if event == "exit" {
                    evidence.exit = Some(
                        serde_json::from_value(record["reason"].clone())
                            .context("decode replay exit")?,
                    );
                } else {
                    evidence.hit = true;
                }
            }
            let binding: StatementExecutionBinding =
                serde_json::from_value(binding).context("decode Action execution binding")?;
            binding.validate()?;
            ensure!(
                binding.target_session_id == selected.session_id
                    && binding.statement_run_token == token
                    && binding.backend_index == index
                    && selected.process_id == binding.worker_process_id,
                "Action receipt names another role process or request"
            );
            evidence.binding = Some(binding);
        }
        ensure!(
            Instant::now() < self.deadline,
            "Action observation completed after original deadline"
        );
        Ok(evidence)
    }
    pub(crate) fn selected_split_hold(
        &self,
        index: usize,
        token: &str,
    ) -> Result<Option<novarocks_dev_controls::target_binding::StatementSplitBinding>> {
        let action = novarocks_dev_controls::QueryLifecycleFaultKind::SplitConsumptionHold.as_str();
        if !self.rpc_fault_hit(index, action, token)? {
            return Ok(None);
        }
        self.validate_rpc_fault_target(index, action, token)?;
        let selected = self.original_rpc_selection(index, action, token)?;
        let path = selected.root.join(format!(
            "be-{index}.rpc-fault-{action}.{token}.execution.json"
        ));
        let value = read_private_action_json(&path.with_extension("scan.json"))?
            .context("held input has no selected queue")?;
        let target: novarocks_dev_controls::target_binding::StatementSplitBinding =
            serde_json::from_value(value)?;
        target.validate()?;
        ensure!(
            Some(serde_json::to_value(&target.statement)?) == read_private_action_json(&path)?,
            "held queue names another original statement"
        );
        Ok(Some(target))
    }

    pub(crate) fn rpc_fault_task_binding(
        &self,
        index: usize,
        action: &str,
        token: &str,
    ) -> Result<Option<novarocks_dev_controls::target_binding::StatementTaskBinding>> {
        if !self.rpc_fault_hit(index, action, token)? {
            return Ok(None);
        }
        let selected = self.original_rpc_selection(index, action, token)?;
        let path = selected.root.join(format!(
            "be-{index}.rpc-fault-{action}.{token}.execution.json"
        ));
        let binding =
            read_private_action_json(&path)?.context("selected Task has no statement binding")?;
        let value = read_private_action_json(&path.with_extension("task.json"))?
            .context("selected action has no exact Task binding")?;
        let task: novarocks_dev_controls::target_binding::StatementTaskBinding =
            serde_json::from_value(value)?;
        ensure!(
            serde_json::to_value(&task.statement)? == binding,
            "Task selection differs from original statement binding"
        );
        let checked = novarocks_dev_controls::target_binding::StatementTaskBinding::new(
            task.statement.clone(),
            novarocks_execution_types::StageId::new(task.stage_id)?,
            novarocks_execution_types::TaskId::new(task.task_id)?,
            task.remote_destination_process_id.parse()?,
        )?;
        ensure!(
            checked == task,
            "selected Task binding differs from validated source"
        );
        Ok(Some(task))
    }

    pub(crate) fn selected_execution_observation_binding(
        &self,
        index: usize,
        action: &str,
        token: &str,
        attempt: Option<u64>,
    ) -> Result<Option<novarocks_dev_controls::target_binding::StatementExecutionBinding>> {
        Ok(self
            .selected_execution_observation(index, action, token, attempt)?
            .map(|selection| selection.binding))
    }

    pub(crate) fn i4_node_execution_records(
        &self,
        index: usize,
        token: &str,
        attempt: u64,
    ) -> Result<[Option<String>; 2]> {
        use novarocks_dev_controls::target_binding::NodeExecutionObservationRecord;
        use novarocks_observation_markers::ObservationAction;

        let Some(SelectedObservation { path, .. }) = self.selected_execution_observation(
            index,
            ObservationAction::NodeExecutionLifecycle.as_str(),
            token,
            Some(attempt),
        )?
        else {
            return Ok([None, None]);
        };
        let read = |kind: NodeExecutionObservationRecord| match kind.read_private(&path) {
            Ok(line) => Ok(Some(line)),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(error) => Err(error).context("read private node execution observation"),
        };
        // Read the second publication first: when termination is visible, the
        // prior local expiry must already have committed on this same BE.
        let terminated = read(NodeExecutionObservationRecord::TerminationCompleted)?;
        let expired = read(NodeExecutionObservationRecord::Abandoned)?;
        ensure!(
            Instant::now() < self.deadline,
            "node execution observation completed after original deadline"
        );
        Ok([expired, terminated])
    }

    pub(crate) fn selected_task_observation(
        &self,
        index: usize,
        token: &str,
        kind: novarocks_dev_controls::target_binding::TaskObservationKind,
    ) -> Result<Option<novarocks_dev_controls::target_binding::TaskObservationRecord>> {
        use novarocks_dev_controls::target_binding::TaskObservationFact;
        let action = novarocks_observation_markers::ObservationAction::TaskProtocol.as_str();
        let Some(SelectedObservation {
            binding,
            path,
            grant,
        }) = self.selected_execution_observation(index, action, token, None)?
        else {
            return Ok(None);
        };
        let record = match kind.read_private(&path) {
            Ok(value) => value,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(error).context("read original Task observation"),
        };
        let launch = &self.active[&RoleSlot::Backend(index)]
            .runner
            .declaration()
            .launch_id;
        ensure!(
            record.binding == binding
                && record.grant_id == grant.grant_id
                && record.launch_id == *launch,
            "Task observation differs from original execution, grant or launch"
        );
        match &record.fact {
            TaskObservationFact::HeaderApplied { coordinator }
            | TaskObservationFact::HeaderIdempotent { coordinator }
            | TaskObservationFact::AbortApplied { coordinator }
            | TaskObservationFact::StreamRecovered { coordinator, .. } => {
                let fe = self
                    .active
                    .get(&RoleSlot::Coordinator)
                    .context("Task observation lacks its coordinator")?;
                ensure!(
                    fe.runner.bound_process()?.as_ref() == Some(coordinator),
                    "Task observation names another coordinator process"
                );
            }
            TaskObservationFact::TerminalRetained { .. } => {}
        }
        ensure!(
            Instant::now() < self.deadline,
            "Task observation completed after original deadline"
        );
        Ok(Some(record))
    }

    fn selected_execution_observation(
        &self,
        index: usize,
        action: &str,
        token: &str,
        attempt: Option<u64>,
    ) -> Result<Option<SelectedObservation<'_>>> {
        ensure!(
            Instant::now() < self.deadline,
            "Execution observation original deadline expired"
        );
        let active = self
            .active
            .get(&RoleSlot::Backend(index))
            .context("selected observation has no active backend session")?;
        let mut matching = active.grants.iter().filter(|grant| {
            grant.domain == "execution-observation"
                && grant.parameters.get("action").and_then(Value::as_str) == Some(action)
                && grant
                    .parameters
                    .get("statement_run_token")
                    .and_then(Value::as_str)
                    == Some(token)
                && grant
                    .parameters
                    .get("backend_index")
                    .and_then(Value::as_u64)
                    == Some(index as u64)
                && match attempt {
                    Some(id) => {
                        grant.parameters.get("attempt_id").and_then(Value::as_u64) == Some(id)
                    }
                    None => !grant
                        .parameters
                        .as_object()
                        .is_some_and(|object| object.contains_key("attempt_id")),
                }
        });
        let grant = matching
            .next()
            .context("observation was not declared for this exact target")?;
        ensure!(
            matching.next().is_none(),
            "ambiguous Execution observation target"
        );
        ensure!(
            grant
                .parameters
                .get("target_session_id")
                .and_then(Value::as_str)
                == Some(active.runner.declaration().session_id.as_str()),
            "observation names another backend session"
        );
        let root = Path::new(
            grant
                .parameters
                .get("root")
                .and_then(Value::as_str)
                .context("observation lacks its private transport")?,
        );
        ensure!(root.is_absolute(), "observation transport is not absolute");
        let name = match attempt {
            Some(id) => format!("{token}-be{index}-attempt{id}.json"),
            None => format!("{token}-be{index}.json"),
        };
        let path = root.join(name);
        let Some(value) = read_private_action_json(&path)? else {
            return Ok(None);
        };
        let binding: novarocks_dev_controls::target_binding::StatementExecutionBinding =
            serde_json::from_value(value)?;
        binding.validate()?;
        ensure!(
            binding.target_session_id == active.runner.declaration().session_id
                && binding.statement_run_token == token
                && binding.backend_index == index
                && active.runner.bound_process()?.as_deref()
                    == Some(binding.worker_process_id.as_str())
                && !attempt.is_some_and(|id| binding.attempt_id != id),
            "observation binding names another process/request/attempt"
        );
        ensure!(
            Instant::now() < self.deadline,
            "Execution observation read completed after original deadline"
        );
        Ok(Some(SelectedObservation {
            binding,
            path,
            grant,
        }))
    }
    fn original_rpc_selection(
        &self,
        index: usize,
        action: &str,
        token: &str,
    ) -> Result<SelectedRpcFault> {
        self.selected_rpc
            .lock()
            .map_err(|_| anyhow::anyhow!("Action selection lock failed"))?
            .get(&(index, action.to_owned(), token.to_owned()))
            .cloned()
            .context("Action was never selected from its original finite role grant")
    }
    pub(crate) fn end_selected_rpc_fault(
        &self,
        index: usize,
        action: &str,
        token: &str,
    ) -> Result<()> {
        let selected = self.original_rpc_selection(index, action, token)?;
        let path = selected.root.join(format!(
            "be-{index}.rpc-fault-{action}.{token}.execution.json"
        ));
        let binding = read_private_action_json(&path)?
            .map(|value| -> Result<_> {
                let binding: novarocks_dev_controls::target_binding::StatementExecutionBinding =
                    serde_json::from_value(value.clone())?;
                binding.validate()?;
                ensure!(
                    binding.target_session_id == selected.session_id
                        && binding.statement_run_token == selected.token
                        && binding.backend_index == selected.index
                        && binding.worker_process_id == selected.process_id,
                    "Action end names another original session/process/request"
                );
                Ok(value)
            })
            .transpose()?;
        // Revocation identifies the already selected finite grant. It contains
        // no invented query identity and never claims query/task actual exit.
        let retirement = serde_json::json!({"schema_version":1,"event":"grant-retired","domain":"native",
            "action":selected.action,"target_session_id":selected.session_id,"target_launch_id":selected.launch_id,
            "statement_run_token":selected.token,"backend_index":selected.index,"worker_process_id":selected.process_id});
        publish_private_action_json(&path.with_extension("retired.json"), &retirement)?;
        if let Some(binding) = binding {
            publish_private_action_json(&path.with_extension("end.json"), &binding)?;
        }
        let mut failures = Vec::new();
        if let Some(closed) = self
            .closed_roles
            .get(&RoleSlot::Backend(index))
            .and_then(|roles| {
                roles
                    .iter()
                    .find(|closed| closed.session_id == selected.session_id)
            })
            && let Err(error) = &closed.result
        {
            failures.push(format!("original role controller cleanup failed: {error}"));
        }
        if Instant::now() >= self.deadline {
            failures.push("Action retirement completed after original deadline".into());
        }
        if !failures.is_empty() {
            bail!(failures.join("; "));
        }
        Ok(())
    }
    pub(crate) fn end_role(&mut self, role: RoleSlot) -> Result<()> {
        if let Some(mut active) = self.active.remove(&role) {
            let session_id = active.runner.declaration().session_id.clone();
            let result = active
                .runner
                .end_and_join()
                .map_err(|error| format!("join role test-session liveness owner: {error}"));
            self.closed_roles
                .entry(role)
                .or_default()
                .push(ClosedRoleLaunch {
                    session_id,
                    result: result.clone(),
                });
            if let Err(error) = result {
                bail!(error);
            }
        } else if let Some(closed) = self.closed_roles.get(&role).and_then(|roles| roles.last())
            && let Err(error) = &closed.result
        {
            bail!(error.clone());
        }
        Ok(())
    }
    pub(crate) fn end_and_join(&mut self) -> Result<()> {
        let mut errors = Vec::new();
        let roles = self.active.keys().copied().collect::<Vec<_>>();
        for role in roles {
            if let Err(error) = self.end_role(role) {
                errors.push(format!("{}: {error:#}", role.label()));
            }
        }
        for (role, closed) in &self.closed_roles {
            for launch in closed {
                if let Err(error) = &launch.result {
                    errors.push(format!(
                        "{} session={}: {error}",
                        role.label(),
                        launch.session_id
                    ));
                }
            }
        }
        if !errors.is_empty() {
            bail!(errors.join("; "));
        }
        Ok(())
    }
}
fn read_private_action_json(path: &Path) -> Result<Option<Value>> {
    let mut options = fs::OpenOptions::new();
    options.read(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK);
    }
    let file = match options.open(path) {
        Ok(file) => file,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error).context("open private Action evidence"),
    };
    let metadata = file.metadata()?;
    ensure!(
        metadata.is_file() && metadata.len() <= 4096,
        "Action evidence must be a bounded regular file"
    );
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        ensure!(
            metadata.permissions().mode() & 0o077 == 0,
            "Action evidence is not private"
        );
    }
    let mut bytes = Vec::new();
    file.take(4097).read_to_end(&mut bytes)?;
    ensure!(bytes.len() <= 4096, "Action evidence exceeds byte bound");
    Ok(Some(
        serde_json::from_slice(&bytes).context("decode Action evidence")?,
    ))
}
impl Drop for ClusterTestSessionPlan {
    fn drop(&mut self) {
        if let Err(error) = self.end_and_join() {
            eprintln!("test session plan cleanup failed: {error:#}");
        }
        if let Some(directory) = self.private_directory.take() {
            let path = directory.keep();
            eprintln!(
                "retained private role test-session inputs and receipts at {}; local experiment owner retains these materials",
                path.display()
            );
        }
    }
}

fn publish_private_action_json(path: &Path, value: &Value) -> Result<()> {
    use std::io::Write;
    let bytes = serde_json::to_vec(value)?;
    ensure!(bytes.len() <= 4096, "Action end exceeds byte bound");
    let mut staging =
        tempfile::NamedTempFile::new_in(path.parent().context("Action end has no parent")?)?;
    staging.write_all(&bytes)?;
    staging.as_file().sync_all()?;
    match staging.persist_noclobber(path) {
        Ok(_) => Ok(()),
        Err(error) if error.error.kind() == std::io::ErrorKind::AlreadyExists => {
            ensure!(
                read_private_action_json(path)?.as_ref() == Some(value),
                "Action end conflicts with an existing record"
            );
            Ok(())
        }
        Err(error) => Err(error.error).context("publish complete Action end"),
    }
}
struct CapturedChild {
    process: std::process::Child,
    exited: bool,
}
impl Drop for CapturedChild {
    fn drop(&mut self) {
        if !self.exited {
            let killed = self.process.kill();
            let waited = self.process.wait();
            if waited.is_err() {
                eprintln!(
                    "configuration probe child cleanup failed: kill={killed:?}; actual_wait={waited:?}"
                );
            }
        }
    }
}

/// Bind each selected cross-package seam to the actual executable. These
/// requirements never grant an action or select another launch.
fn require_role_controls(
    role: SessionRole,
    grants: &[DomainGrant],
    required: &mut Vec<(String, String)>,
) {
    use novarocks_dev_controls::QueryLifecycleFaultKind as Fault;
    let mut require = |owner: &str| {
        if !required
            .iter()
            .any(|(name, cap)| name == owner && cap == "test-controls")
        {
            required.push((owner.into(), "test-controls".into()));
        }
    };
    for grant in grants {
        let action = grant.parameters.get("action").and_then(Value::as_str);
        match (role, grant.domain.as_str()) {
            (_, novarocks_dev_controls::ROLE_LIFECYCLE_DOMAIN | "management-response-write") => {
                require("novarocks-node-management");
            }
            (SessionRole::Coordinator, "native" | "execution-observation") => {
                require("novarocks-dev-controls");
            }
            (SessionRole::Coordinator, "control-rpc") => require("novarocks-coordinator-rpc"),
            (SessionRole::Worker, "subscription-probe") => require("novarocks-worker-rpc"),
            (SessionRole::Worker, "execution-observation") => {
                require("novarocks-worker-execution");
                if matches!(
                    action,
                    Some("task-protocol" | "root-acknowledgement" | "exchange-snapshot")
                ) {
                    require("novarocks-worker-rpc");
                }
            }
            (SessionRole::Worker, "native") => {
                // Execution owns the original finite claim, including claims
                // consumed by a network delivery or a response fault.
                require("novarocks-worker-execution");
                let network = matches!(
                    action,
                    Some(
                        "ingress-hold"
                            | "ingress-receive"
                            | "unused-create-disposal-hold"
                            | "node-execution-owner-panic-on-domain-advance"
                            | "node-execution-owner-panic-on-release"
                            | "node-execution-work-failure-on-domain-advance"
                    )
                ) || matches!(
                    action.and_then(Fault::parse),
                    Some(
                        Fault::RuntimeFilterContributionAckDrop
                            | Fault::RuntimeFilterContributionAckDropRendezvous
                            | Fault::TaskUpdateTerminalAckDrop
                            | Fault::NodeExecutionCreationHeaderAckDrop
                            | Fault::CreateTaskAckDrop
                            | Fault::CreateTaskBeforeWorkerHold
                            | Fault::TaskStatusSubscriptionDrop
                            | Fault::NodeExecutionHeaderBeforeWorkerHold
                            | Fault::FinalNodeExecutionReadHold
                            | Fault::TaskFinalCountersHold
                            | Fault::NodeExecutionReleaseAckHold
                            | Fault::NodeExecutionReleaseAckDrop
                            | Fault::TaskExecutionFailureAfterVisiblePrefix
                            | Fault::RestartAfterNodeExecutionCreationHeader
                            | Fault::CreateTaskRejectedAfterApply
                            | Fault::CreateTaskReceiptForeignTask
                            | Fault::TaskStatusForeignProcess
                            | Fault::ConnectorWriteRootReadBeforeDataFailure
                            | Fault::ConnectorWriteRootReadAfterPrefixFailure
                            | Fault::ExchangeDeliverBeforeRpcHold
                            | Fault::ExchangeDeliveryReceiverHold
                            | Fault::ExchangeDeliverBeforeDemandHold
                    )
                );
                if network {
                    require("novarocks-worker-rpc");
                }
            }
            _ => {}
        }
    }
}

/// Read the actual executable before config/startup. Paths and source revisions are not capability facts.
pub fn check_binary(
    binary: &Path,
    controlled: bool,
    required: &[(String, String)],
    deadline: Instant,
    evidence: &Path,
) -> Result<Value> {
    let directory = evidence
        .parent()
        .context("build-info evidence has no parent")?;
    let mut command = Command::new(binary);
    command.arg("--build-info");
    let capture = capture_command(command, deadline, directory, 65536, "build-info")?;
    publish_build_info_capture(binary, controlled, required, evidence, capture)
}

pub(crate) fn capture_command(
    mut command: Command,
    deadline: Instant,
    directory: &Path,
    max_bytes: u64,
    description: &str,
) -> Result<CommandCapture> {
    ensure!(deadline > Instant::now(), "{description} deadline expired");
    fs::create_dir_all(directory)?;
    let stdout = tempfile::NamedTempFile::new_in(directory)?;
    let stderr = tempfile::NamedTempFile::new_in(directory)?;
    let process = command
        .stdout(Stdio::from(stdout.reopen()?))
        .stderr(Stdio::from(stderr.reopen()?))
        .spawn()
        .with_context(|| {
            format!(
                "run {description} with {}",
                command.get_program().to_string_lossy()
            )
        })?;
    let mut child = CapturedChild {
        process,
        exited: false,
    };
    let (status_result, primary) = loop {
        let output_state = stdout.as_file().metadata().and_then(|out| {
            stderr
                .as_file()
                .metadata()
                .map(|err| out.len() > max_bytes || err.len() > max_bytes)
        });
        let (too_large, output_error) = match output_state {
            Ok(large) => (large, None),
            Err(error) => (
                false,
                Some(format!("observe {description} output: {error}")),
            ),
        };
        match child.process.try_wait() {
            Ok(Some(status)) => {
                child.exited = true;
                break (
                    Ok(status),
                    output_error.or_else(|| {
                        too_large.then(|| format!("{description} exceeded its output bound"))
                    }),
                );
            }
            Ok(None) if Instant::now() < deadline && !too_large && output_error.is_none() => {
                std::thread::sleep(
                    deadline
                        .saturating_duration_since(Instant::now())
                        .min(Duration::from_millis(20)),
                )
            }
            result => {
                let primary = match result {
                    _ if output_error.is_some() => output_error.expect("checked output error"),
                    Err(error) => format!("observe {description} child: {error}"),
                    _ if too_large => format!("{description} exceeded its output bound"),
                    _ => format!("{description} exceeded original deadline"),
                };
                let kill = child.process.kill();
                let actual_wait = child.process.wait();
                child.exited = actual_wait.is_ok();
                break (actual_wait, Some(format!("{primary}; kill={kill:?}")));
            }
        }
    };
    Ok(CommandCapture {
        stdout,
        stderr,
        status_result,
        primary,
    })
}

pub(crate) struct CommandCapture {
    pub stdout: tempfile::NamedTempFile,
    pub stderr: tempfile::NamedTempFile,
    pub status_result: std::io::Result<std::process::ExitStatus>,
    pub primary: Option<String>,
}

// The caller retains the process owner and its original deadline. Publishing
// captured streams and the observed wait outcome precedes semantic admission.
fn publish_build_info_capture(
    binary: &Path,
    controlled: bool,
    required: &[(String, String)],
    evidence: &Path,
    capture: CommandCapture,
) -> Result<Value> {
    let CommandCapture {
        stdout,
        stderr,
        status_result,
        primary,
    } = capture;
    // Keep the actual stdout/stderr on timeout, nonzero exit and capability rejection.
    // persist_noclobber preserves old attempts, including a failed binary's output.
    stdout
        .persist_noclobber(evidence)
        .context("preserve raw build-info output")?;
    stderr
        .persist_noclobber(evidence.with_extension("stderr.log"))
        .context("preserve raw build-info stderr")?;
    let receipt = serde_json::json!({"binary":binary,"argv":["--build-info"],"actual_exit":status_result.as_ref().ok().map(ToString::to_string),"wait_failure":status_result.as_ref().err().map(ToString::to_string),"primary_failure":primary});
    let mut receipt_file = fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(evidence.with_extension("exit.json"))?;
    std::io::Write::write_all(&mut receipt_file, &serde_json::to_vec_pretty(&receipt)?)?;
    let status = match status_result {
        Ok(status) => status,
        Err(wait) => bail!(
            "{}; actual build-info wait failed: {wait}",
            primary.as_deref().unwrap_or("build-info child failed")
        ),
    };
    if let Some(primary) = primary {
        bail!("{primary}; actual_exit={status}");
    }
    ensure!(
        status.success(),
        "build-info child failed with actual status {status}"
    );
    let mut bytes = Vec::new();
    File::open(evidence)?.take(65537).read_to_end(&mut bytes)?;
    ensure!(bytes.len() <= 65536, "build-info exceeds byte bound");
    let value: Value = serde_json::from_slice(&bytes).context("decode native build-info")?;
    validate_binary_info(&value, controlled, required)?;
    Ok(value)
}
fn validate_binary_info(
    value: &Value,
    controlled: bool,
    required: &[(String, String)],
) -> Result<()> {
    ensure!(
        value["schema_version"] == 1 && value["package"] == "novarocks-server",
        "build-info is not the supported Server identity"
    );
    ensure!(
        matches!(
            value["build_kind"].as_str(),
            Some("normal-build" | "test-controls")
        ),
        "binary omitted a supported actual build kind"
    );
    let owners = value["capabilities"]
        .as_array()
        .context("build-info omitted owner capabilities")?;
    let mut by_owner = BTreeMap::new();
    for owner in owners {
        let name = owner["owner"]
            .as_str()
            .context("build-info owner is invalid")?;
        let capabilities = owner["compiled_capabilities"]
            .as_array()
            .context("build-info capability list is invalid")?;
        ensure!(
            by_owner.insert(name, capabilities).is_none(),
            "build-info repeats an owner"
        );
        ensure!(
            capabilities.iter().all(Value::is_string),
            "build-info contains an invalid capability"
        );
    }
    if controlled {
        ensure!(
            by_owner
                .get("novarocks-server")
                .is_some_and(|caps| caps.iter().any(|cap| cap == "test-controls")),
            "controlled executable lacks Server test-controls"
        );
    }
    for (owner, capability) in required {
        ensure!(
            by_owner
                .get(owner.as_str())
                .is_some_and(|caps| caps.iter().any(|cap| cap == capability)),
            "executable lacks required {owner}/{capability}"
        );
    }
    // Unknown profile/compiler facts are retained as unknown. No release certification is inferred.
    ensure!(
        value["actual_cfg"].is_object() && value["explicitly_unknown_settings"].is_array(),
        "build-info omitted actual/unknown build facts"
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn role_grants_require_the_selected_operations_and_keep_one_entry_per_owner() {
        let grant = |domain: &str, action: &str| DomainGrant {
            domain: domain.into(),
            grant_id: "operation".into(),
            parameters: serde_json::json!({"action":action}),
        };
        let mut required = vec![];
        require_role_controls(
            SessionRole::Coordinator,
            &[
                grant("execution-observation", "bind-reader-marker"),
                grant("control-rpc", "subscription-liveness"),
            ],
            &mut required,
        );
        let owners = |required: &[(String, String)]| {
            required
                .iter()
                .map(|(owner, _)| owner.clone())
                .collect::<Vec<_>>()
        };
        assert_eq!(
            owners(&required),
            ["novarocks-dev-controls", "novarocks-coordinator-rpc"]
        );
        required.clear();
        require_role_controls(
            SessionRole::Worker,
            &[grant("native", "preparation-hold")],
            &mut required,
        );
        assert_eq!(owners(&required), ["novarocks-worker-execution"]);
        required.clear();
        require_role_controls(
            SessionRole::Worker,
            &[grant("native", "ingress-receive")],
            &mut required,
        );
        assert_eq!(
            owners(&required),
            ["novarocks-worker-execution", "novarocks-worker-rpc"]
        );
        required.clear();
        require_role_controls(
            SessionRole::Worker,
            &[
                grant("native", "ingress-hold"),
                grant("subscription-probe", "subscription-liveness"),
            ],
            &mut required,
        );
        assert_eq!(
            owners(&required),
            ["novarocks-worker-execution", "novarocks-worker-rpc"]
        );
    }
    fn info(kind: &str, caps: Vec<&str>) -> Value {
        serde_json::json!({"schema_version":1,"package":"novarocks-server","build_kind":kind,"capabilities":[{"owner":"novarocks-server","compiled_capabilities":caps}],"actual_cfg":{},"declared_profile":null,"explicitly_unknown_settings":["final_lto"]})
    }
    fn reserve_rpc_role(
        plan: &mut ClusterTestSessionPlan,
        index: usize,
        tokens: &[&str],
    ) -> RoleLaunchReference {
        let root = plan.reserve_transport("rpc-retirement-test").unwrap();
        let reference = plan.reserve_launch(RoleSlot::Backend(index)).unwrap();
        let grants=tokens.iter().enumerate().map(|(ordinal,token)|DomainGrant {
            domain:"native".into(),grant_id:format!("be-{index}-{ordinal}"),
            parameters:serde_json::json!({"action":"create-task-ack-drop","root":root,"backend_index":index,
                "statement_run_token":token,"target_session_id":reference.session_id}),
        }).collect();
        plan.authorize_launch(&reference, grants, vec![]).unwrap();
        reference
    }
    fn start_role_hello(
        plan: &mut ClusterTestSessionPlan,
        index: usize,
    ) -> std::os::unix::net::UnixStream {
        start_role_hello_at(plan, RoleSlot::Backend(index))
    }
    fn start_role_hello_at(
        plan: &mut ClusterTestSessionPlan,
        role: RoleSlot,
    ) -> std::os::unix::net::UnixStream {
        use std::io::Write;
        let intent = plan.take_next_launch(role).unwrap();
        let declaration = intent.declaration;
        let runner = RunnerSession::start_until(declaration.clone(), plan.deadline).unwrap();
        let mut peer =
            std::os::unix::net::UnixStream::connect(&declaration.liveness_socket).unwrap();
        peer.set_write_timeout(Some(
            plan.deadline.saturating_duration_since(Instant::now()),
        ))
        .unwrap();
        let body=serde_json::to_vec(&serde_json::json!({"kind":"hello","session_id":declaration.session_id,
            "launch_id":declaration.launch_id,"role":declaration.role,
            "process_id":match role { RoleSlot::Coordinator => novarocks_cluster_types::testkit::coordinator_process_id().to_string(), RoleSlot::Backend(_) => novarocks_cluster_types::testkit::worker_process_id().to_string() },"handshake_secret":declaration.handshake_secret})).unwrap();
        peer.write_all(&(body.len() as u32).to_be_bytes()).unwrap();
        peer.write_all(&body).unwrap();
        while runner.bound_process().unwrap().is_none() {
            assert!(Instant::now() < plan.deadline);
            std::thread::sleep(Duration::from_millis(5));
        }
        plan.active.insert(
            role,
            ActiveLaunch {
                runner,
                grants: declaration.domain_grants,
            },
        );
        peer
    }
    #[test]
    fn mv_expiry_binding_requires_current_authenticated_fe_and_exact_grant() {
        let mut plan =
            ClusterTestSessionPlan::new(Instant::now() + Duration::from_secs(10)).unwrap();
        let directory = plan.reserve_transport("mv-outcome-test").unwrap();
        let reference = plan.reserve_launch(RoleSlot::Coordinator).unwrap();
        plan.authorize_launch(&reference, vec![DomainGrant { domain:"mv".into(), grant_id:"outcome-a".into(),
            parameters:serde_json::json!({"action":"document-expiry","token":"expiry-proof","catalog":"ice","namespace":"ns","mv":"orders","directory":directory}) }], vec![]).unwrap();
        // Merely planning a matching grant is insufficient.
        assert!(
            plan.mv_document_expiry_binding("outcome-a", "ice", "ns", "orders", &directory)
                .is_err()
        );
        let peer = start_role_hello_at(&mut plan, RoleSlot::Coordinator);
        let receipt = plan
            .mv_document_expiry_binding("outcome-a", "ice", "ns", "orders", &directory)
            .unwrap();
        assert_eq!(receipt.session_id, reference.session_id);
        assert_eq!(
            receipt,
            plan.process_receipt(RoleSlot::Coordinator)
                .unwrap()
                .unwrap()
        );
        for (grant, catalog, namespace, mv, path) in [
            ("different", "ice", "ns", "orders", directory.clone()),
            ("outcome-a", "other", "ns", "orders", directory.clone()),
            ("outcome-a", "ice", "other", "orders", directory.clone()),
            ("outcome-a", "ice", "ns", "other", directory.clone()),
            ("outcome-a", "ice", "ns", "orders", directory.join("other")),
        ] {
            assert!(
                plan.mv_document_expiry_binding(grant, catalog, namespace, mv, &path)
                    .is_err()
            );
        }
        plan.active.get_mut(&RoleSlot::Coordinator).unwrap().grants[0].domain =
            "another-domain".into();
        assert!(
            plan.mv_document_expiry_binding("outcome-a", "ice", "ns", "orders", &directory)
                .is_err()
        );
        plan.active.get_mut(&RoleSlot::Coordinator).unwrap().grants[0].domain = "mv".into();
        plan.active.get_mut(&RoleSlot::Coordinator).unwrap().grants[0].parameters["action"] =
            serde_json::json!("recovery-hold");
        assert!(
            plan.mv_document_expiry_binding("outcome-a", "ice", "ns", "orders", &directory)
                .is_err()
        );
        plan.end_role(RoleSlot::Coordinator).unwrap();
        assert!(
            plan.mv_document_expiry_binding("outcome-a", "ice", "ns", "orders", &directory)
                .is_err()
        );
        drop(peer);
    }

    #[test]
    fn three_selected_permissions_with_only_two_actual_bindings_retire_without_fake_execution() {
        let mut plan =
            ClusterTestSessionPlan::new(Instant::now() + Duration::from_secs(5)).unwrap();
        for index in 0..3 {
            reserve_rpc_role(&mut plan, index, &["statement-a", "statement-b"]);
        }
        let peers = (0..3)
            .map(|index| start_role_hello(&mut plan, index))
            .collect::<Vec<_>>();
        for index in 0..3 {
            plan.validate_rpc_fault_target(index, "create-task-ack-drop", "statement-a")
                .unwrap();
            let selected = plan
                .original_rpc_selection(index, "create-task-ack-drop", "statement-a")
                .unwrap();
            let path = selected.root.join(format!(
                "be-{index}.rpc-fault-create-task-ack-drop.statement-a.execution.json"
            ));
            if index < 2 {
                let binding =
                    novarocks_dev_controls::target_binding::StatementExecutionBinding::new(
                        selected.session_id.clone(),
                        "statement-a".into(),
                        index,
                        selected.process_id.parse().unwrap(),
                        novarocks_execution_types::QueryExecutionId::new(
                            novarocks_execution_types::QueryId::new(7, 9),
                            novarocks_execution_types::AttemptId::new(1).unwrap(),
                        )
                        .unwrap(),
                    )
                    .unwrap();
                binding.write_private(&path).unwrap();
            }
            plan.end_selected_rpc_fault(index, "create-task-ack-drop", "statement-a")
                .unwrap();
            plan.end_selected_rpc_fault(index, "create-task-ack-drop", "statement-a")
                .unwrap();
            let retired = read_private_action_json(&path.with_extension("retired.json"))
                .unwrap()
                .unwrap();
            assert!(retired.get("query_id_hi").is_none() && retired.get("attempt_id").is_none());
            assert!(!path.with_extension("hit.json").exists());
            assert_eq!(path.exists(), index < 2);
            assert_eq!(path.with_extension("end.json").exists(), index < 2);
            plan.validate_rpc_fault_target(index, "create-task-ack-drop", "statement-b")
                .unwrap();
            assert!(
                plan.end_selected_rpc_fault(index, "create-task-ack-drop", "unknown")
                    .is_err()
            );
        }
        plan.end_and_join().unwrap();
        drop(peers);
    }
    #[test]
    fn original_selection_retirement_never_targets_the_successor_launch() {
        let mut plan =
            ClusterTestSessionPlan::new(Instant::now() + Duration::from_secs(5)).unwrap();
        let original = reserve_rpc_role(&mut plan, 0, &["statement-a"]);
        let successor = reserve_rpc_role(&mut plan, 0, &["statement-b"]);
        let old_peer = start_role_hello(&mut plan, 0);
        plan.validate_rpc_fault_target(0, "create-task-ack-drop", "statement-a")
            .unwrap();
        let old_selection = plan
            .original_rpc_selection(0, "create-task-ack-drop", "statement-a")
            .unwrap();
        plan.end_role(RoleSlot::Backend(0)).unwrap();
        drop(old_peer);
        let new_peer = start_role_hello(&mut plan, 0);
        plan.validate_rpc_fault_target(0, "create-task-ack-drop", "statement-b")
            .unwrap();
        plan.end_selected_rpc_fault(0, "create-task-ack-drop", "statement-a")
            .unwrap();
        assert!(
            plan.read_rpc_evidence(0, "create-task-ack-drop", "statement-a", true)
                .is_err()
        );
        let current = plan.active.get(&RoleSlot::Backend(0)).unwrap();
        assert_eq!(
            current.runner.declaration().session_id,
            successor.session_id
        );
        assert_ne!(
            current.runner.bound_process().unwrap().unwrap(),
            old_selection.process_id
        );
        assert_eq!(old_selection.session_id, original.session_id);
        let new_selection = plan
            .original_rpc_selection(0, "create-task-ack-drop", "statement-b")
            .unwrap();
        assert!(
            !new_selection
                .root
                .join("be-0.rpc-fault-create-task-ack-drop.statement-b.execution.retired.json")
                .exists()
        );
        plan.end_and_join().unwrap();
        drop(new_peer);
    }
    #[test]
    fn first_role_controller_cleanup_error_remains_failed_after_actual_join() {
        let mut plan =
            ClusterTestSessionPlan::new(Instant::now() + Duration::from_secs(5)).unwrap();
        reserve_rpc_role(&mut plan, 0, &["statement-a"]);
        let peer = start_role_hello(&mut plan, 0);
        plan.validate_rpc_fault_target(0, "create-task-ack-drop", "statement-a")
            .unwrap();
        let socket = plan.active[&RoleSlot::Backend(0)]
            .runner
            .declaration()
            .liveness_socket
            .clone();
        fs::remove_file(&socket).unwrap();
        fs::write(&socket, b"owned replacement is not the original socket").unwrap();
        let first = plan.end_role(RoleSlot::Backend(0)).unwrap_err().to_string();
        assert!(first.contains("replaced"));
        assert_eq!(
            plan.end_role(RoleSlot::Backend(0)).unwrap_err().to_string(),
            first
        );
        assert!(
            plan.end_selected_rpc_fault(0, "create-task-ack-drop", "statement-a")
                .is_err()
        );
        assert!(plan.end_and_join().is_err());
        assert!(plan.active.is_empty());
        drop(peer);
    }

    #[test]
    fn native_fault_reads_each_candidate_on_its_original_submission() {
        use crate::native_fault::{NativeFaultWindow, Requirement};
        let mut plan =
            ClusterTestSessionPlan::new(Instant::now() + Duration::from_secs(5)).unwrap();
        const ACTION: &str = "create-task-ack-drop";
        for index in 0..2 {
            reserve_rpc_role(&mut plan, index, &["first", "next"]);
        }
        let peers = (0..2)
            .map(|i| start_role_hello(&mut plan, i))
            .collect::<Vec<_>>();
        for index in 0..2 {
            for token in ["first", "next"] {
                plan.validate_rpc_fault_target(index, ACTION, token)
                    .unwrap();
            }
        }
        let selected = plan.original_rpc_selection(0, ACTION, "first").unwrap();
        let path = selected
            .root
            .join("be-0.rpc-fault-create-task-ack-drop.first.execution.json");
        let binding = StatementExecutionBinding::new(
            selected.session_id,
            "first".into(),
            0,
            selected.process_id.parse().unwrap(),
            novarocks_execution_types::QueryExecutionId::new(
                novarocks_execution_types::QueryId::new(7, 9),
                novarocks_execution_types::AttemptId::new(1).unwrap(),
            )
            .unwrap(),
        )
        .unwrap();
        binding.write_private(&path).unwrap();
        let mut owner = OriginalLaunchOwner(plan);
        let window = || NativeFaultWindow::new(ACTION, "first", [0, 1], Requirement::MatchedReplay);
        let mut poll = window();
        assert!(!poll.poll(&owner).unwrap());
        assert!(window().finish(&owner).is_err());
        let hit = serde_json::json!({"schema_version":1,"event":"hit","domain":"native","action":ACTION,
            "grant_id":selected.grant_id,"launch_id":selected.launch_id,"binding":binding});
        let mut exit = hit.clone();
        exit["event"] = serde_json::json!("exit");
        exit["reason"] = serde_json::json!("matched");
        let hit_path = path.with_extension("hit.json");
        let exit_path = path.with_extension("exit.json");
        publish_private_action_json(&exit_path, &exit).unwrap();
        assert!(!poll.poll(&owner).unwrap());
        assert!(window().finish(&owner).is_err());
        publish_private_action_json(&hit_path, &hit).unwrap();
        assert!(poll.poll(&owner).unwrap());
        assert_eq!(window().finish(&owner).unwrap(), vec![binding]);
        assert!(
            NativeFaultWindow::new(ACTION, "next", [0], Requirement::Hit)
                .finish(&owner)
                .is_err()
        );
        fs::remove_file(&exit_path).unwrap();
        assert!(window().finish(&owner).is_err());
        assert!(poll.poll(&owner).is_err());
        exit["reason"] = serde_json::json!("closed");
        publish_private_action_json(&exit_path, &exit).unwrap();
        assert!(window().poll(&owner).is_err());
        fs::remove_file(&exit_path).unwrap();
        exit["binding"]["attempt_id"] = serde_json::json!(2);
        publish_private_action_json(&exit_path, &exit).unwrap();
        assert!(
            window()
                .finish(&owner)
                .unwrap_err()
                .to_string()
                .contains("conflicts")
        );
        let deadline = owner.0.deadline;
        owner.0.deadline = Instant::now();
        assert!(!owner.0.rpc_fault_hit(1, ACTION, "first").unwrap());
        assert!(owner.0.read_rpc_evidence(1, ACTION, "first", true).is_err());
        owner.0.deadline = deadline;
        owner.0.end_and_join().unwrap();
        drop(peers);
    }

    struct OriginalLaunchOwner(ClusterTestSessionPlan);

    impl crate::TestClusterOwner for OriginalLaunchOwner {
        fn native_fault_evidence(
            &self,
            index: usize,
            action: &'static str,
            token: &str,
        ) -> Result<NativeFaultEvidence> {
            self.0.read_rpc_evidence(index, action, token, true)
        }

        fn target_host(&self) -> Option<&str> {
            None
        }
        fn target_port(&self) -> Option<u16> {
            None
        }
        fn role_launch_progress(
            &self,
            role: RoleSlot,
            reference: &RoleLaunchReference,
        ) -> Result<RoleLaunchProgress> {
            self.0.role_launch_progress(role, reference)
        }
        fn retire_unissued_role_launch(
            &mut self,
            role: RoleSlot,
            reference: &RoleLaunchReference,
        ) -> Result<()> {
            self.0.retire_unissued_role_launch(role, reference)
        }
    }

    #[test]
    fn skipped_launch_cannot_shift_a_later_original_grant_or_retire_its_issued_owner() {
        let mut plan =
            ClusterTestSessionPlan::new(Instant::now() + Duration::from_secs(10)).unwrap();
        let directory = plan.reserve_transport("skipped-launch").unwrap();
        let grant = |name: &str| DomainGrant {
            domain: "mv".into(),
            grant_id: format!("outcome-{name}"),
            parameters: serde_json::json!({"action":"document-expiry","token":"expiry-proof","catalog":"ice","namespace":"ns","mv":name,"directory":directory}),
        };
        let a = plan
            .declare_launch(RoleSlot::Coordinator, vec![grant("a")], vec![])
            .unwrap();
        let b = plan
            .declare_launch(RoleSlot::Coordinator, vec![grant("b")], vec![])
            .unwrap();
        plan.validate_and_freeze(1).unwrap();
        let foreign = RoleLaunchReference {
            session_id: a.session_id.clone(),
            process_receipt: directory.join("foreign.process.json"),
        };
        assert!(
            plan.retire_unissued_role_launch(RoleSlot::Coordinator, &foreign)
                .is_err()
        );
        assert!(
            plan.retire_unissued_role_launch(RoleSlot::Backend(0), &a)
                .is_err()
        );
        assert_eq!(
            plan.role_launch_progress(RoleSlot::Coordinator, &a)
                .unwrap(),
            RoleLaunchProgress::Reserved
        );
        assert!(!a.process_receipt.exists());
        assert!(!b.process_receipt.exists());
        let probe = tempfile::TempDir::new().unwrap();
        let missing_binary = probe.path().join("never-created-server");
        assert!(
            plan.prepare_launch(
                RoleSlot::Coordinator,
                &missing_binary,
                &probe.path().join("failed-build-info.json"),
                plan.deadline,
            )
            .is_err()
        );
        assert_eq!(
            plan.role_launch_progress(RoleSlot::Coordinator, &a)
                .unwrap(),
            RoleLaunchProgress::Reserved
        );
        assert!(!a.process_receipt.exists());
        // The runner's common step-exit author consults this exact original owner.
        let mut owner = OriginalLaunchOwner(plan);
        assert!(
            crate::TestClusterOwner::retire_unissued_role_launch_if_reserved(
                &mut owner,
                RoleSlot::Coordinator,
                &foreign,
            )
            .is_err()
        );
        assert!(
            crate::TestClusterOwner::retire_unissued_role_launch_if_reserved(
                &mut owner,
                RoleSlot::Backend(0),
                &a,
            )
            .is_err()
        );
        assert!(
            crate::TestClusterOwner::retire_unissued_role_launch_if_reserved(
                &mut owner,
                RoleSlot::Coordinator,
                &a,
            )
            .unwrap()
        );
        let plan = &mut owner.0;
        assert_eq!(
            plan.role_launch_progress(RoleSlot::Coordinator, &a)
                .unwrap(),
            RoleLaunchProgress::RetiredUnissued
        );
        assert!(
            plan.retire_unissued_role_launch(RoleSlot::Coordinator, &a)
                .is_err()
        );
        assert_eq!(
            plan.role_launch_progress(RoleSlot::Coordinator, &b)
                .unwrap(),
            RoleLaunchProgress::Reserved
        );
        assert!(
            plan.mv_document_expiry_binding("outcome-b", "ice", "ns", "b", &directory)
                .is_err()
        );
        // The original next-role author binds B, never A's skipped declaration.
        let peer = start_role_hello_at(plan, RoleSlot::Coordinator);
        let receipt = plan
            .mv_document_expiry_binding("outcome-b", "ice", "ns", "b", &directory)
            .unwrap();
        assert_eq!(receipt.session_id, b.session_id);
        assert_eq!(
            plan.role_launch_progress(RoleSlot::Coordinator, &b)
                .unwrap(),
            RoleLaunchProgress::Issued
        );
        assert!(
            plan.mv_document_expiry_binding("outcome-a", "ice", "ns", "a", &directory)
                .is_err()
        );
        assert!(
            plan.retire_unissued_role_launch(RoleSlot::Coordinator, &b)
                .is_err()
        );
        assert_eq!(
            plan.process_receipt(RoleSlot::Coordinator)
                .unwrap()
                .unwrap(),
            receipt
        );
        assert_eq!(
            plan.mv_document_expiry_binding("outcome-b", "ice", "ns", "b", &directory)
                .unwrap(),
            receipt
        );
        plan.end_role(RoleSlot::Coordinator).unwrap();
        assert!(
            plan.retire_unissued_role_launch(RoleSlot::Coordinator, &b)
                .is_err()
        );
        assert!(
            plan.mv_document_expiry_binding("outcome-b", "ice", "ns", "b", &directory)
                .is_err()
        );
        assert!(
            !crate::TestClusterOwner::retire_unissued_role_launch_if_reserved(
                &mut owner,
                RoleSlot::Coordinator,
                &b,
            )
            .unwrap()
        );
        drop(peer);
    }

    #[test]
    fn an_ordinary_unissued_slot_can_retire_without_changing_the_next_controlled_slot() {
        let mut plan =
            ClusterTestSessionPlan::new(Instant::now() + Duration::from_secs(2)).unwrap();
        let issued_ordinary = plan.reserve_launch(RoleSlot::Coordinator).unwrap();
        plan.authorize_ordinary_launch(&issued_ordinary).unwrap();
        let a = plan.reserve_launch(RoleSlot::Coordinator).unwrap();
        plan.authorize_ordinary_launch(&a).unwrap();
        let b = plan
            .declare_launch(
                RoleSlot::Coordinator,
                vec![DomainGrant {
                    domain: "statement-observation".into(),
                    grant_id: "original-b".into(),
                    parameters: serde_json::json!({"action":"observe"}),
                }],
                vec![],
            )
            .unwrap();
        plan.validate_and_freeze(1).unwrap();
        let original = plan.take_next_launch(RoleSlot::Coordinator).unwrap();
        assert!(original.ordinary);
        assert_eq!(original.reference.session_id, issued_ordinary.session_id);
        assert!(
            plan.retire_unissued_role_launch(RoleSlot::Coordinator, &issued_ordinary)
                .is_err()
        );
        assert_eq!(
            plan.role_launch_progress(RoleSlot::Coordinator, &issued_ordinary)
                .unwrap(),
            RoleLaunchProgress::Issued
        );
        plan.retire_unissued_role_launch(RoleSlot::Coordinator, &a)
            .unwrap();
        let next = plan.take_next_launch(RoleSlot::Coordinator).unwrap();
        assert_eq!(next.reference.session_id, b.session_id);
        assert_eq!(next.reference.process_receipt, b.process_receipt);
        assert!(!next.ordinary);
        assert_eq!(next.declaration.domain_grants[0].grant_id, "original-b");
        assert_eq!(
            plan.role_launch_progress(RoleSlot::Coordinator, &a)
                .unwrap(),
            RoleLaunchProgress::RetiredUnissued
        );
        assert_eq!(
            plan.role_launch_progress(RoleSlot::Coordinator, &b)
                .unwrap(),
            RoleLaunchProgress::Issued
        );
        assert!(
            plan.retire_unissued_role_launch(RoleSlot::Coordinator, &b)
                .is_err()
        );
        assert!(
            !b.process_receipt.exists(),
            "issuing a declaration is not process start"
        );
    }

    #[test]
    fn skipped_worker_launch_keeps_its_successor_and_the_issued_coordinator_original() {
        let mut plan =
            ClusterTestSessionPlan::new(Instant::now() + Duration::from_secs(10)).unwrap();
        let fe = plan.reserve_launch(RoleSlot::Coordinator).unwrap();
        plan.authorize_ordinary_launch(&fe).unwrap();
        let a = reserve_rpc_role(&mut plan, 1, &["statement-a"]);
        let a_post = reserve_rpc_role(&mut plan, 1, &["statement-a-post"]);
        let b = reserve_rpc_role(&mut plan, 1, &["statement-b"]);
        plan.validate_and_freeze(2).unwrap();
        let original_fe = plan.take_next_launch(RoleSlot::Coordinator).unwrap();
        assert_eq!(original_fe.reference.session_id, fe.session_id);
        assert!(!fe.process_receipt.exists(), "issued is not process start");
        let probe = tempfile::TempDir::new().unwrap();
        assert!(
            plan.prepare_launch(
                RoleSlot::Backend(1),
                &probe.path().join("never-created-server"),
                &probe.path().join("failed-build-info.json"),
                plan.deadline,
            )
            .is_err()
        );
        assert_eq!(
            plan.role_launch_progress(RoleSlot::Backend(1), &a).unwrap(),
            RoleLaunchProgress::Reserved
        );
        let mut owner = OriginalLaunchOwner(plan);
        assert!(
            crate::TestClusterOwner::retire_unissued_role_launch_if_reserved(
                &mut owner,
                RoleSlot::Coordinator,
                &a,
            )
            .is_err()
        );
        assert!(
            crate::TestClusterOwner::retire_unissued_role_launch_if_reserved(
                &mut owner,
                RoleSlot::Backend(1),
                &a,
            )
            .unwrap()
        );
        assert_eq!(
            owner
                .0
                .role_launch_progress(RoleSlot::Backend(1), &a)
                .unwrap(),
            RoleLaunchProgress::RetiredUnissued
        );
        assert_eq!(
            owner
                .0
                .role_launch_progress(RoleSlot::Backend(1), &a_post)
                .unwrap(),
            RoleLaunchProgress::Reserved
        );
        assert!(
            crate::TestClusterOwner::retire_unissued_role_launch_if_reserved(
                &mut owner,
                RoleSlot::Backend(1),
                &a_post,
            )
            .unwrap()
        );
        assert_eq!(
            owner
                .0
                .role_launch_progress(RoleSlot::Backend(1), &a_post)
                .unwrap(),
            RoleLaunchProgress::RetiredUnissued
        );
        assert_eq!(
            owner
                .0
                .role_launch_progress(RoleSlot::Backend(1), &b)
                .unwrap(),
            RoleLaunchProgress::Reserved
        );
        assert!(
            !crate::TestClusterOwner::retire_unissued_role_launch_if_reserved(
                &mut owner,
                RoleSlot::Coordinator,
                &fe,
            )
            .unwrap()
        );
        assert_eq!(
            owner
                .0
                .role_launch_progress(RoleSlot::Coordinator, &fe)
                .unwrap(),
            RoleLaunchProgress::Issued
        );
        assert_eq!(original_fe.reference.process_receipt, fe.process_receipt);
        assert!(!fe.process_receipt.exists());
        assert!(!a.process_receipt.exists());
        assert!(!a_post.process_receipt.exists());
        let peer = start_role_hello_at(&mut owner.0, RoleSlot::Backend(1));
        let receipt = owner
            .0
            .process_receipt(RoleSlot::Backend(1))
            .unwrap()
            .unwrap();
        assert_eq!(receipt.session_id, b.session_id);
        assert_eq!(
            owner
                .0
                .domain_secret(RoleSlot::Backend(1), "native", "statement_run_token")
                .unwrap(),
            Some("statement-b".into())
        );
        assert!(
            !crate::TestClusterOwner::retire_unissued_role_launch_if_reserved(
                &mut owner,
                RoleSlot::Backend(1),
                &b,
            )
            .unwrap()
        );
        assert_eq!(
            owner
                .0
                .role_launch_progress(RoleSlot::Coordinator, &fe)
                .unwrap(),
            RoleLaunchProgress::Issued
        );
        owner.0.end_role(RoleSlot::Backend(1)).unwrap();
        drop(peer);
        drop(original_fe);
    }

    #[test]
    fn compiled_capabilities_do_not_grant_runtime_authority() {
        validate_binary_info(&info("normal-build", vec![]), false, &[]).unwrap();
        validate_binary_info(&info("test-controls", vec!["test-controls"]), false, &[]).unwrap();
        assert!(validate_binary_info(&info("normal-build", vec![]), true, &[]).is_err());
        assert!(validate_binary_info(&info("runner", vec![]), false, &[]).is_err());
        assert!(
            validate_binary_info(
                &info("test-controls", vec!["test-controls"]),
                true,
                &[("unavailable-owner".into(), "unavailable-capability".into())]
            )
            .is_err()
        );
        validate_binary_info(&info("test-controls", vec!["test-controls"]), true, &[]).unwrap();
    }
    #[test]
    fn launch_intents_are_finite_frozen_and_do_not_create_receipts_before_hello() {
        let mut plan =
            ClusterTestSessionPlan::new(Instant::now() + Duration::from_secs(2)).unwrap();
        let reference = plan
            .declare_launch(
                RoleSlot::Backend(0),
                vec![DomainGrant {
                    domain: "native".into(),
                    grant_id: "selected".into(),
                    parameters: serde_json::json!({"action":"fixture"}),
                }],
                vec![],
            )
            .unwrap();
        assert!(!reference.process_receipt.exists());
        plan.validate_and_freeze(1).unwrap();
        assert!(
            plan.declare_launch(RoleSlot::Coordinator, vec![], vec![])
                .is_err()
        );
        assert!(plan.validate_and_freeze(1).is_err());
    }
    #[test]
    fn missing_authorization_and_foreign_launch_references_fail_before_start() {
        let mut plan =
            ClusterTestSessionPlan::new(Instant::now() + Duration::from_secs(2)).unwrap();
        let reference = plan.reserve_launch(RoleSlot::Coordinator).unwrap();
        assert!(plan.validate_and_freeze(1).is_err());
        assert!(!reference.process_receipt.exists());
        let foreign = RoleLaunchReference {
            session_id: reference.session_id.clone(),
            process_receipt: PathBuf::from("/tmp/foreign.process.json"),
        };
        assert!(plan.authorize_launch(&foreign, vec![], vec![]).is_err());
        plan.authorize_launch(
            &reference,
            vec![DomainGrant {
                domain: "statement-observation".into(),
                grant_id: "observe".into(),
                parameters: serde_json::json!({"action":"observe","bearer_secret":"a".repeat(32)}),
            }],
            vec![],
        )
        .unwrap();
        assert!(plan.authorize_launch(&reference, vec![], vec![]).is_err());
        plan.validate_and_freeze(1).unwrap();
    }
    #[cfg(unix)]
    fn executable(directory: &Path, body: &str) -> PathBuf {
        use std::os::unix::fs::PermissionsExt;
        let path = directory.join("probe");
        fs::write(&path, format!("#!/bin/sh\n{body}\n")).unwrap();
        fs::set_permissions(&path, fs::Permissions::from_mode(0o700)).unwrap();
        path
    }
    #[test]
    #[cfg(unix)]
    fn compiled_capabilities_are_self_reported_without_creating_role_authority() {
        let directory = tempfile::tempdir().unwrap();
        let native = info("test-controls", vec!["test-controls"]).to_string();
        let binary = executable(directory.path(), &format!("printf '%s' '{}'", native));
        let deadline = Instant::now() + Duration::from_secs(2);
        let mut plan = ClusterTestSessionPlan::new(deadline).unwrap();
        let reference = plan.reserve_launch(RoleSlot::Backend(0)).unwrap();
        plan.authorize_uncontrolled_launch(
            &reference,
            vec![("novarocks-server".into(), "test-controls".into())],
        )
        .unwrap();
        plan.validate_and_freeze(1).unwrap();
        assert!(
            plan.prepare_launch(
                RoleSlot::Backend(0),
                &binary,
                &directory.path().join("inert.json"),
                deadline
            )
            .unwrap()
            .is_none()
        );
        assert!(
            plan.process_receipt(RoleSlot::Backend(0))
                .unwrap()
                .is_none()
        );
        assert!(!reference.process_receipt.exists());
        assert!(plan.active.is_empty());
        assert!(
            plan.prepare_launch(
                RoleSlot::Backend(0),
                &binary,
                &directory.path().join("reuse.json"),
                deadline
            )
            .is_err()
        );
        let mut normal = ClusterTestSessionPlan::new(deadline).unwrap();
        let reference = normal.reserve_launch(RoleSlot::Backend(0)).unwrap();
        normal.authorize_ordinary_launch(&reference).unwrap();
        normal.validate_and_freeze(1).unwrap();
        assert!(
            normal
                .prepare_launch(
                    RoleSlot::Backend(0),
                    &binary,
                    &directory.path().join("normal.json"),
                    deadline
                )
                .unwrap()
                .is_none()
        );
        assert!(normal.active.is_empty());
        assert!(!reference.process_receipt.exists());
    }
    #[test]
    #[cfg(unix)]
    fn build_info_timeout_actually_reaps_and_preserves_failure_output() {
        let directory = tempfile::tempdir().unwrap();
        let binary = executable(directory.path(), "exec sleep 5");
        let evidence = directory.path().join("attempt.json");
        let began = Instant::now();
        let error = check_binary(
            &binary,
            false,
            &[],
            began + Duration::from_millis(60),
            &evidence,
        )
        .unwrap_err();
        assert!(error.to_string().contains("original deadline"));
        assert!(began.elapsed() < Duration::from_secs(2));
        assert!(evidence.exists());
        assert!(evidence.with_extension("stderr.log").exists());
        let exit: Value =
            serde_json::from_slice(&fs::read(evidence.with_extension("exit.json")).unwrap())
                .unwrap();
        assert!(exit["actual_exit"].is_string());
        assert!(
            !exit["actual_exit"]
                .as_str()
                .unwrap()
                .contains("exit status: 0")
        );
    }
    #[test]
    #[cfg(unix)]
    fn capability_rejection_keeps_the_original_rpc_output_and_cannot_overwrite_it() {
        let directory = tempfile::tempdir().unwrap();
        let native = info("normal-build", vec![]).to_string();
        // This unit starts at the capture-publication boundary: these are
        // build-info format bytes and an ExitStatus fixture, not an observed
        // Server process. The public probe/launch integration and original
        // deadline/kill/wait test retain subprocess coverage.
        use std::os::unix::process::ExitStatusExt;
        let binary = directory.path().join("capture-fixture-not-executed");
        let evidence = directory.path().join("attempt.json");
        let capture = || {
            let mut stdout = tempfile::NamedTempFile::new_in(directory.path()).unwrap();
            std::io::Write::write_all(stdout.as_file_mut(), native.as_bytes()).unwrap();
            CommandCapture {
                stdout,
                stderr: tempfile::NamedTempFile::new_in(directory.path()).unwrap(),
                status_result: Ok(std::process::ExitStatus::from_raw(0)),
                primary: None,
            }
        };
        let diagnostics = |result: &Result<Value>| {
            format!(
                "publish_build_info_capture={result:?}; raw_stdout={:?}; raw_stderr={:?}; exit_receipt={:?}",
                fs::read_to_string(&evidence),
                fs::read_to_string(evidence.with_extension("stderr.log")),
                fs::read_to_string(evidence.with_extension("exit.json")),
            )
        };
        let rejected = publish_build_info_capture(&binary, true, &[], &evidence, capture());
        let first_diagnostics = diagnostics(&rejected);
        let error = rejected.expect_err(&first_diagnostics);
        assert_eq!(
            error.to_string(),
            "controlled executable lacks Server test-controls",
            "{first_diagnostics}"
        );
        assert_eq!(
            fs::read_to_string(&evidence).unwrap(),
            native,
            "{first_diagnostics}"
        );
        let overwrite = publish_build_info_capture(&binary, false, &[], &evidence, capture());
        let overwrite_diagnostics = diagnostics(&overwrite);
        let error = overwrite.expect_err(&overwrite_diagnostics);
        assert_eq!(
            error.to_string(),
            "preserve raw build-info output",
            "{overwrite_diagnostics}"
        );
        assert_eq!(
            fs::read_to_string(&evidence).unwrap(),
            native,
            "{overwrite_diagnostics}"
        );
    }
    #[test]
    #[cfg(unix)]
    fn action_evidence_rejects_partial_public_oversized_and_symlink_inputs() {
        use std::os::unix::fs::{PermissionsExt, symlink};
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("action.json");
        assert!(read_private_action_json(&path).unwrap().is_none());
        fs::write(&path, b"{").unwrap();
        fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).unwrap();
        assert!(read_private_action_json(&path).is_err());
        fs::write(&path, b"{}").unwrap();
        assert_eq!(
            read_private_action_json(&path).unwrap(),
            Some(serde_json::json!({}))
        );
        fs::set_permissions(&path, fs::Permissions::from_mode(0o644)).unwrap();
        assert!(read_private_action_json(&path).is_err());
        fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).unwrap();
        fs::write(&path, vec![b' '; 4097]).unwrap();
        assert!(read_private_action_json(&path).is_err());
        let alias = directory.path().join("alias.json");
        symlink(&path, &alias).unwrap();
        assert!(read_private_action_json(&alias).is_err());
    }
    #[test]
    #[cfg(unix)]
    fn exact_action_end_publication_is_private_complete_and_never_replaces_foreign_data() {
        use std::os::unix::fs::PermissionsExt;
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("action.end.json");
        let first = serde_json::json!({"scope":"actual-first"});
        publish_private_action_json(&path, &first).unwrap();
        assert_eq!(
            read_private_action_json(&path).unwrap(),
            Some(first.clone())
        );
        assert_eq!(
            fs::metadata(&path).unwrap().permissions().mode() & 0o777,
            0o600
        );
        publish_private_action_json(&path, &first).unwrap();
        assert!(
            publish_private_action_json(&path, &serde_json::json!({"scope":"foreign"})).is_err()
        );
        assert_eq!(read_private_action_json(&path).unwrap(), Some(first));
        let other = directory.path().join("oversized.end.json");
        assert!(
            publish_private_action_json(&other, &serde_json::json!({"padding":"x".repeat(4096)}))
                .is_err()
        );
        assert!(!other.exists());
    }
}
