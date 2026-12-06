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

use crate::scenario::Scenario;
use anyhow::{Context, Result, ensure};
use novarocks_cluster_harness::LaunchProfile;
use novarocks_cluster_harness::fixture_run::{FixtureRunContext, RUN_CONTEXT_ENV, RunBudget};
use serde::Serialize;
use std::fs::{self, File};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::time::Instant;

pub(crate) fn profile_name(profile: LaunchProfile) -> &'static str {
    match profile {
        LaunchProfile::FaultScenario => "fault-scenario",
        LaunchProfile::Performance => "performance",
    }
}

pub(crate) fn scenario_id(name: &str) -> String {
    format!("system-scenario:{name}")
}

pub(crate) fn artifact_directory(name: &str) -> PathBuf {
    PathBuf::from(name.replace('/', "-"))
}

#[derive(Serialize)]
struct VerificationRun {
    run_id: String,
    attempt_id: String,
    invocation_id: String,
}

impl VerificationRun {
    fn from_environment() -> Result<Option<Self>> {
        let invocation_id = match std::env::var("NOVA_VERIFY_INVOCATION_ID") {
            Ok(value) => value,
            Err(std::env::VarError::NotPresent) => return Ok(None),
            Err(error) => return Err(error.into()),
        };
        let run_id = std::env::var("NOVA_VERIFY_RUN_ID").context("missing verification run ID")?;
        let attempt_id =
            std::env::var("NOVA_VERIFY_ATTEMPT_ID").context("missing verification attempt ID")?;
        ensure!(
            [&run_id, &attempt_id, &invocation_id]
                .into_iter()
                .all(|value| !value.is_empty()),
            "verification run, attempt and invocation binding must be complete"
        );
        Ok(Some(Self {
            run_id,
            attempt_id,
            invocation_id,
        }))
    }
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "kebab-case")]
enum MemberState {
    NotStarted,
    Started,
    Finished,
}

#[derive(Serialize)]
struct InvocationMember {
    id: String,
    name: &'static str,
    state: MemberState,
    artifact_root: PathBuf,
    evidence: PathBuf,
    teardown: PathBuf,
    registrations: PathBuf,
    fixture_registrations: Vec<PathBuf>,
    resource_scope: &'static str,
    work_deadline: Option<MemberDeadline>,
    deadline_reached: bool,
    dispatch: Option<&'static str>,
}

impl InvocationMember {
    fn new(scenario: &dyn Scenario) -> Self {
        let name = scenario.name();
        let artifact_root = artifact_directory(name);
        Self {
            id: scenario_id(name),
            name,
            state: MemberState::NotStarted,
            evidence: artifact_root.join("scenario-evidence.json"),
            teardown: artifact_root.join("scenario-teardown.json"),
            registrations: artifact_root.join("resource-registrations"),
            fixture_registrations: Vec::new(),
            resource_scope: if scenario.managed_runtime_only() {
                "managed-runtime"
            } else {
                "scenario-owned"
            },
            work_deadline: None,
            deadline_reached: false,
            artifact_root,
            dispatch: None,
        }
    }
}

#[derive(Serialize)]
struct InvocationBatch {
    launch_profile: &'static str,
    members: Vec<String>,
}

#[derive(Serialize)]
struct MemberDeadline {
    unix_ms: u64,
    source: &'static str,
}

#[derive(Serialize)]
struct InvocationBudget<'a> {
    requested_seconds: u64,
    inherited: bool,
    context: &'a FixtureRunContext,
}

#[derive(Serialize)]
pub(crate) struct SystemInvocation<'a> {
    #[serde(skip)]
    root: &'a Path,
    #[serde(skip)]
    budget_deadline: Instant,
    schema: u32,
    verification_run: Option<VerificationRun>,
    status: &'static str,
    failure_phase: Option<&'static str>,
    process_owner_root: Option<PathBuf>,
    process_exit: Option<PathBuf>,
    process_cleanup: Option<PathBuf>,
    budget: InvocationBudget<'a>,
    batches: Vec<InvocationBatch>,
    members: Vec<InvocationMember>,
}

impl<'a> SystemInvocation<'a> {
    pub(crate) fn begin(
        root: &'a Path,
        requested_seconds: u64,
        budget: &'a RunBudget,
        batches: impl IntoIterator<Item = (LaunchProfile, Vec<&'a dyn Scenario>)>,
    ) -> Result<Self> {
        let mut members = Vec::new();
        let batches = batches
            .into_iter()
            .map(|(profile, scenarios)| {
                members.extend(scenarios.iter().copied().map(InvocationMember::new));
                InvocationBatch {
                    launch_profile: profile_name(profile),
                    members: scenarios
                        .into_iter()
                        .map(|scenario| scenario_id(scenario.name()))
                        .collect(),
                }
            })
            .collect();
        let process_owner_root = std::env::var_os("NOVAROCKS_TEST_RUN_ROOT").map(PathBuf::from);
        let invocation = Self {
            root,
            budget_deadline: budget.deadline(),
            schema: 1,
            verification_run: VerificationRun::from_environment()?,
            status: "running",
            failure_phase: None,
            process_exit: process_owner_root
                .as_ref()
                .map(|root| root.join("executor.json")),
            process_cleanup: process_owner_root
                .as_ref()
                .map(|root| root.join("cleanup-summary.json")),
            process_owner_root,
            budget: InvocationBudget {
                requested_seconds,
                inherited: std::env::var_os(RUN_CONTEXT_ENV).is_some(),
                context: budget.context(),
            },
            batches,
            members,
        };
        fs::create_dir_all(root)?;
        invocation.write(invocation.verification_run.is_some())?;
        Ok(invocation)
    }

    pub(crate) fn member_started(&mut self, index: usize) -> Result<()> {
        self.members[index].state = MemberState::Started;
        self.write(false)
    }

    pub(crate) fn member_resources(&mut self, index: usize) -> Result<()> {
        let root = self.root.join(&self.members[index].artifact_root);
        let registrations = novarocks_cluster_harness::resource_registration::list(&root)?;
        self.set_registrations(index, registrations)?;
        self.write(false)
    }

    fn set_registrations(
        &mut self,
        index: usize,
        registrations: impl IntoIterator<Item = PathBuf>,
    ) -> Result<()> {
        self.members[index].fixture_registrations = registrations
            .into_iter()
            .map(|path| path.strip_prefix(self.root).map(Path::to_owned))
            .collect::<std::result::Result<_, _>>()?;
        Ok(())
    }

    pub(crate) fn member_deadline(
        &mut self,
        index: usize,
        deadline: Instant,
        source: &'static str,
    ) -> Result<()> {
        let before_budget = self.budget_deadline.saturating_duration_since(deadline);
        let before_budget = u64::try_from(before_budget.as_millis())
            .context("System member deadline does not fit its recorded Unix clock")?;
        let unix_ms = self
            .budget
            .context
            .deadline_unix_ms
            .checked_sub(before_budget)
            .context("System member deadline is outside its effective fixture clock")?;
        self.members[index].work_deadline = Some(MemberDeadline { unix_ms, source });
        self.write(false)
    }

    pub(crate) fn member_deadline_reached(&mut self, index: usize) {
        self.members[index].deadline_reached = true;
    }

    pub(crate) fn member_finished(
        &mut self,
        index: usize,
        passed: bool,
        registrations: Option<Vec<PathBuf>>,
    ) -> Result<()> {
        let member = &mut self.members[index];
        member.state = MemberState::Finished;
        member.dispatch = Some(if passed { "passed" } else { "failed" });
        if let Some(registrations) = registrations {
            self.set_registrations(index, registrations)?;
        }
        self.write(false)
    }

    pub(crate) fn finish(&mut self, failure_phase: Option<&'static str>) -> Result<()> {
        self.status = if failure_phase.is_some() {
            "failed"
        } else {
            "passed"
        };
        self.failure_phase = failure_phase;
        self.write(false)
    }

    fn write(&self, create: bool) -> Result<()> {
        let mut temporary = tempfile::NamedTempFile::new_in(self.root)?;
        serde_json::to_writer(&mut temporary, self)?;
        temporary.write_all(b"\n")?;
        temporary.as_file().sync_all()?;
        let journal = self.root.join("system-invocation.json");
        let retained = if create {
            temporary.persist_noclobber(&journal)
        } else {
            temporary.persist(&journal)
        };
        retained.context("persist System invocation dispatch facts")?;
        File::open(self.root)?.sync_all()?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::scenario::{ScenarioContext, ScenarioFeatures};
    use novarocks_cluster_harness::resource_registration;
    use serde_json::Value;

    struct ScenarioFixture(&'static str, bool);

    impl Scenario for ScenarioFixture {
        fn name(&self) -> &'static str {
            self.0
        }

        fn features(&self) -> ScenarioFeatures {
            ScenarioFeatures::primary("limit")
        }

        fn managed_runtime_only(&self) -> bool {
            self.1
        }

        fn run(&self, _: &mut ScenarioContext) -> Result<()> {
            panic!("dispatch journal must not run test fixtures")
        }
    }

    #[test]
    fn durable_dispatch_distinguishes_a_settled_prefix_from_an_active_owner() {
        let artifact = tempfile::tempdir().unwrap();
        let root = artifact.path();
        let budget = RunBudget::from_environment(3600).unwrap();
        let first = ScenarioFixture("sample/first", true);
        let second = ScenarioFixture("sample/second", false);
        let mut journal = SystemInvocation::begin(
            root,
            3600,
            &budget,
            [
                (LaunchProfile::FaultScenario, vec![&first as &dyn Scenario]),
                (LaunchProfile::Performance, vec![&second as &dyn Scenario]),
            ],
        )
        .unwrap();
        let read = || -> Value {
            serde_json::from_slice(&fs::read(root.join("system-invocation.json")).unwrap()).unwrap()
        };
        assert_eq!(read()["members"][0]["state"], "not-started");
        journal.member_started(0).unwrap();
        journal
            .member_deadline(0, budget.work_deadline(), "work-budget")
            .unwrap();
        journal.member_finished(0, true, Some(Vec::new())).unwrap();
        assert_eq!(read()["members"][1]["state"], "not-started");
        journal.member_started(1).unwrap();
        let resource = resource_registration::register(
            &root.join("sample-second"),
            "fixture",
            "scope",
            "outside-process-owner",
        )
        .unwrap();
        journal.member_resources(1).unwrap();
        let interrupted = read();
        assert_eq!(interrupted["status"], "running");
        assert_eq!(interrupted["members"][0]["state"], "finished");
        assert_eq!(
            interrupted["members"][0]["resource_scope"],
            "managed-runtime"
        );
        assert_eq!(
            interrupted["members"][0]["work_deadline"]["source"],
            "work-budget"
        );
        assert_eq!(interrupted["members"][1]["state"], "started");
        assert_eq!(
            interrupted["members"][1]["resource_scope"],
            "scenario-owned"
        );
        assert_eq!(
            interrupted["members"][1]["fixture_registrations"][0],
            resource
                .path()
                .strip_prefix(root)
                .unwrap()
                .to_string_lossy()
                .as_ref()
        );
        assert!(interrupted["members"][1]["dispatch"].is_null());
        assert_eq!(interrupted["batches"][1]["launch_profile"], "performance");
    }
}
