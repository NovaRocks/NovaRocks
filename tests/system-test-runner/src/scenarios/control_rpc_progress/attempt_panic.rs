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

use super::*;

pub(super) fn declare(parent: &mut ScenarioDeclaration) {
    let mut inputs = ScenarioDeclaration::member(file!()).owned_inputs;
    inputs.append(&mut parent.owned_inputs);
    parent.owned_inputs = inputs;
}

impl Progress {
    pub(super) fn attempt_panic(
        &self,
        context: &mut ScenarioContext,
        session: &mut SqlSession,
    ) -> Result<()> {
        let before = workload(context)?;
        let detached = context.detached_work("attempt-panic-before")?;
        self.with_sibling(context, session, verify_failure)?;
        loop {
            let actual = workload(context)?;
            if actual == before {
                break;
            }
            wait(context, "restore statement and governance counts")
                .with_context(|| format!("expected {before:?}, observed {actual:?}"))?;
        }
        detached.assert_unchanged(&context.detached_work("attempt-panic-after")?)?;
        context.action(format!(
            "Restored statement and obligation counts {before:?} with unchanged detached work"
        ));
        Ok(())
    }
}

fn verify_failure(
    context: &mut ScenarioContext,
    target: &SelectedStatement,
    failure: StatementFailure,
) -> Result<()> {
    let hits = read_fe(context, markers::CONTROL_RPC_ATTEMPT_PANIC, target)?;
    let [hit] = hits.as_slice() else {
        bail!("expected one original attempt panic, got {hits:?}, SQL result {failure:?}")
    };
    let error = sql::expect_error(&failure, 65536, "GENERIC_INTERNAL_ERROR")?;
    ensure!(
        error.message == "[query.execution.unexpected] Attempt Core failed",
        "expected the original attempt failure, got {failure:?}"
    );
    let execution = field(hit, "execution_id")?;
    let coordinator = field(hit, "coordinator")?;
    let backend = field(hit, "backend")?;
    let operation = field(hit, "operation")?;
    let stage = field(hit, "stage")?;
    let task = field(hit, "task")?;
    loop {
        for index in 0..WORKERS {
            let log = context.handle().be_log_contents(index)?;
            let matching = |marker: &str, task_event: bool| {
                log.lines().enumerate().find(|(_, line)| {
                    line.contains(marker)
                        && field(line, "execution_id").ok() == Some(execution)
                        && field(line, "backend").ok() == Some(backend)
                        && if task_event {
                            field(line, "stage").ok() == Some(stage)
                                && field(line, "task").ok() == Some(task)
                        } else {
                            field(line, "coordinator").ok() == Some(coordinator)
                        }
                })
            };
            let Some((header, _)) = matching(markers::NODE_EXECUTION_HEADER_APPLIED, false) else {
                continue;
            };
            let Some((created, _)) = matching(markers::TASK_CREATE_APPLIED, true) else {
                continue;
            };
            let Some((aborted, _)) = matching(markers::NODE_EXECUTION_ABORT_APPLIED, false) else {
                continue;
            };
            let Some((retained, terminal)) = matching(markers::TASK_TERMINAL_RETAINED, true) else {
                continue;
            };
            ensure!(
                header < created && created < aborted && created < retained,
                "expected original Worker acceptance before Abort and terminal retention: {hit}"
            );
            let state = field(terminal, "state")?;
            context.action(format!(
                "FE {coordinator} failed attempt {execution} after accepted Create {operation}. \
                 BE[{index}] {backend} applied Abort and retained Task {stage}/{task} in {state}. \
                 SQL returned {failure}"
            ));
            return Ok(());
        }
        wait(
            context,
            "the same Worker to apply Abort and retain the original Task",
        )?;
    }
}

fn workload(context: &mut ScenarioContext) -> Result<(usize, usize)> {
    #[derive(serde::Deserialize)]
    struct Cluster {
        schema_version: u8,
        workload: Workload,
    }
    #[derive(serde::Deserialize)]
    struct Workload {
        active: Active,
        governance: Governance,
    }
    #[derive(serde::Deserialize)]
    struct Active {
        statement: usize,
    }
    #[derive(serde::Deserialize)]
    struct Governance {
        remote_tracking: RemoteTracking,
    }
    #[derive(serde::Deserialize)]
    struct RemoteTracking {
        active: usize,
    }
    let timeout = context
        .remaining("read FE workload")?
        .min(Duration::from_secs(10));
    let response = context
        .handle()
        .coordinator_management_get("/novarocks/v1/cluster", timeout)?;
    ensure!(
        response.status == 200,
        "FE workload returned HTTP {}",
        response.status
    );
    let cluster: Cluster = serde_json::from_str(&response.body)?;
    ensure!(
        cluster.schema_version == 8,
        "unexpected FE workload schema {}",
        cluster.schema_version
    );
    Ok((
        cluster.workload.active.statement,
        cluster.workload.governance.remote_tracking.active,
    ))
}

pub(super) fn check_shutdown(context: &mut ScenarioContext) -> Result<()> {
    #[cfg(unix)]
    {
        context.finish_work_audit()?;
        let deadline = context.deadline();
        context.handle().begin_fe_drain()?;
        context.handle().wait_fe_exit_until(deadline)?;
        context.action("The original FE exited successfully after SIGTERM");
        Ok(())
    }
    #[cfg(not(unix))]
    {
        let _ = context;
        bail!("checking FE exit after SIGTERM requires Unix")
    }
}
