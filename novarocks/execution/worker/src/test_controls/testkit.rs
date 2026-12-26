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

//! Finite session and binding inputs for execution and RPC tests.
use super::*;
use novarocks_cluster_types::CoordinatorProcessId;
use novarocks_dev_controls::liveness::{PreparedRoleSession, RoleSessionOwner, RunnerSession};
use novarocks_dev_controls::session::{DomainGrant, SessionDeclaration, SessionRole};
use novarocks_execution_types::{AttemptId, QueryId};
pub struct Controlled {
    pub directory: novarocks_dev_controls::testkit::PrivateRoot,
    pub runner: RunnerSession,
    pub role: RoleSessionOwner,
    pub controls: Arc<RpcTestControls>,
    pub process: WorkerProcessId,
    pub coordinator: CoordinatorProcessId,
    pub execution: QueryExecutionId,
    pub token: String,
}
pub fn controlled(action: &str) -> Controlled {
    controlled_with_follow_up(action, false)
}
pub fn controlled_with_follow_up(action: &str, follow_up: bool) -> Controlled {
    controlled_options(action, follow_up, false, 10_000, false)
}
pub fn controlled_replay(lifetime_millis: u64) -> Controlled {
    controlled_options(
        "task-update-terminal-ack-drop",
        false,
        true,
        lifetime_millis,
        false,
    )
}
pub(super) fn controlled_options(
    action: &str,
    follow_up: bool,
    replay: bool,
    lifetime_millis: u64,
    remote_writer_sender: bool,
) -> Controlled {
    controlled_grants(
        action,
        follow_up,
        replay,
        lifetime_millis,
        remote_writer_sender,
        |_| {},
    )
}

pub fn controlled_stream_observation() -> Controlled {
    controlled_grants(
        "task-status-subscription-drop",
        false,
        false,
        10_000,
        false,
        |grants| {
            let mut parameters = grants[0].parameters.clone();
            parameters["action"] = serde_json::json!(
                novarocks_observation_markers::ObservationAction::TaskProtocol.as_str()
            );
            parameters["max_events"] = serde_json::json!(16);
            grants.push(DomainGrant {
                domain: "execution-observation".into(),
                grant_id: "task-protocol".into(),
                parameters,
            });
        },
    )
}

#[cfg(test)]
pub(crate) fn controlled_memory(hold: novarocks_dev_controls::memory::TaskHold) -> Controlled {
    controlled_grants("task-memory-hold", false, false, 10_000, false, |grants| {
        grants[0].parameters["memory_hold"] = serde_json::json!(hold);
    })
}

#[cfg(test)]
pub(crate) fn controlled_root_backing(first: bool) -> Controlled {
    use novarocks_dev_controls::memory::{
        MemoryPoint, PAGE_DOMAIN, PagePlan, PageWindow, TaskHold,
    };
    controlled_grants("task-memory-hold", false, false, 10_000, false, |grants| {
        let hold = TaskHold {
            point: MemoryPoint::AcceptedRoot,
            reserve_bytes: 0,
        };
        let grant = &mut grants[0].parameters;
        grant["memory_hold"] = serde_json::json!(hold);
        let root = PathBuf::from(grant["root"].as_str().unwrap());
        let mut participants = vec!["first".into(), "second".into(), "third".into()];
        participants[if first { 0 } else { 2 }] =
            grant["statement_run_token"].as_str().unwrap().into();
        let window = PageWindow {
            plan: if first {
                PagePlan::SlowExit
            } else {
                PagePlan::Escalation
            },
            directory: root.clone(),
            root,
            participants,
            backend_index: 0,
            process_bytes: 4096,
            page_bytes: 4096,
            chunks: vec![4096],
            budget_bytes: 8192,
            other_bytes: 0,
        };
        grants.push(DomainGrant {
            domain: PAGE_DOMAIN.into(),
            grant_id: "slow".into(),
            parameters: serde_json::json!(window),
        });
    })
}

fn controlled_grants(
    action: &str,
    follow_up: bool,
    replay: bool,
    lifetime_millis: u64,
    remote_writer_sender: bool,
    configure: impl FnOnce(&mut Vec<DomainGrant>),
) -> Controlled {
    let directory = novarocks_dev_controls::testkit::PrivateRoot::create();
    let process = novarocks_cluster_types::testkit::worker_process_id();
    let coordinator = novarocks_cluster_types::testkit::coordinator_process_id();
    let token = format!("g2-{process}");
    let execution =
        QueryExecutionId::new(QueryId::new(71, 73), AttemptId::new(1).unwrap()).unwrap();
    let mut parameters = if matches!(action, "ingress-hold" | "ingress-receive") {
        serde_json::json!({"action":action,"token":token,"backend_index":0,"query_id_hi":71,"query_id_lo":73,"attempt_id":1,"coordinator_process_id":coordinator.to_string()})
    } else if matches!(
        action,
        "preparation-hold" | "prepared-failure-exit-hold" | "unused-create-disposal-hold"
    ) {
        serde_json::json!({"action":action,"token":token,"backend_index":0,"query_id_hi":71,"query_id_lo":73,"attempt_id":1,"stage_id":1,"task_id":2})
    } else {
        serde_json::json!({"action":action,"root":directory.path(),"backend_index":0,"statement_run_token":token,"target_session_id":"rpc-tests"})
    };
    if remote_writer_sender {
        parameters["task_selector"] = serde_json::json!("remote-writer-sender");
    }
    if replay {
        parameters["hold_terminal_status_until_replay"] = serde_json::json!(true);
    }
    let mut domain_grants = vec![DomainGrant {
        domain: "native".into(),
        grant_id: "one-action".into(),
        parameters: parameters.clone(),
    }];
    if remote_writer_sender {
        let mut hold = parameters.clone();
        hold["action"] = serde_json::json!("create-task-before-worker-hold");
        domain_grants.push(DomainGrant {
            domain: "native".into(),
            grant_id: "same-writer-hold".into(),
            parameters: hold,
        });
    }
    if follow_up {
        assert!(!matches!(
            action,
            "ingress-hold"
                | "ingress-receive"
                | "preparation-hold"
                | "prepared-failure-exit-hold"
                | "unused-create-disposal-hold"
        ));
        let mut second = parameters;
        second["statement_run_token"] = serde_json::json!(format!("{token}-next"));
        domain_grants.push(DomainGrant {
            domain: "native".into(),
            grant_id: "second-action".into(),
            parameters: second,
        });
    }
    configure(&mut domain_grants);
    let declaration = SessionDeclaration {
        schema_version: 1,
        session_id: "rpc-tests".into(),
        launch_id: process.to_string(),
        role: SessionRole::Worker,
        lifetime_millis,
        liveness_socket: directory.path().join("live.sock"),
        handshake_secret: "01234567890123456789012345678901".into(),
        domain_grants,
    };
    let path = directory.path().join("declaration.json");
    declaration.write_private(&path).unwrap();
    let runner = RunnerSession::start(declaration).unwrap();
    let role = PreparedRoleSession::read_and_claim(&path, SessionRole::Worker)
        .unwrap()
        .bind(ProcessBinding::Worker(process))
        .unwrap();
    let controls =
        Arc::new(RpcTestControls::from_grants(role.scope().grants_for("native")).unwrap());
    Controlled {
        directory,
        runner,
        role,
        controls,
        process,
        coordinator,
        execution,
        token,
    }
}
impl Drop for Controlled {
    fn drop(&mut self) {
        let _ = self.runner.end_and_join();
        let _ = self.role.close_and_join();
    }
}
pub fn node_execution(fixture: &Controlled) -> NodeExecutionRef {
    NodeExecutionRef::new(fixture.execution, fixture.coordinator, fixture.process)
}
pub fn task(fixture: &Controlled, task: u32) -> TaskIdentity {
    TaskIdentity::new(
        fixture.execution,
        novarocks_execution_types::StageId::new(1).unwrap(),
        novarocks_execution_types::TaskId::new(task).unwrap(),
        fixture.process,
    )
}
pub fn bind_fixture(
    fixture: &Controlled,
    kind: QueryLifecycleFaultKind,
) -> StatementExecutionBinding {
    bind_statement(fixture, kind, fixture.execution, &fixture.token)
}
pub fn bind_statement(
    fixture: &Controlled,
    kind: QueryLifecycleFaultKind,
    execution: QueryExecutionId,
    token: &str,
) -> StatementExecutionBinding {
    let binding = StatementExecutionBinding::new(
        "rpc-tests".into(),
        token.to_owned(),
        0,
        fixture.process,
        execution,
    )
    .unwrap();
    binding
        .write_private(&fault_binding_path(
            fixture.directory.path(),
            kind,
            0,
            token,
        ))
        .unwrap();
    binding
}
pub fn end_fixture(
    fixture: &Controlled,
    kind: QueryLifecycleFaultKind,
    binding: &StatementExecutionBinding,
) -> PathBuf {
    let path = fault_binding_path(fixture.directory.path(), kind, 0, &fixture.token)
        .with_extension("end.json");
    let staging = path.with_extension("pending");
    binding.write_private(&staging).unwrap();
    std::fs::hard_link(&staging, &path).unwrap();
    std::fs::remove_file(staging).unwrap();
    path
}
