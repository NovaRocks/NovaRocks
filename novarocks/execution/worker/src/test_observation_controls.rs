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

//! Finite rpc-owned observations and independent catalog fault permissions.

use novarocks_cluster_types::WorkerProcessId;
use novarocks_dev_controls::scope::{ActionClaim, GrantHandle, ProcessBinding};
use novarocks_dev_controls::target_binding::{
    StatementExecutionBinding, TaskObservationFact, TaskObservationKind, TaskObservationRecord,
};
#[cfg(test)]
use novarocks_dev_controls::target_binding::{StatementInputNomination, StatementWorkNomination};
use novarocks_execution::runtime::exchange::TestEventObserver;
use novarocks_execution_types::QueryExecutionId;
#[cfg(test)]
use novarocks_observation_markers::ObservationAction;
use std::path::PathBuf;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

mod node_execution;
pub use node_execution::NodeExecutionObservationOutput;

pub type WriterFragmentPathDigest = fn(&[u8]) -> Option<String>;

use novarocks_dev_controls::observation_binding::{Action, Authorized, ObservationBindings};
#[cfg(test)]
use novarocks_dev_controls::observation_binding::{DOMAIN, attempt_binding_path, binding_path};
pub struct WorkerObservationControls {
    writer_fragment_path_digest: Option<WriterFragmentPathDigest>,
    process: ProcessBinding,
    actions: Vec<Authorized>,

    observations: Vec<Mutex<Option<Arc<GrantedObservation>>>>,
    failure: Arc<OnceLock<String>>,
}
impl std::fmt::Debug for WorkerObservationControls {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WorkerObservationControls")
            .field("process", &self.process)
            .field("actions", &self.actions.len())
            .finish()
    }
}

impl WorkerObservationControls {
    pub fn from_grants(grants: Vec<GrantHandle>) -> Result<Self, String> {
        let (process, actions) = ObservationBindings::from_grants(grants)?.into_grants();
        let observations = (0..actions.len()).map(|_| Mutex::new(None)).collect();
        Ok(Self {
            process,
            actions,
            observations,
            failure: Arc::default(),
            writer_fragment_path_digest: None,
        })
    }
    pub fn with_writer_fragment_path_digest(
        mut self,
        digest: Option<WriterFragmentPathDigest>,
    ) -> Self {
        self.writer_fragment_path_digest = digest;
        self
    }

    pub fn owns_backend(&self, process: WorkerProcessId) -> bool {
        self.process == ProcessBinding::Worker(process)
    }

    /// Only cached, already bound Task observations may contribute to a
    /// Worker diagnostic. Reading this set never nominates a new statement.
    pub fn memory_observers(&self) -> Vec<(QueryExecutionId, Arc<dyn TestEventObserver>)> {
        self.actions
            .iter()
            .zip(&self.observations)
            .filter_map(|(action, cached)| {
                if action.action != Action::TaskProtocol || action.bind {
                    return None;
                }
                let observer = cached.lock().ok()?.clone()?;
                if !observer.is_active() {
                    return None;
                }
                Some((observer.execution, observer as Arc<dyn TestEventObserver>))
            })
            .collect()
    }

    pub fn observation_for(
        &self,
        action: &str,
        execution: QueryExecutionId,
    ) -> Result<Option<Arc<dyn TestEventObserver>>, String> {
        Ok(self
            .granted(Action::parse(action)?, execution)?
            .map(|observer| observer as Arc<dyn TestEventObserver>))
    }

    pub fn observation_result(&self) -> Result<(), String> {
        self.failure
            .get()
            .map_or(Ok(()), |error| Err(error.clone()))
    }

    pub(crate) fn task_observer(
        &self,
        execution: QueryExecutionId,
    ) -> Option<Arc<GrantedObservation>> {
        self.granted(Action::TaskProtocol, execution)
            .inspect_err(|error| {
                self.failure
                    .get_or_init(|| format!("resolve Task observation for {execution:?}: {error}"));
            })
            .ok()
            .flatten()
    }

    fn granted(
        &self,
        action: Action,
        execution: QueryExecutionId,
    ) -> Result<Option<Arc<GrantedObservation>>, String> {
        if action.injection() {
            return Err("catalog injection cannot be granted by observation".into());
        }
        if action == Action::NodeExecutionLifecycle {
            return Err("NodeExecution lifecycle uses the independent private output".into());
        }
        for (authorized, slot) in self.actions.iter().zip(&self.observations) {
            if authorized.bind
                || authorized.action != action
                || !authorized.matches(self.process, execution)?
            {
                continue;
            }
            let mut cached = slot
                .lock()
                .map_err(|_| "Execution observation state lock failed")?;
            if cached.is_none() {
                let task_output =
                    if action == Action::TaskProtocol && authorized.direct_execution.is_none() {
                        let ProcessBinding::Worker(process) = self.process else {
                            return Err("Task observation requires a BE role".into());
                        };
                        Some(TaskOutput {
                            binding: StatementExecutionBinding::new(
                                authorized.target_session_id.clone(),
                                authorized.run_token.clone(),
                                authorized.backend_index,
                                process,
                                execution,
                            )
                            .map_err(|error| error.to_string())?,
                            path: authorized.binding_path(),
                            failure: Arc::clone(&self.failure),
                        })
                    } else {
                        None
                    };
                *cached = Some(Arc::new(GrantedObservation {
                    grant: authorized.grant.clone(),
                    process: self.process,
                    max_events: authorized.max_events,
                    memory_events_only: authorized.memory_events_only,
                    state: Mutex::new(ObservationState::default()),
                    task_output,
                    execution,
                    writer_fragment_path_digest: self
                        .writer_fragment_path_digest
                        .filter(|_| action == Action::ExchangeSnapshot),
                }));
            }
            let observation = Arc::clone(cached.as_ref().expect("initialized observation"));
            if observation.execution != execution {
                return Err(
                    "Execution observation was already bound to another query attempt".into(),
                );
            }
            return Ok(Some(observation));
        }
        Ok(None)
    }

    pub fn catalog_hold(
        &self,
        execution: QueryExecutionId,
        released: impl Fn() -> bool,
    ) -> Result<(), String> {
        for authorized in &self.actions {
            if authorized.bind
                || authorized.action != Action::CatalogHold
                || !authorized.matches(self.process, execution)?
            {
                continue;
            }
            let file = authorized.root.join(format!(
                "catalog-install-hold-{}.trigger",
                authorized.backend_index
            ));
            if !file.exists() {
                continue;
            }
            let mut claim = match authorized.grant.claim_once(self.process) {
                Ok(claim) => claim,
                Err(_) => continue,
            };
            claim.record_hit().map_err(|error| error.to_string())?;
            while file.exists() {
                if released() {
                    return Err("catalog context released during authorized hold".into());
                }
                if !claim.cancellation().is_active() {
                    return Err("development test session ended during catalog hold".into());
                }
                std::thread::park_timeout(Duration::from_millis(10));
            }
            if released() {
                return Err("catalog context released during authorized hold".into());
            }
            if !claim.cancellation().is_active() {
                return Err("development test session ended during catalog hold".into());
            }
        }
        Ok(())
    }

    pub fn catalog_failure(&self, execution: QueryExecutionId) -> Result<bool, String> {
        for authorized in &self.actions {
            if authorized.bind
                || authorized.action != Action::CatalogFailure
                || !authorized.matches(self.process, execution)?
            {
                continue;
            }
            let file = authorized.root.join(format!(
                "catalog-install-failure-{}.trigger",
                authorized.backend_index
            ));
            if !file.exists() {
                continue;
            }
            let mut claim = match authorized.grant.claim_once(self.process) {
                Ok(claim) => claim,
                Err(_) => continue,
            };
            claim.record_hit().map_err(|error| error.to_string())?;
            return Ok(true);
        }
        Ok(false)
    }
}

struct TaskOutput {
    binding: StatementExecutionBinding,
    path: PathBuf,
    failure: Arc<OnceLock<String>>,
}

#[derive(Default)]
struct ObservationState {
    published: Vec<TaskObservationKind>,
    claim: Option<ActionClaim>,
    events: usize,
}
pub(crate) struct GrantedObservation {
    task_output: Option<TaskOutput>,
    grant: GrantHandle,
    process: ProcessBinding,
    execution: QueryExecutionId,
    max_events: usize,
    memory_events_only: bool,
    state: Mutex<ObservationState>,
    writer_fragment_path_digest: Option<WriterFragmentPathDigest>,
}
impl std::fmt::Debug for GrantedObservation {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GrantedObservation")
            .field("execution", &self.execution)
            .field("max_events", &self.max_events)
            .finish()
    }
}
// Select evidence before spending the original finite grant. A runnable
// Driver can park and wake arbitrarily often before the last build input.
fn memory_event(line: &str) -> bool {
    use novarocks_observation_markers::{
        EXCHANGE_CREDIT_ADVANCED, EXCHANGE_CUSTODY_COMMITTED, EXCHANGE_GRANT_ONLY_PROBE,
        EXCHANGE_SNAPSHOT, EXCHANGE_UNIT_APPLIED, EXCHANGE_WINDOW_OPENED, WRITER_DIAGNOSTIC,
    };
    let mut fields = line.split_ascii_whitespace();
    let marker = fields.next();
    let event = fields.next().and_then(|field| field.strip_prefix("event="));
    matches!(
        (marker, event),
        (
            Some(WRITER_DIAGNOSTIC),
            Some("inner_join_build_keys_retained")
        ) | (Some(EXCHANGE_GRANT_ONLY_PROBE), Some("before_demand_head"))
            | (
                Some(EXCHANGE_SNAPSHOT),
                Some(
                    EXCHANGE_CREDIT_ADVANCED
                        | EXCHANGE_CUSTODY_COMMITTED
                        | EXCHANGE_UNIT_APPLIED
                        | EXCHANGE_WINDOW_OPENED
                        | "growth_park"
                        | "growth_allowed"
                        | "growth_abandoned"
                )
            )
    )
}

impl TestEventObserver for GrantedObservation {
    fn is_active(&self) -> bool {
        self.grant.cancellation().is_active()
            && self
                .state
                .lock()
                .is_ok_and(|state| state.events < self.max_events)
    }
    fn writer_fragment_path_digest(&self, fragment: &[u8]) -> Option<String> {
        self.writer_fragment_path_digest?(fragment)
    }

    fn observe(&self, event: &str) {
        if self.memory_events_only && !memory_event(event) {
            return;
        }
        let _ = self.record(Some(event), None);
    }
}

impl GrantedObservation {
    pub(crate) fn observes_statement(&self, binding: &StatementExecutionBinding) -> bool {
        self.task_output
            .as_ref()
            .is_some_and(|output| &output.binding == binding)
    }

    // The diagnostic marker and the private evidence consume a single event
    // of the original TaskProtocol grant. Direct RPC grants have no statement.
    pub(crate) fn observe_task(&self, marker: Option<&str>, fact: TaskObservationFact) {
        let Some(output) = &self.task_output else {
            if let Some(marker) = marker {
                self.observe(marker);
            }
            return;
        };
        if let Err(error) = self.record(marker, Some(fact)) {
            output.failure.get_or_init(|| {
                format!(
                    "BE[{}] Task observation for {:?} on {}: {error}",
                    output.binding.backend_index, self.execution, output.binding.worker_process_id
                )
            });
        }
    }

    fn record(
        &self,
        marker: Option<&str>,
        fact: Option<TaskObservationFact>,
    ) -> Result<(), String> {
        let mut state = self
            .state
            .lock()
            .map_err(|_| "Execution observation state lock failed")?;
        let cancellation = self.grant.cancellation();
        if !cancellation.is_active() || state.events >= self.max_events {
            return Ok(());
        }
        if state.claim.is_none() {
            state.claim = Some(
                self.grant
                    .claim_once(self.process)
                    .map_err(|error| error.to_string())?,
            );
        }
        if let Some(marker) = marker {
            println!("{marker}");
            let _ = std::io::Write::flush(&mut std::io::stdout());
        }
        if state.events == 0
            && let Some(claim) = state.claim.as_mut()
        {
            claim.record_hit().map_err(|error| error.to_string())?;
        }
        state.events += 1;
        if let (Some(output), Some(fact)) = (&self.task_output, fact)
            && !state.published.contains(&fact.kind())
        {
            // Only the first fact of each kind publishes. Keep disk I/O
            // outside the observer lock, even if publication fails.
            state.published.push(fact.kind());
            drop(state);
            TaskObservationRecord {
                binding: output.binding.clone(),
                grant_id: self.grant.grant_id().to_owned(),
                launch_id: cancellation.launch_id().to_owned(),
                fact,
            }
            .write_private(&output.path)
            .map_err(|error| error.to_string())?;
        }
        Ok(())
    }
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use novarocks_dev_controls::{
        liveness::{PreparedRoleSession, RoleSessionOwner, RunnerSession},
        session::{DomainGrant, SessionDeclaration, SessionRole},
    };
    use novarocks_execution_types::{AttemptId, QueryId};
    use serde_json::{Value, json};
    struct Session {
        _directory: tempfile::TempDir,
        root: PathBuf,
        role: RoleSessionOwner,
        runner: RunnerSession,
    }
    impl Session {
        fn new(parameters: Vec<Value>, role: SessionRole) -> Self {
            Self::new_domain(parameters, role, DOMAIN)
        }
        fn new_domain(mut parameters: Vec<Value>, role: SessionRole, domain: &str) -> Self {
            let directory = tempfile::Builder::new()
                .prefix("nr-ob-")
                .tempdir_in("/tmp")
                .unwrap();
            let root = directory.path().to_owned();
            for parameters in &mut parameters {
                parameters["root"] = json!(root);
            }
            let declaration = SessionDeclaration {
                schema_version: 1,
                session_id: "rpc-be".into(),
                launch_id: "rpc-launch".into(),
                role,
                lifetime_millis: 3000,
                liveness_socket: root.join("live.sock"),
                handshake_secret: "n".repeat(32),
                domain_grants: parameters
                    .into_iter()
                    .enumerate()
                    .map(|(i, parameters)| DomainGrant {
                        domain: domain.into(),
                        grant_id: format!("native-{i}"),
                        parameters,
                    })
                    .collect(),
            };
            let file = root.join("session.json");
            declaration.write_private(&file).unwrap();
            let prepared = PreparedRoleSession::read_and_claim(&file, role).unwrap();
            let runner = RunnerSession::start(declaration).unwrap();
            let process = match role {
                SessionRole::Worker => {
                    ProcessBinding::Worker(novarocks_cluster_types::testkit::worker_process_id())
                }
                SessionRole::Coordinator => ProcessBinding::Coordinator(
                    novarocks_cluster_types::testkit::coordinator_process_id(),
                ),
            };
            let role = prepared.bind(process).unwrap();
            Self {
                _directory: directory,
                root,
                role,
                runner,
            }
        }
        fn controls(&self) -> Result<WorkerObservationControls, String> {
            WorkerObservationControls::from_grants(self.role.scope().grants_for(DOMAIN))
        }
        fn bind(&self, action: &str, execution: QueryExecutionId, process: WorkerProcessId) {
            StatementExecutionBinding::new(
                "rpc-be".into(),
                "statement-run".into(),
                2,
                process,
                execution,
            )
            .unwrap()
            .write_private(&binding_path(&self.root, action, 2, "statement-run"))
            .unwrap();
        }
        fn process(&self) -> WorkerProcessId {
            let ProcessBinding::Worker(process) = self.role.scope().process() else {
                panic!("BE")
            };
            process
        }
        fn nomination(&self, run_token: &str, generation: u64) -> StatementWorkNomination {
            StatementWorkNomination {
                target_session_id: self.role.scope().session_id().into(),
                statement_run_token: run_token.into(),
                coordinator_process_id: self.role.scope().process().process_id(),
                session_key: 1,
                statement_generation: generation,
            }
        }
        fn input(
            &self,
            nomination: &StatementWorkNomination,
            sql: &str,
        ) -> StatementInputNomination {
            use sha2::{Digest, Sha256};
            StatementInputNomination {
                target_session_id: nomination.target_session_id.clone(),
                target_launch_id: self.role.scope().launch_id().into(),
                statement_run_token: nomination.statement_run_token.clone(),
                coordinator_process_id: nomination.coordinator_process_id.clone(),
                session_key: nomination.session_key,
                sql_sha256: Sha256::digest(sql.as_bytes()).into(),
            }
        }
        fn close(&mut self) {
            self.role.close_and_join().unwrap();
            self.runner.end_and_join().unwrap();
        }
    }
    impl Drop for Session {
        fn drop(&mut self) {
            self.close();
        }
    }
    fn execution(attempt: u64) -> QueryExecutionId {
        QueryExecutionId::new(QueryId::new(7, 9), AttemptId::new(attempt).unwrap()).unwrap()
    }
    fn grant(action: &str) -> Value {
        let mut grant = json!({"action":action,"root":"/tmp","backend_index":2,"statement_run_token":"statement-run","target_session_id":"rpc-be"});
        if !action.starts_with("bind-") && !matches!(action, "catalog-hold" | "catalog-failure") {
            grant["max_events"] = json!(2);
        }
        grant
    }

    #[test]
    fn node_execution_output_publishes_exact_ordered_facts_and_rejects_foreign_execution() {
        use novarocks_dev_controls::target_binding::NodeExecutionObservationRecord;
        use novarocks_execution_types::task_execution::identity::NodeExecutionRef;
        use novarocks_worker::{
            NodeExecutionAbortOrigin, NodeExecutionLifecycleEvent, NodeExecutionLifecycleFact,
        };

        let action = ObservationAction::NodeExecutionLifecycle.as_str();
        let session = Session::new(vec![grant(action)], SessionRole::Worker);
        session.bind(action, execution(1), session.process());
        let mut output =
            NodeExecutionObservationOutput::start(Arc::new(session.controls().unwrap()))
                .unwrap()
                .unwrap();
        let observer = output.observer();
        let coordinator = novarocks_cluster_types::testkit::coordinator_process_id();
        let expired = NodeExecutionLifecycleEvent {
            node_execution: NodeExecutionRef::new(execution(1), coordinator, session.process()),
            close_epoch: 2,
            fact: NodeExecutionLifecycleFact::LocalAbandoned,
        };
        observer.try_observe(NodeExecutionLifecycleEvent {
            node_execution: NodeExecutionRef::new(execution(2), coordinator, session.process()),
            ..expired
        });
        observer.try_observe(expired);
        let binding = binding_path(&session.root, action, 2, "statement-run");
        let limit = session.role.scope().deadline();
        let expiry = loop {
            match NodeExecutionObservationRecord::Abandoned.read_private(&binding) {
                Ok(line) => break line,
                Err(error)
                    if error.kind() == std::io::ErrorKind::NotFound
                        && std::time::Instant::now() < limit =>
                {
                    std::thread::sleep(Duration::from_millis(2));
                }
                Err(error) => panic!("wait for private expiry: {error}"),
            }
        };
        assert!(expiry.contains("execution_id=7:9:1 "));
        assert!(expiry.ends_with("close_epoch=2\n"));
        assert!(
            NodeExecutionObservationRecord::TerminationCompleted
                .read_private(&binding)
                .is_err_and(|error| error.kind() == std::io::ErrorKind::NotFound)
        );
        observer.try_observe(NodeExecutionLifecycleEvent {
            fact: NodeExecutionLifecycleFact::AbortConverged(
                NodeExecutionAbortOrigin::LocalAbandonment,
            ),
            ..expired
        });
        output.join().unwrap();
        let convergence = NodeExecutionObservationRecord::TerminationCompleted
            .read_private(&binding)
            .unwrap();
        assert!(convergence.contains("execution_id=7:9:1 "));
        assert!(convergence.ends_with("close_epoch=2 cause=ABANDONED\n"));
        assert_eq!(
            session
                .role
                .scope()
                .observations()
                .iter()
                .filter(|record| record.event == "hit")
                .count(),
            1
        );
    }

    #[test]
    fn node_execution_output_preserves_external_same_name_abort_without_expiry() {
        use novarocks_dev_controls::target_binding::NodeExecutionObservationRecord;
        use novarocks_execution_types::task_execution::{
            identity::NodeExecutionRef, status::AbortCause,
        };
        use novarocks_worker::{
            NodeExecutionAbortOrigin, NodeExecutionLifecycleEvent, NodeExecutionLifecycleFact,
        };

        let action = ObservationAction::NodeExecutionLifecycle.as_str();
        let session = Session::new(vec![grant(action)], SessionRole::Worker);
        session.bind(action, execution(1), session.process());
        let mut output =
            NodeExecutionObservationOutput::start(Arc::new(session.controls().unwrap()))
                .unwrap()
                .unwrap();
        output.observer().try_observe(NodeExecutionLifecycleEvent {
            node_execution: NodeExecutionRef::new(
                execution(1),
                novarocks_cluster_types::testkit::coordinator_process_id(),
                session.process(),
            ),
            close_epoch: 2,
            fact: NodeExecutionLifecycleFact::AbortConverged(
                NodeExecutionAbortOrigin::RequestOrPolicy {
                    cause: AbortCause::Abandoned,
                },
            ),
        });
        output.join().unwrap();
        let binding = binding_path(&session.root, action, 2, "statement-run");
        assert!(
            NodeExecutionObservationRecord::Abandoned
                .read_private(&binding)
                .is_err_and(|error| error.kind() == std::io::ErrorKind::NotFound)
        );
        assert!(
            NodeExecutionObservationRecord::TerminationCompleted
                .read_private(&binding)
                .unwrap()
                .ends_with("close_epoch=2 cause=ABANDONED\n")
        );
        let ordinary = Session::new(
            vec![grant(ObservationAction::TaskProtocol.as_str())],
            SessionRole::Worker,
        );
        assert!(
            NodeExecutionObservationOutput::start(Arc::new(ordinary.controls().unwrap()))
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn node_execution_output_reports_a_private_publication_conflict_on_join() {
        use novarocks_dev_controls::target_binding::NodeExecutionObservationRecord;
        use novarocks_execution_types::task_execution::identity::NodeExecutionRef;
        use novarocks_worker::{NodeExecutionLifecycleEvent, NodeExecutionLifecycleFact};

        let action = ObservationAction::NodeExecutionLifecycle.as_str();
        let session = Session::new(vec![grant(action)], SessionRole::Worker);
        session.bind(action, execution(1), session.process());
        let binding = binding_path(&session.root, action, 2, "statement-run");
        let initial = format!(
            "{} example=immutable\n",
            NodeExecutionObservationRecord::Abandoned.marker()
        );
        NodeExecutionObservationRecord::Abandoned
            .write_private(&binding, &initial)
            .unwrap();
        let mut output =
            NodeExecutionObservationOutput::start(Arc::new(session.controls().unwrap()))
                .unwrap()
                .unwrap();
        output.observer().try_observe(NodeExecutionLifecycleEvent {
            node_execution: NodeExecutionRef::new(
                execution(1),
                novarocks_cluster_types::testkit::coordinator_process_id(),
                session.process(),
            ),
            close_epoch: 2,
            fact: NodeExecutionLifecycleFact::LocalAbandoned,
        });
        assert!(
            output
                .join()
                .unwrap_err()
                .contains("publish NodeExecution observation")
        );
        assert_eq!(
            NodeExecutionObservationRecord::Abandoned
                .read_private(&binding)
                .unwrap(),
            initial
        );
    }

    fn direct_grant() -> Value {
        json!({"action":"task-protocol","root":"/tmp","backend_index":2,
            "target_session_id":"rpc-be","max_events":2,
            "query_execution":{"query_id_hi":7,"query_id_lo":9,"attempt_id":1}})
    }
    #[test]
    fn direct_request_identity_needs_no_mysql_nomination_and_never_widens() {
        let mut session = Session::new(vec![direct_grant()], SessionRole::Worker);
        let controls = session.controls().unwrap();
        assert!(controls.owns_backend(session.process()));
        assert!(!controls.owns_backend(novarocks_cluster_types::testkit::worker_process_id()));
        assert!(
            controls
                .observation_for(
                    novarocks_observation_markers::ObservationAction::TaskProtocol.as_str(),
                    execution(2)
                )
                .unwrap()
                .is_none()
        );
        let foreign =
            QueryExecutionId::new(QueryId::new(7, 10), AttemptId::new(1).unwrap()).unwrap();
        assert!(
            controls
                .observation_for(
                    novarocks_observation_markers::ObservationAction::TaskProtocol.as_str(),
                    foreign
                )
                .unwrap()
                .is_none()
        );
        assert!(
            controls
                .observation_for(
                    novarocks_observation_markers::ObservationAction::ReaderMarker.as_str(),
                    execution(1)
                )
                .unwrap()
                .is_none()
        );
        assert!(session.role.scope().observations().is_empty());
        let observer = controls
            .observation_for(
                novarocks_observation_markers::ObservationAction::TaskProtocol.as_str(),
                execution(1),
            )
            .unwrap()
            .unwrap();
        observer.observe("RPC_TEST_EVENT direct-request");
        assert_eq!(
            session
                .role
                .scope()
                .observations()
                .iter()
                .filter(|item| item.event == "hit")
                .count(),
            1
        );
        session.close();
        assert!(!observer.is_active());
        assert!(
            controls
                .observation_for(
                    novarocks_observation_markers::ObservationAction::TaskProtocol.as_str(),
                    execution(1)
                )
                .unwrap()
                .is_none()
        );
    }
    #[test]
    fn direct_request_schema_refuses_mixed_injected_or_foreign_authority() {
        for patch in [
            json!({"statement_run_token":"statement-run"}),
            json!({"attempt_id":1}),
            json!({"action":"catalog-hold"}),
            json!({"target_session_id":"foreign"}),
            json!({"query_execution":{"query_id_hi":7,"query_id_lo":9,"attempt_id":0}}),
            json!({"query_execution":{"query_id_hi":7,"query_id_lo":9,"attempt_id":1,"other":1}}),
        ] {
            let mut parameters = direct_grant();
            for (key, value) in patch.as_object().unwrap() {
                parameters[key] = value.clone();
            }
            let session = Session::new(vec![parameters], SessionRole::Worker);
            assert!(session.controls().is_err());
        }
        let mut parameters = direct_grant();
        parameters["action"] = json!("bind-task-protocol");
        let session = Session::new(vec![parameters], SessionRole::Coordinator);
        assert!(session.controls().is_err());
        let session = Session::new(vec![direct_grant(), direct_grant()], SessionRole::Worker);
        assert!(session.controls().is_err());
    }

    #[test]
    fn exact_binding_data_does_not_grant_unrelated_actions() {
        let session = Session::new(vec![grant("reader-marker")], SessionRole::Worker);
        let controls = session.controls().unwrap();
        session.bind("reader-marker", execution(1), session.process());
        assert!(
            controls
                .observation_for(
                    novarocks_observation_markers::ObservationAction::WriterMarker.as_str(),
                    execution(1)
                )
                .unwrap()
                .is_none()
        );
        assert!(
            controls
                .observation_for("catalog-hold", execution(1))
                .is_err()
        );
        assert!(!controls.catalog_failure(execution(1)).unwrap());
        assert!(session.role.scope().observations().is_empty());
    }

    #[test]
    fn memory_test_control_ignores_unrelated_activity_before_counting_events() {
        use novarocks_observation_markers::{EXCHANGE_SNAPSHOT, WRITER_DIAGNOSTIC};
        let action = ObservationAction::ExchangeSnapshot.as_str();
        let mut selected = grant(action);
        selected["memory_events_only"] = json!(true);
        let session = Session::new(vec![selected], SessionRole::Worker);
        let controls = session.controls().unwrap();
        session.bind(action, execution(1), session.process());
        let sink = controls
            .observation_for(action, execution(1))
            .unwrap()
            .unwrap();
        for event in ["driver_park", "driver_wake", "source_batch_published"] {
            sink.observe(&format!("{EXCHANGE_SNAPSHOT} event={event}"));
        }
        assert!(session.role.scope().observations().is_empty());
        sink.observe(&format!("{EXCHANGE_SNAPSHOT} event=growth_park"));
        assert!(sink.is_active());
        sink.observe(&format!(
            "{WRITER_DIAGNOSTIC} event=inner_join_build_keys_retained"
        ));
        assert!(!sink.is_active());
        let mut foreign = grant("reader-marker");
        foreign["memory_events_only"] = json!(true);
        assert!(
            Session::new(vec![foreign], SessionRole::Worker)
                .controls()
                .is_err()
        );
    }

    #[test]
    fn observation_validates_process_attempt_and_event_budget() {
        let session = Session::new(vec![grant("reader-marker")], SessionRole::Worker);
        let controls = session.controls().unwrap();
        session.bind("reader-marker", execution(1), session.process());
        assert!(
            controls
                .observation_for(
                    novarocks_observation_markers::ObservationAction::ReaderMarker.as_str(),
                    execution(2)
                )
                .unwrap()
                .is_none()
        );
        assert!(session.role.scope().observations().is_empty());
        let sink = controls
            .observation_for(
                novarocks_observation_markers::ObservationAction::ReaderMarker.as_str(),
                execution(1),
            )
            .unwrap()
            .unwrap();
        sink.observe("RPC_TEST_EVENT first");
        assert!(sink.is_active());
        sink.observe("RPC_TEST_EVENT second");
        assert!(!sink.is_active());
        sink.observe("RPC_TEST_EVENT rejected-third");
        assert_eq!(
            session
                .role
                .scope()
                .observations()
                .iter()
                .filter(|e| e.event == "claimed")
                .count(),
            1
        );
        assert_eq!(
            session
                .role
                .scope()
                .observations()
                .iter()
                .filter(|e| e.event == "hit")
                .count(),
            1
        );
        let mismatch = Session::new(vec![grant("reader-marker")], SessionRole::Worker);
        mismatch.bind(
            "reader-marker",
            execution(1),
            novarocks_cluster_types::testkit::worker_process_id(),
        );
        assert!(
            mismatch
                .controls()
                .unwrap()
                .observation_for(
                    novarocks_observation_markers::ObservationAction::ReaderMarker.as_str(),
                    execution(1)
                )
                .unwrap()
                .is_none()
        );
    }
    #[test]
    fn explicitly_listed_attempts_have_independent_once_budgets() {
        let parameters = [1, 2]
            .into_iter()
            .map(|attempt| {
                let mut value = grant("task-protocol");
                value["attempt_id"] = json!(attempt);
                value
            })
            .collect();
        let mut session = Session::new(parameters, SessionRole::Worker);
        let controls = session.controls().unwrap();
        for attempt in [1, 2] {
            let binding = StatementExecutionBinding::new(
                "rpc-be".into(),
                "statement-run".into(),
                2,
                session.process(),
                execution(attempt),
            )
            .unwrap();
            binding
                .write_private(&attempt_binding_path(
                    &session.root,
                    "task-protocol",
                    2,
                    "statement-run",
                    Some(attempt),
                ))
                .unwrap();
            let observer = controls
                .observation_for(
                    novarocks_observation_markers::ObservationAction::TaskProtocol.as_str(),
                    execution(attempt),
                )
                .unwrap()
                .unwrap();
            observer.observe("RPC_TEST_EVENT exact-attempt");
        }
        assert!(
            controls
                .observation_for(
                    novarocks_observation_markers::ObservationAction::TaskProtocol.as_str(),
                    execution(3)
                )
                .unwrap()
                .is_none()
        );
        assert_eq!(
            session
                .role
                .scope()
                .observations()
                .iter()
                .filter(|event| event.event == "hit")
                .count(),
            2
        );
        session.close();
        assert!(
            controls
                .observation_for(
                    novarocks_observation_markers::ObservationAction::TaskProtocol.as_str(),
                    execution(1)
                )
                .unwrap()
                .is_none()
        );
    }
    #[test]
    fn fe_only_binds_predeclared_attempt_ordinals_of_the_same_statement() {
        let target = Session::new(vec![grant("task-protocol")], SessionRole::Worker);
        let values = [1, 2]
            .into_iter()
            .map(|attempt| {
                let mut value = grant("bind-task-protocol");
                value["attempt_id"] = json!(attempt);
                value["target_process_receipt"] = json!(target.runner.process_receipt_path());
                value
            })
            .collect();
        let session = Session::new(values, SessionRole::Coordinator);
        let controls =
            ObservationBindings::from_grants(session.role.scope().grants_for(DOMAIN)).unwrap();
        let nominated = session.nomination("statement-run", 1);
        let input = session.input(&nominated, "SELECT 1");
        controls.pin_statement_input(&input).unwrap();
        controls.nominate_statement(&input, &nominated).unwrap();
        assert!(
            !controls
                .publish_nominated_binding(
                    "task-protocol",
                    &nominated,
                    target.process(),
                    execution(3)
                )
                .unwrap()
        );
        for attempt in [1, 2] {
            if attempt == 2 {
                let foreign =
                    QueryExecutionId::new(QueryId::new(11, 12), AttemptId::new(2).unwrap())
                        .unwrap();
                assert!(
                    controls
                        .publish_nominated_binding(
                            "task-protocol",
                            &nominated,
                            target.process(),
                            foreign
                        )
                        .unwrap_err()
                        .contains("logical query identity")
                );
            }
            assert!(
                controls
                    .publish_nominated_binding(
                        "task-protocol",
                        &nominated,
                        target.process(),
                        execution(attempt)
                    )
                    .unwrap()
            );
            let path = attempt_binding_path(
                &session.root,
                "task-protocol",
                2,
                "statement-run",
                Some(attempt),
            );
            assert_eq!(
                StatementExecutionBinding::read_private(&path)
                    .unwrap()
                    .execution()
                    .unwrap(),
                execution(attempt)
            );
        }
        assert!(
            controls
                .nominate_statement(
                    &session.input(&session.nomination("statement-run", 2), "SELECT 1"),
                    &session.nomination("statement-run", 2)
                )
                .is_err()
        );
        assert_eq!(
            session
                .role
                .scope()
                .observations()
                .iter()
                .filter(|event| event.event == "hit")
                .count(),
            2
        );
        let mut first = grant("task-protocol");
        first["attempt_id"] = json!(1);
        let ambiguous = Session::new(vec![grant("task-protocol"), first], SessionRole::Worker);
        assert!(ambiguous.controls().is_err());
        let mut invalid = grant("task-protocol");
        invalid["attempt_id"] = json!(0);
        assert!(
            Session::new(vec![invalid], SessionRole::Worker)
                .controls()
                .is_err()
        );
    }

    #[test]
    fn closed_session_disables_an_already_bound_observer() {
        let mut session = Session::new(vec![grant("task-protocol")], SessionRole::Worker);
        let controls = session.controls().unwrap();
        session.bind("task-protocol", execution(1), session.process());
        let sink = controls
            .observation_for(
                novarocks_observation_markers::ObservationAction::TaskProtocol.as_str(),
                execution(1),
            )
            .unwrap()
            .unwrap();
        session.close();
        sink.observe("RPC_TEST_EVENT closed");
        assert!(!sink.is_active());
        assert!(session.role.scope().observations().is_empty());
    }

    #[test]
    fn invalid_role_session_unbounded_and_unsupported_grants_reject() {
        let other_domain = Session::new_domain(
            vec![grant("reader-marker")],
            SessionRole::Worker,
            "other-domain",
        );
        assert!(
            WorkerObservationControls::from_grants(
                other_domain.role.scope().grants_for("other-domain")
            )
            .is_err()
        );
        assert!(WorkerObservationControls::from_grants(Vec::new()).is_err());
        let role = Session::new(vec![grant("reader-marker")], SessionRole::Coordinator);
        assert!(role.controls().is_err());
        let mut wrong = grant("reader-marker");
        wrong["target_session_id"] = json!("another-be");
        let other = Session::new(vec![wrong], SessionRole::Worker);
        assert!(other.controls().is_err());
        let mut unlimited = grant("reader-marker");
        unlimited["max_events"] = json!(0);
        let invalid = Session::new(vec![unlimited], SessionRole::Worker);
        assert!(invalid.controls().is_err());
        let dead = Session::new(vec![grant("exec-node-output")], SessionRole::Worker);
        assert!(dead.controls().is_err());
    }

    #[test]
    fn catalog_failure_is_separate_once_authority() {
        let session = Session::new(vec![grant("catalog-failure")], SessionRole::Worker);
        let controls = session.controls().unwrap();
        session.bind("catalog-failure", execution(1), session.process());
        std::fs::write(
            session.root.join("catalog-install-failure-2.trigger"),
            "fail",
        )
        .unwrap();
        assert!(!controls.catalog_failure(execution(2)).unwrap());
        assert!(controls.catalog_failure(execution(1)).unwrap());
        assert!(!controls.catalog_failure(execution(1)).unwrap());
        assert_eq!(
            session
                .role
                .scope()
                .observations()
                .iter()
                .filter(|e| e.event == "hit")
                .count(),
            1
        );
    }

    #[test]
    fn catalogue_hold_observes_session_close_and_real_waiter_joins() {
        let mut session = Session::new(vec![grant("catalog-hold")], SessionRole::Worker);
        let controls = session.controls().unwrap();
        session.bind("catalog-hold", execution(1), session.process());
        std::fs::write(session.root.join("catalog-install-hold-2.trigger"), "hold").unwrap();
        let waiter = std::thread::spawn(move || controls.catalog_hold(execution(1), || false));
        let until = std::time::Instant::now() + Duration::from_secs(1);
        while session
            .role
            .scope()
            .observations()
            .iter()
            .all(|e| e.event != "hit")
        {
            assert!(std::time::Instant::now() < until);
            std::thread::yield_now();
        }
        session.close();
        assert!(
            waiter
                .join()
                .unwrap()
                .unwrap_err()
                .contains("session ended")
        );
    }
    #[test]
    fn fe_nomination_is_exact_finite_and_same_record_idempotent_only() {
        let target = Session::new(vec![grant("reader-marker")], SessionRole::Worker);
        let bind_grant = |name: &str| {
            let mut value = grant(name);
            value["target_process_receipt"] = json!(target.runner.process_receipt_path());
            value
        };
        let session = Session::new(
            vec![
                bind_grant("bind-reader-marker"),
                bind_grant("bind-catalog-lifecycle"),
                bind_grant("bind-writer-marker"),
            ],
            SessionRole::Coordinator,
        );
        let controls =
            ObservationBindings::from_grants(session.role.scope().grants_for(DOMAIN)).unwrap();
        let process = target.process();
        let nominated = session.nomination("statement-run", 1);
        let unrelated = session.nomination("unrelated", 1);
        let input = session.input(&nominated, "SELECT 1");
        controls.pin_statement_input(&input).unwrap();
        controls.nominate_statement(&input, &nominated).unwrap();

        assert!(
            !controls
                .publish_nominated_binding("reader-marker", &unrelated, process, execution(1))
                .unwrap()
        );
        assert!(
            !controls
                .publish_nominated_binding(
                    "reader-marker",
                    &nominated,
                    novarocks_cluster_types::testkit::worker_process_id(),
                    execution(1)
                )
                .unwrap()
        );
        assert!(session.role.scope().observations().is_empty());
        let path = binding_path(&session.root, "reader-marker", 2, "statement-run");
        assert!(!path.exists());
        assert!(
            controls
                .publish_nominated_binding("reader-marker", &nominated, process, execution(1))
                .unwrap()
        );
        let before = StatementExecutionBinding::read_private(&path).unwrap();
        assert!(
            controls
                .publish_nominated_binding("catalog-lifecycle", &nominated, process, execution(1))
                .unwrap()
        );
        assert!(
            controls
                .publish_nominated_binding("writer-marker", &nominated, process, execution(2))
                .unwrap_err()
                .contains("conflicts")
        );
        assert_eq!(
            StatementExecutionBinding::read_private(&path).unwrap(),
            before
        );
        assert!(
            controls
                .publish_nominated_binding("reader-marker", &nominated, process, execution(1))
                .is_err()
        );
    }
    #[test]
    fn fe_unpublished_first_nomination_never_redirects_to_a_new_generation() {
        let target = Session::new(vec![grant("reader-marker")], SessionRole::Worker);
        let mut bind = grant("bind-reader-marker");
        bind["target_process_receipt"] = json!(target.runner.process_receipt_path());
        let session = Session::new(vec![bind], SessionRole::Coordinator);
        let controls =
            ObservationBindings::from_grants(session.role.scope().grants_for(DOMAIN)).unwrap();
        let a = session.nomination("statement-run", 1);
        let unrelated = session.nomination("unlisted", 1);
        let input = session.input(&unrelated, "SELECT 1");
        controls.pin_statement_input(&input).unwrap();
        controls.nominate_statement(&input, &unrelated).unwrap();
        assert!(controls.nominations()[0].statement.is_none());
        assert!(
            controls
                .publish_nominated_binding("reader-marker", &a, target.process(), execution(1))
                .unwrap_err()
                .contains("frozen original")
        );
        let input = session.input(&a, "SELECT 1");
        controls.pin_statement_input(&input).unwrap();
        controls.nominate_statement(&input, &a).unwrap();
        let input = session.input(&a, "SELECT 1");
        controls.pin_statement_input(&input).unwrap();
        controls.nominate_statement(&input, &a).unwrap();
        let path = binding_path(&session.root, "reader-marker", 2, "statement-run");
        assert!(!path.exists());
        assert!(session.role.scope().observations().is_empty());
        let mut replacements = vec![session.nomination("statement-run", 2), a.clone(), a.clone()];
        replacements[1].session_key = 2;
        replacements[2].coordinator_process_id =
            novarocks_cluster_types::testkit::coordinator_process_id().to_string();
        let expected_errors = [
            "Nominated statement generation replacement refused",
            "Original statement input replacement refused",
            "Nomination belongs to another FE session",
        ];
        for (b, expected_error) in replacements.into_iter().zip(expected_errors) {
            assert_eq!(
                controls
                    .nominate_statement(&session.input(&b, "SELECT 1"), &b)
                    .unwrap_err(),
                expected_error
            );
            assert!(
                controls
                    .publish_nominated_binding("reader-marker", &b, target.process(), execution(2))
                    .unwrap_err()
                    .contains("frozen original")
            );
        }
        assert!(!path.exists());
        assert!(session.role.scope().observations().is_empty());
        assert!(
            controls
                .publish_nominated_binding("reader-marker", &a, target.process(), execution(1))
                .unwrap()
        );
    }
    #[test]
    fn unbound_input_pin_refuses_client_sql_rearm_but_allows_a_fresh_declared_slot() {
        let mut values = [
            "bind-reader-marker",
            "bind-writer-marker",
            "bind-catalog-lifecycle",
        ]
        .into_iter()
        .map(|action| {
            let mut value = grant(action);
            value["target_process_receipt"] = json!("/tmp/g2-not-started.process.json");
            value
        })
        .collect::<Vec<_>>();
        values[2]["statement_run_token"] = json!("fresh-input");
        let mut session = Session::new(values, SessionRole::Coordinator);
        let controls =
            ObservationBindings::from_grants(session.role.scope().grants_for(DOMAIN)).unwrap();
        let nomination = session.nomination("statement-run", 1);
        let input = session.input(&nomination, "SELECT 1");
        assert!(
            controls
                .nominate_statement(&input, &nomination)
                .unwrap_err()
                .contains("not pinned")
        );
        let unknown = session.input(&session.nomination("unlisted", 1), "SELECT 1");
        controls.pin_statement_input(&unknown).unwrap();
        assert!(
            controls
                .nominations()
                .iter()
                .all(|slot| slot.input.is_none())
        );
        controls.pin_statement_input(&input).unwrap();
        controls.pin_statement_input(&input).unwrap();
        assert!(
            controls
                .nominations()
                .iter()
                .all(|slot| slot.statement.is_none())
        );
        let replacement = StatementWorkNomination {
            session_key: 2,
            ..nomination.clone()
        };
        let replacement_input = session.input(&replacement, "SELECT 1");
        let different_sql = session.input(&nomination, "SELECT 2");
        for changed in [
            replacement_input.clone(),
            different_sql.clone(),
            StatementInputNomination {
                target_launch_id: "another-launch".into(),
                ..input.clone()
            },
            StatementInputNomination {
                target_session_id: "another-session".into(),
                ..input.clone()
            },
            StatementInputNomination {
                coordinator_process_id: novarocks_cluster_types::testkit::coordinator_process_id()
                    .to_string(),
                ..input.clone()
            },
        ] {
            assert!(controls.pin_statement_input(&changed).is_err());
        }
        assert!(
            controls
                .nominate_statement(&replacement_input, &replacement)
                .is_err()
        );
        assert!(
            controls
                .nominate_statement(&different_sql, &nomination)
                .is_err()
        );
        assert!(controls.nominate_statement(&input, &replacement).is_err());
        let fresh = StatementWorkNomination {
            statement_run_token: "fresh-input".into(),
            ..replacement.clone()
        };
        let fresh_input = session.input(&fresh, "SELECT 2");
        controls.pin_statement_input(&fresh_input).unwrap();
        controls.nominate_statement(&fresh_input, &fresh).unwrap();
        assert!(controls.nominations()[0].statement.is_none());
        assert!(controls.nominations()[1].statement.is_none());
        assert!(session.role.scope().observations().is_empty());

        assert!(!controls.has_nominated_queries());
        assert!(!binding_path(&session.root, "reader-marker", 2, "statement-run").exists());
        session.close();
        assert!(
            controls
                .pin_statement_input(&input)
                .unwrap_err()
                .contains("closed")
        );
        assert!(
            controls
                .nominate_statement(&input, &nomination)
                .unwrap_err()
                .contains("closed")
        );
    }
}
