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

//! Exact BE role-launch test composition and joined connector cleanup.
use novarocks_cluster_types::WorkerProcessId;
use novarocks_dev_controls::liveness::{PreparedRoleSession, RoleSessionOwner};
use novarocks_dev_controls::scope::{ProcessBinding, SessionScope};
use novarocks_node_management::management_http::{
    MANAGEMENT_RESPONSE_DOMAIN, ManagementResponseObservation,
};
use novarocks_worker_execution::test_observation_controls::NodeExecutionObservationOutput;
use std::sync::Arc;

use novarocks_worker_execution::test_observation_controls::WriterFragmentPathDigest;
pub type ReleaseRootBackings = Arc<dyn Fn(&std::path::Path) -> std::io::Result<()> + Send + Sync>;
pub type ConnectorCloseHook = Arc<dyn Fn() -> Result<(), String> + Send + Sync>;
pub type ConnectorBindHook =
    Arc<dyn Fn(&SessionScope) -> Result<Option<ConnectorCloseHook>, String> + Send + Sync>;

#[derive(Clone)]
pub struct BackendTestSessionConfig {
    prepared: PreparedRoleSession,
    connector_bind: Option<ConnectorBindHook>,
    writer_fragment_path_digest: Option<WriterFragmentPathDigest>,
}
impl BackendTestSessionConfig {
    pub fn new(prepared: PreparedRoleSession) -> Self {
        Self {
            prepared,
            connector_bind: None,
            writer_fragment_path_digest: None,
        }
    }
    pub fn with_connector_bind(mut self, bind: ConnectorBindHook) -> Self {
        self.connector_bind = Some(bind);
        self
    }
    pub fn with_writer_fragment_path_digest(mut self, digest: WriterFragmentPathDigest) -> Self {
        self.writer_fragment_path_digest = Some(digest);
        self
    }

    #[expect(
        clippy::disallowed_methods,
        reason = "The authorized development session owns its liveness carrier; see ADR-0414."
    )]
    pub(crate) fn bind(&self, process: WorkerProcessId) -> Result<BackendTestSession, String> {
        let role = self
            .prepared
            .bind(ProcessBinding::Worker(process))
            .map_err(|error| error.to_string())?;
        let scope = role.scope();
        let allowed = [
            "native",
            novarocks_dev_controls::memory::PAGE_DOMAIN,
            "subscription-probe",
            "execution-observation",
            "iceberg-observation",
            "storage-authority",
            MANAGEMENT_RESPONSE_DOMAIN,
            novarocks_node_management::role_test_control::DOMAIN,
        ];
        if scope.domain_names().any(|name| !allowed.contains(&name)) {
            return Err("unsupported BE test-session domain".into());
        }
        let probe = match scope.grants_for("subscription-probe").as_slice() {
            [] => None,
            [grant]
                if grant.parameters() == &serde_json::json!({"action":"subscription-liveness"}) =>
            {
                let mut claim = grant
                    .claim_once(scope.process())
                    .map_err(|e| e.to_string())?;
                claim.record_hit().map_err(|e| e.to_string())?;
                Some(claim)
            }
            _ => return Err("Invalid worker subscription probe authorization".into()),
        };
        let management_response = ManagementResponseObservation::from_scope(scope)?;
        let rpc_controls = Arc::new(
            novarocks_worker_execution::test_controls::RpcTestControls::from_grants(
                scope.grants_for("native"),
            )?,
        );
        rpc_controls.install_root_backings(scope)?;
        let observation_grants = scope.grants_for("execution-observation");
        let observation = if observation_grants.is_empty() {
            None
        } else {
            Some(Arc::new(
                novarocks_worker_execution::test_observation_controls::WorkerObservationControls::from_grants(
                    observation_grants,
                )?
                .with_writer_fragment_path_digest(self.writer_fragment_path_digest),
            ))
        };
        if let Some(controls) = &observation {
            rpc_controls.install_observation(Arc::clone(controls));
        }
        let node_execution_output = match &observation {
            Some(controls) => NodeExecutionObservationOutput::start(Arc::clone(controls))?,
            None => None,
        };
        let close = match &self.connector_bind {
            Some(bind) => bind(scope)?,
            None => {
                if !scope.grants_for("iceberg-observation").is_empty()
                    || !scope.grants_for("storage-authority").is_empty()
                {
                    return Err("connector test capabilities require the Server binding".into());
                }
                None
            }
        };
        let cleanup = match close {
            Some(close) => {
                let observed = scope.clone();
                let rollback = close.clone();
                match std::thread::Builder::new()
                    .name("backend-test-connector-cleanup".into())
                    .spawn(move || {
                        observed.wait_closed();
                        close()
                    }) {
                    Ok(worker) => Some(worker),
                    Err(error) => {
                        role.close();
                        let primary = error.to_string();
                        return Err(match rollback() {
                            Ok(()) => primary,
                            Err(cleanup) => {
                                format!("{primary}; connector cleanup rollback: {cleanup}")
                            }
                        });
                    }
                }
            }
            None => None,
        };
        Ok(BackendTestSession {
            role,
            rpc_controls,
            probe,
            observation,
            management_response,
            node_execution_output,
            cleanup,
            failures: Vec::new(),
        })
    }
}
pub(crate) struct BackendTestSession {
    role: RoleSessionOwner,
    pub(crate) probe: Option<novarocks_dev_controls::scope::ActionClaim>,
    pub(crate) rpc_controls: Arc<novarocks_worker_execution::test_controls::RpcTestControls>,
    pub(crate) observation: Option<
        Arc<novarocks_worker_execution::test_observation_controls::WorkerObservationControls>,
    >,
    pub(crate) management_response: Option<ManagementResponseObservation>,
    node_execution_output: Option<NodeExecutionObservationOutput>,
    cleanup: Option<std::thread::JoinHandle<Result<(), String>>>,
    failures: Vec<String>,
}
impl BackendTestSession {
    pub(crate) fn scope(&self) -> &SessionScope {
        self.role.scope()
    }

    pub(crate) fn node_execution_observer(
        &self,
    ) -> Option<Arc<dyn novarocks_worker::NodeExecutionLifecycleObserver>> {
        self.node_execution_output
            .as_ref()
            .map(NodeExecutionObservationOutput::observer)
    }

    pub(crate) fn close_role_and_join(&mut self) -> Result<(), String> {
        if let Some(output) = &self.node_execution_output {
            output.close_ingress();
        }
        self.rpc_controls.release_root_backings(None);
        if let Err(error) = self.role.close_and_join() {
            self.failures.push(error.to_string());
        }
        if let Some(worker) = self.cleanup.take() {
            match worker.join() {
                Ok(Ok(())) => {}
                Ok(Err(error)) => self.failures.push(error),
                Err(_) => self
                    .failures
                    .push("backend test connector cleanup panicked".into()),
            }
        }
        if self.failures.is_empty() {
            Ok(())
        } else {
            Err(self.failures.join("; "))
        }
    }

    /// Closing authorization precedes RPC drain. An in-flight action can
    /// still fail to publish after that point, including on another BE.
    pub(crate) fn finish_after_worker_exit(&mut self) -> Result<(), String> {
        let output = self.join_node_execution_output();
        let observation = self
            .observation
            .as_ref()
            .map_or(Ok(()), |controls| controls.observation_result());
        use crate::worker_application::combine_shutdown_results;
        combine_shutdown_results(
            combine_shutdown_results(output, observation),
            self.rpc_controls.action_result(),
        )
    }

    fn join_node_execution_output(&mut self) -> Result<(), String> {
        self.node_execution_output
            .take()
            .map_or(Ok(()), |mut output| output.join())
    }
}
impl Drop for BackendTestSession {
    fn drop(&mut self) {
        if let Err(error) = self.close_role_and_join() {
            tracing::error!(%error, "backend test-session cleanup failed");
        }
        if let Err(error) = self.join_node_execution_output() {
            tracing::error!(%error, "NodeExecution observation output cleanup failed");
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::worker_application::combine_shutdown_results;

    #[test]
    fn late_action_failure_survives_role_and_observation_shutdown_errors() {
        let role = Err("role cleanup".to_owned());
        let output = Err("output cleanup".to_owned());
        let action = Err("BE action publication".to_owned());
        let result = combine_shutdown_results(role, combine_shutdown_results(output, action));
        assert_eq!(
            result.unwrap_err(),
            "role cleanup; output cleanup; BE action publication"
        );
    }
}
