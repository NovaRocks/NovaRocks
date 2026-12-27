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

//! Role-owned composition of explicitly authorized test capabilities.

use novarocks_cluster_types::CoordinatorProcessId;
use novarocks_dev_controls::liveness::{PreparedRoleSession, RoleSessionOwner};
use novarocks_dev_controls::scope::{ProcessBinding, SessionScope};
use novarocks_dev_controls::target_binding::{StatementInputNomination, StatementWorkNomination};
use novarocks_node_management::management_http::{
    MANAGEMENT_RESPONSE_DOMAIN, ManagementResponseObservation,
};
use novarocks_node_management::role_test_control;
use std::sync::Arc;

use novarocks_coordinator_rpc::control_rpc;
pub(crate) mod result_handoff;
pub(crate) use novarocks_query::split_open;

pub type StatementInputHook =
    Arc<dyn Fn(&StatementInputNomination) -> Result<(), String> + Send + Sync>;
pub type StatementNominationHook = Arc<
    dyn Fn(&StatementInputNomination, &StatementWorkNomination) -> Result<(), String> + Send + Sync,
>;
pub type ConnectorCloseHook = Arc<dyn Fn() -> Result<(), String> + Send + Sync>;
type CoordinatorConnectorBindHook =
    Arc<dyn Fn(&SessionScope) -> Result<CoordinatorConnectorTestBindings, String> + Send + Sync>;

/// These callbacks are fixed Server composition, never declaration-supplied code.
#[derive(Default)]
pub struct CoordinatorConnectorTestBindings {
    pub pin_writer_input: Option<StatementInputHook>,
    pub nominate_writer: Option<StatementNominationHook>,
    pub close: Option<ConnectorCloseHook>,
}

#[derive(Clone)]
pub struct CoordinatorTestSessionConfig {
    prepared: PreparedRoleSession,
    connector_bind: Option<CoordinatorConnectorBindHook>,
}
impl CoordinatorTestSessionConfig {
    pub fn new(prepared: PreparedRoleSession) -> Self {
        Self {
            prepared,
            connector_bind: None,
        }
    }
    pub fn with_connector_bind(mut self, bind: CoordinatorConnectorBindHook) -> Self {
        self.connector_bind = Some(bind);
        self
    }
    pub(crate) fn bind(
        &self,
        process: CoordinatorProcessId,
    ) -> Result<CoordinatorTestSession, String> {
        let role = self
            .prepared
            .bind(ProcessBinding::Coordinator(process))
            .map_err(|error| error.to_string())?;
        let scope = role.scope();
        let allowed = [
            "statement-observation",
            novarocks_dev_controls::STATEMENT_WORK_HOLD_DOMAIN,
            "result-handoff",
            split_open::SplitOpenControl::DOMAIN,
            control_rpc::ControlRpc::DOMAIN,
            "mv",
            "native",
            novarocks_dev_controls::memory::PROBE_DOMAIN,
            "execution-observation",
            "iceberg-observation",
            "root-observation",
            "table-maintenance",
            MANAGEMENT_RESPONSE_DOMAIN,
            role_test_control::DOMAIN,
        ];
        if scope.domain_names().any(|name| !allowed.contains(&name)) {
            return Err("unsupported FE test-session domain".into());
        }
        let memory_probes = novarocks_dev_controls::memory::ProbeControl::bind(scope)?;
        let management_response = ManagementResponseObservation::from_scope(scope)?;
        let mv_grants = scope.grants_for("mv");
        let mv = if mv_grants.is_empty() {
            None
        } else {
            Some(Arc::new(
                novarocks_mv::test_controls::MvTestControls::from_grants(mv_grants)?,
            ))
        };
        let maintenance =
            novarocks_table_maintenance::statement::test_controls::MaintenanceTestControls::from_grants(
                scope.grants_for("table-maintenance"),
            )?;
        let rpc_controls = Arc::new(
            novarocks_dev_controls::rpc_binding::RpcBindings::from_grants(
                scope.grants_for("native"),
            )?,
        );
        let observation_grants = scope.grants_for("execution-observation");
        let observation = if observation_grants.is_empty() {
            None
        } else {
            Some(Arc::new(
                novarocks_dev_controls::observation_binding::ObservationBindings::from_grants(
                    observation_grants,
                )?,
            ))
        };
        let statement =
            novarocks_query::preparation_diagnostics::StatementObservationOwner::from_grants(
                scope.grants_for("statement-observation"),
            )?;
        let work_grants = scope.grants_for(novarocks_dev_controls::STATEMENT_WORK_HOLD_DOMAIN);
        if !work_grants.is_empty() {
            let holds = novarocks_dev_controls::statement_work::StatementWorkHolds::from_grants(
                work_grants,
            )?;
            statement
                .as_ref()
                .ok_or("Statement holds require an exact statement nomination")?
                .install_work_holds(holds)?;
        }
        let result_handoff =
            result_handoff::ResultHandoffControl::from_grants(scope.grants_for("result-handoff"))?;
        let control_rpc = control_rpc::ControlRpc::from_grants(
            scope.grants_for(control_rpc::ControlRpc::DOMAIN),
        )?;
        if control_rpc.is_some() && statement.is_none() {
            return Err("Control RPC actions require an exact statement nomination".into());
        }
        let split_open = split_open::SplitOpenControl::from_grants(
            scope.grants_for(split_open::SplitOpenControl::DOMAIN),
        )?;
        if split_open.is_some() && statement.is_none() {
            return Err("Iceberg split-open control requires exact statement nomination".into());
        }
        if result_handoff.is_some() && statement.is_none() {
            return Err("result handoff control requires exact statement nomination".into());
        }

        let connector = match &self.connector_bind {
            Some(bind) => bind(scope)?,
            None => {
                if !scope.grants_for("iceberg-observation").is_empty() {
                    return Err("connector test capabilities require the Server binding".into());
                }
                CoordinatorConnectorTestBindings::default()
            }
        };

        let mut session = CoordinatorTestSession {
            role,
            memory_probes,
            mv,
            maintenance,
            rpc_controls,
            observation,
            statement,
            result_handoff,
            management_response,
            split_open,
            control_rpc,

            connector,

            cleanup: None,
            failures: Vec::new(),
        };
        if let Some(owner) = &session.statement {
            let mv = session.mv.clone();
            let rpc_controls = session.rpc_controls.clone();
            let observation = session.observation.clone();
            let writer = session.connector.nominate_writer.clone();
            let maintenance = session.maintenance.clone();
            let input_mv = mv.clone();
            let input_maintenance = maintenance.clone();
            let rpc_input = rpc_controls.clone();
            let input_observation = observation.clone();
            let input_writer = session.connector.pin_writer_input.clone();
            let installed = owner
                .install_input_freezer(Arc::new(move |input| {
                    if let Some(mv) = &input_mv {
                        mv.pin_statement_input(input)?;
                    }
                    if let Some(maintenance) = &input_maintenance {
                        maintenance.pin_statement_input(input)?;
                    }
                    rpc_input.pin_statement_input(input)?;
                    if let Some(observation) = &input_observation {
                        observation.pin_statement_input(input)?;
                    }
                    if let Some(writer) = &input_writer {
                        writer(input)?;
                    }
                    Ok(())
                }))
                .and_then(|_| {
                    owner.install_nomination_freezer(Arc::new(move |input, nomination| {
                        if let Some(mv) = &mv {
                            mv.nominate_statement(input, nomination)?;
                        }
                        if let Some(maintenance) = &maintenance {
                            maintenance.nominate_statement(input, nomination)?;
                        }
                        rpc_controls.nominate_statement(input, nomination)?;
                        if let Some(observation) = &observation {
                            observation.nominate_statement(input, nomination)?;
                        }
                        if let Some(writer) = &writer {
                            writer(input, nomination)?;
                        }
                        Ok(())
                    }))
                });
            if let Err(primary) = installed {
                return Err(match session.close_and_join() {
                    Ok(()) => primary,
                    Err(cleanup) => format!("{primary}; test-session rollback: {cleanup}"),
                });
            }
        }
        Ok(session)
    }
}

pub(crate) struct CoordinatorTestSession {
    pub(crate) memory_probes: Option<novarocks_dev_controls::memory::ProbeControl>,
    role: RoleSessionOwner,
    pub(crate) mv: Option<Arc<novarocks_mv::test_controls::MvTestControls>>,
    pub(crate) maintenance:
        Option<Arc<novarocks_table_maintenance::statement::test_controls::MaintenanceTestControls>>,
    pub(crate) rpc_controls: Arc<novarocks_dev_controls::rpc_binding::RpcBindings>,
    pub(crate) observation:
        Option<Arc<novarocks_dev_controls::observation_binding::ObservationBindings>>,
    pub(crate) statement:
        Option<Arc<novarocks_query::preparation_diagnostics::StatementObservationOwner>>,
    pub(crate) result_handoff: Option<Arc<result_handoff::ResultHandoffControl>>,
    pub(crate) management_response: Option<ManagementResponseObservation>,
    pub(crate) control_rpc: Option<Arc<control_rpc::ControlRpc>>,
    pub(crate) split_open: Option<Arc<split_open::SplitOpenControl>>,

    connector: CoordinatorConnectorTestBindings,

    cleanup: Option<std::thread::JoinHandle<Result<(), String>>>,
    failures: Vec<String>,
}
impl CoordinatorTestSession {
    pub(crate) fn scope(&self) -> &SessionScope {
        self.role.scope()
    }
    pub(crate) fn start_cleanup(
        &mut self,
        diagnostics: Arc<novarocks_query::lifecycle_diagnostics::CoordinatorLifecycleDiagnostics>,
        projection: Arc<crate::catalog_application::CatalogRuntimeProjection>,
    ) -> Result<(), String> {
        let scope = self.role.scope().clone();
        let statement = self.statement.clone();
        let close = self.connector.close.clone();
        let maintenance = self.maintenance.clone();
        self.cleanup = Some(
            std::thread::Builder::new()
                .name("coordinator-test-connector-cleanup".into())
                .spawn(move || {
                    scope.wait_closed();
                    diagnostics.close_observation();

                    let _ = projection;
                    if let Some(statement) = statement {
                        statement.close_observation();
                    }
                    let maintenance_result =
                        maintenance.as_ref().map_or(Ok(()), |owner| owner.close());
                    let connector_result = close.as_ref().map_or(Ok(()), |close| close());
                    match (maintenance_result, connector_result) {
                        (Ok(()), Ok(())) => (),
                        (Err(error), Ok(())) | (Ok(()), Err(error)) => return Err(error),
                        (Err(maintenance), Err(connector)) => {
                            return Err(format!(
                                "maintenance close: {maintenance}; connector close: {connector}"
                            ));
                        }
                    }
                    Ok(())
                })
                .map_err(|error| error.to_string())?,
        );
        Ok(())
    }

    pub(crate) fn close_and_join(&mut self) -> Result<(), String> {
        if let Err(error) = self.role.close_and_join() {
            self.failures.push(error.to_string());
        }
        let cleanup = match self.cleanup.take() {
            Some(worker) => worker
                .join()
                .map_err(|_| "coordinator test connector cleanup panicked".to_owned())
                .and_then(|result| result),
            None => {
                if let Some(statement) = &self.statement {
                    statement.close_observation();
                }
                let maintenance = self
                    .maintenance
                    .as_ref()
                    .map_or(Ok(()), |owner| owner.close());
                let connector = self
                    .connector
                    .close
                    .as_ref()
                    .map_or(Ok(()), |close| close());
                match (maintenance, connector) {
                    (Ok(()), Ok(())) => Ok(()),
                    (Err(error), Ok(())) | (Ok(()), Err(error)) => Err(error),
                    (Err(maintenance), Err(connector)) => Err(format!(
                        "maintenance close: {maintenance}; connector close: {connector}"
                    )),
                }
            }
        };
        if let Err(error) = cleanup {
            self.failures.push(error);
        }
        if self.failures.is_empty() {
            Ok(())
        } else {
            Err(self.failures.join("; "))
        }
    }
}
impl Drop for CoordinatorTestSession {
    fn drop(&mut self) {
        if let Err(error) = self.close_and_join() {
            tracing::error!(%error, "coordinator test-session cleanup failed");
        }
    }
}
