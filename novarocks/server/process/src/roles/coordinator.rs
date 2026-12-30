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

//! Production supervision for the Coordinator role.

use std::sync::Arc;

use novarocks_coordinator::{
    CoordinatorApplicationError, CoordinatorApplicationHost, CoordinatorApplicationOpenConfig,
    CoordinatorManagementConfig, CoordinatorManagementServer, CoordinatorServingConfig,
    prepare_coordinator_application_for_server, serve_ready_coordinator_session_factory,
    shutdown_coordinator_application_to_convergence, start_coordinator_management_server,
};
use novarocks_node_management::role_stop::RoleStop;
use tokio::runtime::Handle;

#[derive(Clone)]
pub struct CoordinatorRoleConfig {
    pub(crate) disk: Option<std::sync::Arc<novarocks_fs::file_system_cache::disk::DiskStore>>,
    pub application: CoordinatorApplicationOpenConfig,
    pub management: CoordinatorManagementConfig,
    pub serving: CoordinatorServingConfig,
    pub mv_storage_observation:
        Arc<dyn novarocks_connector_api::connector::MvStorageObservationPort>,
}

/// Stable process aggregate field. The role future only borrows this owner.
/// The command owner retains it across startup cancellation and shutdown passes.
pub struct CoordinatorRoleOwner {
    config: CoordinatorRoleConfig,
    host: CoordinatorApplicationHost,
    management: Option<CoordinatorManagementServer>,
}
impl CoordinatorRoleOwner {
    pub fn prepare(
        config: CoordinatorRoleConfig,
        data_runtime: Handle,
    ) -> Result<Self, CoordinatorApplicationError> {
        let host = prepare_coordinator_application_for_server(&config.application, data_runtime)?;
        Ok(Self {
            config,
            host,
            management: None,
        })
    }
}

/// Runs the same installed Coordinator aggregate. Dropping this borrower cannot
/// drop an opening Source, late instance receiver, or physical receipt.
pub(crate) async fn run_until_shutdown(
    owner: &mut CoordinatorRoleOwner,
    shutdown: &RoleStop,
    events: &crate::supervisor::RoleEvents,
) -> Result<(), CoordinatorApplicationError> {
    let mut role = shutdown.clone();
    events.observe_coordinator(&mut role, owner.host.termination().clone());
    let shutdown = &role;
    let disk = owner.config.disk.clone();
    let stop_cache = || {
        if let Some(store) = &disk {
            store.stop();
        }
    };
    let cleanup_timeout = owner.config.serving.coordinator_cleanup_timeout;
    let cleanup = |host: &mut CoordinatorApplicationHost, failed: bool| {
        stop_cache();
        host.begin_final_stop(
            shutdown,
            std::time::Instant::now() + cleanup_timeout,
            failed,
        )
    };
    let startup = {
        let bootstrap = owner.host.open_prepared();
        tokio::pin!(bootstrap);
        tokio::select! {
            biased;
            result = &mut bootstrap => Some(result),
            _ = shutdown.wait() => None,
        }
    };
    match startup {
        Some(Ok(())) => {}
        Some(Err(error)) => {
            let cleanup = {
                let deadline = cleanup(&mut owner.host, true);
                shutdown_coordinator_application_to_convergence(&mut owner.host, deadline)
            }
            .await;
            return combine(Err(error), cleanup);
        }
        None => {
            return {
                let deadline = cleanup(&mut owner.host, false);
                shutdown_coordinator_application_to_convergence(&mut owner.host, deadline)
            }
            .await;
        }
    }
    // Preserve a ready bootstrap result, then observe an already requested
    // process stop before constructing serving products.
    if shutdown.requested_at().is_some() {
        return {
            let deadline = cleanup(&mut owner.host, false);
            shutdown_coordinator_application_to_convergence(&mut owner.host, deadline)
        }
        .await;
    }
    match owner
        .config
        .management
        .primary_http
        .initialize_authentication(owner.config.management.node_version.as_str(), shutdown)
        .await
    {
        Ok(true) => {}
        result => {
            let deadline = cleanup(&mut owner.host, result.is_err());
            let stopped =
                shutdown_coordinator_application_to_convergence(&mut owner.host, deadline).await;
            return combine(
                result
                    .map(|_| ())
                    .map_err(CoordinatorApplicationError::server),
                stopped,
            );
        }
    }
    owner.management = match start_coordinator_management_server(
        &owner.config.management,
        &owner.host,
        shutdown,
        owner.config.serving.coordinator_drain_timeout,
        cleanup_timeout,
    ) {
        Ok(server) => Some(server),
        Err(error) => {
            let cleanup = {
                let deadline = cleanup(&mut owner.host, true);
                shutdown_coordinator_application_to_convergence(&mut owner.host, deadline)
            }
            .await;
            return combine(Err(error), cleanup);
        }
    };
    if let Err(error) = owner.management.as_mut().unwrap().install(&owner.host) {
        owner.management.as_ref().unwrap().begin_final_cleanup(
            &owner.host,
            shutdown,
            cleanup_timeout,
        );
        let application_shutdown = {
            let deadline = cleanup(&mut owner.host, true);
            shutdown_coordinator_application_to_convergence(&mut owner.host, deadline)
        }
        .await;
        let cleanup = owner
            .management
            .take()
            .unwrap()
            .stop()
            .map_err(CoordinatorApplicationError::server);
        return combine(Err(error), combine(application_shutdown, cleanup));
    }
    owner
        .management
        .as_mut()
        .unwrap()
        .start_refresh(&owner.host);
    let serving = serve_ready_coordinator_session_factory(
        owner.config.serving.clone(),
        &mut owner.host,
        Arc::clone(&owner.config.mv_storage_observation),
        shutdown,
        owner.management.as_mut().unwrap(),
    )
    .await;
    stop_cache();
    owner
        .management
        .as_ref()
        .unwrap()
        .begin_final_cleanup(&owner.host, shutdown, cleanup_timeout);
    let deadline = shutdown
        .final_deadline()
        .expect("final cleanup established the deadline");
    let refresh = tokio::time::timeout_at(
        deadline.into(),
        owner.management.as_mut().unwrap().stop_refresh(),
    )
    .await
    .unwrap_or_else(|_| {
        Err(CoordinatorApplicationError::server(
            "coordinator authentication refresh did not stop before the cleanup deadline",
        ))
    });
    let serving = combine(serving, refresh);
    let application_shutdown = {
        let deadline = cleanup(&mut owner.host, serving.is_err());
        shutdown_coordinator_application_to_convergence(&mut owner.host, deadline)
    }
    .await;
    let cleanup = owner
        .management
        .take()
        .unwrap()
        .stop()
        .map_err(CoordinatorApplicationError::server);
    combine(combine(serving, application_shutdown), cleanup)
}

fn combine(
    primary: Result<(), CoordinatorApplicationError>,
    cleanup: Result<(), CoordinatorApplicationError>,
) -> Result<(), CoordinatorApplicationError> {
    match (primary, cleanup) {
        (Ok(()), Ok(())) => Ok(()),
        (Err(primary), Ok(())) => Err(primary),
        (Ok(()), Err(cleanup)) => Err(cleanup),
        (Err(primary), Err(cleanup)) => {
            #[cfg(novarocks_dev_controls)]
            return Err(primary.with_role_cleanup(cleanup));
            #[cfg(not(novarocks_dev_controls))]
            Err(primary.with_application_cleanup(cleanup))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::combine;
    use novarocks_coordinator::CoordinatorApplicationError;

    #[test]
    fn cleanup_failure_keeps_the_primary_role_failure() {
        let error = combine(
            Err(CoordinatorApplicationError::server("serve failed")),
            Err(CoordinatorApplicationError::server("cleanup failed")),
        )
        .expect_err("primary failure must remain visible");

        assert_eq!(
            error.kind(),
            novarocks_coordinator::CoordinatorApplicationErrorKind::Server
        );
        assert!(error.to_string().contains("serve failed"));
        assert!(error.to_string().contains("cleanup failed"));
    }
}
