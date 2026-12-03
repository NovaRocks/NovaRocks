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

//! Production supervision for the native Frontend role.

use std::sync::Arc;

use novarocks_frontend_application::{
    FrontendApplicationError, FrontendApplicationHost, FrontendApplicationOpenConfig,
    FrontendManagementConfig, FrontendManagementServer, FrontendServingConfig,
    prepare_frontend_application_for_server, serve_ready_frontend_session_factory,
    shutdown_frontend_application_to_convergence, start_frontend_management_server,
};
use novarocks_native_adapter::role_stop::RoleStop;
use tokio::runtime::Handle;

#[derive(Clone)]
pub struct FrontendRoleConfig {
    pub application: FrontendApplicationOpenConfig,
    /// The one memory capacity authority this OS process was given.
    ///
    /// Under `all-in-one` this is the very same handle the backend role holds:
    /// two roles in one address space share one bound.
    pub memory_authority: Arc<novarocks_memory::MemoryAuthority>,
    pub management: FrontendManagementConfig,
    pub serving: FrontendServingConfig,
    pub mv_storage_observation: Arc<dyn novarocks_spi::connector::MvStorageObservationPort>,
}

/// Stable process aggregate field. The role future only borrows this owner.
/// The command owner retains it across startup cancellation and shutdown passes.
pub struct FrontendRoleOwner {
    config: FrontendRoleConfig,
    host: FrontendApplicationHost,
    management: Option<FrontendManagementServer>,
}
impl FrontendRoleOwner {
    pub fn prepare(
        config: FrontendRoleConfig,
        data_runtime: Handle,
    ) -> Result<Self, FrontendApplicationError> {
        let host = prepare_frontend_application_for_server(&config.application, data_runtime)?;
        Ok(Self {
            config,
            host,
            management: None,
        })
    }
}

/// Runs the same installed Frontend aggregate. Dropping this borrower cannot
/// drop an opening Source, late instance receiver, or physical receipt.
pub async fn run_until_shutdown(
    owner: &mut FrontendRoleOwner,
    shutdown: &RoleStop,
) -> Result<(), FrontendApplicationError> {
    let cleanup_timeout = owner.config.serving.frontend_cleanup_timeout;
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
            let cleanup =
                shutdown_frontend_application_to_convergence(&mut owner.host, cleanup_timeout)
                    .await;
            return combine(Err(error), cleanup);
        }
        None => {
            return shutdown_frontend_application_to_convergence(&mut owner.host, cleanup_timeout)
                .await;
        }
    }
    // Preserve a ready bootstrap result, then observe an already requested
    // process stop before constructing serving products.
    if shutdown.requested_at().is_some() {
        return shutdown_frontend_application_to_convergence(&mut owner.host, cleanup_timeout)
            .await;
    }
    owner.management = match start_frontend_management_server(
        &owner.config.management,
        &owner.host,
        shutdown,
        owner.config.serving.frontend_drain_timeout,
        cleanup_timeout,
    ) {
        Ok(server) => Some(server),
        Err(error) => {
            let cleanup =
                shutdown_frontend_application_to_convergence(&mut owner.host, cleanup_timeout)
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
        let application_shutdown =
            shutdown_frontend_application_to_convergence(&mut owner.host, cleanup_timeout).await;
        let cleanup = owner
            .management
            .take()
            .unwrap()
            .stop()
            .map_err(FrontendApplicationError::server);
        return combine(Err(error), combine(application_shutdown, cleanup));
    }
    let serving = serve_ready_frontend_session_factory(
        owner.config.serving.clone(),
        &mut owner.host,
        Arc::clone(&owner.config.mv_storage_observation),
        shutdown,
        owner.management.as_mut().unwrap(),
    )
    .await;
    owner
        .management
        .as_ref()
        .unwrap()
        .begin_final_cleanup(&owner.host, shutdown, cleanup_timeout);
    let application_shutdown =
        shutdown_frontend_application_to_convergence(&mut owner.host, cleanup_timeout).await;
    let cleanup = owner
        .management
        .take()
        .unwrap()
        .stop()
        .map_err(FrontendApplicationError::server);
    combine(combine(serving, application_shutdown), cleanup)
}

fn combine(
    primary: Result<(), FrontendApplicationError>,
    cleanup: Result<(), FrontendApplicationError>,
) -> Result<(), FrontendApplicationError> {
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
    use novarocks_frontend_application::FrontendApplicationError;

    #[test]
    fn cleanup_failure_keeps_the_primary_role_failure() {
        let error = combine(
            Err(FrontendApplicationError::server("serve failed")),
            Err(FrontendApplicationError::server("cleanup failed")),
        )
        .expect_err("primary failure must remain visible");

        assert_eq!(
            error.kind(),
            novarocks_frontend_application::FrontendApplicationErrorKind::Server
        );
        assert!(error.to_string().contains("serve failed"));
        assert!(error.to_string().contains("cleanup failed"));
    }
}
