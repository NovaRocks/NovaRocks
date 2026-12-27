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
//! One real prepared Worker host with its original stop and final reports.

use std::sync::Arc;
use std::time::Instant;

use novarocks_memory::MemoryPool;
use novarocks_node_management::role_stop::{
    FinalStop, RoleStop, RoleStopRequest, role_stop_channel,
};
use novarocks_worker_rpc::WorkerDataRuntime;
use novarocks_worker_server::worker_application::{WorkerApplicationHost, WorkerServerConfig};
use tokio::sync::mpsc::UnboundedReceiver;

use crate::{
    build_information::BuildInformation, composition, connector_manifest::ConnectorManifest,
    scan_io::ScanIoRuntime, static_plan::ServerStaticPlan,
};

pub(super) struct WorkerComposition {
    build: BuildInformation,
    connectors: Arc<ConnectorManifest>,
    functions: Arc<novarocks_execution::runtime::function_set::SealedExecutionFunctionSet>,
    plan: ServerStaticPlan,
}

pub(super) struct PreparedWorker {
    pub(super) host: WorkerApplicationHost,
    pub(super) scan: ScanIoRuntime,
    pub(super) pool: Arc<MemoryPool>,
    pub(super) http_port: u16,
    pub(super) request: RoleStopRequest,
    pub(super) shutdown: RoleStop,
    pub(super) reports: UnboundedReceiver<FinalStop>,
    pub(super) directory: tempfile::TempDir,
}

impl WorkerComposition {
    pub(super) fn new() -> Self {
        let connectors = Arc::new(ConnectorManifest::seal().unwrap());
        let functions = composition::compose_process_function_set().unwrap();
        Self {
            build: BuildInformation::fixture(),
            plan: ServerStaticPlan::compose(&functions, &connectors).unwrap(),
            connectors,
            functions,
        }
    }

    #[expect(
        clippy::disallowed_methods,
        reason = "The test owns the prepare join through actual host installation."
    )]
    pub(super) async fn prepare(
        &self,
        configure: impl FnOnce(&mut WorkerServerConfig),
    ) -> PreparedWorker {
        let runtime = tokio::runtime::Handle::current();
        let directory = tempfile::tempdir().unwrap();
        let role = crate::launch::tests::worker_for_shutdown(directory.path());
        let layout = role
            .config
            .runtime
            .effective_worker_memory_layout()
            .unwrap();
        let resources =
            composition::compose_worker_resources(layout, false, runtime.clone()).unwrap();
        let scan = ScanIoRuntime::start(&role.config.runtime).unwrap();
        let mut config = composition::compose_worker_server_config(
            &role.config,
            &self.build,
            &role.rpc_trust,
            &role.http,
            &[],
            role.worker_rpc_listeners.as_ref().unwrap(),
            Instant::now(),
            self.build.node_version().unwrap(),
            &self.plan,
            self.functions.clone(),
            self.connectors.clone(),
            resources,
            runtime.clone(),
            novarocks_coordination_runtime::CoordinationExecutor::for_test(runtime.clone()),
            &scan.services(),
            #[cfg(novarocks_dev_controls)]
            None,
        )
        .unwrap();
        configure(&mut config);
        let pool = config.local_memory.pool_handle().unwrap();
        let http_port = config.primary_http.http_port.unwrap();
        let data = WorkerDataRuntime::new(
            runtime,
            config.rpc_trust.clone(),
            config.rpc_transport.clone(),
            config.rpc_ingress.message_limits(),
        )
        .with_transport_memory_observation(config.local_memory.create_service_observation());
        let (request, mut shutdown) = role_stop_channel();
        let (publish, reports) = tokio::sync::mpsc::unbounded_channel();
        // A supervisor may outlive the test's interest in its final reports.
        shutdown.report_to(move |report| {
            let _ = publish.send(report);
        });
        let stop = shutdown.clone();
        let host = tokio::task::spawn_blocking(move || {
            WorkerApplicationHost::prepare(config, data, Some(stop))
        })
        .await
        .unwrap()
        .unwrap();
        PreparedWorker {
            host,
            scan,
            pool,
            http_port,
            request,
            shutdown,
            reports,
            directory,
        }
    }
}
