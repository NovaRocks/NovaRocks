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

//! Current borrows the selected metadata CPU author and one original capture.
use crate::query_execution::internal_result_cpu::InternalResultCpu;
use crate::wake::StatusIntakeWake;
use novarocks_connector_api::connector::{
    ConnectorControlPlanningPin, ConnectorMetadataCpuPort, ConnectorTableObjectBinding,
    ConnectorTableObjectCaptureRequest,
};
use novarocks_connector_types::ConnectorError;
use novarocks_query::cancellation::deadlines::StatementContext;
use novarocks_query::statement_error::StatementError;
use novarocks_query::{api::StatementBackendHealthFailure, cancellation::QueryCancellationView};
use novarocks_query_results::ResultWindowAlias;
use std::sync::Arc;

pub(crate) struct CurrentBindingMetadataCpu {
    cpu: InternalResultCpu,
    root: StatementContext,
    window: ResultWindowAlias,
    cancel: QueryCancellationView,
    runtime: tokio::runtime::Handle,
    wake: Arc<dyn StatusIntakeWake>,
}
impl CurrentBindingMetadataCpu {
    pub(crate) fn business(
        cpu: InternalResultCpu,
        root: StatementContext,
        window: ResultWindowAlias,
        cancel: QueryCancellationView,
        runtime: tokio::runtime::Handle,
        wake: Arc<dyn StatusIntakeWake>,
    ) -> Self {
        Self {
            cpu,
            root,
            window,
            cancel,
            runtime,
            wake,
        }
    }
    pub(crate) fn port_for(
        &self,
        lease: &ConnectorControlPlanningPin,
    ) -> Result<Arc<dyn ConnectorMetadataCpuPort>, StatementError> {
        let window = self.window.clone();
        self.cpu.planning_metadata_cpu_port(
            &self.root,
            window,
            lease,
            self.cancel.clone(),
            self.runtime.clone(),
            Arc::clone(&self.wake),
        )
    }
}

#[derive(Debug)]
pub(crate) enum CaptureFailure {
    Admission(StatementError),
    Connector(ConnectorError),
}
impl CaptureFailure {
    pub(crate) fn into_application(self) -> crate::mv::domain::application::MvApplicationError {
        use crate::mv::domain::application::{MvApplicationError, MvApplicationErrorKind};
        match self {
            Self::Connector(error) => {
                MvApplicationError::from_connector(MvApplicationErrorKind::Engine, error)
            }
            Self::Admission(error) => {
                let cause = novarocks_failure_types::SharedFailureCause::new(error);
                MvApplicationError::new(MvApplicationErrorKind::Engine, cause.detail())
                    .with_original_failure(cause)
            }
        }
    }
}

pub(crate) type CurrentMetadataCapture = crate::query_execution::metadata_capture::MetadataCapture;

#[derive(Debug)]
struct CaptureExitUnproven;
impl std::fmt::Display for CaptureExitUnproven {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("MV Current metadata capture exit is unproven")
    }
}
impl std::error::Error for CaptureExitUnproven {}
pub(crate) fn new_current_metadata_capture() -> Arc<CurrentMetadataCapture> {
    CurrentMetadataCapture::new(
        StatementBackendHealthFailure::actual_exit_unproven(
            "MV Current metadata capture exit is unproven",
            Arc::new(CaptureExitUnproven),
        ),
        "MV Current metadata original receiving is occupied",
        "MV Current metadata CPU source exit is unproven",
    )
}

impl CurrentMetadataCapture {
    pub(crate) async fn capture(
        self: &Arc<Self>,
        lease: &ConnectorControlPlanningPin,
        factory: &CurrentBindingMetadataCpu,
        request: ConnectorTableObjectCaptureRequest,
    ) -> Result<ConnectorTableObjectBinding, CaptureFailure> {
        let port = factory.port_for(lease).map_err(CaptureFailure::Admission)?;
        self.capture_with_port(lease, port, request)
            .await
            .map_err(CaptureFailure::Connector)
    }
}
