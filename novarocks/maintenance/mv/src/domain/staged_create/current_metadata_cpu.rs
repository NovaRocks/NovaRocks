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
use novarocks_connector_api::connector::{
    ConnectorControlPlanningPin, ConnectorTableObjectBinding, ConnectorTableObjectCaptureRequest,
};
use novarocks_connector_types::ConnectorError;
use novarocks_query::api::StatementBackendHealthFailure;
use novarocks_query::statement_error::StatementError;
use std::sync::Arc;

pub use novarocks_query::metadata_cpu::CurrentBindingMetadataCpu;
#[derive(Debug)]
pub(crate) enum CaptureFailure {
    Admission(StatementError),
    Connector(ConnectorError),
}
impl CaptureFailure {
    pub fn into_application(self) -> crate::domain::application::MvApplicationError {
        use crate::domain::application::{MvApplicationError, MvApplicationErrorKind};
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

pub type CurrentMetadataCapture = novarocks_query::metadata_capture::MetadataCapture;

#[derive(Debug)]
struct CaptureExitUnproven;
impl std::fmt::Display for CaptureExitUnproven {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("MV Current metadata capture exit is unproven")
    }
}
impl std::error::Error for CaptureExitUnproven {}
pub fn new_current_metadata_capture() -> Arc<CurrentMetadataCapture> {
    CurrentMetadataCapture::new(
        StatementBackendHealthFailure::actual_exit_unproven(
            "MV Current metadata capture exit is unproven",
            Arc::new(CaptureExitUnproven),
        ),
        "MV Current metadata original receiving is occupied",
        "MV Current metadata CPU source exit is unproven",
    )
}

pub(super) async fn capture(
    original: &Arc<CurrentMetadataCapture>,
    lease: &ConnectorControlPlanningPin,
    factory: &CurrentBindingMetadataCpu,
    request: ConnectorTableObjectCaptureRequest,
) -> Result<ConnectorTableObjectBinding, CaptureFailure> {
    let port = factory.port_for(lease).map_err(CaptureFailure::Admission)?;
    original
        .capture_with_port(lease, port, request)
        .await
        .map_err(CaptureFailure::Connector)
}
