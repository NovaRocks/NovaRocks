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

//! Closed CPU borrowing for the actual Connector metadata author.
use super::{CatalogConnectorBinding, ConnectorError, LocalConnectorBindingEpoch};
use std::{
    sync::Arc,
    task::{Context, Poll},
};

pub trait ConnectorMetadataCpuSource: Send + Sync + std::any::Any + 'static {
    fn descriptor(&self) -> &CatalogConnectorBinding;
    fn incarnation(&self) -> LocalConnectorBindingEpoch;
    fn run_metadata(&self);
}
pub struct ConnectorMetadataCpuInput(pub Arc<dyn ConnectorMetadataCpuSource>);
impl ConnectorMetadataCpuInput {
    pub fn original_source_type_id(&self) -> std::any::TypeId {
        std::any::Any::type_id(self.0.as_ref())
    }
    pub fn descriptor(&self) -> &CatalogConnectorBinding {
        self.0.descriptor()
    }
    pub fn incarnation(&self) -> LocalConnectorBindingEpoch {
        self.0.incarnation()
    }
    pub fn run_original_phase(&self) {
        self.0.run_metadata()
    }
}
/// Qualified metadata binding and snapshot parsing/projection only. The actual
/// Connector owns the closed input variants; this cannot run a Statistics product
/// operation, arbitrary Future or caller-supplied closure.
pub trait ConnectorMetadataCpuPort: Send + Sync {
    /// Supplies the real result-window allocation observer for one metadata
    /// discovery payload, separately from the closed worker admission.
    fn discovery_allocation(&self) -> Result<Arc<dyn super::DiscoveryAllocation>, ConnectorError> {
        Err(ConnectorError::new(
            super::ConnectorErrorKind::Unsupported,
            "metadata CPU port has no admitted discovery allocation author",
        ))
    }

    fn submit_metadata_in(
        &self,
        input: &mut Option<ConnectorMetadataCpuInput>,
    ) -> Result<(), ConnectorError>;
    fn poll_finished(&self, cx: &mut Context<'_>) -> Poll<Result<(), ConnectorError>>;
    fn poll_closed(&self, cx: &mut Context<'_>) -> Poll<Result<(), ConnectorError>>;
    fn local_failure(&self) -> Option<Arc<dyn std::error::Error + Send + Sync>>;
}
