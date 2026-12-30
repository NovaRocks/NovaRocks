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

//! Borrow the original catalog generation for a single user mutation.
use crate::resolver::ResolvedTableTarget;
use novarocks_connector_api::connector::{
    ConnectorControlPlanningPin, ConnectorMetadataCpuPort, ConnectorRequestContext,
};
use novarocks_connector_types::{ConnectorError, ConnectorErrorKind};
use novarocks_query::session_error::QueryServiceError;
use std::sync::Arc;

#[async_trait::async_trait]
pub trait TableProtection: Send + Sync {
    fn check_alter(
        &self,
        pin: &ConnectorControlPlanningPin,
        target: &ResolvedTableTarget,
        context: ConnectorRequestContext,
    ) -> Result<(), StorageGuardError>;
    fn check_prepared_drop(
        &self,
        _target: &ResolvedTableTarget,
        _view: &novarocks_connector_api::connector::KeyedDocumentView,
    ) -> Result<(), StorageGuardError> {
        Err(StorageGuardError::Other(
            "Prepared table protection is unavailable".into(),
        ))
    }
    fn check_drop(
        &self,
        pin: &ConnectorControlPlanningPin,
        target: &ResolvedTableTarget,
        context: ConnectorRequestContext,
    ) -> Result<(), StorageGuardError>;
    async fn check_governed_alter(
        &self,
        pin: &ConnectorControlPlanningPin,
        target: &ResolvedTableTarget,
        context: ConnectorRequestContext,
        cpu: Arc<dyn ConnectorMetadataCpuPort>,
    ) -> Result<(), QueryServiceError>;
}

pub enum StorageGuardError {
    TableBinding(ConnectorError),
    Other(String),
}

impl StorageGuardError {
    pub fn target_missing(&self) -> bool {
        matches!(self, Self::TableBinding(error) if error.kind() == ConnectorErrorKind::NotFound)
    }
}

impl From<String> for StorageGuardError {
    fn from(message: String) -> Self {
        Self::Other(message)
    }
}

impl std::fmt::Display for StorageGuardError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::TableBinding(error) => {
                write!(formatter, "bind MV mutation guard target: {error}")
            }
            Self::Other(message) => formatter.write_str(message),
        }
    }
}
