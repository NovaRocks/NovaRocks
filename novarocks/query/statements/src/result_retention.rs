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

use crate::{cancellation::deadlines::StatementContext, statement_error::StatementError};
use novarocks_query_results::{ResultWindowAlias, ResultWindowClass};
use std::sync::Arc;
/// Coverage check for closed first-party factories which embed the supplied
/// alias into their actual payload backing before handing it off.
pub fn require_internal_result_capacity(
    scope: &StatementContext,
    window: &ResultWindowAlias,
) -> Result<(), String> {
    if !window.belongs_to(scope.results()) {
        return Err("internal result CPU window belongs to a foreign scope".into());
    }
    scope.check().map_err(|error| error.to_string())?;
    if window.class() != ResultWindowClass::Internal {
        return Err("internal result CPU requires an admitted Internal window".into());
    }
    Ok(())
}

/// Private payload retention for a closed Internal handoff. A write union
/// may reuse only this exact allowance and attribution, keeping one guard.
#[derive(Clone)]
pub struct InternalResultRetention {
    binding: crate::admitted_query_context::QueryResultCapacityBinding,
    bytes: Arc<std::sync::Mutex<novarocks_query_results::ResultPayloadBytes>>,
    merged: Vec<Arc<std::sync::Mutex<novarocks_query_results::ResultPayloadBytes>>>,
}
impl InternalResultRetention {
    pub fn try_new(
        binding: &crate::admitted_query_context::QueryResultCapacityBinding,
    ) -> Result<Self, String> {
        let window = binding
            .try_window_alias()
            .map_err(|error| error.to_string())?;
        require_internal_result_capacity(binding.scope(), &window)?;
        let bytes = window
            .track_payload_bytes(0)
            .map_err(|error| error.to_string())?;
        Ok(Self {
            binding: binding.try_clone().map_err(|error| error.to_string())?,
            bytes: Arc::new(std::sync::Mutex::new(bytes)),
            merged: Vec::new(),
        })
    }
    pub fn try_spi_guard(
        &self,
    ) -> Result<
        novarocks_connector_api::connector::ConnectorPayloadRetentionGuard,
        crate::statement_error::StatementError,
    > {
        // The guard must retain actual data-byte receipts as well as the
        // original responsibility pin. A pin alone is not byte authority.
        Ok(
            novarocks_connector_api::connector::ConnectorPayloadRetentionGuard::from_byte_budget(
                Arc::new(self.clone()),
            ),
        )
    }
    pub fn reserve_bytes(&self, additional: usize) -> Result<(), StatementError> {
        let additional =
            u64::try_from(additional).map_err(|_| StatementError::ArithmeticOverflow)?;
        self.bytes
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .try_grow(additional)
            .map_err(Into::into)
    }
    /// Return only this decoder's aggregate bytes after their actual backing
    /// has been destroyed. Other merged segment receipts remain unchanged.
    #[cfg(any(test, feature = "test-support"))]
    pub fn release_bytes_destroyed(&self, bytes: usize) -> Result<(), StatementError> {
        let bytes = u64::try_from(bytes).map_err(|_| StatementError::ArithmeticOverflow)?;
        self.bytes
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .release_destroyed(bytes)
            .map_err(Into::into)
    }
    /// Keep the same receipts when moving another completed segment into the
    /// statement union. No allocation is charged again by this handoff.
    pub fn merge_retention(&mut self, incoming: &Self) {
        for charge in std::iter::once(&incoming.bytes).chain(incoming.merged.iter()) {
            if !Arc::ptr_eq(&self.bytes, charge)
                && !self.merged.iter().any(|old| Arc::ptr_eq(old, charge))
            {
                self.merged.push(Arc::clone(charge));
            }
        }
    }
    // Explicit old infallible bridge, as with SPI's existing Clone callers.
    pub fn spi_guard(&self) -> novarocks_connector_api::connector::ConnectorPayloadRetentionGuard {
        self.try_spi_guard()
            .expect("original Internal payload retention pin clone failed")
    }
    pub fn is_same_admission(&self, other: &Self) -> bool {
        let window = self.binding.window_alias();
        window.shares_capacity_with(&other.binding.window_alias())
            && self.binding.scope().same_statement(other.binding.scope())
    }
}
impl InternalResultRetention {
    pub fn reserve_for_binding(
        binding: &crate::admitted_query_context::QueryResultCapacityBinding,
        bytes: usize,
    ) -> Result<
        novarocks_connector_api::connector::ConnectorPayloadRetentionGuard,
        novarocks_connector_types::ConnectorError,
    > {
        use novarocks_connector_api::connector::ConnectorPayloadRetentionGuard;
        use novarocks_connector_types::{ConnectorError, ConnectorErrorKind};
        let bytes = u64::try_from(bytes).map_err(|_| {
            ConnectorError::from_domain(
                ConnectorErrorKind::ResourceExhausted,
                StatementError::ArithmeticOverflow,
            )
        })?;
        let window = binding.try_window_alias().map_err(|error| {
            ConnectorError::from_domain(ConnectorErrorKind::InvalidRequest, error)
        })?;
        let receipt = window.track_payload_bytes(bytes).map_err(|error| {
            ConnectorError::from_domain(
                ConnectorErrorKind::ResourceExhausted,
                StatementError::from(error),
            )
        })?;
        // This receipt, rather than the whole collector's other buffers,
        // follows this one actual allocation through its final Arrow alias.
        Ok(ConnectorPayloadRetentionGuard::new(receipt))
    }
}
impl novarocks_connector_api::connector::ConnectorPayloadByteBudget for InternalResultRetention {
    fn reserve_bytes(
        &self,
        bytes: usize,
    ) -> Result<
        novarocks_connector_api::connector::ConnectorPayloadRetentionGuard,
        novarocks_connector_types::ConnectorError,
    > {
        Self::reserve_for_binding(&self.binding, bytes)
    }
}
impl std::fmt::Debug for InternalResultRetention {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("InternalResultRetention")
    }
}
