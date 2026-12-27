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

//! Per-compilation access borrowed from a single admitted statement.
use crate::admitted_query_context::{QueryResultCapacityBinding, ViewOwners};
use crate::cancellation::deadlines::StatementContext;
use crate::statement_error::StatementError;
use novarocks_connector_api::connector::ConnectorRequestContext;
use std::sync::Arc;

/// Freezes each scan of one statement with its connector.
#[derive(Clone, Copy, Eq, PartialEq)]
pub enum ConnectorCreatorMode {
    BindingOnly,
    GovernedReadIo,
}

/// Keep the original view owners, connector access and capacity alongside
/// the bindings. Clones share the same observations and result window.
pub struct CompilationAccess<B: ?Sized> {
    view_owners: ViewOwners,
    bindings: Arc<B>,
    connector_context: ConnectorRequestContext,
    current_catalog: Option<Arc<str>>,
    capacity: QueryResultCapacityBinding,
    creator_mode: ConnectorCreatorMode,
}

impl<B: ?Sized> Clone for CompilationAccess<B> {
    fn clone(&self) -> Self {
        Self {
            view_owners: self.view_owners.clone(),
            bindings: self.bindings.clone(),
            connector_context: self.connector_context.clone(),
            current_catalog: self.current_catalog.clone(),
            capacity: self.capacity.clone(),
            creator_mode: self.creator_mode,
        }
    }
}

impl<B: ?Sized> CompilationAccess<B> {
    pub fn new(
        creator_mode: ConnectorCreatorMode,
        view_owners: &ViewOwners,
        bindings: Arc<B>,
        connector_context: ConnectorRequestContext,
        current_catalog: Option<&str>,
        work_scope: &StatementContext,
        capacity: QueryResultCapacityBinding,
    ) -> Result<Self, StatementError> {
        if creator_mode == ConnectorCreatorMode::GovernedReadIo
            && connector_context
                .io_admission()
                .and_then(|p| p.upgrade())
                .is_none()
        {
            return Err(StatementError::NotReady);
        }
        if !capacity.window_alias().belongs_to(work_scope.results()) {
            return Err(StatementError::Conflict);
        }
        Ok(Self {
            view_owners: view_owners.clone(),
            bindings,
            connector_context,
            current_catalog: current_catalog.map(Arc::from),
            capacity,
            creator_mode,
        })
    }
    pub fn view_owners(&self) -> &ViewOwners {
        &self.view_owners
    }
    pub fn bindings(&self) -> &Arc<B> {
        &self.bindings
    }
    pub fn connector_context(&self) -> &ConnectorRequestContext {
        &self.connector_context
    }
    pub fn current_catalog(&self) -> Option<&str> {
        self.current_catalog.as_deref()
    }
    pub fn capacity(&self) -> &QueryResultCapacityBinding {
        &self.capacity
    }
    pub fn creator_mode(&self) -> ConnectorCreatorMode {
        self.creator_mode
    }
}

impl<C: super::bindings::CatalogBindings> CompilationAccess<super::bindings::BindingScope<C, ()>> {
    /// Add the installed storage reader without obtaining new table ids, pins,
    /// view owners, catalog access or result capacity.
    pub fn with_storage<M>(
        self,
        storage: M,
    ) -> CompilationAccess<super::bindings::BindingScope<C, M>> {
        CompilationAccess {
            bindings: Arc::new(self.bindings.with_storage(storage)),
            view_owners: self.view_owners,
            connector_context: self.connector_context,
            current_catalog: self.current_catalog,
            capacity: self.capacity,
            creator_mode: self.creator_mode,
        }
    }
}

impl CompilationAccess<dyn crate::read_catalog::OriginalCatalog> {
    pub(crate) fn into_original<B>(self, bindings: Arc<B>) -> CompilationAccess<B> {
        CompilationAccess {
            view_owners: self.view_owners,
            bindings,
            connector_context: self.connector_context,
            current_catalog: self.current_catalog,
            capacity: self.capacity,
            creator_mode: self.creator_mode,
        }
    }
}
