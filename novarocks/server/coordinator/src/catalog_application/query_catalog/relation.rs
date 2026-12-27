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

pub use novarocks_catalog::query_catalog::relation::*;
#[cfg(test)]
use novarocks_connector_api::connector::*;
#[cfg(test)]
use novarocks_connector_types::{ConnectorError, ConnectorErrorKind, ConnectorTableIdentity};
pub(crate) use novarocks_mv::storage::{NamedViewStorage, observe_public_view_storage};
#[cfg(test)]
use {
    novarocks_connector_types::{CatalogName, ConnectorReadSelector},
    novarocks_query::preparation::bindings::{CatalogResolutionError, CatalogResolutionResult},
    novarocks_sql::compiler::{CatalogRelationMissingKind, CatalogRelationNeed},
    std::sync::Arc,
};
#[cfg(test)]
fn load_relation(
    controls: &dyn ConnectorControlResolver,
    context: ConnectorRequestContext,
    need: &CatalogRelationNeed,
) -> CatalogResolutionResult<ConnectorQueryRelationMaterialization> {
    futures::executor::block_on(load_relation_async(controls, context, need))
}

#[cfg(test)]
async fn load_relation_async(
    controls: &dyn ConnectorControlResolver,
    context: ConnectorRequestContext,
    need: &CatalogRelationNeed,
) -> CatalogResolutionResult<ConnectorQueryRelationMaterialization> {
    let bindings = super::super::query_bindings::QueryTableBindingStore::try_new()
        .map_err(CatalogResolutionError::failed)?;
    load_statement_relation(
        &bindings,
        controls,
        context,
        need,
        need.version().is_some(),
        StatementCatalogIo::Async,
    )
    .await
}

#[cfg(test)]
mod tests;
