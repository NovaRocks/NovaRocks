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

//! Statement-local materialized view observations and the retained storage
//! facts needed when refresh execution opens a new binding scope.
use novarocks_catalog::query_catalog::relation::StatementRelationObservations;
use novarocks_query::preparation::bindings::{ExternalViews, StorageViews};
use novarocks_sql::binding::SqlTableBindingId;
use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex};
type MvStoragePinKey = (
    novarocks_catalog_types::naming::TableIdentity,
    [u8; 16],
    i32,
);
type MvStoragePin = Arc<
    tokio::sync::OnceCell<
        Result<
            Option<crate::domain::view_read::MvObservedStorageForRead>,
            novarocks_sql::compiler::SqlCompileError,
        >,
    >,
>;

#[derive(Default)]
pub struct MvBindings {
    pub(crate) definition_views: tokio::sync::Mutex<
        HashMap<
            novarocks_catalog_types::naming::TableIdentity,
            novarocks_catalog::query_catalog::relation::ConnectorQueryViewMaterialization,
        >,
    >,
    pub mv_view_reads: tokio::sync::Mutex<
        HashMap<
            novarocks_catalog_types::naming::TableIdentity,
            Option<Arc<crate::domain::view_read::QualifiedMvStorageRead>>,
        >,
    >,
    pub mv_storage_pins: tokio::sync::Mutex<HashMap<MvStoragePinKey, MvStoragePin>>,
    pub mv_historical_reads: tokio::sync::Mutex<
        HashMap<
            crate::domain::view_read::MvHistoricalRead,
            Option<Arc<crate::domain::view_read::QualifiedMvStorageRead>>,
        >,
    >,
    pub mv_inventory_reads: tokio::sync::Mutex<
        HashMap<
            novarocks_catalog_types::naming::TableIdentity,
            crate::domain::view_read::MvInventoryRead,
        >,
    >,
    pub retained_mv_views: tokio::sync::Mutex<
        HashMap<
            novarocks_catalog_types::naming::TableIdentity,
            crate::domain::view_read::MvStorageReadCandidate,
        >,
    >,
    pub(crate) nested_mv_view_reads: Mutex<
        BTreeMap<
            SqlTableBindingId,
            crate::domain::persistence::source_bindings::MvNestedViewObservation,
        >,
    >,
}
impl MvBindings {
    pub(crate) fn mv_nested_view_reads(
        &self,
    ) -> BTreeMap<
        SqlTableBindingId,
        crate::domain::persistence::source_bindings::MvNestedViewObservation,
    > {
        self.nested_mv_view_reads
            .lock()
            .expect("MV nested view reads lock")
            .clone()
    }
}
#[async_trait::async_trait]
impl StorageViews for MvBindings {
    type Snapshot = HashMap<
        novarocks_catalog_types::naming::TableIdentity,
        crate::domain::view_read::MvStorageReadCandidate,
    >;
    async fn freeze(&self) -> Self::Snapshot {
        self.mv_view_reads
            .lock()
            .await
            .iter()
            .filter_map(|(name, storage)| {
                storage
                    .as_ref()
                    .map(|storage| (name.clone(), storage.retained_candidate()))
            })
            .collect()
    }
    async fn retain(&self, views: &Self::Snapshot) {
        self.retained_mv_views.lock().await.extend(views.clone());
    }
}

pub type QueryTableBindingStore = novarocks_query::preparation::bindings::BindingScope<
    novarocks_catalog::query_bindings::StatementCatalog,
    MvBindings,
>;
pub type CatalogServiceMaterializer<'a> =
    novarocks_catalog::query_materializer::CatalogServiceMaterializer<'a, MvBindings>;
pub(crate) type FrozenStatementViews = novarocks_query::preparation::bindings::FrozenStatementViews<
    <StatementRelationObservations as ExternalViews>::Snapshot,
    <MvBindings as StorageViews>::Snapshot,
>;
