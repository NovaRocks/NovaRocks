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

//! Integration coverage of the statement source against installed catalog and view services.
use super::*;
use crate::system_tables::{
    CoordinatorSystemTableProvider, ListingAccess, PinnedCatalogListing, RowStage,
    StatementSystemTableSource,
};
use novarocks_catalog::completion_facts::system_source::{InventoryCursor, Response};
use novarocks_connector_api::connector::{
    DiscoveredRelation, DiscoveryProjection, DiscoveryRelationKind,
};
use novarocks_connector_types::{
    CatalogName, ConnectorError, ConnectorErrorKind, ConnectorTableIdentity, ConnectorViewIdentity,
};
use novarocks_mv::catalog_views::inventory::retain_visible_views;
use novarocks_mv::catalog_views::{
    CoordinatorSystemTableFacts, StorageReaderExt, inventory::InventoryRow,
};
use novarocks_mv::freshness::MvReadFreshness;
use novarocks_query::completion_custody::{ShowInput, SystemPlanning};
use novarocks_query::system_tables::sql_error;
use novarocks_query::{
    api::StatementBackendHealthFailure,
    system_tables::{SystemTableError, SystemTableProvider, SystemTableRequest},
};
use novarocks_sql::compiler::{SqlCompileError, SystemTableSnapshotFact, SystemTableSnapshotNeed};
use std::task::Poll;
mod tests;
