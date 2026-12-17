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

use crate::persistence::identity::DocumentRevision;
use novarocks_connector_types::{ConnectorTableIdentity, ConnectorTableObjectId};

use novarocks_query::persisted_query_definition::PersistedQueryDefinition;

/// The observed target and document revisions used to validate publication.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MvSourceRevision {
    pub target: ConnectorTableIdentity,
    pub target_object_id: ConnectorTableObjectId,
    pub definition_revision: DocumentRevision,
    pub interpretation_revision: DocumentRevision,
    pub publication_revision: Option<DocumentRevision>,
    pub configuration_revision: DocumentRevision,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CreateMvDefinitionRequest {
    pub query_definition: PersistedQueryDefinition,
    pub base_table_refs: Vec<String>,
    pub storage_engine: String,
    pub target_catalog: Option<String>,
    pub target_namespace: Option<String>,
    pub target_table: Option<String>,
    pub created_at_ms: i64,
}
