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

//! The caller owns the planning pin. Protection must inspect this same target.
use novarocks_catalog::resolver::ResolvedTableTarget;
use novarocks_connector_api::connector::{ConnectorControlPlanningPin, ConnectorRequestContext};
#[derive(Clone, Copy)]
pub enum WriteMutation {
    Insert,
    Update,
    Delete,
    Merge,
    Truncate,
    ReplaceTable,
}
#[async_trait::async_trait]
pub trait WriteProtection: Send + Sync {
    fn check_target(
        &self,
        exact_lease: &ConnectorControlPlanningPin,
        target: &ResolvedTableTarget,
        mutation: WriteMutation,
        context: ConnectorRequestContext,
    ) -> Result<(), String>;
    async fn check_target_async(
        &self,
        exact_lease: &ConnectorControlPlanningPin,
        target: &ResolvedTableTarget,
        mutation: WriteMutation,
        context: ConnectorRequestContext,
    ) -> Result<(), novarocks_query::session_error::QueryServiceError>;
    fn check_admitted(
        &self,
        exact_lease: &ConnectorControlPlanningPin,
        target: &ResolvedTableTarget,
        mutation: WriteMutation,
        metadata: &novarocks_connector_api::connector::ConnectorTableMetadata,
        context: ConnectorRequestContext,
    ) -> Result<(), novarocks_query::session_error::QueryServiceError>;
}
