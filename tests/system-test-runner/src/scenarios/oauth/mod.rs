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

//! Explicit OAuth interoperability scenarios.
mod explicit_catalog_credentials;
pub(super) mod rest_fixture;
mod rest_user_sessions;
mod table_storage;

mod access_tokens;
mod external_authentication;
mod fixture;
mod gateway_cutover;
mod migration_edge_ui;
mod migration_sql_catalog;
mod refresh;
mod session_authorization;
mod web_ui_jwt;
mod web_ui_oauth2;

use crate::scenario::Scenario;

pub(super) fn scenarios() -> Vec<Box<dyn Scenario>> {
    vec![
        Box::new(rest_user_sessions::RestUserSessions::<false>::default()),
        Box::new(rest_user_sessions::RestUserSessions::<true>::default()),
        Box::new(rest_user_sessions::RestUserSessions::<false, true>::default()),
        Box::new(access_tokens::AccessTokens::default()),
        Box::new(external_authentication::ExternalAuthentication::default()),
        Box::new(refresh::Refresh::default()),
        Box::new(gateway_cutover::GatewayCutover::default()),
        Box::new(session_authorization::SessionAuthorization::default()),
        Box::new(web_ui_jwt::WebUiJwt::default()),
        Box::new(web_ui_oauth2::WebUiOAuth2::default()),
        Box::new(migration_sql_catalog::MigrationSqlCatalog::default()),
        Box::new(migration_edge_ui::MigrationEdgeUi::default()),
    ]
}
