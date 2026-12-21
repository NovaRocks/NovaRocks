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

//! Local authorization policies and composition.

use async_trait::async_trait;
use novarocks_access_control::*;

pub struct AllowAll;
pub struct DefaultSystemAccessControl;

macro_rules! unrestricted_catalog {
    ($policy:ty) => {
        #[async_trait]
        impl ConnectorAccessControl for $policy {
            async fn check_catalog(
                &self,
                _: &AccessSubject,
                _: &str,
                _: &CatalogAction,
            ) -> AccessResult {
                Ok(())
            }
            async fn filter_schemas(
                &self,
                _: &AccessSubject,
                _: &str,
                schemas: Names,
            ) -> AccessResult<Names> {
                Ok(schemas)
            }
            async fn filter_tables(
                &self,
                _: &AccessSubject,
                _: &str,
                tables: Tables,
            ) -> AccessResult<Tables> {
                Ok(tables)
            }
            async fn filter_columns(
                &self,
                _: &AccessSubject,
                _: &str,
                columns: Columns,
            ) -> AccessResult<Columns> {
                Ok(columns)
            }
        }
    };
}

unrestricted_catalog!(AllowAll);
unrestricted_catalog!(DefaultSystemAccessControl);

#[async_trait]
impl SystemAccessControl for AllowAll {
    async fn check_system(&self, _: &AccessSubject, _: &SystemAction) -> AccessResult {
        Ok(())
    }
    async fn filter_catalogs(&self, _: &AccessSubject, catalogs: Names) -> AccessResult<Names> {
        Ok(catalogs)
    }
    async fn filter_view_query_owned_by(
        &self,
        _: &AccessSubject,
        owners: Names,
    ) -> AccessResult<Names> {
        Ok(owners)
    }
}

#[async_trait]
impl SystemAccessControl for DefaultSystemAccessControl {
    async fn check_system(&self, subject: &AccessSubject, action: &SystemAction) -> AccessResult {
        match action {
            SystemAction::Impersonate(user) => Err(AccessError::Denied(format!(
                "User {} cannot impersonate user {user}",
                subject.user()
            ))),
            SystemAction::WriteSystemInformation => Err(AccessError::Denied(
                "Cannot write system information".into(),
            )),
            _ => Ok(()),
        }
    }
    async fn filter_catalogs(&self, _: &AccessSubject, catalogs: Names) -> AccessResult<Names> {
        Ok(catalogs)
    }
    async fn filter_view_query_owned_by(
        &self,
        _: &AccessSubject,
        owners: Names,
    ) -> AccessResult<Names> {
        Ok(owners)
    }
}
