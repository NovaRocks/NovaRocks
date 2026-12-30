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

use novarocks_connector_types::ConnectorIdentity;
use std::sync::Arc;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AuthenticationMethod {
    Insecure,
    Password,
    Jwt,
    OAuth2,
}

/// The original admission decision, retained across first claim and page delivery.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StatementIdentity {
    pub principal: Arc<str>,
    pub mapped_user: Arc<str>,
    pub original_user: Arc<str>,
    /// Groups of the original user at submission, for session authorization only.
    pub original_groups: Arc<[String]>,
    pub method: AuthenticationMethod,
    pub secure: bool,
    pub effective: ConnectorIdentity,
}

impl StatementIdentity {
    /// An explicit HTTP self-report without mapping or a configured group provider.
    pub fn declared(user: impl Into<Arc<str>>) -> Result<Arc<Self>, &'static str> {
        let user = user.into();
        Ok(Arc::new(Self {
            principal: Arc::clone(&user),
            mapped_user: Arc::clone(&user),
            original_user: Arc::clone(&user),
            original_groups: Arc::default(),
            method: AuthenticationMethod::Insecure,
            secure: false,
            effective: ConnectorIdentity::new(user, vec![])?,
        }))
    }

    pub fn user(&self) -> &Arc<str> {
        self.effective.user()
    }

    pub fn groups(&self) -> &[String] {
        self.effective.groups()
    }

    pub fn credentials_verified(&self) -> bool {
        matches!(
            self.method,
            AuthenticationMethod::Password
                | AuthenticationMethod::Jwt
                | AuthenticationMethod::OAuth2
        )
    }
}
