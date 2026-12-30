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

//! Current rights of one UI viewer, taken by the operations that read or
//! change queries.

use axum::{
    extract::FromRequestParts,
    http::{StatusCode, request::Parts},
};
use novarocks_access_control::{
    AccessError, StatementAccess, SystemAccessControl, SystemAction, UserGroups,
};
use novarocks_http_access::WebUiViewer;
use std::sync::Arc;

#[derive(Clone)]
pub(crate) struct QueryAuthorization {
    pub(crate) groups: Arc<dyn UserGroups>,
    pub(crate) policy: Arc<dyn SystemAccessControl>,
}

impl QueryAuthorization {
    async fn authorize(&self, viewer: WebUiViewer) -> Result<StatementAccess, AccessError> {
        let subject = self.groups.subject(&viewer.user).await?;
        let action = SystemAction::SetUser {
            principal: viewer.principal,
            user: viewer.user,
        };
        self.policy.check_system(&subject, &action).await?;
        Ok(StatementAccess {
            subject,
            policy: Arc::clone(&self.policy),
        })
    }
}

/// Extracted by handlers under [`AccessLevel::WebUi`] that show or change
/// queries. It carries this request's groups and policy after one principal-to-user
/// `SetUser` decision. Per-query rights are still decided by the query service.
///
/// [`AccessLevel::WebUi`]: novarocks_http_access::AccessLevel::WebUi
pub struct QueryAccess(pub StatementAccess);

#[async_trait::async_trait]
impl<S: Send + Sync> FromRequestParts<S> for QueryAccess {
    type Rejection = StatusCode;

    async fn from_request_parts(parts: &mut Parts, _: &S) -> Result<Self, StatusCode> {
        let viewer = parts.extensions.get::<WebUiViewer>().cloned();
        let authorization = parts.extensions.get::<QueryAuthorization>().cloned();
        let (Some(viewer), Some(authorization)) = (viewer, authorization) else {
            return Err(StatusCode::SERVICE_UNAVAILABLE);
        };
        match authorization.authorize(viewer).await {
            Ok(access) => Ok(Self(access)),
            Err(AccessError::Denied(_)) => Err(StatusCode::FORBIDDEN),
            Err(AccessError::SourceUnavailable(_) | AccessError::NotSupported(_)) => {
                Err(StatusCode::SERVICE_UNAVAILABLE)
            }
        }
    }
}
