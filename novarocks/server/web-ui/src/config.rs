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

//! The single preparation result shared by both primary listeners.

use crate::{AssetTable, session::Sessions};
use axum::http::HeaderMap;
use novarocks_access_control::AccessSubject;
use novarocks_http_access::WebUiViewer;
use novarocks_http_security::UiSessionKey;
use novarocks_secret::SecretValue;
use std::{
    sync::Arc,
    time::{Duration, SystemTime},
};

/// Authentication modes that use Trino’s form frontend.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum FormKind {
    Insecure,
    Password,
    /// Verify a Bearer token on HTTPS. Only HTTP can submit a username.
    Jwt,
}

pub(crate) enum LoginMode {
    OAuth2,
    Fixed(String),
    Form {
        kind: FormKind,
        sessions: Box<Sessions>,
    },
}

/// Built once per enabled coordinator, before its listeners start.
pub struct PreparedWebUi {
    pub(crate) assets: Arc<AssetTable>,
    pub(crate) mode: LoginMode,
}

impl PreparedWebUi {
    /// Everyone who reaches the UI acts as `user`.
    pub fn fixed(assets: Arc<AssetTable>, user: String) -> Result<Self, &'static str> {
        AccessSubject::new(user.as_str(), vec![])?;
        Ok(Self {
            assets,
            mode: LoginMode::Fixed(user),
        })
    }

    /// Without a shared secret, sessions end with this preparation.
    pub fn form(
        assets: Arc<AssetTable>,
        kind: FormKind,
        timeout: Duration,
        shared_secret: Option<&SecretValue>,
    ) -> Self {
        let key = shared_secret.map_or_else(UiSessionKey::random, UiSessionKey::from_secret);
        Self {
            assets,
            mode: LoginMode::Form {
                kind,
                sessions: Box::new(Sessions::new(key, timeout)),
            },
        }
    }

    pub fn oauth2(assets: Arc<AssetTable>) -> Self {
        Self {
            assets,
            mode: LoginMode::OAuth2,
        }
    }

    pub fn uses_oauth2(&self) -> bool {
        matches!(self.mode, LoginMode::OAuth2)
    }

    pub fn oauth2_cookies(&self) -> Option<novarocks_http_security::OAuth2CookieIssuer> {
        self.uses_oauth2().then_some(crate::session::oauth2::issue)
    }

    pub fn requires_password_sources(&self) -> bool {
        matches!(
            self.mode,
            LoginMode::Form {
                kind: FormKind::Password,
                ..
            }
        )
    }

    pub fn requires_jwt(&self) -> bool {
        matches!(
            self.mode,
            LoginMode::Form {
                kind: FormKind::Jwt,
                ..
            }
        )
    }

    pub(crate) fn local_viewer(&self, headers: &HeaderMap) -> Option<WebUiViewer> {
        match &self.mode {
            LoginMode::OAuth2 => None,
            LoginMode::Fixed(user) => Some(WebUiViewer::local(user.clone())),
            LoginMode::Form { sessions, .. } => sessions
                .viewer(headers, SystemTime::now())
                .map(WebUiViewer::local),
        }
    }
}
