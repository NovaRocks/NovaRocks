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
//! One role, one published key set. No network work occurs during login.

use super::{
    RefreshStatus,
    fetch::fetch,
    key::{Key, KeySet, decode_set},
};
use crate::outbound::client_tls;
use rustls::ClientConfig;
use std::{
    sync::{Arc, RwLock},
    time::{Duration, SystemTime},
};
use tokio::time::Instant;
use url::Url;

// Trino 484 JwkService schedules the next attempt from completion.
const INTERVAL: Duration = Duration::from_secs(15 * 60);

#[derive(Default)]
struct Publication {
    keys: KeySet,
    status: Option<RefreshStatus>,
    next: Option<Instant>,
}

pub(super) struct Remote {
    url: Url,
    tls: Option<Arc<ClientConfig>>,
    published: RwLock<Publication>,
}

impl Remote {
    pub(super) fn prepare(url: Url) -> Result<Self, String> {
        if !matches!(url.scheme(), "http" | "https") {
            return Err("Expected an HTTP or HTTPS JWKS endpoint".into());
        }
        let tls = (url.scheme() == "https")
            .then(|| client_tls(None, None).map(Arc::new))
            .transpose()
            .map_err(|reason| format!("JWKS {}: {reason}", url.origin().ascii_serialization()))?;
        Ok(Self {
            url,
            tls,
            published: RwLock::default(),
        })
    }

    pub(super) fn locate(&self, id: &str) -> Option<Arc<Key>> {
        self.published
            .read()
            .expect("JWKS publication")
            .keys
            .get(id)
            .cloned()
    }

    pub(super) fn status(&self) -> Option<RefreshStatus> {
        self.published.read().expect("JWKS publication").status
    }

    pub(super) fn next_refresh(&self) -> Option<Instant> {
        self.published.read().expect("JWKS publication").next
    }

    // The role awaits this directly for startup and each subsequent refresh.
    // Cancelling the future drops the request without publishing a partial set.
    pub(super) async fn refresh(&self) -> Result<(), String> {
        let result = fetch(&self.url, self.tls.clone())
            .await
            .and_then(|body| decode_set(&body));
        let origin = self.url.origin().ascii_serialization();
        let failure = result.as_ref().err().copied();
        let mut state = self.published.write().expect("JWKS publication");
        let now = SystemTime::now();
        let status = RefreshStatus {
            attempt: state.status.map_or(1, |prev| prev.attempt + 1),
            last_attempt: now,
            last_success: if failure.is_none() {
                Some(now)
            } else {
                state.status.and_then(|s| s.last_success)
            },
            failure,
        };
        state.status = Some(status);
        state.next = Some(Instant::now() + INTERVAL);
        if let Ok(keys) = result {
            let old = std::mem::replace(&mut state.keys, keys);
            drop(state);
            drop(old);
            tracing::info!(%origin, ?status, "Published JWT verification keys");
            Ok(())
        } else {
            drop(state);
            tracing::warn!(%origin, ?status, "JWT verification key retrieval failed");
            Err(format!(
                "JWKS {origin}: {}",
                failure.expect("failed JWKS retrieval")
            ))
        }
    }
}
