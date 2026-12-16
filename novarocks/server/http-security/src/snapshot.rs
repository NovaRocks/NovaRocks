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

//! One in-flight load per immutable file configuration. The file task publishes
//! its own result even if the request which started it has gone away.

use crate::files::FileTasks;
use novarocks_http_access::AuthenticationError::{self, Unavailable};
use std::{
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
use tokio::sync::watch;

type Outcome<T> = Result<Arc<T>, AuthenticationError>;

struct State<T> {
    value: Arc<T>,
    loaded: Instant,
    pending: Option<watch::Receiver<Option<Outcome<T>>>>,
}

pub(super) struct Snapshot<T> {
    state: Arc<Mutex<State<T>>>,
    refresh: Duration,
    read: Arc<dyn Fn() -> Result<T, String> + Send + Sync>,
}

impl<T: Send + Sync + 'static> Snapshot<T> {
    pub(super) fn prepare(
        refresh: Duration,
        read: impl Fn() -> Result<T, String> + Send + Sync + 'static,
    ) -> Result<Self, String> {
        let value = Arc::new(read()?);
        Ok(Self {
            state: Arc::new(Mutex::new(State {
                value,
                loaded: Instant::now(),
                pending: None,
            })),
            refresh,
            read: Arc::new(read),
        })
    }
    pub(super) async fn current(&self, files: &FileTasks) -> Outcome<T> {
        let (mut receiver, start) = {
            let mut state = self.state.lock().expect("security file state");
            if state.loaded.elapsed() < self.refresh {
                return Ok(state.value.clone());
            }
            match &state.pending {
                Some(receiver) if receiver.has_changed().is_ok() => (receiver.clone(), None),
                _ => {
                    let (sender, receiver) = watch::channel(None);
                    state.pending = Some(receiver.clone());
                    (receiver, Some(sender))
                }
            }
        };
        if let Some(sender) = start {
            let state = self.state.clone();
            let read = self.read.clone();
            files
                .run(move || {
                    let result = read().map(Arc::new).map_err(|reason| {
                        tracing::warn!(%reason,"security file refresh failed");
                        Unavailable
                    });
                    let mut state = state.lock().expect("security file state");
                    if let Ok(value) = &result {
                        state.value = value.clone();
                        state.loaded = Instant::now();
                    }
                    state.pending = None;
                    sender.send_replace(Some(result));
                })
                .await?;
        }
        receiver
            .wait_for(Option::is_some)
            .await
            .map_err(|_| Unavailable)?
            .as_ref()
            .expect("completed refresh")
            .clone()
    }
}

#[cfg(test)]
mod tests;
