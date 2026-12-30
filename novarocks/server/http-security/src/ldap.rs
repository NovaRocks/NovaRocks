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

//! One directory operation per cold credential. Its lifetime is exactly the union
//! of the waiters' lifetimes. The cache retains only successful credential keys.

mod address;
mod directory;
mod filter;
mod groups;
mod name;
mod wire;

pub(crate) use groups::{GroupFailure, LdapGroupProvider};

use crate::{DirectoryResult, config::LdapConfig};
use directory::{Servers, authenticate};
use futures::{
    FutureExt,
    future::{BoxFuture, Shared, WeakShared},
};
use novarocks_secret::SecretValue;
use ring::hmac;
use std::{
    collections::{HashMap, HashSet, VecDeque},
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{sync::Semaphore, time::Instant};
use tokio_util::{sync::CancellationToken, task::TaskTracker};

pub(crate) struct LdapAuthenticator {
    config: Arc<LdapConfig>,
    servers: Arc<Servers>,
    key: hmac::Key,
    permits: Arc<Semaphore>,
    state: Arc<Mutex<State>>,
    stop: CancellationToken,
    tasks: TaskTracker,
}

#[derive(PartialEq, Eq, Hash)]
struct Credential {
    user: String,
    tag: [u8; 32],
}

type Login = BoxFuture<'static, DirectoryResult>;

#[derive(Default)]
struct State {
    pending: HashMap<Arc<Credential>, WeakShared<Login>>,
    accepted: HashSet<Arc<Credential>>,
    expiry: VecDeque<(Instant, Arc<Credential>)>,
    sweeping: bool,
}

impl State {
    fn expire(&mut self, ttl: Duration) -> Option<Duration> {
        while let Some((written, key)) = self.expiry.front() {
            let remaining = ttl.saturating_sub(written.elapsed());
            if !remaining.is_zero() {
                return Some(remaining);
            }
            self.accepted.remove(key);
            self.expiry.pop_front();
        }
        None
    }
}

// A weak entry lets cancellation of the last request synchronously drop the
// operation (including its socket or semaphore wait). A new request may have
// installed another operation for the same credentials before Drop took the lock.
struct Pending {
    key: Arc<Credential>,
    state: Arc<Mutex<State>>,
}

impl Drop for Pending {
    fn drop(&mut self) {
        let mut state = self.state.lock().expect("LDAP state");
        if state
            .pending
            .get_key_value(&self.key)
            .is_some_and(|(current, _)| Arc::ptr_eq(current, &self.key))
        {
            state.pending.remove(&self.key);
        }
    }
}

impl LdapAuthenticator {
    pub(crate) fn new(config: LdapConfig, key: hmac::Key, permits: Arc<Semaphore>) -> Self {
        Self {
            servers: Arc::new(Servers::new(config.connection.clone())),
            config: Arc::new(config),
            key,
            permits,
            state: Arc::default(),
            stop: CancellationToken::new(),
            tasks: TaskTracker::new(),
        }
    }

    pub(crate) fn stop(&self) {
        self.stop.cancel();
        let mut state = self.state.lock().expect("LDAP state");
        state.accepted.clear();
        state.expiry.clear();
        self.tasks.close();
    }

    pub(crate) async fn shutdown(&self) {
        self.stop();
        self.tasks.wait().await;
    }

    pub(crate) async fn authenticate(&self, user: &str, password: &SecretValue) -> DirectoryResult {
        // Trino 484 LdapAuthenticator.containsSpecialCharacters, before either
        // bind DN or filter substitution. Empty passwords must never select
        // LDAP's unauthenticated simple bind.
        if user.is_empty()
            || password.is_empty()
            || user.starts_with([' ', '\r'])
            || user.ends_with([' ', '\r'])
            || user.contains([
                ',', '=', '+', '<', '>', '#', ';', '*', '(', ')', '"', '\\', '\0',
            ])
        {
            return DirectoryResult::Reject;
        }
        let tag = hmac::sign(&self.key, password.expose_secret().as_bytes());
        let key = Arc::new(Credential {
            user: user.to_owned(),
            tag: tag.as_ref().try_into().expect("HMAC-SHA256 tag"),
        });
        let login = {
            let mut state = self.state.lock().expect("LDAP state");
            if self.stop.is_cancelled() {
                return DirectoryResult::LocalUnavailable;
            }
            state.expire(self.config.cache_ttl);
            if state.accepted.contains(&key) {
                return DirectoryResult::Accept;
            }
            if let Some(login) = state.pending.get(&key).and_then(WeakShared::upgrade) {
                login
            } else {
                state.pending.remove(&key);
                let login = self.login(key.clone(), password.clone());
                state
                    .pending
                    .insert(key, login.downgrade().expect("unpolled LDAP operation"));
                login
            }
        };
        login.await
    }

    fn login(&self, key: Arc<Credential>, password: SecretValue) -> Shared<Login> {
        let pending = Pending {
            key,
            state: self.state.clone(),
        };
        let config = self.config.clone();
        let servers = self.servers.clone();
        let permits = self.permits.clone();
        let stop = self.stop.clone();
        let tasks = self.tasks.clone();
        self.tasks
            .track_future(async move {
                let result = tokio::select! {
                    biased;
                    _ = stop.cancelled() => DirectoryResult::LocalUnavailable,
                    result = async {
                        let Ok(_permit) = permits.acquire().await else {
                            return DirectoryResult::LocalUnavailable;
                        };
                        authenticate(&servers, &config.bind, &pending.key.user, &password).await
                    } => result,
                };
                if result == DirectoryResult::Accept && !config.cache_ttl.is_zero() {
                    pending.remember(config.cache_ttl, stop, &tasks);
                }
                result
            })
            .boxed()
            .shared()
    }
}

impl Pending {
    #[expect(
        clippy::disallowed_methods,
        reason = "The role cancels and joins the cache expiry task via TaskTracker in shutdown."
    )]
    fn remember(&self, ttl: Duration, stop: CancellationToken, tasks: &TaskTracker) {
        let mut state = self.state.lock().expect("LDAP state");
        if stop.is_cancelled() {
            return;
        }
        state.accepted.insert(self.key.clone());
        state.expiry.push_back((Instant::now(), self.key.clone()));
        if state.sweeping {
            return;
        }
        state.sweeping = true;
        let cache = self.state.clone();
        tasks.spawn(async move {
            loop {
                let delay = {
                    let mut state = cache.lock().expect("LDAP state");
                    let Some(delay) = state.expire(ttl) else {
                        state.sweeping = false;
                        return;
                    };
                    delay
                };
                tokio::select! {
                    _ = stop.cancelled() => return,
                    _ = tokio::time::sleep(delay) => {}
                }
            }
        });
    }
}

#[cfg(test)]
mod tests;
