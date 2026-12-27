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

//! Binding and search policy. One exchange owns one connection; referrals
//! start fresh exchanges under the same authentication permit.

use crate::{
    DirectoryResult,
    config::{LdapBind, LdapConfig, LdapSearch},
};
use async_trait::async_trait;
use ldap3::Scope;
use novarocks_secret::SecretValue;
use std::{future::Future, time::Duration};
use url::Url;

#[async_trait]
pub(super) trait Directory: Send + Sync {
    async fn connect(&self, url: &Url) -> Result<Box<dyn Connection>, ()>;
}

#[async_trait]
pub(super) trait Connection: Send {
    async fn bind(&mut self, dn: &str, password: &SecretValue) -> Result<u32, ()>;
    async fn search(&mut self, query: &Query) -> Result<(), ()>;
    async fn next(&mut self) -> Result<Item, ()>;
}

pub(super) enum Item {
    Entry(String),
    Reference(Vec<String>),
    Done(u32, Vec<String>),
}

#[derive(PartialEq)]
pub(super) struct Query {
    pub url: Url,
    pub base: String,
    pub scope: Scope,
    pub filter: String,
}

impl Query {
    fn new(url: &Url, search: &LdapSearch, user: &str) -> Self {
        Self {
            url: url.clone(),
            base: search.base.clone(),
            scope: Scope::Subtree,
            filter: search.filter.replace("${USER}", user),
        }
    }

    fn referred(&self, uri: &str) -> Option<Self> {
        let mut url = Url::parse(uri).ok()?;
        let params = ldap3::get_url_params(&url).ok()?;
        if !params.extensions.is_empty() {
            return None;
        }
        // RFC 4511 §4.5.3: absent components inherit the search that returned
        // the reference. The library's standalone URL defaults are different.
        let mut query = url.query().unwrap_or_default().split('?').skip(1);
        let base = if url.path().is_empty() {
            self.base.clone()
        } else {
            params.base.into_owned()
        };
        let scope = if query.next().is_some_and(|s| !s.is_empty()) {
            params.scope
        } else {
            self.scope
        };
        let filter = if query.next().is_some_and(|s| !s.is_empty()) {
            params.filter.into_owned()
        } else {
            self.filter.clone()
        };
        url.set_query(None);
        url.set_path("");
        Some(Self {
            url,
            base,
            scope,
            filter,
        })
    }
}

#[derive(Default)]
enum Matches {
    #[default]
    Empty,
    Unique(String),
    Multiple,
}

impl Matches {
    fn add(&mut self, dn: String) {
        match self {
            Self::Empty => *self = Self::Unique(dn),
            Self::Unique(previous) if *previous != dn => *self = Self::Multiple,
            _ => {}
        }
    }
}

#[derive(Default)]
struct Response {
    matches: Matches,
    references: Vec<Vec<String>>,
}

#[derive(Clone, Copy)]
enum Error {
    Rejected,
    Fault,
}

fn fault(stage: &'static str, reason: &'static str) -> Error {
    tracing::warn!(stage, reason, "LDAP directory operation failed");
    Error::Fault
}

async fn step<T>(
    stage: &'static str,
    timeout: Duration,
    operation: impl Future<Output = Result<T, ()>>,
) -> Result<T, Error> {
    // Like the JNDI LDAP provider, a zero timeout disables this timer.
    if timeout.is_zero() {
        operation.await
    } else {
        tokio::time::timeout(timeout, operation)
            .await
            .map_err(|_| fault(stage, "timeout"))?
    }
    .map_err(|()| fault(stage, "transport or protocol"))
}

struct Bind<'a> {
    directory: &'a dyn Directory,
    config: &'a LdapConfig,
    dn: &'a str,
    password: &'a SecretValue,
}

impl Bind<'_> {
    async fn connect(&self, url: &Url) -> Result<Box<dyn Connection>, Error> {
        if url.host().is_none()
            || !url.username().is_empty()
            || url.password().is_some()
            || !(url.scheme() == "ldaps" || (url.scheme() == "ldap" && self.config.allow_insecure))
        {
            return Err(fault("connect", "invalid directory URL or transport"));
        }
        let timeout = self.config.connect_timeout;
        let mut conn = step("connect", timeout, self.directory.connect(url)).await?;
        match step("bind", timeout, conn.bind(self.dn, self.password)).await? {
            0 => Ok(conn),
            49 => Err(Error::Rejected),
            _ => Err(fault("bind", "directory error")),
        }
    }

    async fn exchange(&self, query: &Query, first_only: bool) -> Result<Response, Error> {
        let mut conn = self.connect(&query.url).await?;
        let timeout = self.config.read_timeout;
        step("search", timeout, conn.search(query)).await?;
        let mut response = Response::default();
        loop {
            match step("read", timeout, conn.next()).await? {
                Item::Entry(dn) => {
                    response.matches.add(dn);
                    if first_only {
                        return Ok(response);
                    }
                }
                Item::Reference(group) => {
                    if !self.config.ignore_referrals {
                        response.references.push(group);
                    }
                }
                Item::Done(0, _) => return Ok(response),
                // A final referral is not a successful local search. Ignoring
                // references must not turn an incomplete result into success.
                Item::Done(10, group) if !self.config.ignore_referrals && !group.is_empty() => {
                    response.references.push(group);
                    return Ok(response);
                }
                Item::Done(_, _) => return Err(fault("search", "incomplete result")),
            }
        }
    }

    async fn search(&self, initial: Query, first_only: bool) -> Result<Matches, Error> {
        let mut matches = Matches::Empty;
        let mut completed = Vec::new();
        let mut groups = vec![(vec![initial], Vec::<usize>::new())];
        // Depth-first, so a previously visited target is either on our
        // current path (a loop) or already accounted for by a sibling.
        'groups: while let Some((targets, mut path)) = groups.pop() {
            let mut selected = None;
            for target in targets {
                if let Some(index) = completed.iter().position(|previous| *previous == target) {
                    if path.contains(&index) {
                        continue;
                    }
                    continue 'groups;
                }
                match self.exchange(&target, first_only).await {
                    Ok(response) => {
                        selected = Some((target, response));
                        break;
                    }
                    Err(e) if path.is_empty() => return Err(e),
                    Err(_) => continue,
                }
            }
            let (target, response) =
                selected.ok_or_else(|| fault("referral", "no usable target"))?;
            match response.matches {
                Matches::Unique(dn) if first_only => return Ok(Matches::Unique(dn)),
                Matches::Unique(dn) => matches.add(dn),
                Matches::Multiple => matches = Matches::Multiple,
                Matches::Empty => {}
            }
            if !self.config.ignore_referrals {
                path.push(completed.len());
                for group in response.references.into_iter().rev() {
                    let alternatives = group
                        .iter()
                        .filter_map(|uri| target.referred(uri))
                        .collect();
                    groups.push((alternatives, path.clone()));
                }
                completed.push(target);
            }
        }
        Ok(matches)
    }
}

async fn verify(
    directory: &dyn Directory,
    config: &LdapConfig,
    user: &str,
    password: &SecretValue,
) -> Result<(), Error> {
    match &config.bind {
        LdapBind::Direct { patterns, group } => {
            for pattern in patterns {
                let dn = pattern.replace("${USER}", user);
                let bind = Bind {
                    directory,
                    config,
                    dn: &dn,
                    password,
                };
                let result = match group {
                    Some(search) => bind
                        .search(Query::new(&config.url, search, user), true)
                        .await
                        .map(|entries| !matches!(entries, Matches::Empty)),
                    None => bind.connect(&config.url).await.map(|_| true),
                };
                match result {
                    Ok(true) => return Ok(()),
                    Err(Error::Fault) => return Err(Error::Fault),
                    Ok(false) | Err(Error::Rejected) => continue,
                }
            }
            Err(Error::Rejected)
        }
        LdapBind::Service {
            dn,
            password: service,
            search,
        } => {
            let bind = Bind {
                directory,
                config,
                dn,
                password: service,
            };
            let Matches::Unique(dn) = bind
                .search(Query::new(&config.url, search, user), false)
                .await?
            else {
                return Err(Error::Rejected);
            };
            let user = Bind {
                directory,
                config,
                dn: &dn,
                password,
            };
            user.connect(&config.url).await.map(|_| ())
        }
    }
}

pub(super) async fn authenticate(
    directory: &dyn Directory,
    config: &LdapConfig,
    user: &str,
    password: &SecretValue,
) -> DirectoryResult {
    match verify(directory, config, user, password).await {
        Ok(()) => DirectoryResult::Accept,
        Err(Error::Rejected) => DirectoryResult::Reject,
        Err(Error::Fault) => DirectoryResult::DirectoryFailure,
    }
}
