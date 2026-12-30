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

//! Connection and search rules shared by logins and group lookups. One exchange
//! owns one connection; referrals start fresh exchanges under the same permit.

use super::{
    address::{self, Address},
    filter, wire,
};
use crate::{
    DirectoryResult,
    config::{LdapBind, LdapConnection, LdapSearch},
};
use async_trait::async_trait;
use ldap3::Scope;
use novarocks_secret::SecretValue;
use std::{future::Future, ops::ControlFlow, time::Duration};
use url::Url;

#[async_trait]
pub(super) trait Directory: Send + Sync {
    async fn connect(&self, url: &Url) -> Result<Box<dyn Connection>, ()>;
}

#[async_trait]
pub(super) trait Connection: Send {
    async fn bind(&mut self, dn: &str, password: &SecretValue) -> Result<u32, ()>;
    async fn search(&mut self, request: &Request<'_>) -> Result<(), ()>;
    async fn next(&mut self) -> Result<Item, ()>;
}

pub(super) struct Request<'a> {
    pub base: &'a str,
    pub scope: Scope,
    pub filter: &'a str,
    /// The only requested attribute, if any.
    pub attribute: Option<&'a str>,
    /// Ask for referral objects as ordinary entries.
    pub manage_dsa_it: bool,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(super) struct Entry {
    pub dn: String,
    pub attributes: Vec<(String, Vec<String>)>,
}

pub(super) enum Item {
    Entry(Entry),
    Reference(Vec<String>),
    Done(u32, Vec<String>),
}

type Filter = Result<String, &'static str>;

/// A configured search. A malformed filter fails only after a successful bind.
pub(super) struct Search<'a> {
    pub base: &'a str,
    pub filter: Filter,
    pub attribute: Option<&'a str>,
}

#[derive(PartialEq)]
struct Query {
    url: Url,
    base: String,
    scope: Scope,
    filter: Filter,
}

impl Query {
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
            filter::normalize(&params.filter)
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

/// Entries of one exchange are merged only after it completes, so an abandoned
/// referral target leaves nothing behind. `Break` means that no more are needed.
pub(super) trait Collect: Default + Send {
    fn add(&mut self, entry: Entry) -> ControlFlow<()>;
    fn merge(&mut self, other: Self) -> ControlFlow<()>;
}

#[derive(Default)]
enum Matches {
    #[default]
    Empty,
    Unique(String),
    Multiple,
}

impl Collect for Matches {
    fn add(&mut self, entry: Entry) -> ControlFlow<()> {
        self.merge(Self::Unique(entry.dn))
    }

    fn merge(&mut self, other: Self) -> ControlFlow<()> {
        match (&*self, other) {
            (_, Self::Empty) => {}
            (Self::Empty, other) => *self = other,
            (Self::Unique(previous), Self::Unique(dn)) if *previous == dn => {}
            _ => *self = Self::Multiple,
        }
        ControlFlow::Continue(())
    }
}

#[derive(Default)]
pub(super) struct FirstEntry(pub Option<Entry>);

impl Collect for FirstEntry {
    fn add(&mut self, entry: Entry) -> ControlFlow<()> {
        self.0 = Some(entry);
        ControlFlow::Break(())
    }

    fn merge(&mut self, other: Self) -> ControlFlow<()> {
        self.0 = other.0;
        match self.0 {
            Some(_) => ControlFlow::Break(()),
            None => ControlFlow::Continue(()),
        }
    }
}

#[derive(Default)]
pub(super) struct AllEntries(pub Vec<Entry>);

impl Collect for AllEntries {
    fn add(&mut self, entry: Entry) -> ControlFlow<()> {
        self.0.push(entry);
        ControlFlow::Continue(())
    }

    fn merge(&mut self, mut other: Self) -> ControlFlow<()> {
        self.0.append(&mut other.0);
        ControlFlow::Continue(())
    }
}

#[derive(Default)]
struct Response<C> {
    entries: C,
    references: Vec<Vec<String>>,
}

#[derive(Debug, PartialEq, Eq)]
pub(super) enum Error {
    /// The first connection's credentials were refused.
    Rejected,
    Fault {
        stage: &'static str,
        reason: String,
    },
}

/// A role's directory servers. Each plugin instance has its own.
pub(super) struct Servers {
    pub directory: Box<dyn Directory>,
    config: LdapConnection,
    addresses: Result<Vec<Address>, &'static str>,
}

impl Servers {
    pub(super) fn new(config: LdapConnection) -> Self {
        let plaintext = |url: &str| url.to_ascii_lowercase().starts_with("ldap://");
        if !config.force_tls && config.url.split(' ').any(plaintext) {
            tracing::warn!(
                "LDAP passwords are sent in plaintext. Use ldaps or configure a trust store"
            );
        }
        Self {
            directory: Box::new(wire::Client(config.tls.clone())),
            addresses: address::parse(&config.url),
            config,
        }
    }
}

pub(super) struct Bind<'a> {
    pub servers: &'a Servers,
    pub dn: &'a str,
    pub password: &'a SecretValue,
    /// Whether each failure is logged where it happens. Otherwise the caller
    /// reports the final one.
    pub warn: bool,
}

impl<'a> Bind<'a> {
    fn login(servers: &'a Servers, dn: &'a str, password: &'a SecretValue) -> Self {
        Self {
            servers,
            dn,
            password,
            warn: true,
        }
    }

    fn fault(&self, stage: &'static str, reason: impl Into<String>) -> Error {
        let reason = reason.into();
        if self.warn {
            tracing::warn!(stage, %reason, "LDAP directory operation failed");
        }
        Error::Fault { stage, reason }
    }

    async fn step<T: Send>(
        &self,
        stage: &'static str,
        timeout: Duration,
        operation: impl Future<Output = Result<T, ()>> + Send,
    ) -> Result<T, Error> {
        // Like the JNDI LDAP provider, a zero timeout disables this timer.
        if timeout.is_zero() {
            operation.await
        } else {
            tokio::time::timeout(timeout, operation)
                .await
                .map_err(|_| self.fault(stage, "timeout"))?
        }
        .map_err(|()| self.fault(stage, "transport or protocol"))
    }

    async fn open(&self, url: &Url) -> Result<Box<dyn Connection>, Error> {
        if url.host().is_none()
            || !url.username().is_empty()
            || url.password().is_some()
            || !matches!(url.scheme(), "ldap" | "ldaps")
        {
            return Err(self.fault("connect", "invalid directory URL"));
        }
        let config = &self.servers.config;
        let secured = config.force_tls.then(|| address::secured(url));
        let url = secured.as_ref().unwrap_or(url);
        let timeout = config.connect_timeout;
        let mut conn = self
            .step("connect", timeout, self.servers.directory.connect(url))
            .await?;
        match self
            .step("bind", timeout, conn.bind(self.dn, self.password))
            .await?
        {
            0 => Ok(conn),
            49 => Err(Error::Rejected),
            code => Err(self.fault("bind", format!("directory result {code}"))),
        }
    }

    /// Use the first server that accepts the bind. Refused credentials are final.
    async fn connect(&self) -> Result<(Box<dyn Connection>, &Address), Error> {
        let addresses = self
            .servers
            .addresses
            .as_ref()
            .map_err(|reason| self.fault("connect", *reason))?;
        let mut last = None;
        for address in addresses {
            match self.open(&address.url).await {
                Ok(conn) => return Ok((conn, address)),
                Err(Error::Rejected) => return Err(Error::Rejected),
                Err(fault) => last = Some(fault),
            }
        }
        Err(last.expect("a parsed list has an address"))
    }

    async fn read<C: Collect>(
        &self,
        conn: &mut dyn Connection,
        query: &Query,
        attribute: Option<&str>,
    ) -> Result<Response<C>, Error> {
        let config = &self.servers.config;
        let request = Request {
            base: &query.base,
            scope: query.scope,
            filter: query
                .filter
                .as_ref()
                .map_err(|reason| self.fault("filter", *reason))?,
            attribute,
            manage_dsa_it: config.ignore_referrals,
        };
        let timeout = config.read_timeout;
        self.step("search", timeout, conn.search(&request)).await?;
        let mut entries = C::default();
        let mut references = Vec::new();
        loop {
            match self.step("read", timeout, conn.next()).await? {
                Item::Entry(entry) => {
                    if entries.add(entry).is_break() {
                        break;
                    }
                }
                Item::Reference(group) => references.push(group),
                Item::Done(0, _) if references.is_empty() || !config.ignore_referrals => break,
                // A final referral is not a successful local search. Ignoring
                // references must not turn an incomplete result into success.
                Item::Done(10, group) if !config.ignore_referrals && !group.is_empty() => {
                    references.push(group);
                    break;
                }
                Item::Done(0, _) => return Err(self.fault("search", "ignored referral")),
                Item::Done(32, _) => return Err(self.fault("search", "search base not found")),
                Item::Done(code, _) => {
                    return Err(self.fault("search", format!("directory result {code}")));
                }
            }
        }
        Ok(Response {
            entries,
            references,
        })
    }

    pub(super) async fn search<C: Collect>(&self, search: Search<'_>) -> Result<C, Error> {
        let mut total = C::default();
        let (mut conn, address) = self.connect().await?;
        let query = Query {
            url: address.url.clone(),
            base: address.base(search.base),
            scope: Scope::Subtree,
            filter: search.filter,
        };
        let response = self.read(&mut *conn, &query, search.attribute).await?;
        drop(conn);
        let mut current = Some((query, response, Vec::<usize>::new()));
        let mut completed = Vec::new();
        let mut groups = Vec::new();
        // Depth-first, so a previously visited target is either on our
        // current path (a loop) or already accounted for by a sibling.
        loop {
            if let Some((query, response, mut path)) = current.take() {
                if total.merge(response.entries).is_break() {
                    return Ok(total);
                }
                path.push(completed.len());
                for group in response.references.into_iter().rev() {
                    let targets: Vec<_> =
                        group.iter().filter_map(|uri| query.referred(uri)).collect();
                    groups.push((targets, path.clone()));
                }
                completed.push(query);
            }
            let Some((targets, path)) = groups.pop() else {
                return Ok(total);
            };
            current = self
                .follow(targets, path, &completed, search.attribute)
                .await?;
        }
    }

    /// Visit one usable target of a reference unless a sibling already has.
    async fn follow<C: Collect>(
        &self,
        targets: Vec<Query>,
        path: Vec<usize>,
        completed: &[Query],
        attribute: Option<&str>,
    ) -> Result<Option<(Query, Response<C>, Vec<usize>)>, Error> {
        for target in targets {
            if let Some(index) = completed.iter().position(|previous| *previous == target) {
                if path.contains(&index) {
                    continue;
                }
                return Ok(None);
            }
            // Refused credentials make this target unusable like any other fault.
            let Ok(mut conn) = self.open(&target.url).await else {
                continue;
            };
            if let Ok(response) = self.read(&mut *conn, &target, attribute).await {
                return Ok(Some((target, response, path)));
            }
        }
        Err(self.fault("referral", "no usable target"))
    }
}

impl LdapSearch {
    fn for_user(&self, user: &str) -> Search<'_> {
        Search {
            base: &self.base,
            filter: filter::render(&self.filter.replace("${USER}", user), &[]),
            attribute: None,
        }
    }
}

async fn verify(
    servers: &Servers,
    bind: &LdapBind,
    user: &str,
    password: &SecretValue,
) -> Result<(), Error> {
    match bind {
        LdapBind::Direct { patterns, group } => {
            for pattern in patterns {
                let dn = pattern.replace("${USER}", user);
                let bind = Bind::login(servers, &dn, password);
                let result = match group {
                    Some(search) => bind
                        .search(search.for_user(user))
                        .await
                        .map(|FirstEntry(entry)| entry.is_some()),
                    None => bind.connect().await.map(|_| true),
                };
                match result {
                    Ok(true) => return Ok(()),
                    Err(fault @ Error::Fault { .. }) => return Err(fault),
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
            let Matches::Unique(dn) = Bind::login(servers, dn, service)
                .search(search.for_user(user))
                .await?
            else {
                return Err(Error::Rejected);
            };
            Bind::login(servers, &dn, password)
                .connect()
                .await
                .map(|_| ())
        }
    }
}

pub(super) async fn authenticate(
    servers: &Servers,
    bind: &LdapBind,
    user: &str,
    password: &SecretValue,
) -> DirectoryResult {
    match verify(servers, bind, user, password).await {
        Ok(()) => DirectoryResult::Accept,
        Err(Error::Rejected) => DirectoryResult::Reject,
        Err(Error::Fault { .. }) => DirectoryResult::DirectoryFailure,
    }
}
