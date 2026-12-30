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

//! Trino 484's LDAP group provider. Every lookup asks the directory. A directory
//! that cannot answer yields no groups, while refused credentials fail the request.
// Design: ADR-0463 (docs/adr/ADR-0463-look-up-ldap-groups-under-shared-directory-rules.md)

use super::{
    directory::{AllEntries, Bind, Entry, Error, FirstEntry, Search, Servers},
    filter,
    name::{GroupName, group_name},
};
use crate::config::{GroupLookup, LdapGroups};
use std::{collections::BTreeSet, sync::Arc};
use tokio::{runtime::Handle, sync::Semaphore};
use tokio_util::{context::TokioContext, sync::CancellationToken, task::TaskTracker};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum GroupFailure {
    /// The directory refused the provider's own credentials.
    Rejected,
    /// This role is stopping or has not started.
    Unavailable,
}

pub(crate) struct LdapGroupProvider {
    config: LdapGroups,
    servers: Servers,
    // Shared with directory logins. One permit covers both searches, so a
    // holder never waits for another one.
    permits: Arc<Semaphore>,
    // Callers may poll a lookup outside any runtime.
    runtime: Option<Handle>,
    stop: CancellationToken,
    lookups: TaskTracker,
}

impl LdapGroupProvider {
    pub(crate) fn new(config: LdapGroups, permits: Arc<Semaphore>) -> Self {
        Self {
            servers: Servers::new(config.connection.clone()),
            config,
            permits,
            runtime: Handle::try_current().ok(),
            stop: CancellationToken::new(),
            lookups: TaskTracker::new(),
        }
    }

    pub(crate) fn stop(&self) {
        self.stop.cancel();
        self.lookups.close();
    }

    pub(crate) async fn shutdown(&self) {
        self.stop();
        self.lookups.wait().await;
    }

    /// Runs in the caller. Dropping it closes the connection.
    pub(crate) async fn groups(&self, user: &str) -> Result<BTreeSet<String>, GroupFailure> {
        let runtime = self.runtime.clone().ok_or(GroupFailure::Unavailable)?;
        let lookup = self.lookups.track_future(async {
            tokio::select! {
                biased;
                _ = self.stop.cancelled() => Err(GroupFailure::Unavailable),
                result = async {
                    let _permit = self
                        .permits
                        .acquire()
                        .await
                        .map_err(|_| GroupFailure::Unavailable)?;
                    self.lookup(user).await
                } => result,
            }
        });
        TokioContext::new(lookup, runtime).await
    }

    async fn lookup(&self, user: &str) -> Result<BTreeSet<String>, GroupFailure> {
        match self.names(user).await {
            Ok(names) => {
                // Blank names cannot identify a group.
                let names: BTreeSet<_> = names
                    .iter()
                    .filter(|name| !name.trim().is_empty())
                    .map(|name| self.config.case.apply(name))
                    .collect();
                if names.is_empty() {
                    tracing::debug!(user, "LDAP lookup found no groups");
                }
                Ok(names)
            }
            Err(Error::Rejected) => {
                tracing::error!(user, "LDAP directory refused the group lookup credentials");
                Err(GroupFailure::Rejected)
            }
            Err(Error::Fault { stage, reason }) => {
                tracing::error!(
                    user,
                    stage,
                    %reason,
                    "LDAP group lookup failed; the user has no groups"
                );
                Ok(BTreeSet::new())
            }
        }
    }

    async fn names(&self, user: &str) -> Result<Vec<String>, Error> {
        let config = &self.config;
        let bind = Bind {
            servers: &self.servers,
            dn: &config.admin_user,
            password: &config.admin_password,
            warn: false,
        };
        let user_entry = |attribute| Search {
            base: &config.user_base,
            filter: filter::render(&config.user_filter, &[user]),
            attribute,
        };
        match &config.lookup {
            GroupLookup::MemberOf { attribute } => {
                let FirstEntry(Some(entry)) = bind.search(user_entry(Some(attribute))).await?
                else {
                    tracing::debug!(user, "LDAP user entry not found");
                    return Ok(Vec::new());
                };
                let Some(groups) = values(&entry, attribute) else {
                    tracing::warn!(user, "LDAP user entry has no group membership attribute");
                    return Ok(Vec::new());
                };
                Ok(groups
                    .iter()
                    .filter_map(|dn| self.member_of(user, dn))
                    .collect())
            }
            GroupLookup::Search {
                base,
                filter,
                member_attribute,
            } => {
                let FirstEntry(Some(entry)) = bind.search(user_entry(None)).await? else {
                    tracing::warn!(user, "LDAP user entry not found");
                    return Ok(Vec::new());
                };
                let member = format!("({member_attribute}={{0}})");
                let filter = match filter {
                    Some(filter) => format!("(&({filter}){member})"),
                    None => member,
                };
                let AllEntries(groups) = bind
                    .search(Search {
                        base,
                        filter: filter::render(&filter, &[&entry.dn]),
                        attribute: Some(&config.name_attribute),
                    })
                    .await?;
                Ok(groups
                    .into_iter()
                    .map(|group| self.entry_name(group))
                    .collect())
            }
        }
    }

    fn member_of(&self, user: &str, dn: &str) -> Option<String> {
        match group_name(dn, &self.config.name_attribute) {
            Ok(GroupName::Value(name)) => Some(name),
            Ok(GroupName::WholeDn) => {
                tracing::warn!(user, group = dn, "LDAP group is named by its whole DN");
                Some(dn.to_owned())
            }
            Err(reason) => {
                tracing::warn!(user, group = dn, reason, "Ignoring an LDAP group");
                None
            }
        }
    }

    fn entry_name(&self, group: Entry) -> String {
        match values(&group, &self.config.name_attribute).and_then(<[_]>::first) {
            Some(name) => {
                if name.trim().is_empty() {
                    tracing::warn!(group = group.dn, "Ignoring an LDAP group with a blank name");
                }
                name.clone()
            }
            None => {
                tracing::warn!(group = group.dn, "LDAP group is named by its whole DN");
                group.dn
            }
        }
    }
}

fn values<'a>(entry: &'a Entry, attribute: &str) -> Option<&'a [String]> {
    entry
        .attributes
        .iter()
        .find(|(name, _)| name.eq_ignore_ascii_case(attribute))
        .map(|(_, values)| values.as_slice())
}

#[cfg(test)]
mod tests;
