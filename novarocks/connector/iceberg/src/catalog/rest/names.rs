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

//! REST name discovery is scoped to one deployment and the caller's visibility.
//! A listing can supply a spelling, never authority or a table snapshot.
use super::{
    CatalogNamespaceName, CatalogTableName, ConnectorError, ConnectorErrorKind,
    ConnectorListingCollector, ConnectorListingPageSize, RestEndpoints, accept_rest_page,
};
use crate::iceberg::{NamespaceIdent, TableIdent};
use crate::rest_protocol::{binding::SessionBinding, http::RequestContext};
use std::{
    collections::{HashMap, VecDeque},
    hash::Hash,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

#[derive(Clone, Eq, Hash, PartialEq)]
enum Children {
    Namespaces(Option<NamespaceIdent>),
    Tables(NamespaceIdent),
}
#[derive(Clone, Eq, Hash, PartialEq)]
struct Scope {
    children: Children,
    identity: Option<novarocks_connector_types::ConnectorIdentity>,
    definer: bool,
}
struct Cache<K, V> {
    values: HashMap<K, (Instant, V)>,
    order: VecDeque<(K, usize)>,
    weight: usize,
}
impl<K, V> Default for Cache<K, V> {
    fn default() -> Self {
        Self {
            values: HashMap::new(),
            order: VecDeque::new(),
            weight: 0,
        }
    }
}
impl<K: Clone + Eq + Hash, V: Clone> Cache<K, V> {
    fn get(&self, key: &K, ttl: Duration) -> Option<V> {
        let (at, value) = self.values.get(key)?;
        (at.elapsed() < ttl).then(|| value.clone())
    }
    fn insert(&mut self, key: K, value: V, at: Instant, weight: usize, limit: usize) {
        if weight > limit {
            return;
        }
        if let Some((stamp, stored)) = self.values.get_mut(&key) {
            if *stamp >= at {
                return;
            }
            *stamp = at;
            *stored = value;
            let i = self
                .order
                .iter()
                .position(|(k, _)| *k == key)
                .expect("cached key has weight");
            self.weight -= self.order.remove(i).unwrap().1;
        } else {
            self.values.insert(key.clone(), (at, value));
        }
        while self.weight > limit - weight {
            let (evicted, cost) = self.order.pop_front().expect("positive retained weight");
            self.weight -= cost;
            self.values.remove(&evicted);
        }
        self.weight += weight;
        self.order.push_back((key, weight));
    }
}
#[derive(Default)]
struct State {
    generation: Arc<()>,
    mappings: Cache<(Scope, String), String>,
    lists: Cache<Scope, Arc<Vec<String>>>,
}
#[derive(Default)]
pub(crate) struct Names(Mutex<State>);
impl Names {
    pub(crate) fn invalidate(&self) {
        *self.0.lock().unwrap() = State::default();
    }
}
fn unique(names: &[String], folded: &str) -> Result<Option<String>, ConnectorError> {
    let mut matches = names.iter().filter(|name| name.to_lowercase() == folded);
    let found = matches.next();
    if matches.next().is_some() {
        return Err(ConnectorError::new(
            ConnectorErrorKind::Unsupported,
            "Ambiguous case-insensitive Iceberg REST identifier",
        ));
    }
    Ok(found.cloned())
}

pub(crate) fn namespace(raw: &str) -> Result<NamespaceIdent, ConnectorError> {
    let levels = raw.split('.').map(str::to_owned).collect::<Vec<_>>();
    for level in &levels {
        SessionBinding::validate_name(level)?;
    }
    let ident = NamespaceIdent::from_strs(levels)
        .map_err(|e| ConnectorError::new(ConnectorErrorKind::InvalidRequest, e.to_string()))?;
    SessionBinding::validate_namespace(&ident)?;
    Ok(ident)
}
pub(crate) fn table(raw: &CatalogTableName) -> Result<TableIdent, ConnectorError> {
    SessionBinding::validate_name(&raw.name)?;
    Ok(TableIdent::new(
        namespace(&raw.namespace)?,
        raw.name.to_string(),
    ))
}
impl RestEndpoints {
    async fn spelled(
        &self,
        children: Children,
        name: &str,
        context: &RequestContext,
    ) -> Result<String, ConnectorError> {
        let settings = self.owner().client_settings();
        let scope = Scope {
            children,
            identity: context
                .connector()
                .and_then(|r| r.access_identity())
                .cloned(),
            definer: context.connector().is_some_and(|r| r.is_definer()),
        };
        let folded = name.to_lowercase();
        let key = (scope.clone(), folded.clone());
        // Identical SQL identities can carry different statement grants.
        // Never retain credentials or their visibility in a catalog cache.
        let cacheable = context.catalog_credentials().is_none() && !settings.ttl.is_zero();
        let (generation, list) = if cacheable {
            let state = self.names.0.lock().unwrap();
            if let Some(found) = state.mappings.get(&key, settings.ttl) {
                return Ok(found);
            }
            (
                Some(state.generation.clone()),
                state.lists.get(&scope, settings.ttl),
            )
        } else {
            (None, None)
        };
        if let Some(list) = list
            && let Some(found) = unique(&list, &folded)?
        {
            return Ok(found);
        }
        // Refresh a cached miss exactly once. Never cache a negative mapping.
        let at = Instant::now();
        let bound = ConnectorListingPageSize::DEFAULT;
        let names = Arc::new(match &scope.children {
            Children::Namespaces(parent) => {
                self.namespace_children(parent.as_ref(), bound, context)
                    .await?
            }
            Children::Tables(ns) => self.table_children(ns, bound, context).await?,
        });
        let found = unique(&names, &folded)?;
        let mut state = self.names.0.lock().unwrap();
        if generation.is_some_and(|g| Arc::ptr_eq(&g, &state.generation)) {
            if settings.cache_lists {
                let weight = names.len().saturating_add(1);
                state
                    .lists
                    .insert(scope, names, at, weight, settings.list_weight);
            }
            if let Some(real) = &found {
                state
                    .mappings
                    .insert(key, real.clone(), at, 1, settings.mappings);
            }
        }
        Ok(found.unwrap_or(folded))
    }
    pub(crate) async fn resolve_namespace(
        &self,
        raw: &CatalogNamespaceName,
        context: &RequestContext,
    ) -> Result<NamespaceIdent, ConnectorError> {
        let settings = self.owner().client_settings();
        let ident = namespace(&raw.namespace)?;
        if !settings.nested && ident.as_ref().len() != 1 {
            return Err(ConnectorError::new(
                ConnectorErrorKind::Unsupported,
                "Nested Iceberg REST namespaces are disabled",
            ));
        }
        if raw.exact_discovery || !settings.insensitive {
            return Ok(ident);
        }
        let mut parts = Vec::new();
        for level in ident.as_ref() {
            let parent = if parts.is_empty() {
                None
            } else {
                Some(namespace(&parts.join("."))?)
            };
            parts.push(
                self.spelled(Children::Namespaces(parent), level, context)
                    .await?,
            );
        }
        namespace(&parts.join("."))
    }
    pub(crate) async fn resolve_table(
        &self,
        raw: &CatalogTableName,
        context: &RequestContext,
    ) -> Result<TableIdent, ConnectorError> {
        let ns = CatalogNamespaceName {
            namespace: raw.namespace.clone(),
            exact_discovery: raw.exact_discovery,
        };
        let ns = self.resolve_namespace(&ns, context).await?;
        SessionBinding::validate_name(&raw.name)?;
        let name = if !raw.exact_discovery && self.owner().client_settings().insensitive {
            self.spelled(Children::Tables(ns.clone()), &raw.name, context)
                .await?
        } else {
            raw.name.to_string()
        };
        Ok(TableIdent::new(ns, name))
    }
    pub(super) async fn namespace_children(
        &self,
        parent: Option<&NamespaceIdent>,
        bound: ConnectorListingPageSize,
        context: &RequestContext,
    ) -> Result<Vec<String>, ConnectorError> {
        let mut collector = ConnectorListingCollector::new(bound)?;
        let mut seen = std::collections::HashSet::new();
        let prefix = parent.map(|p| p.as_ref().as_slice()).unwrap_or_default();
        loop {
            let page = self
                .list_namespaces_page_in(
                    parent,
                    collector.continuation_token(),
                    bound.get(),
                    context,
                )
                .await?;
            collector.check_page(page.namespaces.len(), page.next_page_token.as_deref())?;
            let mut names = Vec::new();
            for ident in &page.namespaces {
                let parts = ident.as_ref();
                if !parts.starts_with(prefix) || parts.len() != prefix.len() + 1 {
                    return Err(ConnectorError::new(
                        ConnectorErrorKind::CorruptData,
                        "Iceberg REST returned a namespace outside the requested parent",
                    ));
                }
                let name = &parts[prefix.len()];
                if name.starts_with('.') {
                    continue;
                }
                SessionBinding::validate_namespace(ident)?;
                if name.contains('.') || name.is_empty() {
                    return Err(ConnectorError::new(
                        ConnectorErrorKind::Unsupported,
                        "Iceberg REST namespace level cannot be represented in SQL",
                    ));
                }
                names.push(name.clone());
            }
            accept_rest_page(&mut collector, names, page.next_page_token, &mut seen)?;
            if collector.continuation_token().is_none() {
                break;
            }
        }
        Ok(super::super::delegate::sorted_unique(collector.finish()?))
    }

    pub(super) async fn table_children(
        &self,
        ident: &NamespaceIdent,
        bound: ConnectorListingPageSize,
        context: &RequestContext,
    ) -> Result<Vec<String>, ConnectorError> {
        let mut collector = ConnectorListingCollector::new(bound)?;
        let mut seen = std::collections::HashSet::new();
        loop {
            let page = self
                .list_tables_page_in(ident, collector.continuation_token(), bound.get(), context)
                .await?;
            // The SDK owns this response. Validate every borrowed name and the
            // continuation before allocating any NovaRocks-owned page vector.
            super::preflight_rest_page(
                &collector,
                page.identifiers.iter().map(|table| table.name.as_str()),
                page.next_page_token.as_deref(),
                &seen,
            )?;
            let mut identifiers = std::collections::HashSet::with_capacity(page.identifiers.len());
            if page
                .identifiers
                .iter()
                .any(|table| table.namespace() != ident || !identifiers.insert(table.name.as_str()))
            {
                return Err(ConnectorError::new(
                    ConnectorErrorKind::CorruptData,
                    "Iceberg REST catalog returned a duplicate or out-of-scope table identifier",
                ));
            }
            let names = page
                .identifiers
                .iter()
                .map(|table| table.name.to_owned())
                .collect();
            accept_rest_page(&mut collector, names, page.next_page_token, &mut seen)?;
            if collector.continuation_token().is_none() {
                break;
            }
        }
        Ok(super::super::delegate::sorted_unique(collector.finish()?))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::rest_protocol::{
        http::RestHttpClient,
        test_server::{CoordinatorFixture, Reply, Script, TestServer},
    };
    #[test]
    fn mappings_expire_and_lists_are_evicted_by_total_weight() {
        let mut cache = Cache::default();
        let now = Instant::now();
        cache.insert("A", 1, now, 2, 3);
        cache.insert("B", 2, now, 2, 3);
        assert_eq!(cache.get(&"A", Duration::MAX), None);
        assert_eq!(cache.get(&"B", Duration::ZERO), None);
        cache.insert("C", 3, now, 4, 3);
        assert_eq!(cache.get(&"B", Duration::MAX), Some(2));
        assert_eq!(cache.get(&"C", Duration::MAX), None);
        assert_eq!(
            unique(&["Orders".into(), "ORDERS".into()], "orders")
                .unwrap_err()
                .kind(),
            ConnectorErrorKind::Unsupported
        );
    }
    #[tokio::test]
    async fn matching_refreshes_a_cached_miss_once_and_invalidates_positive_entries() {
        let server = TestServer::start(
            Script::new()
                .on("GET", "/v1/config", Reply::config(&[], &[], None))
                .on(
                    "GET",
                    "/v1/namespaces",
                    Reply::json(200, &serde_json::json!({"namespaces":[["Org"],["Sales"]]})),
                ),
        );
        let fixture = CoordinatorFixture::new(
            &[("uri", &server.url())],
            None,
            RestHttpClient::new().unwrap(),
        )
        .await;
        let endpoints = fixture.endpoints;
        let ctx = RequestContext::for_read();
        let resolve = |name| endpoints.spelled(Children::Namespaces(None), name, &ctx);
        assert_eq!(resolve("org").await.unwrap(), "Org");
        assert_eq!(resolve("sales").await.unwrap(), "Sales");
        assert_eq!(server.requests().len(), 2);
        assert_eq!(resolve("missing").await.unwrap(), "missing");
        assert_eq!(server.requests().len(), 3);
        endpoints.names.invalidate();
        assert_eq!(resolve("org").await.unwrap(), "Org");
        assert_eq!(server.requests().len(), 4);
        let stop = novarocks_resource_api::stop::StopSource::new();
        let caller = novarocks_connector_api::connector::ConnectorRequestContext::try_new(
            Instant::now() + Duration::from_secs(10),
            stop.view(),
            novarocks_connector_types::testkit::statement_operation_identity(),
        )
        .unwrap();
        for user in ["first", "second", "first"] {
            let context = caller.clone().with_definer(
                novarocks_connector_types::ConnectorIdentity::new(user, vec![]).unwrap(),
            );
            let request = RequestContext::from_connector(&context);
            assert_eq!(
                endpoints
                    .spelled(Children::Namespaces(None), "org", &request)
                    .await
                    .unwrap(),
                "Org"
            );
        }
        assert_eq!(server.requests().len(), 6);
        for token in ["one", "two"] {
            let mut credentials = novarocks_connector_types::ExtraCredentials::default();
            credentials.insert("token".into(), token.into());
            let granted = ctx
                .clone()
                .with_catalog_credentials(credentials.catalog_credentials());
            assert_eq!(
                endpoints
                    .spelled(Children::Namespaces(None), "org", &granted)
                    .await
                    .unwrap(),
                "Org"
            );
        }
        assert_eq!(server.requests().len(), 8);
        assert_eq!(
            endpoints
                .resolve_namespace(&CatalogNamespaceName::new("org.sales"), &ctx)
                .await
                .unwrap_err()
                .kind(),
            ConnectorErrorKind::Unsupported
        );
    }
}
