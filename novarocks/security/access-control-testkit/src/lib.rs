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

//! A policy double that suspends only the chosen call. Tests can mutate the
//! target while the caller is awaiting authorization without using sleeps.

use async_trait::async_trait;
use novarocks_access_control::*;
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use tokio::sync::oneshot;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Call {
    System(SystemAction),
    Catalog(String, CatalogAction),
    Owners(Names),
    Catalogs(Names),
    Schemas(String, Names),
    Tables(String, Tables),
    Columns(String, Columns),
}

type Decision = dyn Fn(&AccessSubject, &Call) -> AccessResult + Send + Sync;

#[derive(Default)]
pub struct TestPolicy {
    calls: Mutex<Vec<(AccessSubject, Call)>>,
    decision: Mutex<Option<Arc<Decision>>>,
    pending: Mutex<Vec<Pending>>,
    hidden_owners: Mutex<Names>,
    hidden_catalogs: Mutex<Names>,
    hidden_schemas: Mutex<BTreeMap<String, Names>>,
    hidden_tables: Mutex<BTreeMap<String, Tables>>,
    hidden_columns: Mutex<BTreeMap<String, Columns>>,
}

struct Pending {
    call: Call,
    entered: oneshot::Sender<()>,
    release: oneshot::Receiver<AccessResult>,
}

impl TestPolicy {
    pub fn hide_query_owner(&self, user: &str) {
        self.hidden_owners.lock().unwrap().insert(user.to_owned());
    }

    pub fn hide_catalog(&self, catalog: &str) {
        self.hidden_catalogs
            .lock()
            .unwrap()
            .insert(catalog.to_owned());
    }
    pub fn hide_schema(&self, catalog: &str, schema: &str) {
        self.hidden_schemas
            .lock()
            .unwrap()
            .entry(catalog.into())
            .or_default()
            .insert(schema.to_owned());
    }
    pub fn hide_table(&self, catalog: &str, table: TableName) {
        self.hidden_tables
            .lock()
            .unwrap()
            .entry(catalog.into())
            .or_default()
            .insert(table);
    }
    pub fn hide_column(&self, catalog: &str, table: TableName, column: &str) {
        self.hidden_columns
            .lock()
            .unwrap()
            .entry(catalog.into())
            .or_default()
            .entry(table)
            .or_default()
            .insert(column.to_owned());
    }
    pub fn calls(&self) -> Vec<(AccessSubject, Call)> {
        self.calls.lock().unwrap().clone()
    }
    pub fn decide(
        &self,
        decision: impl Fn(&AccessSubject, &Call) -> AccessResult + Send + Sync + 'static,
    ) {
        *self.decision.lock().unwrap() = Some(Arc::new(decision));
    }
    pub fn suspend(&self, call: Call) -> (oneshot::Receiver<()>, oneshot::Sender<AccessResult>) {
        let (entered, rx) = oneshot::channel();
        let (tx, release) = oneshot::channel();
        self.pending.lock().unwrap().push(Pending {
            call,
            entered,
            release,
        });
        (rx, tx)
    }
    async fn record(&self, subject: &AccessSubject, call: Call) -> AccessResult {
        self.calls
            .lock()
            .unwrap()
            .push((subject.clone(), call.clone()));
        let matched = {
            let mut queue = self.pending.lock().unwrap();
            queue
                .iter()
                .position(|p| p.call == call)
                .map(|i| queue.remove(i))
        };
        if let Some(pending) = matched {
            pending.entered.send(()).expect("expected policy observer");
            return pending
                .release
                .await
                .expect("expected authorization decision");
        }
        let decision = self.decision.lock().unwrap().clone();
        decision.map_or(Ok(()), |decide| decide(subject, &call))
    }
}

#[async_trait]
impl SystemAccessControl for TestPolicy {
    async fn check_system(&self, s: &AccessSubject, action: &SystemAction) -> AccessResult {
        self.record(s, Call::System(action.clone())).await?;
        if let SystemAction::ViewQueryOwnedBy(owner) = action
            && self.hidden_owners.lock().unwrap().contains(owner)
        {
            return Err(AccessError::Denied("hidden query owner".into()));
        }
        Ok(())
    }
    async fn filter_view_query_owned_by(
        &self,
        s: &AccessSubject,
        mut owners: Names,
    ) -> AccessResult<Names> {
        self.record(s, Call::Owners(owners.clone())).await?;
        let hidden = self.hidden_owners.lock().unwrap();
        owners.retain(|owner| !hidden.contains(owner));
        Ok(owners)
    }
    async fn filter_catalogs(&self, s: &AccessSubject, mut catalogs: Names) -> AccessResult<Names> {
        self.record(s, Call::Catalogs(catalogs.clone())).await?;
        let hidden = self.hidden_catalogs.lock().unwrap();
        catalogs.retain(|name| !hidden.contains(name));
        Ok(catalogs)
    }
}

#[async_trait]
impl ConnectorAccessControl for TestPolicy {
    async fn check_catalog(
        &self,
        s: &AccessSubject,
        catalog: &str,
        action: &CatalogAction,
    ) -> AccessResult {
        self.record(s, Call::Catalog(catalog.into(), action.clone()))
            .await
    }
    async fn filter_schemas(
        &self,
        s: &AccessSubject,
        catalog: &str,
        mut schemas: Names,
    ) -> AccessResult<Names> {
        self.record(s, Call::Schemas(catalog.into(), schemas.clone()))
            .await?;
        if let Some(hidden) = self.hidden_schemas.lock().unwrap().get(catalog) {
            schemas.retain(|name| !hidden.contains(name));
        }
        Ok(schemas)
    }
    async fn filter_tables(
        &self,
        s: &AccessSubject,
        catalog: &str,
        mut tables: Tables,
    ) -> AccessResult<Tables> {
        self.record(s, Call::Tables(catalog.into(), tables.clone()))
            .await?;
        if let Some(hidden) = self.hidden_tables.lock().unwrap().get(catalog) {
            tables.retain(|name| !hidden.contains(name));
        }
        Ok(tables)
    }
    async fn filter_columns(
        &self,
        s: &AccessSubject,
        catalog: &str,
        mut columns: Columns,
    ) -> AccessResult<Columns> {
        self.record(s, Call::Columns(catalog.into(), columns.clone()))
            .await?;
        if let Some(hidden) = self.hidden_columns.lock().unwrap().get(catalog) {
            for (table, names) in &mut columns {
                if let Some(excluded) = hidden.get(table) {
                    names.retain(|name| !excluded.contains(name));
                }
            }
        }
        Ok(columns)
    }
}

#[derive(Default)]
pub struct TestUserGroups {
    pub calls: Mutex<Vec<String>>,
    pub groups: Mutex<BTreeMap<String, AccessResult<Vec<String>>>>,
    pub pending: Mutex<Option<oneshot::Sender<()>>>,
}

#[async_trait]
impl UserGroups for TestUserGroups {
    async fn subject(&self, user: &str) -> AccessResult<AccessSubject> {
        self.calls.lock().unwrap().push(user.into());
        let pending = self.pending.lock().unwrap().take();
        if let Some(started) = pending {
            let _ = started.send(());
            std::future::pending::<()>().await;
        }
        let groups = self
            .groups
            .lock()
            .unwrap()
            .get(user)
            .cloned()
            .unwrap_or_else(|| Ok(vec![]))?;
        Ok(AccessSubject::new(user, groups).unwrap())
    }
}
