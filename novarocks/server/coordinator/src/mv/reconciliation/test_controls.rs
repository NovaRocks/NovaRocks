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

//! Launch-scoped barriers and ordered observations for the original FE task.

use novarocks_catalog::MaterializationObserver;
use novarocks_connector_api::connector::{ConnectorMaterializationError, MaterializationContext};
use novarocks_connector_types::{CatalogHandle, ConnectorInstanceId as Catalog};
use novarocks_dev_controls::scope::{ActionClaim, GrantHandle, ProcessBinding};
use novarocks_mv::rewrite_index::RewriteIndex;
use serde_json::{Value, json};
use std::{
    collections::HashSet,
    path::PathBuf,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct Grant {
    action: String,
    token: String,
    directory: Option<PathBuf>,
    catalog: Option<String>,
    round: Option<u64>,
    catalogs: Option<Vec<String>>,
}

#[derive(Debug, PartialEq, Eq, Hash, Clone)]
pub(crate) enum Stage {
    First,
    Install(Catalog),
    Merge(u64),
}

struct Barrier {
    grant: GrantHandle,
    directory: PathBuf,
    token: String,
    stage: Stage,
}

struct Observation {
    grant: GrantHandle,
    token: String,
    targets: Vec<Catalog>,
    claim: Mutex<Option<ActionClaim>>,
}

pub(crate) struct Controls {
    process: ProcessBinding,
    barriers: Vec<Barrier>,
    observation: Option<Observation>,
    round: AtomicU64,
}

fn catalog(name: String) -> Result<Catalog, String> {
    Catalog::parse(&name).map_err(|_| "invalid MV index catalog".into())
}

impl Controls {
    pub(crate) fn parse(
        process: ProcessBinding,
        grants: Vec<GrantHandle>,
    ) -> Result<Option<Arc<Self>>, String> {
        if grants.is_empty() {
            return Ok(None);
        }
        let mut tokens = HashSet::new();
        let mut barriers = Vec::new();
        let mut observation = None;
        for grant in grants {
            let Grant {
                action,
                token,
                directory,
                catalog: name,
                round,
                catalogs,
            } = serde_json::from_value(grant.parameters().clone())
                .map_err(|e| format!("invalid MV index action: {e}"))?;
            if token.is_empty()
                || !token
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
                || !tokens.insert(token.clone())
            {
                return Err("MV index requires a unique file-safe token".into());
            }
            let (stage, directory) = match (action.as_str(), directory, name, round, catalogs) {
                ("index-first", Some(d), None, None, None) => (Stage::First, d),
                ("index-install", Some(d), Some(name), None, None) => {
                    (Stage::Install(catalog(name)?), d)
                }
                ("index-merge", Some(d), None, Some(n), None) if n > 0 => (Stage::Merge(n), d),
                ("index-observe", None, None, None, Some(names))
                    if observation.is_none() && !names.is_empty() =>
                {
                    let targets = names
                        .into_iter()
                        .map(catalog)
                        .collect::<Result<Vec<_>, _>>()?;
                    if targets.iter().collect::<HashSet<_>>().len() != targets.len() {
                        return Err("duplicate MV index observation target".into());
                    }
                    observation = Some(Observation {
                        grant,
                        token,
                        targets,
                        claim: Mutex::new(None),
                    });
                    continue;
                }
                _ => return Err("invalid or duplicate MV index action".into()),
            };
            if !directory.is_absolute() || barriers.iter().any(|b: &Barrier| b.stage == stage) {
                return Err("invalid or duplicate MV index barrier".into());
            }
            barriers.push(Barrier {
                grant,
                directory,
                stage,
                token,
            });
        }
        Ok(Some(Arc::new(Self {
            process,
            observation,
            barriers,
            round: AtomicU64::new(0),
        })))
    }

    fn emit(&self, grant: &GrantHandle, token: &str, event: &str, detail: Value) {
        let scope = grant.cancellation();
        let payload = json!({"event":event,"token":token,"launch":scope.launch_id(),"session":scope.session_id(),"process":self.process.process_id(),
            "round":self.round.load(Ordering::Acquire),"detail":detail});
        eprintln!(
            "{} {payload}",
            novarocks_observation_markers::MV_INDEX_EVENT
        );
    }

    pub(crate) fn observes(&self, name: &Catalog) -> bool {
        self.observation
            .as_ref()
            .is_some_and(|o| o.targets.contains(name) && o.grant.cancellation().is_active())
    }

    pub(crate) fn event(&self, event: &str, detail: Value) {
        let Some(o) = &self.observation else { return };
        if !o.grant.cancellation().is_active() {
            return;
        }
        let mut current = o.claim.lock().expect("MV test observation");
        if current.is_none() {
            let Ok(mut claim) = o.grant.claim_once(self.process) else {
                return;
            };
            if claim.record_hit().is_err() {
                return;
            }
            *current = Some(claim);
        }
        self.emit(&o.grant, &o.token, event, detail);
    }

    pub(crate) fn entries(&self, index: &RewriteIndex) -> Vec<Value> {
        let mut values = Vec::new();
        if let Some(o) = &self.observation
            && o.grant.cancellation().is_active()
        {
            for catalog in &o.targets {
                for hit in index.observed_entries(catalog) {
                    let entry = &hit.candidate;
                    values.push(json!({"catalog":catalog.as_str(),"namespace":entry.public_name.namespace.as_ref(),
                        "view":entry.public_name.view.as_ref(),"uuid":uuid::Uuid::from_bytes(entry.view_uuid),
                        "runtime":uuid::Uuid::from_bytes(hit.runtime.to_bytes())}));
                }
            }
        }
        values
    }

    pub(crate) fn start(&self) {
        self.round.fetch_add(1, Ordering::AcqRel);
    }

    pub(crate) async fn merge(&self) -> Result<(), String> {
        self.wait(Stage::Merge(self.round.load(Ordering::Acquire)), None)
            .await
    }

    pub(crate) async fn wait(
        &self,
        stage: Stage,
        context: Option<&MaterializationContext>,
    ) -> Result<(), String> {
        let Some(b) = self.barriers.iter().find(|b| b.stage == stage) else {
            return Ok(());
        };
        let mut claim = b
            .grant
            .claim_once(self.process)
            .map_err(|e| e.to_string())?;
        let cancellation = claim.cancellation();
        let hit = b.directory.join(format!("{}.hit", b.token));
        let release = b.directory.join(format!("{}.release", b.token));
        claim.record_hit().map_err(|e| e.to_string())?;
        self.emit(
            &b.grant,
            &b.token,
            "hold",
            json!({"stage":format!("{stage:?}")}),
        );
        std::fs::File::create_new(hit).map_err(|e| format!("create MV index hit: {e}"))?;
        loop {
            if !cancellation.is_active() || context.is_some_and(|c| c.check_active().is_err()) {
                return Err("MV index barrier cancelled".into());
            }
            match std::fs::read_to_string(&release) {
                Ok(actual) if actual == b.token => {
                    self.emit(
                        &b.grant,
                        &b.token,
                        "released",
                        json!({"stage":format!("{stage:?}")}),
                    );
                    return Ok(());
                }
                Ok(_) => return Err("wrong MV index release token".into()),
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(e) => return Err(format!("MV index release failed: {e}")),
            }
            tokio::select! {
                _=cancellation.cancelled()=>return Err("MV index session closed".into()),
                _=tokio::time::sleep(Duration::from_millis(10))=>{}
            }
        }
    }
}

impl MaterializationObserver for Controls {
    fn before<'a>(
        &'a self,
        key: &'a CatalogHandle,
        attempt: u64,
        context: &'a MaterializationContext,
    ) -> std::pin::Pin<
        Box<dyn Future<Output = Result<(), ConnectorMaterializationError>> + Send + 'a>,
    > {
        Box::pin(async move {
            if self.observes(key.catalog_name()) {
                self.event(
                    "install",
                    json!({"catalog":key.catalog_name().as_str(),"attempt":attempt}),
                );
            }
            if attempt == 0 {
                self.wait(Stage::Install(key.catalog_name().clone()), Some(context))
                    .await
                    .map_err(|_| ConnectorMaterializationError::cancelled())?;
            }
            Ok(())
        })
    }

    fn admitted(&self, key: &CatalogHandle, attempt: u64) {
        if self.observes(key.catalog_name()) {
            self.event(
                "admitted",
                json!({"catalog":key.catalog_name().as_str(),"attempt":attempt}),
            );
        }
    }
}

#[cfg(all(test, unix))]
mod tests;
