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

use crate::execution_plan::Engine;
use crate::preconfigured_catalogs::CatalogPurpose;
use crate::types::{MySqlDatabase, MySqlNative, SqlCase, SqlStep};
use anyhow::{Context, Result, ensure};
use novarocks_cluster_harness::mysql::{CaseBinding, MySqlBatch, MySqlSide};
use novarocks_cluster_harness::reference_inputs::{MySqlImageRef, mysql_image};
use serde_json::{Value, json};
use std::{
    cell::RefCell,
    collections::{BTreeMap, BTreeSet},
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};

pub(crate) const SHOP: &str = "tests/sql/correctness/mysql/shop.sql";

/// Observe process signals while the runner owns a MySQL batch. The runtime
/// joins its worker before the caller restores the batch environment.
pub fn watch_signals(
    interrupted: Arc<AtomicBool>,
    abort: Arc<AtomicBool>,
) -> Result<tokio::runtime::Runtime> {
    use tokio::signal::unix::{SignalKind, signal};
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_io()
        .build()?;
    let guard = runtime.enter();
    let mut interrupt = signal(SignalKind::interrupt())?;
    let mut terminate = signal(SignalKind::terminate())?;
    drop(guard);
    runtime.spawn(async move {
        tokio::select! { _ = interrupt.recv() => (), _ = terminate.recv() => () }
        interrupted.store(true, Ordering::Relaxed);
        abort.store(true, Ordering::Relaxed);
    });
    Ok(runtime)
}

#[derive(Default)]
pub(crate) struct Inputs {
    script: Option<String>,
    images: BTreeMap<u8, (MySqlImageRef, String)>,
}

impl Inputs {
    pub fn shop(&mut self, root: &Path, bound: &mut BTreeMap<String, String>) -> Result<()> {
        if self.script.is_none() {
            self.script = Some(std::fs::read_to_string(root.join(SHOP)).context(SHOP)?);
        }
        bound.insert(
            "shop.sql".into(),
            crate::results_record::digest(self.script.as_ref().unwrap().as_bytes()),
        );
        Ok(())
    }

    pub fn inspect(
        &mut self,
        root: &Path,
        line: u8,
        offline: bool,
        bound: &mut BTreeMap<String, String>,
    ) -> Result<()> {
        if let std::collections::btree_map::Entry::Vacant(entry) = self.images.entry(line) {
            let image = mysql_image(root, line)?;
            if offline {
                return Ok(());
            }
            let id = crate::run_inputs::client(
                root,
                &["mysql", &image.alias, &image.platform],
                &BTreeMap::new(),
            )
            .with_context(|| format!("inspect {} on {}", image.alias, image.platform))?;
            entry.insert((image, id));
        }
        let (image, id) = &self.images[&line];
        bound.insert(image.name.clone(), id.clone());
        Ok(())
    }

    pub fn start(
        &self,
        root: &Path,
        line: u8,
        timeout: std::time::Duration,
        interrupted: Arc<AtomicBool>,
    ) -> Result<(MySqlBatch, Value)> {
        let (image, id) = self
            .images
            .get(&line)
            .context("missing checked MySQL image")?;
        let script = self.script.as_deref().context("missing checked shop.sql")?;
        let batch = MySqlBatch::start(
            root,
            &root.join("logs/mysql-fixtures"),
            id,
            script,
            timeout,
            interrupted,
        )?;
        let facts = json!({"kind":"mysql_start","mysql_version":line,"image":image,"image_id":id,
            "server_version":batch.server_version(),"host_address":batch.host_address(),
            "container_address":batch.container_address(),"shop_sha256":crate::results_record::digest(script.as_bytes())});
        Ok((batch, facts))
    }
}

pub(crate) struct Catalogs<'a> {
    pub network: &'a str,
    pub properties: BTreeMap<&'static str, BTreeMap<String, String>>,
}

impl<'a> Catalogs<'a> {
    pub fn new(
        batch: &'a MySqlBatch,
        purposes: &BTreeSet<CatalogPurpose>,
        side: MySqlSide,
    ) -> Self {
        let address = match side {
            MySqlSide::Trino => batch.container_address().to_owned(),
            MySqlSide::NovaRocks => batch.host_address().to_string(),
        };
        let properties = purposes
            .iter()
            .copied()
            .filter(|p| p.is_mysql())
            .map(|p| (p.name(), properties(&address, p, side)))
            .collect();
        Self {
            network: batch.network(),
            properties,
        }
    }
}

fn properties(address: &str, purpose: CatalogPurpose, side: MySqlSide) -> BTreeMap<String, String> {
    let (user, password) = if purpose == CatalogPurpose::MySqlLimited {
        side.limited_credentials()
    } else {
        side.credentials(purpose != CatalogPurpose::MySql)
    };
    let zero = if purpose == CatalogPurpose::MySqlZero {
        "&zeroDateTimeBehavior=convertToNull"
    } else {
        ""
    };
    let mut values = BTreeMap::from([
        ("connector.name".into(), "mysql".into()),
        (
            "connection-url".into(),
            format!(
                "jdbc:mysql://{address}/?sslMode=DISABLED&allowPublicKeyRetrieval=true&connectionTimeZone=UTC{zero}"
            ),
        ),
        ("connection-user".into(), user.to_owned()),
        ("connection-password".into(), password.to_owned()),
    ]);
    if purpose == CatalogPurpose::MySqlCached {
        values.insert("metadata.cache-ttl".into(), "1h".into());
        values.insert("metadata.cache-missing".into(), "true".into());
    }
    if purpose == CatalogPurpose::MySqlNames {
        values.insert("case-insensitive-name-matching".into(), "true".into());
        values.insert(
            "case-insensitive-name-matching.cache-ttl".into(),
            "0s".into(),
        );
    }
    values
}

pub(crate) struct NativeCase {
    line: u8,
    sides: BTreeMap<Engine, CaseBinding>,
    observations: RefCell<BTreeMap<(usize, Engine), Value>>,
}

impl NativeCase {
    pub fn bind(
        line: u8,
        batch: &MySqlBatch,
        engine: Engine,
        case: &SqlCase,
        peer: Option<&SqlCase>,
    ) -> Result<Self> {
        let mut sides = BTreeMap::new();
        for (engine, case) in
            std::iter::once((engine, case)).chain(peer.map(|c| (Engine::Trino, c)))
        {
            let side = match engine {
                Engine::Trino => MySqlSide::Trino,
                Engine::NovaRocks => MySqlSide::NovaRocks,
            };
            let database = case.expected_variables.get("mysql_db").map(String::as_str);
            sides.insert(engine, batch.bind(side, database)?);
        }
        let planned = omitted(
            line,
            case,
            sides.keys().copied(),
            "case stopped before native step",
        );
        Ok(Self {
            line,
            sides,
            observations: RefCell::new(planned),
        })
    }

    pub fn execute(&self, engine: Engine, step: &SqlStep) -> Result<()> {
        let binding = self
            .sides
            .get(&engine)
            .context("native step missing its engine binding")?;
        let action = step
            .meta
            .mysql_native
            .as_ref()
            .context("missing native action")?;
        let mut record = native_record(self.line, engine, step.query_number, action);
        let result = match action {
            MySqlNative::Prepare => binding.prepare(&step.sql),
            MySqlNative::Read { db, columns, rows } => binding
                .read(*db == MySqlDatabase::Shop, &step.sql)
                .and_then(|actual| {
                    record["actual"] = json!({"columns":actual.columns,"rows":actual.rows});
                    ensure!(
                        actual.columns == *columns && actual.rows == *rows,
                        "MySQL observer result differs from the inline expectation"
                    );
                    Ok(())
                }),
        };
        record["status"] = json!(if result.is_ok() { "pass" } else { "fail" });
        if let Err(error) = &result {
            record["error"] = json!(format!("{error:#}"));
            if matches!(action, MySqlNative::Prepare) {
                record["effect"] = json!("unknown");
            }
        }
        self.observations
            .borrow_mut()
            .insert((step.query_number, engine), record);
        result
    }

    pub fn execute_all(&self, step: &SqlStep) -> Result<()> {
        let mut errors = Vec::new();
        for &side in self.sides.keys() {
            if let Err(error) = self.execute(side, step) {
                errors.push(format!("{side}: {error:#}"));
            }
        }
        ensure!(errors.is_empty(), "{}", errors.join(", "));
        Ok(())
    }

    pub fn finish(self) -> Vec<Value> {
        self.observations.into_inner().into_values().collect()
    }
}

pub fn omitted(
    line: u8,
    case: &SqlCase,
    engines: impl Iterator<Item = Engine> + Clone,
    reason: &str,
) -> BTreeMap<(usize, Engine), Value> {
    let mut records = BTreeMap::new();
    for step in &case.steps {
        if let Some(action) = &step.meta.mysql_native {
            for engine in engines.clone() {
                let mut record = native_record(line, engine, step.query_number, action);
                record["status"] = json!("not_run");
                record["reason"] = json!(reason);
                records.insert((step.query_number, engine), record);
            }
        }
    }
    records
}

fn native_record(line: u8, engine: Engine, step: usize, action: &MySqlNative) -> Value {
    let mut record = json!({"mysql_version":line,"step":step,"engine":engine,"db":action.db()});
    match action {
        MySqlNative::Prepare => {
            record["op"] = json!("prepare");
            record["role"] = json!("setup");
        }
        MySqlNative::Read { columns, rows, .. } => {
            record["op"] = json!("read");
            record["role"] = json!("observer");
            record["expected"] = json!({"columns":columns,"rows":rows});
        }
    }
    record
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn address_projection_preserves_the_role_and_connector_options() {
        for side in [MySqlSide::Trino, MySqlSide::NovaRocks] {
            for purpose in [
                CatalogPurpose::MySql,
                CatalogPurpose::MySqlRo,
                CatalogPurpose::MySqlZero,
                CatalogPurpose::MySqlLimited,
                CatalogPurpose::MySqlNames,
                CatalogPurpose::MySqlCached,
            ] {
                let mut container = properties("mysql:3306", purpose, side);
                let host = properties("127.0.0.1:49171", purpose, side);
                container.insert(
                    "connection-url".into(),
                    container["connection-url"].replace("mysql:3306", "127.0.0.1:49171"),
                );
                assert_eq!(host, container);
                assert_eq!(
                    host["connection-url"].contains("zeroDateTimeBehavior=convertToNull"),
                    purpose == CatalogPurpose::MySqlZero
                );
                assert!(!host["connection-url"].contains("/shop"));
            }
        }
    }

    #[test]
    fn inline_observations_retain_engine_version_and_exact_text() {
        let action = MySqlNative::Read {
            db: MySqlDatabase::Case,
            columns: vec!["code".into()],
            rows: vec![vec!["A ".into()]],
        };
        let trino = native_record(9, Engine::Trino, 3, &action);
        let target = native_record(9, Engine::NovaRocks, 3, &action);
        assert_ne!(target["engine"], trino["engine"]);
        assert_eq!(trino["mysql_version"], 9);
        assert_eq!(trino["expected"]["rows"][0][0], "A ");
    }
}
