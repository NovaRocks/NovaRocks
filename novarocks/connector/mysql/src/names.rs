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

use anyhow::{Context, Result, ensure};
use serde::Deserialize;
use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct SchemaRule {
    remote_schema: String,
    mapping: String,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct TableRule {
    remote_schema: String,
    remote_table: String,
    mapping: String,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct FileRules {
    schemas: Vec<SchemaRule>,
    tables: Vec<TableRule>,
}

#[derive(Default)]
pub(crate) struct MappingRules {
    schemas: BTreeMap<String, String>,
    tables: BTreeMap<String, BTreeMap<String, String>>,
}
impl MappingRules {
    fn load(path: &Path) -> Result<Self> {
        Self::parse(&std::fs::read(path).context("Cannot read MySQL identifier mapping file")?)
    }
    fn parse(bytes: &[u8]) -> Result<Self> {
        let rules: FileRules = serde_json::from_slice(bytes)
            .map_err(|_| anyhow::anyhow!("Invalid MySQL identifier mapping file"))?;
        let mut result = Self::default();
        fn insert(
            rules: &mut BTreeMap<String, String>,
            name: String,
            mapping: String,
        ) -> Result<()> {
            ensure!(
                !name.is_empty() && !mapping.is_empty() && mapping.to_lowercase() == mapping,
                "Invalid MySQL identifier mapping"
            );
            ensure!(
                !rules.values().any(|v| v == &mapping) && rules.insert(name, mapping).is_none(),
                "Duplicate MySQL identifier mapping"
            );
            Ok(())
        }
        for r in rules.schemas {
            insert(&mut result.schemas, r.remote_schema, r.mapping)?
        }
        for r in rules.tables {
            insert(
                result.tables.entry(r.remote_schema).or_default(),
                r.remote_table,
                r.mapping,
            )?
        }
        Ok(result)
    }
    pub fn remote(&self, schema: Option<&str>, name: &str) -> String {
        match schema {
            None => Some(&self.schemas),
            Some(s) => self.tables.get(s),
        }
        .and_then(|rules| rules.iter().find(|(_, mapped)| mapped.as_str() == name))
        .map_or_else(|| name.to_owned(), |(remote, _)| remote.clone())
    }
    pub fn public(&self, schema: Option<&str>, name: &str) -> String {
        let rules = match schema {
            None => Some(&self.schemas),
            Some(s) => self.tables.get(s),
        };
        rules
            .and_then(|rules| rules.get(name))
            .cloned()
            .unwrap_or_else(|| name.to_lowercase())
    }
}

pub struct Rules {
    path: Option<PathBuf>,
    period: Duration,
    current: Mutex<(Instant, Arc<MappingRules>)>,
}
impl Rules {
    pub(crate) fn open(path: Option<PathBuf>, period: Duration) -> Result<Self> {
        let rules = path
            .as_deref()
            .map(MappingRules::load)
            .transpose()?
            .unwrap_or_default();
        Ok(Self {
            path,
            period,
            current: Mutex::new((Instant::now(), Arc::new(rules))),
        })
    }
    pub(crate) async fn snapshot(&self) -> Result<Arc<MappingRules>> {
        let path = {
            let (when, rules) = &*self.current.lock().expect("mapping lock");
            if self.period.is_zero() || when.elapsed() < self.period {
                return Ok(rules.clone());
            }
            self.path.clone().context("Missing mapping file")?
        };
        let bytes = tokio::fs::read(path)
            .await
            .context("Cannot refresh MySQL identifier mapping file")?;
        let rules = Arc::new(MappingRules::parse(&bytes)?);
        let mut current = self.current.lock().expect("mapping lock");
        if current.0.elapsed() >= self.period {
            *current = (Instant::now(), rules);
        }
        Ok(current.1.clone())
    }
}

#[cfg(test)]
mod tests;
