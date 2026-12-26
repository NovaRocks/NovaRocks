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

//! Local and HTTP transports belong to the role. Each role-local FILE instance
//! selects a snapshot once per method, including every batch filter.
use super::rules::Rules;
use super::*;
use futures::{
    FutureExt,
    future::{BoxFuture, Shared, WeakShared},
};
use std::{
    path::PathBuf,
    sync::{Arc, Mutex, MutexGuard},
    time::Duration,
};
use tokio::time::Instant;

#[derive(Clone)]
pub enum RuleSource {
    File(PathBuf),
    Http(url::Url),
}

#[async_trait]
pub trait RuleReader: Send + Sync {
    fn role(&self) -> &'static str;

    /// Return the complete local file or final HTTP 200 response. Errors must
    /// contain no request credentials or rule contents.
    async fn read(&self, source: &RuleSource) -> Result<Vec<u8>, String>;
}

#[derive(Clone)]
pub struct FileConfig {
    source: RuleSource,
    pointer: String,
    refresh: Option<Duration>,
}

#[derive(Debug)]
pub struct FileConfigError {
    pub key: &'static str,
    pub reason: &'static str,
}

impl FileConfig {
    pub fn resolve_local_path(&mut self, resolve: impl FnOnce(&str) -> PathBuf) {
        if let RuleSource::File(path) = &mut self.source {
            *path = resolve(path.to_str().expect("UTF-8 deployment property"));
        }
    }
    pub fn new(
        path: &str,
        pointer: Option<&str>,
        refresh: Option<&str>,
    ) -> Result<Self, FileConfigError> {
        let path_error = |reason| FileConfigError {
            key: "security.config-file",
            reason,
        };
        let refresh_error = |reason| FileConfigError {
            key: "security.refresh-period",
            reason,
        };
        if path.is_empty() {
            return Err(path_error("Missing security.config-file"));
        }
        let source = if path.starts_with("http://") || path.starts_with("https://") {
            RuleSource::Http(
                url::Url::parse(path)
                    .map_err(|_| path_error("Invalid security.config-file URL"))?,
            )
        } else {
            RuleSource::File(PathBuf::from(path))
        };
        let pointer = pointer.unwrap_or_default();
        if !(pointer.is_empty() || pointer.starts_with('/'))
            || pointer
                .split('~')
                .skip(1)
                .any(|s| !s.starts_with(['0', '1']))
        {
            return Err(FileConfigError {
                key: "security.json-pointer",
                reason: "Invalid security.json-pointer",
            });
        }
        let refresh = refresh
            .map(|text| {
                let value = novarocks_config_value::parse_duration(text)
                    .map_err(|_| refresh_error("Invalid security.refresh-period"))?;
                // Airlift validates the unrounded duration before scheduling it.
                let factor = match value.unit() {
                    "ns" => 0.000_001,
                    "us" => 0.001,
                    "ms" => 1.0,
                    "s" => 1_000.0,
                    "m" => 60_000.0,
                    "h" => 3_600_000.0,
                    "d" => 86_400_000.0,
                    _ => unreachable!("frozen duration parser units"),
                };
                if value.value() * factor < 1.0 {
                    return Err(refresh_error(
                        "security.refresh-period must be at least 1ms",
                    ));
                }
                Ok(Duration::from_millis(value.round_millis().map_err(
                    |_| refresh_error("Invalid security.refresh-period"),
                )?))
            })
            .transpose()?;
        Ok(Self {
            source,
            pointer: pointer.into(),
            refresh,
        })
    }
}

#[derive(Clone)]
pub enum SystemPolicy {
    Default,
    AllowAll,
    ReadOnly,
    File(FileConfig),
}

#[derive(Clone)]
pub enum ConnectorPolicy {
    AllowAll,
    ReadOnly,
    File(FileConfig),
}

impl SystemPolicy {
    pub async fn load(
        &self,
        reader: Arc<dyn RuleReader>,
    ) -> Result<Arc<dyn SystemAccessControl>, String> {
        Ok(match self {
            Self::Default => Arc::new(DefaultSystemAccessControl),
            Self::AllowAll => Arc::new(AllowAll),
            Self::ReadOnly => Arc::new(ReadOnly { system: true }),
            Self::File(config) => Arc::new(FilePolicy::load(config, reader, true).await?),
        })
    }
}

impl ConnectorPolicy {
    pub async fn load(
        &self,
        reader: Arc<dyn RuleReader>,
    ) -> Result<Arc<dyn ConnectorAccessControl>, String> {
        Ok(match self {
            Self::AllowAll => Arc::new(AllowAll),
            Self::ReadOnly => Arc::new(ReadOnly { system: false }),
            Self::File(config) => Arc::new(FilePolicy::load(config, reader, false).await?),
        })
    }
}

type Refresh = BoxFuture<'static, AccessResult<Arc<Rules>>>;

struct Snapshot {
    rules: Arc<Rules>,
    loaded: Instant,
    pending: Option<WeakShared<Refresh>>,
}

struct FilePolicy {
    config: FileConfig,
    reader: Arc<dyn RuleReader>,
    system: bool,
    state: Arc<Mutex<Snapshot>>,
}

impl FilePolicy {
    async fn load(
        config: &FileConfig,
        reader: Arc<dyn RuleReader>,
        system: bool,
    ) -> Result<Self, String> {
        let rules = Self::read(config, reader.as_ref(), system).await?;
        Ok(Self {
            config: config.clone(),
            reader,
            system,
            state: Arc::new(Mutex::new(Snapshot {
                rules,
                loaded: Instant::now(),
                pending: None,
            })),
        })
    }
    async fn read(
        config: &FileConfig,
        reader: &dyn RuleReader,
        system: bool,
    ) -> Result<Arc<Rules>, String> {
        let bytes = reader.read(&config.source).await?;
        let document: serde_json::Value =
            serde_json::from_slice(&bytes).map_err(|_| "Invalid authorization JSON")?;
        let rules = document
            .pointer(&config.pointer)
            .ok_or("Missing authorization JSON pointer target")?;
        super::parse::parse(rules, system)
            .map(Arc::new)
            .map_err(String::from)
    }
    async fn current(&self) -> AccessResult<Arc<Rules>> {
        let pending = {
            let mut state = lock(&self.state)?;
            if self
                .config
                .refresh
                .is_none_or(|period| state.loaded.elapsed() < period)
            {
                return Ok(state.rules.clone());
            }
            // The shared future owns the read, not its first waiter. Dropping
            // one waiter leaves the same read active for the remaining callers.
            if let Some(pending) = state.pending.as_ref().and_then(WeakShared::upgrade) {
                pending
            } else {
                let pending = self.refresh();
                state.pending = pending.downgrade();
                pending
            }
        };
        pending.await
    }

    fn refresh(&self) -> Shared<Refresh> {
        let config = self.config.clone();
        let reader = self.reader.clone();
        let system = self.system;
        let state = self.state.clone();
        async move {
            let result = Self::read(&config, reader.as_ref(), system)
                .await
                .map_err(|error| {
                    let scope = if system { "system" } else { "catalog" };
                    let source = match &config.source {
                        RuleSource::File(_) => "file",
                        RuleSource::Http(_) => "http",
                    };
                    tracing::warn!(
                        role = reader.role(),
                        scope, source, reason = %error,
                        "Access control refresh failed"
                    );
                    AccessError::SourceUnavailable(error)
                });
            let mut state = lock(&state)?;
            state.pending = None;
            if let Ok(rules) = &result {
                state.rules = rules.clone();
                state.loaded = Instant::now();
            }
            result
        }
        .boxed()
        .shared()
    }
}

fn lock(state: &Mutex<Snapshot>) -> AccessResult<MutexGuard<'_, Snapshot>> {
    state
        .lock()
        .map_err(|_| AccessError::SourceUnavailable("Authorization state unavailable".into()))
}

#[async_trait]
impl SystemAccessControl for FilePolicy {
    async fn check_system(&self, subject: &AccessSubject, action: &SystemAction) -> AccessResult {
        self.current().await?.check_system(subject, action)
    }
    async fn filter_catalogs(
        &self,
        subject: &AccessSubject,
        catalogs: Names,
    ) -> AccessResult<Names> {
        let rules = self.current().await?;
        let mut visible = std::collections::BTreeSet::new();
        for catalog in catalogs {
            if rules.visible_catalog(subject, &catalog)? {
                visible.insert(catalog);
            }
        }
        Ok(visible)
    }
    async fn filter_view_query_owned_by(
        &self,
        subject: &AccessSubject,
        mut owners: Names,
    ) -> AccessResult<Names> {
        let rules = self.current().await?;
        owners.retain(|owner| rules.view_query(subject, owner));
        Ok(owners)
    }
}

#[async_trait]
impl ConnectorAccessControl for FilePolicy {
    async fn get_row_filters(
        &self,
        subject: &AccessSubject,
        catalog: &str,
        table: &TableName,
    ) -> AccessResult<Vec<PolicyExpression>> {
        let rules = self.current().await?;
        Ok(rules
            .policies(subject, catalog, table)?
            .and_then(|grants| grants.filter.clone())
            .into_iter()
            .collect())
    }

    async fn get_column_masks(
        &self,
        subject: &AccessSubject,
        catalog: &str,
        table: &TableName,
        columns: &Names,
    ) -> Result<ColumnMasks, ColumnMaskError> {
        let rules = self.current().await?;
        let Some(grants) = rules.policies(subject, catalog, table)? else {
            return Ok(ColumnMasks::new());
        };
        Ok(grants
            .masks
            .iter()
            .filter(|(name, _)| columns.contains(*name))
            .map(|(name, mask)| (name.clone(), mask.clone()))
            .collect())
    }

    async fn check_catalog(
        &self,
        subject: &AccessSubject,
        catalog: &str,
        action: &CatalogAction,
    ) -> AccessResult {
        self.current()
            .await?
            .check_catalog(subject, catalog, action)
    }
    async fn filter_schemas(
        &self,
        subject: &AccessSubject,
        catalog: &str,
        schemas: Names,
    ) -> AccessResult<Names> {
        let rules = self.current().await?;
        let mut visible = std::collections::BTreeSet::new();
        for schema in schemas {
            if rules.visible_schema(subject, catalog, &schema)? {
                visible.insert(schema);
            }
        }
        Ok(visible)
    }
    async fn filter_tables(
        &self,
        subject: &AccessSubject,
        catalog: &str,
        tables: Tables,
    ) -> AccessResult<Tables> {
        let rules = self.current().await?;
        let mut visible = std::collections::BTreeSet::new();
        for table in tables {
            if rules.visible_table(subject, catalog, &table)? {
                visible.insert(table);
            }
        }
        Ok(visible)
    }
    async fn filter_columns(
        &self,
        subject: &AccessSubject,
        catalog: &str,
        mut columns: Columns,
    ) -> AccessResult<Columns> {
        let rules = self.current().await?;
        for (table, names) in &mut columns {
            rules.filter_columns(subject, catalog, table, names)?;
        }
        Ok(columns)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicBool, Ordering};

    struct Local(AtomicBool);
    #[async_trait]
    impl RuleReader for Local {
        fn role(&self) -> &'static str {
            "coordinator"
        }
        async fn read(&self, source: &RuleSource) -> Result<Vec<u8>, String> {
            assert!(matches!(source,RuleSource::File(path) if path==std::path::Path::new("rules")));
            Ok(if self.0.swap(true, Ordering::SeqCst) {
                br#"{"tables":[]}"#.to_vec()
            } else {
                b"{}".to_vec()
            })
        }
    }

    #[tokio::test(start_paused = true)]
    async fn in_progress_batch_retains_its_rules_across_another_refresh() {
        let config = FileConfig::new("rules", None, Some("1ms")).unwrap();
        let policy = FilePolicy::load(&config, Arc::new(Local(AtomicBool::new(false))), false)
            .await
            .unwrap();
        let user = AccessSubject::new("alice", vec![]).unwrap();
        let batch = policy.current().await.unwrap();
        let table = TableName::new("sales", "orders");
        let original = Names::from(["id".into()]);
        let mut before = original.clone();
        batch
            .filter_columns(&user, "lake", &table, &mut before)
            .unwrap();
        tokio::time::advance(Duration::from_millis(1)).await;
        let next = policy
            .filter_columns(
                &user,
                "lake",
                Columns::from([(table.clone(), original.clone())]),
            )
            .await
            .unwrap();
        assert!(next[&table].is_empty());
        let mut after = original.clone();
        batch
            .filter_columns(&user, "lake", &table, &mut after)
            .unwrap();
        assert_eq!(before, original);
        assert_eq!(after, original);
    }

    fn policy(system: bool, sql: &str, masked: bool) -> Arc<FilePolicy> {
        let mut rules = crate::parse::parse(
            &serde_json::json!({
                "tables":[{"table":"orders","privileges":[]},{"privileges":["SELECT"]}]
            }),
            system,
        )
        .unwrap();
        let grants = &mut rules.tables[0].1;
        grants.filter = Some(PolicyExpression {
            sql: sql.into(),
            environment_user: None,
        });
        if masked {
            grants.masks.insert(
                "phone".into(),
                PolicyExpression {
                    sql: "NULL".into(),
                    environment_user: Some("reader".into()),
                },
            );
        }
        Arc::new(FilePolicy {
            config: FileConfig::new("rules", None, None).unwrap(),
            reader: Arc::new(Local(AtomicBool::new(false))),
            system,
            state: Arc::new(Mutex::new(Snapshot {
                rules: Arc::new(rules),
                loaded: Instant::now(),
                pending: None,
            })),
        })
    }

    #[tokio::test]
    async fn expressions_merge_connector_first_and_duplicate_masks_fail_before_column_access() {
        let user = AccessSubject::new("alice", vec![]).unwrap();
        let table = TableName::new("sales", "orders");
        let columns = Names::from(["phone".into()]);
        for duplicate in [false, true] {
            let connector = policy(false, "c", true);
            let manager = AccessControlManager::new(
                vec![policy(true, "s1", duplicate), policy(true, "s2", false)],
                move |_| Ok(Some(connector.clone())),
            )
            .unwrap();
            let filters = manager
                .get_row_filters(&user, "lake", &table)
                .await
                .unwrap();
            assert_eq!(
                filters.iter().map(|f| f.sql.as_str()).collect::<Vec<_>>(),
                ["c", "s1", "s2"]
            );
            let masks = manager
                .get_column_masks(&user, "lake", &table, &columns)
                .await;
            if duplicate {
                assert_eq!(
                    masks,
                    Err(ColumnMaskError::Duplicate {
                        column: "phone".into()
                    })
                );
            } else {
                assert_eq!(
                    masks.unwrap()["phone"].environment_user.as_deref(),
                    Some("reader")
                );
            }
            assert!(
                manager
                    .get_column_masks(&user, "lake", &table, &Names::from(["amount".into()]))
                    .await
                    .unwrap()
                    .is_empty()
            );
            let info = TableName::new("information_schema", "orders");
            assert!(
                manager
                    .get_row_filters(&user, "lake", &info)
                    .await
                    .unwrap()
                    .is_empty()
            );
            assert!(
                manager
                    .get_column_masks(&user, "lake", &info, &columns)
                    .await
                    .unwrap()
                    .is_empty()
            );
        }
    }
}
