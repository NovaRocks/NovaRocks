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

//! Authorization I/O is local to the deployment role. There is no client or
//! rule fetch during configuration preview. The supervisor retains file work
//! through shutdown, even when a waiting request or initial load is cancelled.

use crate::deployment_config::{PreparedCatalogDeployment, PreparedRoleCatalog};
use crate::launch::RoleConfig;
use anyhow::{Context, Result};
use novarocks_access_control::{CatalogHandle, ConnectorAccessControl, SystemAccessControl};
use novarocks_access_control_rules::{AccessControlManager, RuleReader, RuleSource};
use novarocks_http_security::files::FileTasks;
use std::{collections::BTreeMap, sync::Arc, time::Duration};
use tokio::sync::OnceCell;

pub(crate) type CatalogPolicies = BTreeMap<CatalogHandle, Arc<dyn ConnectorAccessControl>>;

pub(crate) struct CoordinatorPolicies {
    pub systems: Vec<Arc<dyn SystemAccessControl>>,
    pub catalogs: CatalogPolicies,
}

struct RoleReader {
    role: &'static str,
    files: FileTasks,
    client: OnceCell<reqwest::Client>,
}

impl RoleReader {
    fn new(role: &'static str) -> Self {
        Self {
            role,
            files: FileTasks::default(),
            client: OnceCell::new(),
        }
    }

    async fn client(&self) -> Result<&reqwest::Client, String> {
        self.client
            .get_or_try_init(|| async {
                self.files
                    .run(|| {
                        let tls = novarocks_http_security::outbound::client_tls(None)
                            .map_err(str::to_owned)?;
                        reqwest::Client::builder()
                            .use_preconfigured_tls(tls)
                            .no_gzip()
                            .no_deflate()
                            .no_proxy()
                            .connect_timeout(Duration::from_secs(5))
                            .timeout(Duration::from_secs(10))
                            .build()
                            .map_err(|_| "Cannot initialize authorization HTTP client".to_owned())
                    })
                    .await
                    .map_err(|_| "Authorization file service unavailable".to_owned())?
            })
            .await
    }
}

#[async_trait::async_trait]
impl RuleReader for RoleReader {
    fn role(&self) -> &'static str {
        self.role
    }

    async fn read(&self, source: &RuleSource) -> Result<Vec<u8>, String> {
        match source {
            RuleSource::File(path) => {
                let path = path.clone();
                self.files
                    .run(move || std::fs::read(path))
                    .await
                    .map_err(|_| "Authorization file service unavailable".to_owned())?
                    .map_err(|error| format!("Cannot read authorization file: {}", error.kind()))
            }
            RuleSource::Http(url) => {
                let response =
                    self.client()
                        .await?
                        .get(url.clone())
                        .send()
                        .await
                        .map_err(|error| {
                            if error.is_timeout() {
                                "Authorization request timed out".to_owned()
                            } else {
                                "Authorization request failed".to_owned()
                            }
                        })?;
                if response.status() != reqwest::StatusCode::OK {
                    return Err(format!(
                        "Authorization service returned HTTP {}",
                        response.status().as_u16()
                    ));
                }
                response
                    .bytes()
                    .await
                    .map(|bytes| bytes.to_vec())
                    .map_err(|_| "Cannot read authorization response".into())
            }
        }
    }
}

#[derive(Default)]
pub(crate) struct RuleServices(Vec<Arc<RoleReader>>);

impl RuleServices {
    async fn systems(
        &mut self,
        role: &RoleConfig,
    ) -> Result<(Arc<RoleReader>, Vec<Arc<dyn SystemAccessControl>>)> {
        let reader = Arc::new(RoleReader::new(crate::launch::role_name(role.role)));
        self.0.push(reader.clone());
        let mut policies = Vec::new();
        for policy in &role.http.access_control {
            policies.push(
                policy
                    .load(reader.clone())
                    .await
                    .map_err(anyhow::Error::msg)
                    .with_context(|| format!("Load {:?} system access control", role.role))?,
            );
        }
        Ok((reader, policies))
    }

    pub async fn coordinator(
        &mut self,
        role: RoleConfig,
    ) -> Result<(RoleConfig, CoordinatorPolicies)> {
        let (reader, systems) = self.systems(&role).await?;
        let mut catalogs = CatalogPolicies::new();
        if let PreparedCatalogDeployment::Static(entries) =
            role.config.require_prepared_catalogs()?
        {
            for entry in entries.values() {
                let policy = match entry {
                    PreparedRoleCatalog::Iceberg(iceberg) => iceberg
                        .access_control
                        .as_ref()
                        .context("Missing coordinator Iceberg access control declaration")?,
                    PreparedRoleCatalog::Hive { configuration, .. } => configuration
                        .policy
                        .as_ref()
                        .context("Missing coordinator Hive access control declaration")?,
                    _ => continue,
                };
                let loaded = policy
                    .load(reader.clone())
                    .await
                    .map_err(anyhow::Error::msg)
                    .with_context(|| {
                        format!(
                            "Load coordinator access control for catalog {}",
                            entry.handle().catalog_name().as_str()
                        )
                    })?;
                catalogs.insert(entry.handle().clone(), loaded);
            }
        }
        Ok((role, CoordinatorPolicies { systems, catalogs }))
    }

    pub async fn worker(&mut self, mut role: RoleConfig) -> Result<RoleConfig> {
        let (_, systems) = self.systems(&role).await?;
        let manager =
            AccessControlManager::new(systems, |_| Ok(None)).map_err(anyhow::Error::msg)?;
        role.http.authentication = role
            .http
            .authentication
            .with_access_control(Arc::new(manager));
        Ok(role)
    }

    pub async fn shutdown(self) {
        for reader in self.0 {
            reader.files.shutdown().await;
        }
    }
}

#[cfg(test)]
mod tests;
