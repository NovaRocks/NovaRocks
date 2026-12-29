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

//! Use the machine's shared object store. Only the REST process and
//! the per-scenario warehouse below the worktree belong to this test.
use super::{
    FIXTURE_DOCKER_TIMEOUT, FixtureObjectStore, IsolatedS3Identity, LocalWarehouseRestFixture,
    LoopbackS3RestStorage, PrivateRestInputs, RestStorage, WarehouseScope, unique_fixture_id,
};
use crate::resource_registration::{Registration, register};
use anyhow::{Context, Result, ensure};
use std::{env, path::Path, time::Instant};

pub struct SharedMinio {
    endpoint: String,
    base: String,
    identity: IsolatedS3Identity,
}

impl SharedMinio {
    pub fn load() -> Result<Self> {
        fn required(name: &str) -> Result<String> {
            env::var(name)
                .ok()
                .filter(|s| !s.is_empty())
                .with_context(|| format!("missing shared fixture input {name}"))
        }
        let endpoint = required("AWS_S3_ENDPOINT")?;
        let address = endpoint
            .strip_prefix("http://")
            .context("shared fixture requires an HTTP endpoint")?
            .parse::<std::net::SocketAddr>()?;
        ensure!(
            address.ip().is_loopback(),
            "shared fixture must use loopback"
        );
        let base = required("NOVAROCKS_ICEBERG_REST_MV_WAREHOUSE")?;
        let worktree = base
            .strip_prefix("s3://warehouse/fixtures/shared/worktrees/")
            .and_then(|rest| rest.strip_suffix("/rest-mv"))
            .context("expected the shared worktree MV warehouse")?;
        ensure!(
            !worktree.is_empty()
                && worktree
                    .bytes()
                    .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'-' | b'_')),
            "invalid shared worktree"
        );
        Ok(Self {
            endpoint,
            base,
            identity: IsolatedS3Identity {
                access_key_id: required("NOVA_FIXTURE_SHARED_OSS_AK")?,
                secret_access_key: required("NOVA_FIXTURE_SHARED_OSS_SK")?,
            },
        })
    }

    pub fn start(
        self,
        root: &Path,
        deadline: Instant,
        view_storage: bool,
    ) -> Result<SharedMvWarehouse> {
        let id = unique_fixture_id(root);
        let warehouse = format!("{}/system/{id}", self.base);
        let mut registration = register(root, "shared-mv-warehouse", &id, &warehouse)?;
        let rest = LocalWarehouseRestFixture::start_profile(
            root,
            if view_storage {
                "mv-shared"
            } else {
                "stock-shared"
            },
            if view_storage {
                PrivateRestInputs::LocalMv
            } else {
                PrivateRestInputs::Local
            },
            deadline,
            RestStorage::Loopback(LoopbackS3RestStorage {
                warehouse_uri: &warehouse,
                endpoint: &self.endpoint,
                access_key_id: &self.identity.access_key_id,
                secret_access_key: &self.identity.secret_access_key,
            }),
        );
        let rest = match rest {
            Ok(rest) => rest,
            Err(error) => {
                let failed = Err(anyhow::anyhow!(
                    "warehouse cleanup unconfirmed after REST launch failure"
                ));
                if let Err(receipt) = registration.settle(&failed) {
                    return Err(error.context(format!(
                        "reporting the failed launch also failed: {receipt:#}"
                    )));
                }
                return Err(error);
            }
        };
        Ok(SharedMvWarehouse {
            registration: Some(registration),
            rest,
            store: FixtureObjectStore {
                endpoint: self.endpoint,
                warehouses: WarehouseScope::Shared(warehouse),
                identity: self.identity,
                work_limit: Some(deadline),
            },
        })
    }
}

pub struct SharedMvWarehouse {
    registration: Option<Registration>,
    rest: LocalWarehouseRestFixture,
    store: FixtureObjectStore,
}

impl SharedMvWarehouse {
    pub fn uri(&self) -> &str {
        self.rest.uri()
    }
    pub fn warehouse(&self) -> &str {
        self.rest.warehouse_uri()
    }
    pub fn endpoint(&self) -> &str {
        &self.store.endpoint
    }
    pub fn identity(&self) -> &IsolatedS3Identity {
        &self.store.identity
    }
    pub fn store(&self) -> FixtureObjectStore {
        self.store.clone()
    }

    pub fn shutdown(&mut self) -> Result<()> {
        let Some(mut registration) = self.registration.take() else {
            return Ok(());
        };
        let result = self.cleanup();
        match (registration.settle(&result), result) {
            (Ok(()), result) => result,
            (Err(receipt), Ok(())) => Err(receipt),
            (Err(receipt), Err(error)) => Err(error.context(format!(
                "reporting warehouse cleanup also failed: {receipt:#}"
            ))),
        }
    }

    fn cleanup(&mut self) -> Result<()> {
        self.rest.shutdown()?;
        self.store.work_limit = Some(Instant::now() + FIXTURE_DOCKER_TIMEOUT);
        for location in self.store.table_files(self.warehouse())? {
            self.store
                .request_exact_object(reqwest::Method::DELETE, &location, Vec::new())?;
        }
        ensure!(
            self.store.table_files(self.warehouse())?.is_empty(),
            "shared MV warehouse still contains objects"
        );
        Ok(())
    }
}

impl Drop for SharedMvWarehouse {
    fn drop(&mut self) {
        if let Err(error) = self.shutdown() {
            eprintln!("shared MV warehouse cleanup failed: {error:#}");
        }
    }
}
