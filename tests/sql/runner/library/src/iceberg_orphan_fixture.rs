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

//! Runner-owned real orphan fixture for REST Catalog cases.
//!
//! The fixture intentionally does not accept a location from SQL. It resolves
//! the table through REST Catalog, then writes a deterministic unreferenced
//! object in the selected store. This keeps object-store credentials out of server
//! state and makes the post-cleanup assertion test the same physical object.

use std::env;
use std::sync::Arc;
use std::time::Instant;

use anyhow::{Context, Result, bail, ensure};

use crate::config::FixtureStorageKind;
use novarocks_cluster_harness::isolated_iceberg_rest::oss::OssFixtureObject;
use novarocks_fs::{FileCancellation, FileErrorKind, FileIdentity, FsAccessHandle};

use crate::fixture_object_store::{FixtureObjectStore, canonical_fixture_s3};
use crate::namespace_guard::NamespaceGuard;

enum Object {
    Oss(OssFixtureObject),
    Minio {
        access: FsAccessHandle,
        _storage: Arc<FixtureObjectStore>,
    },
}

pub(crate) struct OrphanFixture {
    object: Object,
    location: String,
}

pub(crate) fn install(
    target: &str,
    storage_kind: FixtureStorageKind,
    guard: &NamespaceGuard,
    deadline: Instant,
) -> Result<OrphanFixture> {
    let parts = target.trim().split('.').collect::<Vec<_>>();
    let (catalog, namespace, table_name) = match parts.as_slice() {
        [namespace, table] => (None, *namespace, *table),
        [catalog, namespace, table] => (Some(*catalog), *namespace, *table),
        _ => bail!("@iceberg_orphan_fixture requires [catalog.]namespace.table"),
    };
    ensure!(
        parts.iter().all(|value| !value.is_empty()
            && value
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')),
        "@iceberg_orphan_fixture requires plain catalog, namespace and table names"
    );
    let rest_uri = required_env("NOVAROCKS_ICEBERG_REST_URI")?;
    let url = guard.orphan_fixture_table_url(catalog, namespace, table_name, &rest_uri)?;
    let remaining = deadline.saturating_duration_since(Instant::now());
    ensure!(
        !remaining.is_zero(),
        "original orphan fixture deadline expired"
    );
    let response: serde_json::Value = reqwest::blocking::Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .context("build REST Catalog fixture client")?
        .get(url)
        .timeout(remaining)
        .send()
        .context("read REST Catalog table for orphan fixture")?
        .error_for_status()
        .context("REST Catalog table lookup status")?
        .json()
        .context("decode REST Catalog table response")?;
    let location = response
        .pointer("/metadata/location")
        .and_then(serde_json::Value::as_str)
        .ok_or_else(|| anyhow::anyhow!("REST Catalog table response has no metadata.location"))?;
    let location = scoped_table_location(
        &required_env("NOVAROCKS_ICEBERG_REST_WAREHOUSE")?,
        namespace,
        location,
    )?;
    let (bucket, prefix) = parse_s3_location(&location)?;
    let path = format!(
        "{}/data/novarocks-orphan-fixture-{}-{}.bin",
        prefix.trim_end_matches('/'),
        namespace,
        table_name
    );
    let location = format!("s3://{bucket}/{path}");
    const CONTENT: &str = "novarocks orphan fixture\n";
    if storage_kind == FixtureStorageKind::NodeLocal {
        let object = OssFixtureObject::put(&location, CONTENT.as_bytes(), deadline)?;
        return Ok(OrphanFixture {
            object: Object::Oss(object),
            location,
        });
    }
    let endpoint = required_env("AWS_S3_ENDPOINT")?;
    let access_key = required_env("AWS_S3_ACCESS_KEY_ID")?;
    let secret_key = required_env("AWS_S3_SECRET_ACCESS_KEY")?;
    let storage = Arc::new(
        FixtureObjectStore::new(endpoint, access_key, secret_key)
            .context("create MinIO FS fixture storage")?,
    );
    let access = runtime()?
        .block_on(async {
            let cancellation = FileCancellation::new().with_deadline(Some(deadline));
            let access = storage.resolve(&location, &cancellation).await?;
            storage
                .overwrite(&access, &location, CONTENT, &cancellation)
                .await?;
            Ok::<_, anyhow::Error>(access)
        })
        .with_context(|| format!("write MinIO orphan fixture {path}"))?;
    Ok(OrphanFixture {
        object: Object::Minio {
            access,
            _storage: storage,
        },
        location,
    })
}

impl OrphanFixture {
    pub(crate) fn location(&self) -> &str {
        &self.location
    }

    pub(crate) fn assert_absent(&self) -> Result<()> {
        let access = match &self.object {
            Object::Oss(object) => {
                ensure!(
                    !object.exists()?,
                    "orphan fixture object remains at {}",
                    self.location
                );
                return Ok(());
            }
            Object::Minio { access, .. } => access,
        };
        let file =
            access.bind_location(&self.location, FileIdentity::new(&self.location, 0, None))?;
        let cancellation = FileCancellation::new();
        match runtime()?.block_on(file.stat(&cancellation)) {
            Ok(_) => bail!("orphan fixture object remains at {}", self.location),
            Err(error) if error.kind() == FileErrorKind::NotFound => Ok(()),
            Err(error) => Err(error).with_context(|| {
                format!("stat MinIO orphan fixture after cleanup {}", self.location)
            }),
        }
    }
}

fn required_env(key: &str) -> Result<String> {
    env::var(key).with_context(|| format!("{key} is required for @iceberg_orphan_fixture"))
}

fn runtime() -> Result<tokio::runtime::Runtime> {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .context("build MinIO orphan fixture runtime")
}

fn scoped_table_location(warehouse: &str, namespace: &str, location: &str) -> Result<String> {
    let warehouse = canonical_fixture_s3(warehouse)?;
    let location = canonical_fixture_s3(location)?;
    let scope = format!("{warehouse}/{namespace}/");
    ensure!(
        location.starts_with(&scope),
        "orphan fixture table location leaves its original REST namespace"
    );
    Ok(location)
}

fn parse_s3_location(location: &str) -> Result<(&str, &str)> {
    let raw = location
        .strip_prefix("s3://")
        .ok_or_else(|| anyhow::anyhow!("REST Catalog location is not s3://: {location}"))?;
    let (bucket, prefix) = raw
        .split_once('/')
        .ok_or_else(|| anyhow::anyhow!("REST Catalog location has no table prefix: {location}"))?;
    if bucket.is_empty() || prefix.is_empty() {
        bail!("REST Catalog location is invalid: {location}");
    }
    Ok((bucket, prefix))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn orphan_fixture_location_must_be_inside_the_original_namespace() {
        let warehouse = "s3://novarocks/scratch/rest/";
        let valid = "s3://novarocks/scratch/rest/case/table";
        assert_eq!(
            scoped_table_location(warehouse, "case", valid).unwrap(),
            valid
        );
        for invalid in [
            "s3://novarocks/scratch/rest/case-other/table",
            "s3://novarocks/scratch/rest/case/../other/table",
            "s3://novarocks/scratch/rest-other/case/table",
            "s3://unowned/scratch/rest/case/table",
        ] {
            assert!(
                scoped_table_location(warehouse, "case", invalid).is_err(),
                "{invalid}"
            );
        }
    }
}
