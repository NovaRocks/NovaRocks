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

//! Cross-check catalog grants against signed requests accepted by the private
//! MinIO instance. A response or reader-open marker alone cannot establish
//! which table, worker or generation supplied the signature.

use super::{
    ACCEPTANCE_WORKERS, IsolatedIcebergRestFixture, RoleCatalogFixture, ScenarioLaunchConfig,
    VENDED_BEARER_ENV, VendedRestCatalogConfig, VendedS3Credential, configure_vended_callers,
    connector_vended_catalog,
};
use crate::scenarios::oauth::rest_fixture::{RestFixture, RestOptions};
use anyhow::{Result, ensure};
use novarocks_cluster_harness::isolated_iceberg_rest::IsolatedStsS3Identity;
use novarocks_secret::SecretValue;
use std::collections::BTreeSet;
use std::time::Duration;

pub(super) struct ObservedRestFixture {
    pub authority: RestFixture,
    pub rest: IsolatedIcebergRestFixture,
}

fn credential(identity: IsolatedStsS3Identity) -> Result<VendedS3Credential> {
    VendedS3Credential::new(
        identity.access_key_id,
        SecretValue::new(identity.secret_access_key),
        SecretValue::new(identity.session_token),
    )?
    .with_not_after_unix_ms(identity.not_after_unix_ms)
}

impl ObservedRestFixture {
    pub fn start(mut rest: IsolatedIcebergRestFixture, name: &str) -> Result<Self> {
        let identities = rest.provision_vended_s3_identities()?;
        let endpoints = rest.endpoints();
        let config = VendedRestCatalogConfig {
            downstream: endpoints.rest_uri.clone(),
            scope_prefix: format!("{}/", endpoints.rest_warehouse.trim_end_matches('/')),
            initial: credential(identities.initial)?,
            rotated: credential(identities.rotated)?,
            initial_ttl: Duration::from_secs(60),
            refresh_ttl: Duration::from_secs(60),
            refresh_behavior: Default::default(),
            table_commit_response_behavior: Default::default(),
            hold_first_table_commit_response: false,
        };
        let authority = RestFixture::start_with_storage(
            config,
            name,
            ACCEPTANCE_WORKERS + 1,
            RestOptions {
                user: false,
                vended: true,
                ..RestOptions::default()
            },
            &rest,
        )?;
        Ok(Self { authority, rest })
    }

    pub fn catalog(&self, name: &str) -> Result<RoleCatalogFixture> {
        let mut endpoints = self.rest.endpoints().clone();
        endpoints.minio_endpoint = self.authority.storage().endpoint().to_owned();
        connector_vended_catalog(name, self.authority.proxy.uri(), &endpoints)
    }

    pub fn configure(&self, config: &mut ScenarioLaunchConfig) {
        configure_vended_callers(
            config,
            VENDED_BEARER_ENV,
            &self.authority.token(0),
            (1..=ACCEPTANCE_WORKERS).map(|role| self.authority.token(role)),
        );
    }

    pub fn signed_reads(&self, table: &str, role: usize) -> BTreeSet<usize> {
        let storage = self.authority.storage();
        let reads = storage
            .files()
            .into_iter()
            .filter(|file| {
                file.matched
                    && file.table.as_deref() == Some(table)
                    && file.role == Some(role)
                    && file.data
                    && file.operation == "GET"
                    && (200..300).contains(&file.status)
            })
            .filter_map(|file| file.generation)
            .collect::<BTreeSet<_>>();
        storage
            .issuances()
            .into_iter()
            .filter(|issue| {
                issue.table == table
                    && issue.role == role
                    && issue.source == "credentials"
                    && reads.contains(&issue.generation)
            })
            .map(|issue| issue.generation)
            .collect()
    }

    pub fn verify_files(&self, source: &str, target: &str, workers: usize) -> Result<()> {
        let storage = self.authority.storage();
        let files = storage.files();
        let issues = storage.issuances();
        for file in &files {
            ensure!(
                file.matched
                    && file.status != 403
                    && issues.iter().any(|issue| {
                        Some(issue.generation) == file.generation
                            && Some(issue.role) == file.role
                            && Some(issue.table.as_str()) == file.table.as_deref()
                            && Some(issue.scope) == file.scope
                            && (issue.role == 0 || issue.source == "credentials")
                    }),
                "unattributed or refused signed request: {file:?}"
            );
        }
        for table in [source, target] {
            for method in ["GET", "PUT"] {
                ensure!(
                    files.iter().any(|file| {
                        file.table.as_deref() == Some(table)
                            && file.data
                            && file.role != Some(0)
                            && file.operation == method
                            && (200..300).contains(&file.status)
                    }),
                    "missing signed worker {method} for {table}"
                );
            }
        }
        for role in 1..=workers {
            ensure!(
                !self.signed_reads(source, role).is_empty(),
                "missing signed data read on worker {role}"
            );
        }
        ensure!(
            issues
                .iter()
                .any(|i| i.table == target && i.role == 0 && i.source == "stage_table"),
            "missing staged target response"
        );
        Ok(())
    }
}
