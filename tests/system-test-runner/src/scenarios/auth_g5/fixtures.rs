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

//! Register before creating any external resources, including on failed startup.
use super::{super::mv_uea7::ManagedMvRestFixture, deployment::Deployment};
use anyhow::{Context, Result, ensure};
use novarocks_cluster_harness::resource_registration::{Registration, register};
use std::{
    path::Path,
    time::{Duration, Instant},
};
use tempfile::TempDir;

pub(super) struct Resources {
    registration: Registration,
    directory: Option<TempDir>,
    deployment: Option<Deployment>,
}

impl Resources {
    pub fn register(root: &Path, member: &str) -> Result<Self> {
        Ok(Self {
            registration: register(
                root,
                "auth-g5",
                member,
                "Temporary role credentials, private Iceberg services and clients",
            )?,
            directory: None,
            deployment: None,
        })
    }
    pub fn start(&mut self, root: &Path, spark: bool, deadline: Instant) -> Result<&Deployment> {
        let private = self
            .directory
            .insert(tempfile::tempdir()?)
            .path()
            .canonicalize()?;
        let root = root.canonicalize()?;
        let rest = if spark {
            ManagedMvRestFixture::start_with_spark_unbound(&root, deadline)?
        } else {
            ManagedMvRestFixture::start_unbound(&root, deadline)?
        };
        let deployment = self.deployment.insert(Deployment {
            root,
            private,
            rest,
        });
        deployment.prepare(deadline)?;
        Ok(deployment)
    }
    pub fn current(&self) -> Result<&Deployment> {
        self.deployment
            .as_ref()
            .context("protected cluster was not prepared")
    }
    pub fn close(mut self, cleanup: Option<&str>) -> Result<()> {
        let mut errors = vec![];
        if let Some(mut d) = self.deployment.take() {
            if let Some(script) = cleanup
                && let Err(e) = d.invoke(
                    script,
                    &["cleanup"],
                    Instant::now() + Duration::from_secs(60),
                )
            {
                errors.push(e.to_string());
            }
            if let Err(e) = d.rest.shutdown() {
                errors.push(e.to_string());
            }
            if let Err(e) = d.invoke(
                "confidentiality.py",
                &[],
                Instant::now() + Duration::from_secs(60),
            ) {
                errors.push(e.to_string());
            }
        }
        if let Some(dir) = self.directory.take()
            && let Err(e) = dir.close()
        {
            errors.push(e.to_string());
        }
        let result = (|| {
            ensure!(errors.is_empty(), "{}", errors.join(", "));
            Ok(())
        })();
        self.registration.settle(&result)?;
        result
    }
}
