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

//! Register each resource before creation. On an interrupted launch the
//! daemon may have created a resource without returning its ID.
use super::client::Run;
use crate::resource_registration::{Registration, register};
use anyhow::{Context, Result, ensure};
use novarocks_test_support::ManagedCommand;
use std::fs;
use std::os::unix::fs::DirBuilderExt;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

#[derive(Clone, Copy)]
pub(super) enum Resource {
    Workspace,
    Network,
    Container,
}

pub(super) struct Resources {
    pub run: Run,
    pub name: String,
    pub label: String,
    pub workspace: PathBuf,
    root: PathBuf,
    directory_created: bool,
    registrations: Vec<(Resource, Registration)>,
    pub timeout: Duration,
}

impl Resources {
    pub fn new(root: &Path, timeout: Duration, run: Run) -> Self {
        let name = format!("nr-mysql-{}", uuid::Uuid::now_v7().simple());
        Self {
            run,
            workspace: root.join(&name),
            label: format!("novarocks.mysql={name}"),
            root: root.to_owned(),
            name,
            directory_created: false,
            registrations: vec![],
            timeout,
        }
    }

    pub fn register(&mut self, resource: Resource) -> Result<()> {
        let owner = match resource {
            Resource::Workspace => "mysql-files",
            Resource::Network => "mysql-network",
            Resource::Container => "mysql-container",
        };
        let entry = register(&self.root, owner, &self.name, &self.label)?;
        self.registrations.push((resource, entry));
        Ok(())
    }

    pub fn create_workspace(&mut self) -> Result<PathBuf> {
        self.register(Resource::Workspace)?;
        fs::DirBuilder::new().mode(0o700).create(&self.workspace)?;
        self.directory_created = true;
        self.workspace = self.workspace.canonicalize()?;
        let clients = self.workspace.join("clients");
        fs::create_dir(&clients)?;
        Ok(clients)
    }

    pub fn docker(&self, args: &[&str], deadline: Instant) -> Result<String> {
        let mut command = ManagedCommand::new("docker");
        command.args(args);
        docker_text((self.run)(command, deadline)?)
    }

    fn remove(&self, resource: Resource) -> Result<()> {
        let (list, remove): (&[&str], &[&str]) = match resource {
            Resource::Workspace => {
                if self.directory_created {
                    fs::remove_dir_all(&self.workspace)?;
                }
                return Ok(());
            }
            // -v removes the anonymous data volume with its only owner.
            Resource::Container => (&["ps", "-aq"], &["rm", "-f", "-v"]),
            Resource::Network => (&["network", "ls", "-q"], &["network", "rm"]),
        };
        let deadline = Instant::now() + self.timeout;
        let filter = format!("label={}", self.label);
        let mut args = list.to_vec();
        args.extend(["--no-trunc", "--filter", &filter]);
        for id in self.docker(&args, deadline)?.lines() {
            let mut args = remove.to_vec();
            args.push(id);
            self.docker(&args, deadline)?;
        }
        Ok(())
    }

    pub fn close(&mut self) -> Result<()> {
        let mut failures = vec![];
        while let Some((resource, mut entry)) = self.registrations.pop() {
            let result = self.remove(resource);
            let settlement = entry.settle(&result);
            for error in [result, settlement].into_iter().filter_map(Result::err) {
                failures.push(format!("{}: {error:#}", entry.path().display()));
            }
        }
        ensure!(
            failures.is_empty(),
            "MySQL cleanup: {}",
            failures.join("; ")
        );
        Ok(())
    }
}

impl Drop for Resources {
    fn drop(&mut self) {
        if let Err(error) = self.close() {
            eprintln!("{error:#}");
        }
    }
}

pub(super) fn docker_text(bytes: Vec<u8>) -> Result<String> {
    let text = String::from_utf8(bytes).context("invalid UTF-8 in Docker response")?;
    Ok(text.trim_end().to_string())
}
