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

//! One scenario's own installation. A server finds the files beside its
//! program, so a scenario that installs some must not share the program with
//! any other run. The copy keeps the exact bytes of the selected program.

use anyhow::{Context, Result, ensure};
use sha2::{Digest, Sha256};
use std::{
    fs, io,
    path::{Path, PathBuf},
    process::Command,
};

/// Removes the installation once the scenario's processes have left.
#[derive(Debug)]
pub(super) struct PrivateInstallation {
    root: PathBuf,
}

/// Where the installation of the scenario at `scenario_root` lives.
pub(crate) fn installation_root(scenario_root: &Path) -> PathBuf {
    scenario_root.join("installation")
}

impl PrivateInstallation {
    pub(super) fn create(shared: &Path, scenario_root: &Path) -> Result<Self> {
        let root = installation_root(scenario_root);
        let directory = root.join("bin");
        fs::create_dir_all(&directory).context("create the private installation")?;
        let installation = Self { root };
        let program = installation.program();
        ensure!(
            fs::symlink_metadata(&program).is_err(),
            "the private installation already holds a program"
        );
        fs::copy(shared, &program)
            .with_context(|| format!("copy the server program {}", shared.display()))?;
        ensure!(
            digest(&program)? == digest(shared)?,
            "the private server program differs from the selected one"
        );
        ensure!(
            fs::metadata(&program)?.permissions() == fs::metadata(shared)?.permissions(),
            "the private server program has other permissions"
        );
        ensure!(
            build_information(&program)? == build_information(shared)?,
            "the private server program reports another build"
        );
        Ok(installation)
    }

    pub(super) fn program(&self) -> PathBuf {
        self.root.join("bin/novarocks")
    }
}

impl Drop for PrivateInstallation {
    fn drop(&mut self) {
        if let Err(error) = fs::remove_dir_all(&self.root) {
            eprintln!(
                "remove the private installation {}: {error}",
                self.root.display()
            );
        }
    }
}

fn digest(path: &Path) -> Result<Vec<u8>> {
    let mut hash = Sha256::new();
    io::copy(&mut fs::File::open(path)?, &mut hash)?;
    Ok(hash.finalize().to_vec())
}

fn build_information(program: &Path) -> Result<Vec<u8>> {
    let output = Command::new(program)
        .arg("--build-info")
        .output()
        .with_context(|| format!("ask {} for its build", program.display()))?;
    ensure!(
        output.status.success() && !output.stdout.is_empty(),
        "{} did not report its build",
        program.display()
    );
    Ok(output.stdout)
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use std::os::unix::fs::{PermissionsExt, symlink};

    fn program(path: &Path, body: &str) {
        fs::write(path, format!("#!/bin/sh\n{body}\n")).unwrap();
        fs::set_permissions(path, fs::Permissions::from_mode(0o755)).unwrap();
    }

    #[test]
    fn each_scenario_owns_an_exact_copy_until_it_ends() {
        let root = tempfile::tempdir().unwrap();
        let shared = root.path().join("novarocks");
        program(&shared, "echo build-7");
        let selected = root.path().join("selected");
        symlink(&shared, &selected).unwrap();
        let [first, second] = ["first", "second"]
            .map(|name| PrivateInstallation::create(&selected, &root.path().join(name)).unwrap());
        assert_ne!(first.program(), second.program());
        assert!(fs::symlink_metadata(first.program()).unwrap().is_file());
        assert_eq!(
            fs::read(first.program()).unwrap(),
            fs::read(&shared).unwrap()
        );

        // One scenario's files are invisible to the other and to the original.
        fs::create_dir(installation_root(&root.path().join("first")).join("web-ui")).unwrap();
        assert!(!second.root.join("web-ui").exists());
        fs::write(first.program(), "changed").unwrap();
        assert_eq!(build_information(&shared).unwrap(), b"build-7\n");
        assert_eq!(build_information(&second.program()).unwrap(), b"build-7\n");

        let (gone, kept) = (first.root.clone(), second.root.clone());
        drop(first);
        assert!(!gone.exists() && kept.exists() && shared.exists());
    }

    #[test]
    fn a_program_that_cannot_report_its_build_leaves_nothing_behind() {
        let root = tempfile::tempdir().unwrap();
        let shared = root.path().join("novarocks");
        for body in ["exit 3", "true"] {
            program(&shared, body);
            let error = PrivateInstallation::create(&shared, root.path()).unwrap_err();
            assert!(error.to_string().contains("did not report its build"));
            assert!(!installation_root(root.path()).exists());
        }
        fs::remove_file(&shared).unwrap();
        assert!(PrivateInstallation::create(&shared, root.path()).is_err());
        assert!(!installation_root(root.path()).exists());
    }
}
