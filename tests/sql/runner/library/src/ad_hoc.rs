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

//! One statement from the command line, given the shape of a selected case.
//!
//! It takes the ordinary path through loading, naming, guarding and cleanup.
//! It has no file in the repository, so nothing recorded is owed for it.

use crate::suite_manifest::SuiteManifest;
use crate::types::SuiteConfig;
use anyhow::{Context, Result, ensure};
use regex::Regex;

pub(crate) const SUITE: &str = "ad-hoc";
const CASE: &str = "statement";

pub(crate) struct AdHocCase {
    pub suite: SuiteConfig,
    // Holds the files the suite points at until the run ends.
    _directory: tempfile::TempDir,
}

impl AdHocCase {
    pub(crate) fn new(sql: &str, meta_re: &Regex, marker_re: &Regex) -> Result<Self> {
        ensure!(
            !sql.lines()
                .any(|line| meta_re.is_match(line.trim()) || marker_re.is_match(line.trim())),
            "--sql takes a statement; directives and step markers belong to a case file"
        );
        let statements =
            crate::session::split_trino_sql_statements(sql).context("frame the --sql statement")?;
        ensure!(
            statements.len() == 1,
            "--sql takes exactly one statement, found {}",
            statements.len()
        );
        let directory = tempfile::tempdir().context("prepare the --sql case")?;
        let sql_dir = directory.path().join("sql");
        std::fs::create_dir(&sql_dir)?;
        std::fs::write(
            sql_dir.join(format!("{CASE}.sql")),
            format!("-- query 1\n{}\n", statements[0]),
        )?;
        // Tables are addressed by their full names in the catalog both engines
        // configure for the same fixture.
        let manifest = "[conditions]\ncatalogs = [\"ice_rest\"]\n";
        let manifest_path = directory.path().join("suite.toml");
        std::fs::write(&manifest_path, manifest)?;
        Ok(Self {
            suite: SuiteConfig {
                name: SUITE.into(),
                sql_dir,
                result_dir: None,
                sql_glob: "*.sql".into(),
                default_catalog: "default_catalog".into(),
                auto_case_db: false,
                verify_default: true,
                init_sql: None,
                cleanup_sql: None,
                manifest: SuiteManifest::load(&manifest_path)?,
            },
            _directory: directory,
        })
    }
}

#[cfg(test)]
mod tests;
