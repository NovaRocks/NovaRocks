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

//! One finite first-scan barrier per explicit, case-owned FE restart.

use super::{Launch, add};
use anyhow::{Result, ensure};
use serde_json::json;
use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
    time::{Duration, Instant},
};

#[derive(Debug)]
struct Window {
    token: String,
    directory: PathBuf,
    first: usize,
    last: usize,
}

#[derive(Default, Debug)]
pub(crate) struct Windows {
    by_case: BTreeMap<(String, String), BTreeMap<usize, Window>>,
}

impl Windows {
    pub(super) fn reserve(
        &mut self,
        case: (&str, &str),
        generation: usize,
        initial: usize,
        query: usize,
        directory: &Path,
        launch: &mut Launch,
    ) -> Result<()> {
        ensure!(
            generation > initial,
            "MV first scan hold requires a preceding FE restart in this case"
        );
        let windows = self
            .by_case
            .entry((case.0.into(), case.1.into()))
            .or_default();
        let window = windows.entry(generation).or_insert_with(|| {
            let token = format!("first-{}", uuid::Uuid::now_v7());
            add(
                launch,
                "mv",
                json!({"action":"index-first","token":token,"directory":directory}),
            );
            Window {
                token,
                directory: directory.into(),
                first: query,
                last: query,
            }
        });
        window.last = query;
        Ok(())
    }

    pub(crate) fn enter(&self, suite: &str, case: &str) -> CaseWindows<'_> {
        CaseWindows {
            pending: self
                .by_case
                .get(&(suite.into(), case.into()))
                .into_iter()
                .flat_map(|map| map.values())
                .collect(),
        }
    }
}

pub(crate) struct CaseWindows<'a> {
    pending: Vec<&'a Window>,
}

impl CaseWindows<'_> {
    pub(crate) fn before_step(&mut self, query: usize, deadline: Instant) -> Result<()> {
        self.release_before(Some(query))?;
        for window in &self.pending {
            if window.first != query {
                continue;
            }
            let hit = window.directory.join(format!("{}.hit", window.token));
            while !hit.try_exists()? {
                ensure!(
                    Instant::now() < deadline,
                    "FE did not reach the authorized first scan hold"
                );
                std::thread::sleep(Duration::from_millis(10));
            }
        }
        Ok(())
    }

    pub(crate) fn release_before(&mut self, next: Option<usize>) -> Result<()> {
        while self
            .pending
            .first()
            .is_some_and(|w| next.is_none_or(|q| w.last < q))
        {
            let window = self.pending[0];
            let path = window.directory.join(format!("{}.release", window.token));
            let staged = path.with_extension("pending");
            std::fs::write(&staged, &window.token)?;
            std::fs::rename(staged, path)?;
            self.pending.remove(0);
        }
        Ok(())
    }
}

impl Drop for CaseWindows<'_> {
    fn drop(&mut self) {
        if let Err(error) = self.release_before(None) {
            eprintln!("release SQL first scan hold during unwinding: {error:#}");
        }
    }
}

#[cfg(test)]
mod tests;
