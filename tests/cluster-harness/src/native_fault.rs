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

//! Evidence for one selected action on one actual submission.

use crate::{TestClusterOwner, test_sessions::NativeFaultEvidence};
use anyhow::{Context, Result, ensure};
use novarocks_dev_controls::target_binding::{ReplayExit, StatementExecutionBinding};
use std::collections::BTreeMap;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Requirement {
    Hit,
    MatchedReplay,
}

/// One fixed target, or a set of possible recipients of the same operation.
/// At least one must hit. A replay requirement applies to every hit.
pub struct NativeFaultWindow {
    action: &'static str,
    token: String,
    requirement: Requirement,
    targets: BTreeMap<usize, NativeFaultEvidence>,
}

impl NativeFaultWindow {
    pub fn new(
        action: &'static str,
        token: &str,
        targets: impl IntoIterator<Item = usize>,
        requirement: Requirement,
    ) -> Self {
        Self {
            action,
            token: token.to_owned(),
            requirement,
            targets: targets
                .into_iter()
                .map(|i| (i, NativeFaultEvidence::default()))
                .collect(),
        }
    }

    /// Poll all targets, even after the first hit. No missing file counts
    /// as a match. The caller owns client progress and the original deadline.
    pub fn poll(&mut self, owner: &dyn TestClusterOwner) -> Result<bool> {
        self.read(owner, false)
    }

    /// An active client may need to progress before a replay can finish.
    pub fn has_hit(&self) -> bool {
        self.targets.values().any(|evidence| evidence.hit)
    }

    pub fn finish(
        mut self,
        owner: &dyn TestClusterOwner,
    ) -> Result<Vec<StatementExecutionBinding>> {
        ensure!(
            self.read(owner, true)?,
            "missing required {} hit for selected submission",
            self.action
        );
        Ok(self
            .targets
            .into_values()
            .filter_map(|e| e.binding)
            .collect())
    }

    fn read(&mut self, owner: &dyn TestClusterOwner, final_read: bool) -> Result<bool> {
        let mut ready = false;
        let mut errors = Vec::new();
        let mut execution = None;
        for (&index, previous) in &mut self.targets {
            let result = (|| {
                let current = owner.native_fault_evidence(index, self.action, &self.token)?;
                ensure!(
                    !previous.hit || current.hit,
                    "previously observed hit is missing"
                );
                ensure!(
                    previous.exit.is_none() || previous.exit == current.exit,
                    "replay exit changed"
                );
                ensure!(
                    previous.binding.is_none() || previous.binding == current.binding,
                    "execution binding changed"
                );
                if let Some(binding) = &current.binding {
                    let id = binding.execution()?;
                    ensure!(
                        *execution.get_or_insert(id) == id,
                        "candidates belong to different executions"
                    );
                }
                *previous = current;
                Self::check(previous, self.requirement, final_read)
            })();
            match result.with_context(|| format!("BE[{index}] {}", self.action)) {
                Ok(matched) => ready |= matched,
                Err(error) => errors.push(format!("{error:#}")),
            }
        }
        ensure!(errors.is_empty(), "{}", errors.join("; "));
        Ok(ready)
    }

    fn check(
        evidence: &NativeFaultEvidence,
        requirement: Requirement,
        final_read: bool,
    ) -> Result<bool> {
        if let Some(exit) = evidence.exit {
            ensure!(
                requirement == Requirement::MatchedReplay,
                "unexpected replay exit"
            );
            ensure!(
                exit == ReplayExit::Matched,
                "replay ended without matching: {exit:?}"
            );
            ensure!(evidence.hit || !final_read, "replay exit without a hit");
        }
        if !evidence.hit {
            return Ok(false);
        }
        ensure!(evidence.binding.is_some(), "hit without execution binding");
        if requirement == Requirement::MatchedReplay && evidence.exit.is_none() {
            ensure!(!final_read, "hit without a matched replay exit");
            return Ok(false);
        }
        Ok(true)
    }
}
