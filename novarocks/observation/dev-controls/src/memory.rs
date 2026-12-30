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

//! Finite, launch-private memory probe permissions. Requests carry no data.
use serde::{Deserialize, Serialize};
use std::path::PathBuf;

pub const PROBE_DOMAIN: &str = "memory-probes";

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum ProbePlan {
    Pause,
    Trigger,
    PrepareAndTrigger,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProbeStep {
    Drain,
    Prepare,
    Trigger,
    Resume,
}

impl ProbePlan {
    pub fn steps(self) -> &'static [ProbeStep] {
        use ProbeStep::*;
        match self {
            Self::Pause => &[Drain, Resume],
            Self::Trigger => &[Drain, Trigger, Resume],
            Self::PrepareAndTrigger => &[Drain, Prepare, Trigger, Resume],
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProbeWindow {
    pub plan: ProbePlan,
    pub directory: PathBuf,
    pub participants: Vec<String>,
}

impl ProbeWindow {
    fn path(&self, step: ProbeStep, suffix: &str) -> std::io::Result<PathBuf> {
        if !self.plan.steps().contains(&step) {
            return Err(crate::session::invalid("undeclared memory probe step"));
        }
        Ok(self.directory.join(format!("{step:?}.{suffix}")))
    }

    pub fn request(&self, step: ProbeStep) -> std::io::Result<()> {
        let path = self.path(step, "request")?;
        if let Some(previous) = self.plan.steps().iter().take_while(|&&s| s != step).last()
            && !self.completed(*previous)?
        {
            return Err(crate::session::invalid(
                "previous memory probe step is pending",
            ));
        }
        std::fs::create_dir(path)
    }

    pub fn completed(&self, step: ProbeStep) -> std::io::Result<bool> {
        match std::fs::read_to_string(self.directory.join("failure")) {
            Ok(detail) => Err(std::io::Error::other(detail)),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                self.path(step, "done")?.try_exists()
            }
            Err(error) => Err(error),
        }
    }

    /// Give up the remaining permissions after a failed scenario. This
    /// must also work before Drain completes or while a batch is in flight.
    pub fn withdraw(&self) -> std::io::Result<()> {
        std::fs::create_dir(self.directory.join("withdraw"))
    }

    pub fn fail(&self, detail: &str) -> std::io::Result<()> {
        let pending = self.directory.join("failure.pending");
        std::fs::write(&pending, detail)?;
        std::fs::rename(pending, self.directory.join("failure"))
    }
}

#[cfg(novarocks_dev_controls)]
pub use control::ProbeControl;

#[cfg(novarocks_dev_controls)]
mod control {
    use super::*;
    use crate::scope::{ActionClaim, GrantHandle, ProcessBinding, SessionScope};
    use std::collections::{BTreeSet, VecDeque};

    #[derive(Debug)]
    pub struct ProbeControl {
        windows: VecDeque<(GrantHandle, ProbeWindow)>,
        position: usize,
        claim: Option<ActionClaim>,
        pending: Option<ProbeStep>,
    }

    impl ProbeControl {
        pub fn bind(scope: &SessionScope) -> Result<Option<Self>, String> {
            let mut windows = VecDeque::new();
            let mut directories = BTreeSet::new();
            let mut tokens = BTreeSet::new();
            for grant in scope.grants_for(PROBE_DOMAIN) {
                let window: ProbeWindow = serde_json::from_value(grant.parameters().clone())
                    .map_err(|e| e.to_string())?;
                if !matches!(scope.process(), ProcessBinding::Coordinator(_))
                    || !window.directory.is_absolute()
                    || !window.directory.is_dir()
                    || !directories.insert(
                        std::fs::canonicalize(&window.directory).map_err(|e| e.to_string())?,
                    )
                    || window.participants.is_empty()
                {
                    return Err("invalid memory probe window".into());
                }
                for token in &window.participants {
                    crate::registry_hold_socket_path(token)?;
                    if !tokens.insert(token.clone()) {
                        return Err("duplicate memory probe participant".into());
                    }
                }
                windows.push_back((grant, window));
            }
            Ok((!windows.is_empty()).then_some(Self {
                windows,
                position: 0,
                claim: None,
                pending: None,
            }))
        }

        pub fn active(&self) -> bool {
            self.windows
                .front()
                .is_some_and(|(grant, _)| grant.cancellation().is_active())
        }

        pub fn window(&self) -> Option<&ProbeWindow> {
            self.windows.front().map(|(_, w)| w)
        }

        /// Called by the original manager at a round boundary, never waits for a request.
        pub fn poll_step(&mut self) -> Result<Option<ProbeStep>, String> {
            if !self.active() {
                return Ok(None);
            }
            let (grant, window) = &self.windows[0];
            if window
                .directory
                .join("withdraw")
                .try_exists()
                .map_err(|e| e.to_string())?
            {
                return Err("runner withdrew memory probe control".into());
            }
            if self.pending.is_some() {
                return Ok(None);
            }
            let step = window.plan.steps()[self.position];
            if !window
                .path(step, "request")
                .map_err(|e| e.to_string())?
                .is_dir()
            {
                return Ok(None);
            }
            if step == ProbeStep::Drain {
                self.claim = Some(
                    grant
                        .claim_once(grant.cancellation().process())
                        .map_err(|e| e.to_string())?,
                );
            }
            self.pending = Some(step);
            Ok(Some(step))
        }

        pub fn acknowledge(&mut self, step: ProbeStep) -> Result<(), String> {
            if !self.active() || self.pending != Some(step) {
                return Err("no matching live memory probe step".into());
            }
            if step == ProbeStep::Drain {
                self.claim
                    .as_mut()
                    .ok_or("missing memory probe claim")?
                    .record_hit()
                    .map_err(|e| e.to_string())?;
            }
            let path = self.windows[0]
                .1
                .path(step, "done")
                .map_err(|e| e.to_string())?;
            std::fs::create_dir(path).map_err(|e| e.to_string())?;
            self.pending = None;
            self.position += 1;
            if step == ProbeStep::Resume {
                self.windows.pop_front();
                self.claim = None;
                self.position = 0;
            }
            Ok(())
        }
    }
}

/// Fixed before launch and consumed only by the selected Task. A reserve of
/// zero is a positional hold only (e.g. cancellation during actual work).
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TaskHold {
    pub point: MemoryPoint,
    pub reserve_bytes: u64,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum MemoryPoint {
    /// After a nonempty claim, before the merge builds comparison keys.
    /// The reservation is capped by the original query's available bytes.
    MergeHead,
    BeforeBlock,
    AcceptedRoot,
    Input,
    BeforeCompileFlush,
    BeforeSearchFlush,
}

impl TaskHold {
    pub fn validate(self) -> Result<(), String> {
        if self.reserve_bytes > i64::MAX as u64
            || (matches!(
                self.point,
                MemoryPoint::BeforeCompileFlush | MemoryPoint::BeforeSearchFlush
            ) && self.reserve_bytes != 0)
        {
            return Err("invalid Task memory hold reservation".into());
        }
        Ok(())
    }
}

/// Signals carry no input. The Task and byte count come from the role grant.
#[derive(Debug, Clone)]
pub struct TaskSignals(PathBuf);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Signal {
    Arrived,
    Reserve,
    Reserved,
    Advance,
    Advanced,
    Released,
}

impl TaskSignals {
    pub fn new(root: &std::path::Path, token: &str, worker: usize) -> Result<Self, String> {
        crate::registry_hold_socket_path(token)?;
        Ok(Self(root.join(format!("memory-{token}-{worker}"))))
    }

    pub fn publish(&self, signal: Signal) -> std::io::Result<()> {
        std::fs::create_dir(self.0.with_extension(format!("{signal:?}")))
    }

    pub fn received(&self, signal: Signal) -> std::io::Result<bool> {
        self.0.with_extension(format!("{signal:?}")).try_exists()
    }
}

pub const PAGE_DOMAIN: &str = "memory-pages";

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum PagePlan {
    Correction,
    Normal,
    SlowExit,
    Competition,
    Escalation,
    Overlap,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PageWindow {
    pub plan: PagePlan,
    pub directory: PathBuf,
    pub root: PathBuf,
    pub participants: Vec<String>,
    pub backend_index: usize,
    pub process_bytes: u64,
    pub page_bytes: u64,
    pub chunks: Vec<u64>,
    pub budget_bytes: u64,
    pub other_bytes: u64,
}
