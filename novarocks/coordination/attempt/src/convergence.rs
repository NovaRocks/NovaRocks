// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

//! Positive closure or confirmed replacement ends remote tracking. Neither
//! endpoint evidence nor a timer represents the local host's actual exit.
use crate::graph::TaskGraph;
use novarocks_coordination_types::{
    AttemptConvergenceClosure as Closure, AttemptNodeExecutionConvergence as Evidence,
    AttemptRequestToken as Token, MonotonicInstant as Time,
};
use novarocks_execution_types::NodeExecutionRef as Part;
use std::{collections::BTreeMap, sync::Arc};

#[derive(Debug)]
pub(crate) struct RemoteConvergence {
    pub(crate) exact: Arc<[Part]>,
    pub(crate) end: Option<Time>,
    evidence: BTreeMap<Part, Evidence>,
    pub(crate) requests: BTreeMap<Token, (Part, Time)>,
    pub(crate) local_requested: bool,
    pub(crate) observations_closing: bool,
    pub(crate) local_exited: bool,
    pub(crate) local_reported: bool,
    pub(crate) reported: bool,
}
impl RemoteConvergence {
    pub(crate) fn new(graph: &TaskGraph) -> Self {
        Self {
            exact: graph.node_executions().copied().collect(),
            end: None,
            evidence: BTreeMap::new(),
            requests: BTreeMap::new(),
            local_requested: false,
            observations_closing: false,
            local_exited: false,
            local_reported: false,
            reported: false,
        }
    }
    pub(crate) fn begin(&mut self, end: Time) {
        self.end = Some(self.end.map_or(end, |old| old.min(end)));
    }
    pub(crate) fn observe(&mut self, p: Part, e: Evidence) {
        self.evidence.entry(p).or_insert(e);
    }
    pub(crate) fn ack(&mut self, p: Part) {
        self.observe(p, Evidence::ClosureAcknowledged);
    }
    pub(crate) fn resolved(&self, p: Part) -> bool {
        self.evidence.contains_key(&p)
    }
    pub(crate) fn never_established(&self, p: Part) -> bool {
        matches!(self.evidence.get(&p), Some(Evidence::NeverEstablished))
    }
    pub(crate) fn take_closure(&mut self, now: Time) -> Option<Arc<Closure>> {
        let end = self.end?;
        if self.reported {
            return None;
        }
        let closure = if self.evidence.len() == self.exact.len() {
            Closure::Evidence(self.evidence.iter().map(|(&p, &v)| (p, v)).collect())
        } else if now >= end {
            Closure::RemoteTrackingEnded {
                exact_node_executions: self.exact.clone(),
                resolved: self.evidence.clone(),
            }
        } else {
            return None;
        };
        self.reported = true;
        Some(Arc::new(closure))
    }
}
#[cfg(test)]
mod tests;
