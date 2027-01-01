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

//! The native stage IDs that process logs use for one query.
//!
//! EXPLAIN and every query page number the stages of a plan from its root.
//! Logs and wire identities keep the IDs that scheduling assigned. Only the
//! native query detail states both, so it is read instead of being guessed.

use super::exchange_flow::ExplainedReceiver;
use crate::actors::trino_protocol::QueryDetails;
use crate::scenario::ScenarioContext;
use anyhow::{Context, Result, ensure};
use serde_json::Value;
use std::collections::BTreeMap;
use std::time::Duration;

#[derive(Debug)]
pub(super) struct NativeStages(BTreeMap<u32, u32>);

impl NativeStages {
    /// Wait for the stages of a query that runs its plan once.
    pub(super) fn read(context: &ScenarioContext, query: &QueryDetails) -> Result<Self> {
        loop {
            let response = query.read(Some(false))?;
            ensure!(
                response.status == 200,
                "query {} has no detail: HTTP {}",
                query.id(),
                response.status
            );
            if let Some(stages) = Self::of(&response.json()?)? {
                return Ok(stages);
            }
            let remaining = context.remaining("read the stages of the original query")?;
            std::thread::sleep(remaining.min(Duration::from_millis(100)));
        }
    }

    /// Absent until the query has started its execution.
    fn of(detail: &Value) -> Result<Option<Self>> {
        let Some(stages) = detail["stages"]["stages"].as_array() else {
            return Ok(None);
        };
        let query = detail["queryId"].as_str().context("detail has no query")?;
        let mut native = BTreeMap::new();
        for stage in stages {
            let public = stage["stageId"]
                .as_str()
                .and_then(|id| id.strip_prefix(query)?.strip_prefix('.')?.parse().ok())
                .context("stage has no public number")?;
            let id = stage["nova"]["stageId"]
                .as_u64()
                .context("stage has no native ID")?;
            ensure!(
                native.insert(public, u32::try_from(id)?).is_none(),
                "two stages share the public number {public}"
            );
        }
        Ok((!native.is_empty()).then_some(Self(native)))
    }

    pub(super) fn get(&self, public: u32) -> Result<u32> {
        self.0
            .get(&public)
            .copied()
            .with_context(|| format!("the query has no stage {public}: {:?}", self.0))
    }

    /// The public number of a stage that a log names.
    pub(super) fn public(&self, native: u64) -> Result<u32> {
        self.0
            .iter()
            .find(|(_, id)| u64::from(**id) == native)
            .map(|(public, _)| *public)
            .with_context(|| format!("no stage of the query has the ID {native}: {:?}", self.0))
    }

    /// The source stage, destination stage and receiving node of one edge.
    pub(super) fn stream(&self, edge: &ExplainedReceiver) -> Result<[u32; 3]> {
        Ok([
            self.get(edge.source_fragment)?,
            self.get(edge.destination_fragment)?,
            u32::try_from(edge.node)?,
        ])
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn public_numbers_lead_to_the_ids_scheduling_assigned() {
        let detail = json!({"queryId": "q", "stages": {"stages": [
            {"stageId": "q.0", "nova": {"stageId": 3}},
            {"stageId": "q.1", "nova": {"stageId": 1}},
            {"stageId": "q.2", "nova": {"stageId": 2}},
        ]}});
        let stages = NativeStages::of(&detail).unwrap().unwrap();
        assert_eq!([0, 1, 2].map(|n| stages.get(n).unwrap()), [3, 1, 2]);
        assert!(stages.get(3).is_err());
        let early = json!({"queryId": "q", "stages": null});
        assert!(NativeStages::of(&early).unwrap().is_none());
    }
}
