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

use crate::{
    error_mapping::TrinoQueryError,
    json_bytes::{BoundedJsonBytes, exact_json_bytes},
    paging::{
        EnvelopeFunding, PAGE_ENVELOPE_RESERVE_BYTES, PublishedPages, StageTreeNode,
        StageTreeUnavailable, retain_bytes, try_stage_tree,
    },
};
use bytes::Bytes;
use novarocks_execution_contract::status::TaskExecutionCounters;
use novarocks_query::query_control::{
    StatementExecutionSnapshot, StatementOutputStageGraph, StatementStageSnapshot,
};
use novarocks_workload_control::ResultReplayBudget;
use serde::Serialize;
use std::sync::Arc;

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Envelope<'a> {
    id: &'a str,
    info_uri: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    next_uri: Option<String>,
    warnings: [(); 0],
    #[serde(skip_serializing_if = "Option::is_none")]
    error: Option<&'a TrinoQueryError>,
    #[serde(skip_serializing_if = "Option::is_none")]
    update_type: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) update_count: Option<u64>,
    // Keep this last so the separately admitted immutable tree can be
    // appended inside stats without copying any of the tree backing.
    pub(crate) stats: Stats<'a>,
}
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Stats<'a> {
    state: &'a str,
    queued: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    scheduled: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    nodes: Option<u64>,
    #[serde(flatten)]
    processed: ProcessedStats,
    pub(crate) queued_time_millis: u64,
    pub(crate) elapsed_time_millis: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    internal_network_input_bytes: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    physical_written_bytes: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    peak_memory_bytes: Option<u64>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct ProcessedStats {
    #[serde(skip_serializing_if = "Option::is_none")]
    total_splits: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    queued_splits: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    running_splits: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    completed_splits: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    processed_rows: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    processed_bytes: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    physical_input_bytes: Option<u64>,
}

impl From<TaskExecutionCounters> for ProcessedStats {
    fn from(counters: TaskExecutionCounters) -> Self {
        Self {
            total_splits: counters.total_drivers,
            queued_splits: counters.queued_drivers,
            running_splits: counters.running_drivers,
            completed_splits: counters.completed_drivers,
            processed_rows: counters.processed_rows,
            processed_bytes: counters
                .physical_input_bytes
                .zip(counters.internal_network_input_bytes)
                .and_then(|(physical, network)| physical.checked_add(network)),
            physical_input_bytes: counters.physical_input_bytes,
        }
    }
}

impl Stats<'_> {
    pub(crate) fn apply_execution(&mut self, snapshot: &StatementExecutionSnapshot) {
        self.scheduled = snapshot.scheduled;
        self.nodes = snapshot.nodes;
        self.processed = snapshot.counters.into();
        self.internal_network_input_bytes = snapshot.counters.internal_network_input_bytes;
        self.physical_written_bytes = snapshot.counters.physical_written_bytes;
        self.peak_memory_bytes = snapshot.memory.peak_user_reservation_bytes;
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct StageFields<'a> {
    stage_id: &'a str,
    state: &'static str,
    done: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    nodes: Option<u64>,
    #[serde(flatten)]
    processed: ProcessedStats,
    #[serde(skip_serializing_if = "Option::is_none")]
    failed_tasks: Option<u64>,
    coordinator_only: bool,
}

struct ProjectedStage<'a> {
    fields: StageFields<'a>,
    upstream: &'a [usize],
}

impl<'a> From<&'a StatementStageSnapshot> for ProjectedStage<'a> {
    fn from(stage: &'a StatementStageSnapshot) -> Self {
        Self {
            fields: StageFields {
                stage_id: &stage.stage_id,
                state: stage.state.as_str(),
                done: stage.done,
                nodes: stage.nodes,
                processed: stage.counters.into(),
                failed_tasks: stage.failed_tasks,
                coordinator_only: false,
            },
            upstream: &stage.upstream,
        }
    }
}

impl<'a> StageTreeNode for ProjectedStage<'a> {
    type Fields = StageFields<'a>;

    fn fields(&self) -> &Self::Fields {
        &self.fields
    }

    fn upstream(&self) -> &[usize] {
        self.upstream
    }

    fn stage_id(&self) -> &str {
        self.fields.stage_id
    }
}

pub(crate) fn encode_root_stage(
    graph: &StatementOutputStageGraph,
    budget: &ResultReplayBudget,
    protected_minimum: u64,
    published: Option<&Arc<PublishedPages>>,
) -> Result<Bytes, StageTreeUnavailable> {
    let nodes = graph
        .stages
        .iter()
        .map(ProjectedStage::from)
        .collect::<Vec<_>>();
    try_stage_tree(graph.root, &nodes, budget, protected_minimum, published)
}
pub(crate) fn envelope<'a>(
    id: &'a str,
    base: &str,
    slug: &str,
    next: Option<u64>,
    state: &'a str,
    error: Option<&'a TrinoQueryError>,
    update_type: Option<&'a str>,
) -> Envelope<'a> {
    let next_uri = next.map(|token| format!("{base}/v1/statement/executing/{id}/{slug}/{token}"));
    Envelope {
        id,
        info_uri: format!("{base}/v1/query/{id}"),
        next_uri,
        stats: Stats {
            state,
            queued: state == "QUEUED",
            scheduled: None,
            nodes: None,
            processed: TaskExecutionCounters::default().into(),
            queued_time_millis: 0,
            elapsed_time_millis: 0,
            internal_network_input_bytes: None,
            physical_written_bytes: None,
            peak_memory_bytes: None,
        },
        warnings: [],
        error,
        update_type,
        update_count: None,
    }
}
/// Borrow typed error text directly; never create a second JSON value tree.
/// Metadata and row bytes remain separate immutable chunks, so replay never reserializes them.
pub(crate) enum PageEnvelopeStorage {
    Control,
    Data(EnvelopeFunding),
    Terminal(BoundedJsonBytes),
}

pub(crate) fn page_chunks(
    envelope: Envelope<'_>,
    columns: Option<&Bytes>,
    rows: Option<Bytes>,
    stage_tree: Option<Bytes>,
    storage: PageEnvelopeStorage,
) -> Vec<Bytes> {
    let finish_prefix = |mut prefix: Vec<u8>| {
        if stage_tree.is_some() {
            assert_eq!(prefix.pop(), Some(b'}'));
        }
        prefix
    };
    let exact_prefix = || {
        let mut prefix = exact_json_bytes(&envelope, PAGE_ENVELOPE_RESERVE_BYTES)
            .expect("minimal running envelope fits its admitted bound");
        assert_eq!(prefix.pop(), Some(b'}'));
        Bytes::from(finish_prefix(prefix))
    };
    let prefix = match storage {
        PageEnvelopeStorage::Terminal(mut prepared) => {
            prepared
                .begin_object(&envelope)
                .expect("minimal terminal envelope fits its reserved backing");
            Bytes::from(finish_prefix(prepared.finish()).into_boxed_slice())
        }
        PageEnvelopeStorage::Data(EnvelopeFunding::Local {
            mut storage,
            receipt,
        }) => {
            storage
                .begin_object(&envelope)
                .expect("minimal running envelope fits its admitted backing");
            retain_bytes(Bytes::from(finish_prefix(storage.finish())), receipt)
        }
        PageEnvelopeStorage::Data(EnvelopeFunding::Root(receipt)) => {
            retain_bytes(exact_prefix(), receipt)
        }
        PageEnvelopeStorage::Control => exact_prefix(),
    };
    let mut chunks = vec![prefix];
    if let Some(tree) = stage_tree {
        chunks.push(Bytes::from_static(b",\"rootStage\":"));
        chunks.push(tree);
        chunks.push(Bytes::from_static(b"}"));
    }
    if let Some(columns) = columns {
        chunks.push(Bytes::from_static(b",\"columns\":"));
        chunks.push(columns.clone());
    }
    if let Some(rows) = rows {
        chunks.push(Bytes::from_static(b",\"data\":["));
        chunks.push(rows);
        chunks.push(Bytes::from_static(b"]}"));
    } else {
        chunks.push(Bytes::from_static(b"}"));
    }
    chunks
}

#[cfg(test)]
mod tests;
