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
        EnvelopeFunding, PAGE_ENVELOPE_RESERVE_BYTES, StageTreeNode, StageTreeUnavailable,
        retain_bytes, try_stage_tree,
    },
};
use bytes::Bytes;
use hmac::{Hmac, Mac};
use novarocks_execution_types::status::TaskExecutionCounters;
use novarocks_query::query_control::{
    ClientQueryWarning, StatementExecutionSnapshot, StatementOutputStageGraph,
    StatementStageSnapshot,
};
use novarocks_query_results::ResultReplayUsage;
use rand::RngCore;
use serde::Serialize;
use sha2::Sha256;

/// The public base is selected once at POST. Keep the encoded URI string
/// tokens apart from the bounded diagnostic and stats fields. A long prefix
/// can never make that fixed writer overflow or be shortened on an error page.
pub(crate) struct PageUris {
    slug_key: [u8; 16],
    pub(crate) info: Bytes,
    next_prefix: Bytes,
    #[cfg(test)]
    pub(crate) continuing_bytes: u64,
}

impl PageUris {
    pub(crate) fn info(page: crate::QueryInfoPage, base: &str, id: &str) -> Bytes {
        encoded_uri(page.uri(base, id))
    }

    pub(crate) fn new(page: crate::QueryInfoPage, base: &str, id: &str) -> Self {
        let mut slug_key = [0; 16];
        rand::rngs::OsRng.fill_bytes(&mut slug_key);
        let info = Self::info(page, base, id);
        let mut next_prefix = encoded_uri(format!("{base}/v1/statement/executing/{id}/"));
        // Append the fixed-width hexadecimal slug, separator and decimal token
        // just before the closing quote. The logical wire budget includes it.
        #[cfg(test)]
        let continuing_bytes = (PAGE_ENVELOPE_RESERVE_BYTES as u64)
            .saturating_add(info.len() as u64)
            .saturating_add(next_prefix.len() as u64)
            .saturating_add(2 * Self::TAG_BYTES as u64 + 1)
            .saturating_add(u64::from(u64::MAX.ilog10()) + 1);
        next_prefix.truncate(next_prefix.len() - 1);
        Self {
            slug_key,
            info,
            next_prefix,
            #[cfg(test)]
            continuing_bytes,
        }
    }

    // Bind a slug to the original query and token, as in Trino 484. Keep
    // NovaRocks' existing 128-bit, lowercase hexadecimal wire representation.
    const TAG_BYTES: usize = 16;

    fn signature(&self, token: u64) -> Hmac<Sha256> {
        let mut mac =
            Hmac::<Sha256>::new_from_slice(&self.slug_key).expect("HMAC accepts a 128-bit key");
        mac.update(b"executing");
        mac.update(&token.to_le_bytes());
        mac
    }

    pub(crate) fn slug(&self, token: u64) -> String {
        hex::encode(&self.signature(token).finalize().into_bytes()[..Self::TAG_BYTES])
    }

    pub(crate) fn matches(&self, slug: &str, token: u64) -> bool {
        let mut tag = [0; Self::TAG_BYTES];
        slug.len() == 2 * Self::TAG_BYTES
            && !slug.bytes().any(|b| b.is_ascii_uppercase())
            && hex::decode_to_slice(slug, &mut tag).is_ok()
            && self.signature(token).verify_truncated_left(&tag).is_ok()
    }

    #[cfg(test)]
    pub(crate) fn terminal_bytes(&self) -> u64 {
        (PAGE_ENVELOPE_RESERVE_BYTES as u64).saturating_add(self.info.len() as u64)
    }
}

fn encoded_uri(uri: String) -> Bytes {
    // Use the same string encoder as the rest of the envelope, including
    // JSON escaping. Keep only the final extent, shared by all body aliases.
    let encoded = serde_json::Value::String(uri).to_string();
    Bytes::from(encoded.into_bytes().into_boxed_slice())
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct TrinoWarning {
    warning_code: WarningCode,
    message: &'static str,
}

#[derive(Serialize)]
struct WarningCode {
    code: u32,
    name: &'static str,
}

fn serialize_warnings<S: serde::Serializer>(
    warnings: &&'static [ClientQueryWarning],
    serializer: S,
) -> Result<S::Ok, S::Error> {
    serializer.collect_seq(warnings.iter().map(|warning| TrinoWarning {
        warning_code: WarningCode {
            code: warning.code,
            name: warning.name,
        },
        message: warning.message,
    }))
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct QueryResultsMetadata<'a> {
    id: &'a str,
    #[serde(skip)]
    info_uri: &'a Bytes,
    #[serde(skip)]
    next_uri: Option<(&'a PageUris, u64)>,
    #[serde(serialize_with = "serialize_warnings")]
    warnings: &'static [ClientQueryWarning],
    #[serde(skip_serializing_if = "Option::is_none")]
    error: Option<&'a TrinoQueryError>,
    #[serde(skip_serializing_if = "Option::is_none")]
    update_type: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) update_count: Option<u64>,
    // Keep this last so the separately admitted immutable tree can be
    // appended inside stats without copying any of the tree backing.
    pub(crate) stats: StatementStats<'a>,
}
impl QueryResultsMetadata<'_> {
    pub(crate) fn set_logical_deprecation(
        &mut self,
        fact: Option<novarocks_query::api::LogicalDeprecation>,
    ) {
        self.warnings = if fact.is_some() {
            novarocks_query::api::LogicalDeprecation::WARNINGS
        } else {
            &[]
        };
    }
}
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct StatementStats<'a> {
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

impl StatementStats<'_> {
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
struct StageStatsFields<'a> {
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
    fields: StageStatsFields<'a>,
    upstream: &'a [usize],
}

impl<'a> From<&'a StatementStageSnapshot> for ProjectedStage<'a> {
    fn from(stage: &'a StatementStageSnapshot) -> Self {
        Self {
            fields: StageStatsFields {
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
    type Fields = StageStatsFields<'a>;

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
    budget: &ResultReplayUsage,
) -> Result<Bytes, StageTreeUnavailable> {
    let nodes = graph
        .stages
        .iter()
        .map(ProjectedStage::from)
        .collect::<Vec<_>>();
    try_stage_tree(graph.root, &nodes, budget)
}
pub(crate) fn envelope<'a>(
    id: &'a str,
    info_uri: &'a Bytes,
    next_uri: Option<(&'a PageUris, u64)>,
    state: &'a str,
    error: Option<&'a TrinoQueryError>,
    update_type: Option<&'a str>,
) -> QueryResultsMetadata<'a> {
    QueryResultsMetadata {
        id,
        info_uri,
        next_uri,
        stats: StatementStats {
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
        warnings: &[],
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
    envelope: QueryResultsMetadata<'_>,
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
            .expect("fixed protocol fields and bounded diagnostics fit without URI bytes");
        assert_eq!(prefix.pop(), Some(b'}'));
        Bytes::from(finish_prefix(prefix))
    };
    let prefix = match storage {
        PageEnvelopeStorage::Terminal(mut prepared) => {
            prepared
                .begin_object(&envelope)
                .expect("terminal metadata excludes the separately encoded info URI");
            Bytes::from(finish_prefix(prepared.finish()).into_boxed_slice())
        }
        PageEnvelopeStorage::Data(EnvelopeFunding {
            mut storage,
            receipt,
        }) => {
            storage
                .begin_object(&envelope)
                .expect("running metadata excludes the separately encoded URI tokens");
            retain_bytes(Bytes::from(finish_prefix(storage.finish())), receipt)
        }
        PageEnvelopeStorage::Control => exact_prefix(),
    };
    let mut chunks = vec![prefix];
    if let Some(tree) = stage_tree {
        chunks.push(Bytes::from_static(b",\"rootStage\":"));
        chunks.push(tree);
        chunks.push(Bytes::from_static(b"}"));
    }
    chunks.push(Bytes::from_static(b",\"infoUri\":"));
    chunks.push(envelope.info_uri.clone());
    if let Some((uris, token)) = envelope.next_uri {
        chunks.push(Bytes::from_static(b",\"nextUri\":"));
        chunks.push(uris.next_prefix.clone());
        chunks.push(Bytes::from(format!("{}/{token}\"", uris.slug(token))));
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
