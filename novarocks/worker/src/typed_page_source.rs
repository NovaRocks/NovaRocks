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

//! Evidence markers and file metrics of the page streams a typed scan reads.

#[cfg(novarocks_dev_controls)]
use novarocks_execution::connector::ScheduledSplitFacts;
use novarocks_execution::runtime::profile::{ProfileUnit, RuntimeProfile};
use novarocks_spi::connector::read_stack::PageSourceFileMetrics;

#[cfg(novarocks_dev_controls)]
use crate::read_attempt::ReceivedReadSplit;

/// Test-only identity emitted with one provider-owned reader lifecycle.
#[cfg(novarocks_dev_controls)]
#[derive(Clone)]
pub struct TypedConnectorReaderMarker {
    observation: std::sync::Arc<dyn novarocks_execution::runtime::exchange::TestEventObserver>,
    provider_id: String,
    instance_id: String,
    catalog_version: String,
    scheduled_split_sequence_id: u64,
}

#[cfg(novarocks_dev_controls)]
impl TypedConnectorReaderMarker {
    pub fn for_split(
        split: &ReceivedReadSplit,
        observation: Option<
            std::sync::Arc<dyn novarocks_execution::runtime::exchange::TestEventObserver>,
        >,
    ) -> Option<Self> {
        let observation = observation.filter(|observer| observer.is_active())?;
        let binding = split.split().binding();
        Some(Self {
            observation,
            provider_id: binding.descriptor().provider_id.as_str().to_string(),
            instance_id: binding.descriptor().instance_id.as_str().to_string(),
            catalog_version: hex_encode(binding.catalog_handle().version().as_bytes()),
            scheduled_split_sequence_id: split.sequence_id(),
        })
    }

    /// Reports the last provider metrics sampled by the original read poll.
    /// This is an observation of delivered work, not a consumption proof.
    pub(crate) fn emit_close(&self, metrics: PageSourceFileMetrics) {
        self.observation.observe(&format!(
            "{} provider={} instance={} catalog_version={} scheduled_split_sequence_id={} rows_decoded={} batches_delivered={} page_index_attempts={} page_index_rows_pruned={}", novarocks_failpoint::observation_marker::CONNECTOR_UNIT_READER_CLOSE,
            self.provider_id,
            self.instance_id,
            self.catalog_version,
            self.scheduled_split_sequence_id,
            metrics.rows_decoded,
            metrics.batches_delivered,
            metrics.page_index_attempts,
            metrics.page_index_rows_pruned,
        ));
    }

    pub(crate) fn emit_first_file_batch(
        &self,
        plan_node: i32,
        batch: novarocks_spi::connector::read_stack::FileReaderFirstBatch,
    ) {
        self.observation.observe(&format!(
            "{} max_read_rows={} max_read_bytes={} reader_batch_rows={} decoded_rows={} provider={} plan_node={plan_node} scheduled_split_sequence_id={}",
            novarocks_failpoint::observation_marker::CONNECTOR_PARQUET_FIRST_BATCH,
            batch.max_read_rows,
            batch.max_read_bytes,
            batch.reader_batch_rows,
            batch.decoded_rows,
            self.provider_id,
            self.scheduled_split_sequence_id,
        ));
    }

    pub(crate) fn emit_first_chunk(
        &self,
        plan_node: i32,
        chunk: &novarocks_execution::exec::chunk::Chunk,
    ) {
        use arrow::datatypes::DataType;
        let (mut offsets, mut view, mut dictionary, mut binary_offsets, mut binary_view) =
            (0, 0, 0, 0, 0);
        for array in chunk.columns() {
            match array.data_type() {
                DataType::Utf8 | DataType::LargeUtf8 => offsets += 1,
                DataType::Utf8View => view += 1,
                DataType::Dictionary(key, value)
                    if **key == DataType::Int32
                        && matches!(value.as_ref(), DataType::Utf8 | DataType::LargeUtf8) =>
                {
                    dictionary += 1;
                }
                DataType::Binary | DataType::LargeBinary => binary_offsets += 1,
                DataType::BinaryView => binary_view += 1,
                _ => {}
            }
        }
        self.observation.observe(&format!(
            "{} utf8_offsets={offsets} utf8_view={view} utf8_dictionary={dictionary} binary_offsets={binary_offsets} binary_view={binary_view} provider={} plan_node={plan_node} scheduled_split_sequence_id={} rows={}",
            novarocks_failpoint::observation_marker::CONNECTOR_SCAN_FIRST_CHUNK,
            self.provider_id,
            self.scheduled_split_sequence_id,
            chunk.len(),
        ));
    }

    pub(crate) fn emit(&self, marker: &str) {
        self.observation.observe(&format!(
            "{marker} provider={} instance={} catalog_version={} scheduled_split_sequence_id={}",
            self.provider_id,
            self.instance_id,
            self.catalog_version,
            self.scheduled_split_sequence_id,
        ));
    }
}

#[cfg(novarocks_dev_controls)]
fn hex_encode(bytes: &[u8]) -> String {
    const DIGITS: &[u8; 16] = b"0123456789abcdef";
    let mut encoded = String::with_capacity(bytes.len().saturating_mul(2));
    for byte in bytes {
        encoded.push(DIGITS[usize::from(byte >> 4)] as char);
        encoded.push(DIGITS[usize::from(byte & 0x0f)] as char);
    }
    encoded
}

/// Project the scan's actual storage byte events also counted by its Task.
pub(super) fn flush_task_scan_read_bytes(
    profile: Option<&RuntimeProfile>,
    counter: Option<&novarocks_spi::connector::ConnectorIoBytes>,
    last: &mut u64,
) {
    let (Some(profile), Some(total)) = (profile, counter.and_then(|counter| counter.snapshot()))
    else {
        return;
    };
    let delta = total.saturating_sub(*last);
    *last = total;
    if delta != 0 {
        profile.counter_add(
            "ConnectorFileBytesRead",
            ProfileUnit::Bytes,
            delta.min(i64::MAX as u64) as i64,
        );
    }
}

pub fn flush_page_source_file_metrics(
    profile: Option<&RuntimeProfile>,
    last: &mut PageSourceFileMetrics,
    snapshot: PageSourceFileMetrics,
) {
    let delta = snapshot.saturating_delta_since(*last);
    *last = snapshot;
    let Some(profile) = profile else {
        return;
    };
    for (name, unit, value) in [
        (
            "ConnectorFileBytesRead",
            ProfileUnit::Bytes,
            delta.bytes_read,
        ),
        (
            "ConnectorFileReadRequests",
            ProfileUnit::Unit,
            delta.read_requests,
        ),
        (
            "ConnectorFileRowsDecoded",
            ProfileUnit::Unit,
            delta.rows_decoded,
        ),
        (
            "ConnectorFileBatchesDelivered",
            ProfileUnit::Unit,
            delta.batches_delivered,
        ),
        (
            "ConnectorFileCacheHits",
            ProfileUnit::Unit,
            delta.cache_hits,
        ),
        (
            "ConnectorFileCacheMisses",
            ProfileUnit::Unit,
            delta.cache_misses,
        ),
        ("ConnectorFileIoTime", ProfileUnit::TimeNs, delta.io_time_ns),
        (
            "ConnectorFileDecodeTime",
            ProfileUnit::TimeNs,
            delta.decode_time_ns,
        ),
        (
            "ConnectorFileRowGroupsRead",
            ProfileUnit::Unit,
            delta.row_groups_read,
        ),
        (
            "ConnectorFileRowGroupsPruned",
            ProfileUnit::Unit,
            delta.row_groups_pruned,
        ),
        (
            "ConnectorFileDelayedMaterializationRanges",
            ProfileUnit::Unit,
            delta.delayed_materialization_ranges,
        ),
        (
            "ConnectorFilePageIndexAttempts",
            ProfileUnit::Unit,
            delta.page_index_attempts,
        ),
        (
            "ConnectorFilePageIndexFallbacks",
            ProfileUnit::Unit,
            delta.page_index_fallbacks,
        ),
        (
            "ConnectorFilePageIndexRowsConsidered",
            ProfileUnit::Unit,
            delta.page_index_rows_considered,
        ),
        (
            "ConnectorFilePageIndexRowsPruned",
            ProfileUnit::Unit,
            delta.page_index_rows_pruned,
        ),
    ] {
        if value > 0 {
            profile.counter_add(name, unit, value.min(i64::MAX as u64) as i64);
        }
    }
}
