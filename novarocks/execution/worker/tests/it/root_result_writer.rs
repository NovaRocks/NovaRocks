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

//! The writer behind the Root Sink: segment boundaries, exact content, End
//! and pacing. Expected bytes are written out without a production encoder.

use std::alloc::{GlobalAlloc, Layout, System};
use std::num::NonZeroU64;
use std::sync::Arc;
use std::time::Duration;

use arrow::array::{
    Array, ArrayRef, BinaryArray, Decimal256Array, DictionaryArray, FixedSizeBinaryBuilder,
    Int8Array, Int32Array, Int64Array, RecordBatch, StringArray, StringViewArray,
};
use arrow::datatypes::{Field, Int32Type, Schema};
use arrow_buffer::i256;
use bytes::Bytes;
use novarocks_connector_api::connector::write_stack::{RootRowKind, root_write_result_schema};
use novarocks_execution::exec::chunk::{Chunk, ChunkSchema, ChunkSlotSchema};
use novarocks_execution::runtime::node_memory::NodeMemory;
use novarocks_execution::runtime::query_memory::QueryMemoryBinding;
use novarocks_execution::runtime::task::io::{
    RootInputGate, RootResultWriteSpec, RootResultWriter, RootWriterStep,
};
use novarocks_execution_types::failure::{FailureProjection, memory_reason};
use novarocks_execution_types::root_lifetime::RootRetentionClose;
use novarocks_execution_types::root_result::{
    RootReadOutcome, RootResultData, RootResultEnd, RootResultRead,
};
use novarocks_execution_types::{
    AttemptId, QueryExecutionId, QueryId, StageId, TaskId, TaskIdentity,
};
use novarocks_local_program::SlotId;
use novarocks_local_program::arrow_metadata_owner::{
    ArrowMetadataOwner, FieldMetadataOrigins, MetadataOwnerLimits,
};
use novarocks_memory::attribution::AttributingAllocator;
use novarocks_memory::{
    AttemptMemoryLimit, ExternalRef, LocalMemoryManager, MemoryConsumer, MemoryTrackingContext,
};
use novarocks_result_types::{
    ClientPresentationFamily, ClientRenderSchema, DeleteVerificationCounts, FrozenRootOutput,
    InternalResultDomain, RenderColumn, RenderField, RenderPresentation, RenderType,
    RootOutputContract, RootOutputKind, RootProfileId, RootProfileV1, TrinoJsonFacts,
};
use novarocks_rpc_codec::root_statistics_codec::{
    StatisticsArtifactHeader, StatisticsArtifactRecordView,
};
use novarocks_rpc_codec::root_write_commit_codec::{
    WRITE_COMMIT_HEADER_BYTES, WriteCommitRecordHeader,
};
use novarocks_scalar_types::{FunctionValueType, ValueTypeStorageLifetime};
use novarocks_worker::RootDeliveries;
use novarocks_worker_execution::root_result_channel::RootResultChannel;
use novarocks_worker_execution::root_result_writer::RootSegmentWriter;

const SEGMENT: usize = RootProfileV1::SEGMENT_BYTES;
const WIDE: usize = 64 << 20;

fn task() -> TaskIdentity {
    TaskIdentity::new(
        QueryExecutionId::new(QueryId::new(1, 2), AttemptId::new(1).unwrap()).unwrap(),
        StageId::new(1).unwrap(),
        TaskId::new(1).unwrap(),
        novarocks_cluster_types::testkit::worker_process_id(),
    )
}

/// `columns` output columns that all show the one source column.
fn client(columns: usize) -> FrozenRootOutput {
    let columns = (0..columns)
        .map(|ordinal| RenderColumn {
            source_ordinal: 0,
            source_slot: Some(1),
            name: format!("value_{ordinal}"),
            field: RenderField {
                render_type: RenderType::String,
                presentation: RenderPresentation::TrinoValue,
                nullable: true,
            },
        })
        .collect();
    let facts = TrinoJsonFacts {
        parametric_datetime: true,
        parametric_interval: false,
        variant: true,
        variant_binary: true,
        number: false,
    };
    FrozenRootOutput::ClientRows(
        ClientRenderSchema::try_new(ClientPresentationFamily::TrinoJson(facts), columns, 1)
            .unwrap(),
    )
}
const STATISTICS: FrozenRootOutput =
    FrozenRootOutput::InternalFacts(InternalResultDomain::StatisticsArtifactV1);
const WRITE_COMMIT: FrozenRootOutput =
    FrozenRootOutput::InternalFacts(InternalResultDomain::PreparedWriteCommitV1);
const DELETE_VERIFICATION: FrozenRootOutput =
    FrozenRootOutput::InternalFacts(InternalResultDomain::DeleteVerificationV1);

struct Root {
    channel: Arc<RootResultChannel>,
    writer: RootSegmentWriter,
}

impl Root {
    fn new(output: FrozenRootOutput, watermark: usize) -> Self {
        Self::open(
            output,
            watermark,
            Arc::new(NodeMemory::for_component()),
            None,
        )
    }

    fn open(
        output: FrozenRootOutput,
        watermark: usize,
        node: Arc<NodeMemory>,
        binding: Option<&QueryMemoryBinding>,
    ) -> Self {
        let channel = RootResultChannel::try_open_with_memory(
            RootResultWriteSpec {
                task: task(),
                contract: Arc::new(RootOutputContract::new(RootProfileId::V1, output)),
            },
            watermark,
            binding,
        )
        .unwrap();
        channel.mark_node_execution_owned().unwrap();
        let writer = RootSegmentWriter::new(Arc::clone(&channel), node);
        Self { channel, writer }
    }

    /// Advance until the writer needs something else.
    fn run(&mut self) -> RootWriterStep {
        loop {
            match self.writer.advance().unwrap() {
                RootWriterStep::Progress => {}
                step => return step,
            }
        }
    }

    fn feed(&mut self, input: Chunk) {
        assert_eq!(self.writer.gate().unwrap(), RootInputGate::Open);
        self.writer.accept(input).unwrap();
        assert_eq!(self.run(), RootWriterStep::InputDone);
    }

    fn finish(&mut self) {
        self.writer.finish();
        assert_eq!(self.run(), RootWriterStep::Complete);
    }

    async fn read(&self, wanted: Option<u64>, consumed: u64) -> RootReadOutcome {
        let spec = self.channel.spec();
        let request = RootResultRead::try_new(
            spec.task,
            spec.contract.profile(),
            spec.contract.kind(),
            wanted.map(|sequence| NonZeroU64::new(sequence).unwrap()),
            consumed,
            Duration::from_millis(1),
        )
        .unwrap();
        let read = self
            .channel
            .begin_read(&request, &RootDeliveries::default())
            .unwrap();
        read.read().await.unwrap().reply().outcome.clone()
    }

    /// Read the data segment `sequence`, acknowledging everything before it.
    async fn segment(&self, sequence: u64) -> (Bytes, Option<RootResultEnd>) {
        match self.read(Some(sequence), sequence - 1).await {
            RootReadOutcome::Data(data) => (copied(&data), data.end_after_data()),
            other => panic!("segment {sequence} is not data: {other:?}"),
        }
    }

    /// Read a finished Root to End. Returns the segments and the row count.
    async fn drain(&self) -> (Vec<Bytes>, u64) {
        let mut segments = Vec::new();
        loop {
            let sequence = segments.len() as u64 + 1;
            match self.read(Some(sequence), sequence - 1).await {
                RootReadOutcome::Data(data) => {
                    segments.push(copied(&data));
                    if let Some(end) = data.end_after_data() {
                        assert_eq!(end.sequence.get(), sequence + 1);
                        return (segments, end.output_rows);
                    }
                }
                RootReadOutcome::End(end) => {
                    assert_eq!(end.sequence.get(), sequence);
                    return (segments, end.output_rows);
                }
                other => panic!("finished Root returned {other:?}"),
            }
        }
    }
}

/// A held body keeps its delivery position, so the tests keep a copy.
fn copied(data: &RootResultData) -> Bytes {
    Bytes::copy_from_slice(data.body())
}

/// A nullable one-column batch whose schema comes from a known source owner.
/// Its Arrow carrier may differ from the logical type, as a dictionary does.
fn source_owned(array: ArrayRef) -> Chunk {
    let field = ArrowMetadataOwner::try_new(
        Vec::new(),
        MetadataOwnerLimits {
            entries: 0,
            construction_bytes: 0,
        },
    )
    .unwrap()
    .into_field("value".into(), array.data_type().clone(), true);
    let origins = FieldMetadataOrigins::try_new(vec![field.clone()], 1).unwrap();
    let slot = ChunkSlotSchema::try_new_with_metadata_origins(
        SlotId::new(1),
        field.field().clone(),
        origins,
        None,
        None,
    )
    .unwrap();
    let schema = Arc::new(ChunkSchema::try_new(vec![slot]).unwrap());
    let batch = RecordBatch::try_new(schema.arrow_schema_ref(), vec![array]).unwrap();
    Chunk::try_new_with_chunk_schema(batch, schema).unwrap()
}

fn chunk(columns: Vec<ArrayRef>) -> Chunk {
    let slots = columns
        .iter()
        .enumerate()
        .map(|(ordinal, array)| {
            let value = FunctionValueType::new(array.data_type().clone(), true);
            ChunkSlotSchema::try_new_typed(
                SlotId::new(ordinal as u32 + 1),
                Arc::new(Field::new(
                    format!("c{ordinal}"),
                    value.data_type().clone(),
                    true,
                )),
                value.typed_binding().clone(),
                None,
                ValueTypeStorageLifetime::pure(),
            )
            .unwrap()
        })
        .collect();
    let schema = ChunkSchema::try_new_typed(slots, ValueTypeStorageLifetime::pure()).unwrap();
    Chunk::try_new_with_columns(Arc::new(schema), columns).unwrap()
}

fn strings(values: &[&str]) -> Chunk {
    chunk(vec![Arc::new(StringArray::from(values.to_vec()))])
}

/// One client row: its u32LE length, then the JSON array.
fn row(json: &str) -> Vec<u8> {
    [&(json.len() as u32).to_le_bytes()[..], json.as_bytes()].concat()
}

/// A one-column client row that occupies exactly `bytes` in the stream.
fn sized(bytes: usize) -> String {
    "x".repeat(bytes - row(r#"[""]"#).len())
}

/// The documented cut: a new row starts in a segment only if its length
/// prefix and at least one payload byte fit; a started row fills the segment.
fn segments_by_hand(rows: &[&str]) -> Vec<Vec<u8>> {
    let mut segments = vec![Vec::new()];
    for value in rows {
        let encoded = row(&format!(r#"["{value}"]"#));
        if segments.last().unwrap().len() + 5 > SEGMENT {
            segments.push(Vec::new());
        }
        let mut rest = encoded.as_slice();
        while !rest.is_empty() {
            if segments.last().unwrap().len() == SEGMENT {
                segments.push(Vec::new());
            }
            let last = segments.last_mut().unwrap();
            let (now, later) = rest.split_at(rest.len().min(SEGMENT - last.len()));
            last.extend_from_slice(now);
            rest = later;
        }
    }
    segments
}

fn assert_segments(actual: &[Bytes], expected: &[Vec<u8>]) {
    let lengths = |segments: &mut dyn Iterator<Item = usize>| segments.collect::<Vec<_>>();
    assert_eq!(
        lengths(&mut actual.iter().map(Bytes::len)),
        lengths(&mut expected.iter().map(Vec::len))
    );
    assert!(actual.iter().zip(expected).all(|(a, b)| a == b));
}

#[tokio::test]
async fn segments_are_full_whatever_the_row_width() {
    for (width, count) in [
        (1, 200_000),
        (300, 9_000),
        (70_000, 40),
        (700_000, 5),
        (2_500_000, 2),
    ] {
        let value = "v".repeat(width);
        let rows = vec![value.as_str(); count];
        let mut root = Root::new(client(1), WIDE);
        root.feed(strings(&rows));
        root.finish();
        let (segments, total) = root.drain().await;
        assert_eq!(total, count as u64);
        assert_segments(&segments, &segments_by_hand(&rows));
    }
}

#[tokio::test]
async fn cuts_are_exact_at_the_end_of_a_segment() {
    // 0 is an exactly full segment, 1 to 4 leave less than a new row needs,
    // and 5 lets the next row start with one payload byte.
    for tail in 0..=5 {
        let first = sized(SEGMENT - tail);
        let long = sized(2 * SEGMENT + 77);
        let rows = [first.as_str(), "next", long.as_str(), "last"];
        let mut root = Root::new(client(1), WIDE);
        root.feed(strings(&rows));
        root.finish();
        let (segments, total) = root.drain().await;
        assert_eq!(total, 4);
        assert_eq!(
            segments[0].len(),
            if tail == 5 { SEGMENT } else { SEGMENT - tail }
        );
        assert_segments(&segments, &segments_by_hand(&rows));
    }
}

#[tokio::test]
async fn a_row_can_cross_three_segments_and_leave_one_byte() {
    let value = sized(2 * SEGMENT + 1);
    let mut root = Root::new(client(1), WIDE);
    root.feed(strings(&[&value]));
    root.finish();
    let (segments, total) = root.drain().await;
    assert_eq!(total, 1);
    assert_eq!(
        segments.iter().map(Bytes::len).collect::<Vec<_>>(),
        [SEGMENT, SEGMENT, 1]
    );
    assert_eq!(segments[2].as_ref(), b"]");
}

#[tokio::test]
async fn a_write_record_that_fills_the_segment_exactly_is_followed_by_the_next() {
    let body = vec![0x5a; SEGMENT - WRITE_COMMIT_HEADER_BYTES];
    let mut root = Root::new(WRITE_COMMIT, WIDE);
    root.feed(write_chunk(&[(0, &body), (0, b"next")], Some(9)));
    root.finish();
    let (segments, rows) = root.drain().await;
    assert_eq!(rows, 3);
    assert_eq!(segments.len(), 2);
    assert_eq!(segments[0].len(), SEGMENT);
    assert_eq!(&segments[0][WRITE_COMMIT_HEADER_BYTES..], body);
    assert_eq!(
        write_record_kinds(&segments.concat()),
        [
            RootRowKind::PreparedFragment,
            RootRowKind::PreparedFragment,
            RootRowKind::RowCount
        ]
    );
}

#[tokio::test]
async fn unread_batches_share_segments_up_to_the_segment_size() {
    // Three batches of 300 KiB fit 1 MiB and the fourth does not.
    let value = sized(300 << 10);
    let mut root = Root::new(client(1), WIDE);
    for _ in 0..7 {
        root.feed(strings(&[&value]));
    }
    assert_eq!(root.channel.snapshot().data_positions, 3);
    root.finish();
    let (segments, rows) = root.drain().await;
    assert_eq!(rows, 7);
    assert_eq!(
        segments.iter().map(Bytes::len).collect::<Vec<_>>(),
        [900 << 10, 900 << 10, 300 << 10]
    );
    assert!(
        segments
            .windows(2)
            .all(|pair| pair[0].len() + pair[1].len() > SEGMENT)
    );
    assert_eq!(segments.concat(), row(&format!(r#"["{value}"]"#)).repeat(7));
}

#[tokio::test]
async fn every_batch_is_readable_before_the_next_one_arrives() {
    let mut root = Root::new(client(1), WIDE);
    for (index, value) in ["a", "b", "c"].into_iter().enumerate() {
        root.feed(strings(&[value]));
        let (body, end) = root.segment(index as u64 + 1).await;
        assert_eq!(body, row(&format!(r#"["{value}"]"#)));
        assert_eq!(end, None);
    }
    root.finish();
    let RootReadOutcome::End(end) = root.read(Some(4), 3).await else {
        panic!("the offered tail cannot carry a later End")
    };
    assert_eq!((end.sequence.get(), end.output_rows), (4, 3));
}

#[tokio::test]
async fn an_offered_segment_never_changes_even_without_an_acknowledgement() {
    let mut root = Root::new(client(1), WIDE);
    root.feed(strings(&["first"]));
    let (original, _) = root.segment(1).await;
    root.feed(strings(&["second"]));
    root.finish();
    // The first reply was lost: nothing is acknowledged and it is read again.
    for _ in 0..2 {
        let RootReadOutcome::Data(replay) = root.read(Some(1), 0).await else {
            panic!("missing replay")
        };
        assert_eq!(replay.body(), &original);
        assert_eq!(replay.end_after_data(), None);
    }
    let (body, end) = root.segment(2).await;
    assert_eq!(body, row(r#"["second"]"#));
    assert_eq!(
        end.map(|end| (end.sequence.get(), end.output_rows)),
        Some((3, 2))
    );
}

#[tokio::test]
async fn a_separate_end_joins_only_an_unoffered_tail_and_keeps_its_sequence() {
    for offered in [false, true] {
        let mut root = Root::new(client(1), WIDE);
        root.feed(strings(&["only"]));
        if offered {
            assert_eq!(root.segment(1).await.1, None);
        }
        root.finish();
        assert_eq!(root.channel.snapshot().end_sequence, Some(2));
        let expected = RootResultEnd {
            sequence: NonZeroU64::new(2).unwrap(),
            output_rows: 1,
        };
        if offered {
            assert_eq!(root.read(Some(2), 1).await, RootReadOutcome::End(expected));
        } else {
            assert_eq!(root.segment(1).await.1, Some(expected));
        }
    }
}

#[tokio::test]
async fn end_after_the_last_step_of_a_held_batch_is_part_of_its_segment() {
    let mut root = Root::new(client(1), WIDE);
    root.writer.accept(strings(&["held"])).unwrap();
    root.finish();
    let (body, end) = root.segment(1).await;
    assert_eq!(body, row(r#"["held"]"#));
    assert_eq!(end.map(|end| end.output_rows), Some(1));
}

#[tokio::test]
async fn an_input_without_rows_adds_no_segment() {
    for (output, empty) in [
        (client(1), strings(&[])),
        (FrozenRootOutput::CountOnly, strings(&[])),
    ] {
        let mut root = Root::new(output, WIDE);
        root.feed(empty.clone());
        root.feed(empty);
        assert_eq!(root.channel.snapshot().produced_through, 0);
        root.finish();
        let (segments, rows) = root.drain().await;
        assert!(segments.is_empty());
        assert_eq!(rows, 0);
    }
}

#[tokio::test]
async fn finish_without_input_publishes_end_alone() {
    for output in [client(1), FrozenRootOutput::CountOnly, STATISTICS] {
        let mut root = Root::new(output, WIDE);
        root.finish();
        let (segments, rows) = root.drain().await;
        assert!(segments.is_empty());
        assert_eq!(rows, 0);
    }
}

#[tokio::test]
async fn dictionary_rows_and_repeated_columns_render_independently() {
    let dictionary = DictionaryArray::<Int32Type>::try_new(
        Int32Array::from(vec![Some(1), None, Some(0)]),
        Arc::new(StringArray::from(vec!["x", "é"])),
    )
    .unwrap();
    let mut root = Root::new(client(2), WIDE);
    let source = source_owned(Arc::new(dictionary));
    let slot = &source.chunk_schema().slots()[0];
    let slot = ChunkSlotSchema::try_new_typed(
        slot.slot_id(),
        Arc::clone(slot.field_ref()),
        slot.typed_binding().clone(),
        None,
        ValueTypeStorageLifetime::pure(),
    )
    .unwrap();
    let schema = ChunkSchema::try_new_typed(vec![slot], ValueTypeStorageLifetime::pure()).unwrap();
    root.feed(
        Chunk::try_new_with_columns(Arc::new(schema), source.record_batch().columns().to_vec())
            .unwrap(),
    );
    root.finish();
    let (segments, rows) = root.drain().await;
    assert_eq!(rows, 3);
    assert_eq!(
        segments.concat(),
        [row(r#"["é","é"]"#), row("[null,null]"), row(r#"["x","x"]"#)].concat()
    );
}

#[tokio::test]
async fn a_sliced_view_renders_visible_rows_and_releases_its_batch() {
    let array = StringViewArray::from(vec![
        Some("a row before the slice"),
        Some("a\"\n中文 beyond inline"),
        None,
    ]);
    let visible: ArrayRef = Arc::new(array.slice(1, 2));
    drop(array);
    let origin = Arc::downgrade(&visible);
    let mut root = Root::new(client(1), WIDE);
    root.feed(chunk(vec![visible]));
    assert!(
        origin.upgrade().is_none(),
        "an encoded batch is released before the next pull"
    );
    root.finish();
    let (segments, rows) = root.drain().await;
    assert_eq!(rows, 2);
    assert_eq!(
        segments.concat(),
        [row(r#"["a\"\n中文 beyond inline"]"#), row("[null]")].concat()
    );
}

#[tokio::test]
async fn count_only_counts_rows_it_could_not_render() {
    let decimals = Decimal256Array::from(vec![Some(i256::from_i128(7)), None, Some(i256::ONE)])
        .with_precision_and_scale(76, 0)
        .unwrap();
    let views = StringViewArray::from(vec![Some("one non-inline value"), None]);
    let mut root = Root::new(FrozenRootOutput::CountOnly, WIDE);
    root.feed(chunk(vec![Arc::new(decimals)]));
    root.feed(chunk(vec![Arc::new(views)]));
    root.finish();
    let (segments, rows) = root.drain().await;
    assert!(segments.is_empty());
    assert_eq!(rows, 5);
}

#[tokio::test]
async fn statistics_records_keep_their_batch_order_and_bodies() {
    let wide = [vec![0x35; 5 << 20], vec![0xa7; 3 << 20]];
    let mut root = Root::new(STATISTICS, WIDE);
    root.feed(statistics_chunk(&[&wide[0], &wide[1]]));
    root.feed(statistics_chunk(&[&[0, 255, 65]]));
    root.feed(statistics_chunk(&[&[]]));
    root.finish();
    let (segments, rows) = root.drain().await;
    assert_eq!(rows, 4);
    assert!(
        segments[..segments.len() - 1]
            .iter()
            .all(|s| s.len() == SEGMENT)
    );
    let bytes = segments.concat();
    let mut rest = bytes.as_slice();
    let mut records = Vec::new();
    while !rest.is_empty() {
        let (record, tail) = rest.split_at(
            StatisticsArtifactHeader::parse(rest)
                .unwrap()
                .record_bytes(),
        );
        let view = StatisticsArtifactRecordView::parse(record).unwrap();
        records.push((view.ordinal(), view.body().to_vec()));
        rest = tail;
    }
    let [first, second] = wide;
    assert!(
        records == [(0, first), (1, second), (0, vec![0, 255, 65]), (0, vec![])],
        "record ordinals or bodies changed"
    );
    // The smallest record written out byte for byte.
    assert!(bytes.ends_with(&[83, 84, 65, 49, 12, 0, 0, 0, 0, 0, 0, 0]));
}

#[tokio::test]
async fn write_records_cross_batches_and_need_their_summary() {
    let mut root = Root::new(WRITE_COMMIT, WIDE);
    root.feed(write_chunk(&[(0, b"a"), (1, b"bc")], None));
    root.feed(write_chunk(&[], Some(3)));
    root.finish();
    let (segments, rows) = root.drain().await;
    assert_eq!(rows, 3);
    assert_eq!(segments.len(), 1, "both batches fit one unread segment");
    assert_eq!(
        write_record_kinds(&segments[0]),
        [
            RootRowKind::PreparedFragment,
            RootRowKind::PreparedFragment,
            RootRowKind::RowCount
        ]
    );

    let mut incomplete = Root::new(WRITE_COMMIT, WIDE);
    incomplete.feed(write_chunk(&[(0, b"a")], None));
    incomplete.writer.finish();
    let cause = incomplete.writer.advance().unwrap_err().failure_fact();
    assert_eq!(cause.reason().code(), 206, "missing row count");
    assert_eq!(incomplete.channel.snapshot().end_sequence, None);
}

#[tokio::test]
async fn delete_verification_delivers_exactly_one_receipt() {
    let expected = DeleteVerificationCounts::try_new(7, 5, 2, u128::MAX - 7).unwrap();
    let mut root = Root::new(DELETE_VERIFICATION, WIDE);
    root.feed(verification_chunk(expected));
    root.finish();
    let (segments, rows) = root.drain().await;
    assert_eq!((segments.len(), rows), (1, 1));
    assert_eq!(
        DeleteVerificationCounts::decode_receipt(&segments[0]).unwrap(),
        expected
    );

    let mut repeated = Root::new(DELETE_VERIFICATION, WIDE);
    repeated.feed(verification_chunk(expected));
    assert!(
        repeated
            .writer
            .accept(verification_chunk(expected))
            .is_err()
    );
    let mut missing = Root::new(DELETE_VERIFICATION, WIDE);
    missing.writer.finish();
    assert!(missing.writer.advance().is_err());
    assert_eq!(missing.channel.snapshot().end_sequence, None);
}

#[test]
fn a_batch_of_another_type_or_domain_is_refused_and_released() {
    for (output, input) in [
        (client(2), chunk(vec![Arc::new(Int64Array::from(vec![17]))])),
        (STATISTICS, write_chunk(&[(0, b"a")], Some(1))),
        (WRITE_COMMIT, statistics_chunk(&[b"body"])),
        (DELETE_VERIFICATION, strings(&["1"])),
    ] {
        let array = Arc::downgrade(input.record_batch().column(0));
        let mut root = Root::new(output, WIDE);
        let refused = match root.writer.accept(input) {
            Err(_) => true,
            Ok(()) => root.writer.advance().is_err(),
        };
        assert!(refused);
        root.writer.stop();
        assert!(array.upgrade().is_none());
        assert_eq!(root.channel.snapshot().produced_through, 0);
        assert_eq!(root.channel.snapshot().end_sequence, None);
    }
}

#[test]
fn a_batch_with_an_unknown_schema_owner_is_refused_and_released() {
    let known = source_owned(Arc::new(StringArray::from(vec!["unproven"])));
    let schema = Arc::new(known.record_batch().schema().as_ref().clone());
    let batch = RecordBatch::try_new(schema, known.record_batch().columns().to_vec()).unwrap();
    let unknown = Chunk::try_new_with_chunk_schema(batch, known.chunk_schema_ref()).unwrap();
    if Arc::ptr_eq(
        &unknown.record_batch().schema(),
        &known.record_batch().schema(),
    ) {
        panic!("the fixture must carry an independently allocated schema");
    }
    drop(known);
    let array = Arc::downgrade(unknown.record_batch().column(0));
    let mut root = Root::new(client(1), WIDE);
    let error = root.writer.accept(unknown).unwrap_err();
    assert_eq!(
        error.failure_fact(),
        novarocks_execution::exec::chunk::RootArrayStorageError::UnknownMetadataOwner
            .failure_fact()
    );
    assert!(array.upgrade().is_none());
    assert_eq!(root.writer.gate().unwrap(), RootInputGate::Open);
}

#[tokio::test]
async fn a_held_batch_writes_its_first_segment_and_then_follows_the_watermark() {
    let value = sized(2 * SEGMENT + 123);
    let mut root = Root::new(client(1), 1);
    assert_eq!(root.writer.gate().unwrap(), RootInputGate::Open);
    root.writer.accept(strings(&[&value])).unwrap();
    for sequence in 1..=2 {
        let RootWriterStep::Full(generation) = root.run() else {
            panic!("the next segment must wait for the watermark")
        };
        assert_eq!(root.channel.snapshot().produced_through, sequence);
        assert_eq!(root.writer.writable().generation(), generation);
        assert_eq!(root.segment(sequence).await.0.len(), SEGMENT);
        assert!(matches!(
            root.read(None, sequence).await,
            RootReadOutcome::AckOnly
        ));
        assert_ne!(
            root.writer.writable().generation(),
            generation,
            "an acknowledgement ends the wait"
        );
    }
    assert_eq!(root.run(), RootWriterStep::InputDone);
    assert!(matches!(
        root.writer.gate().unwrap(),
        RootInputGate::Full(_)
    ));
    root.finish();
    let (body, end) = root.segment(3).await;
    assert_eq!(body.len(), 123);
    assert_eq!(end.map(|end| end.output_rows), Some(1));
}

/// A Task context inside a real pool, with its recovery pump.
fn governed(
    limit: u64,
) -> (
    Arc<LocalMemoryManager>,
    MemoryTrackingContext,
    QueryMemoryBinding,
) {
    let execution = task().query_execution_id();
    let id = execution.query_id();
    let manager = Arc::new(LocalMemoryManager::for_worker(64 << 20, 0, limit).unwrap());
    let scope = manager
        .open_query(ExternalRef::new(id.high() as u64, id.low() as u64), None)
        .unwrap()
        .open_memory_context(
            &Arc::new(AttemptMemoryLimit::new()),
            MemoryConsumer::Stage(task().stage_id().get()),
        )
        .unwrap();
    let binding =
        QueryMemoryBinding::for_worker_context(execution, &manager, scope.clone()).unwrap();
    (manager, scope, binding)
}

#[tokio::test]
async fn a_pool_restriction_stops_new_input_but_not_the_held_batch() {
    let (manager, scope, binding) = governed(32 << 20);
    let node = Arc::new(NodeMemory::for_component());
    let pool = manager.pool_handle().unwrap();
    let pump = node.attach_pool(pool.clone()).unwrap();
    let (done, stop) = tokio::sync::oneshot::channel::<()>();
    let recovery = pump.run_until(async move {
        let _ = stop.await;
    });
    let checked = async move {
        let mut root = Root::open(client(1), 1, node, Some(&binding));
        assert_eq!(root.writer.gate().unwrap(), RootInputGate::Open);
        let value = sized(SEGMENT + 9);
        root.writer.accept(strings(&[&value])).unwrap();

        let mut held = scope.growth();
        held.set_bytes(2 << 20).unwrap();
        pool.publish_capacity_bytes(1 << 20);
        assert!(scope.is_task_restricted());
        assert!(matches!(root.run(), RootWriterStep::Full(_)));
        root.segment(1).await;
        root.read(None, 1).await;
        assert_eq!(root.run(), RootWriterStep::InputDone);
        root.segment(2).await;
        root.read(None, 2).await;
        let RootInputGate::Restricted(generation) = root.writer.gate().unwrap() else {
            panic!("a drained queue does not lift the pool restriction")
        };
        let blocked = root.channel.try_ownership_snapshot().unwrap().unwrap();
        assert_eq!((blocked.pool_blocked, blocked.output_blocked), (1, 0));

        pool.publish_capacity_bytes(64 << 20);
        let writable = root.writer.writable();
        tokio::time::timeout(Duration::from_secs(5), async {
            while writable.generation() == generation {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("pool recovery notifies the writer");
        assert_eq!(root.writer.gate().unwrap(), RootInputGate::Open);
        root.finish();
        assert_eq!(
            root.read(Some(3), 2).await,
            RootReadOutcome::End(RootResultEnd {
                sequence: NonZeroU64::new(3).unwrap(),
                output_rows: 1,
            })
        );
        done.send(()).unwrap();
    };
    let (recovered, ()) = tokio::join!(recovery, checked);
    recovered.unwrap();
}

#[tokio::test]
async fn a_limit_crossed_before_publication_leaves_the_published_tail_intact() {
    for (input, output) in [(Some(strings(&["second"])), client(1)), (None, client(1))] {
        let (_manager, scope, binding) = governed(16 << 20);
        let mut root = Root::open(
            output,
            WIDE,
            Arc::new(NodeMemory::for_component()),
            Some(&binding),
        );
        root.feed(strings(&["first"]));
        let before = root.channel.snapshot();
        let allocator = AttributingAllocator::new(System);
        let layout = Layout::from_size_align(16 << 20, 8).unwrap();
        let block = scope.run(|| unsafe { allocator.alloc(layout) }).unwrap();
        assert!(!block.is_null());
        // SAFETY: this allocator returned the block for the same layout.
        unsafe { allocator.dealloc(block, layout) };
        match input {
            Some(input) => root.writer.accept(input).unwrap(),
            None => root.writer.finish(),
        }
        let cause = root.writer.advance().unwrap_err().failure_fact();
        assert_eq!(cause.reason(), memory_reason::EXCEEDED_LOCAL_MEMORY_LIMIT);
        assert_eq!(root.channel.snapshot(), before);
        root.writer.stop();
        assert_eq!(root.segment(1).await, (row(r#"["first"]"#).into(), None));
    }
}

#[tokio::test]
async fn published_segments_outlive_a_failed_stopped_or_dropped_writer() {
    for end in ["failed", "stopped", "dropped"] {
        let mut root = Root::new(client(1), WIDE);
        root.feed(strings(&["kept"]));
        match end {
            "failed" => {
                assert!(
                    root.writer
                        .accept(chunk(vec![Arc::new(Int64Array::from(vec![1]))]))
                        .is_err()
                );
                root.writer.stop();
            }
            "stopped" => {
                root.writer.accept(strings(&["discarded"])).unwrap();
                root.writer.stop();
                root.writer.stop();
            }
            _ => {
                let node = Arc::new(NodeMemory::for_component());
                let unused = RootSegmentWriter::new(Arc::clone(&root.channel), node);
                drop(std::mem::replace(&mut root.writer, unused));
            }
        }
        let (body, last) = root.segment(1).await;
        assert_eq!((body, last), (row(r#"["kept"]"#).into(), None), "{end}");
        assert_eq!(
            root.read(Some(2), 1).await,
            RootReadOutcome::AwaitTerminalControl
        );
    }
}

#[test]
fn closed_reads_end_the_gate_and_the_held_batch() {
    let mut root = Root::new(client(1), WIDE);
    root.writer.accept(strings(&["held"])).unwrap();
    let generation = root.writer.writable().generation();
    root.channel.close(RootRetentionClose::NodeExecutionAborted);
    assert_ne!(root.writer.writable().generation(), generation);
    assert_eq!(root.writer.advance().unwrap(), RootWriterStep::Closed);
    assert_eq!(root.writer.gate().unwrap(), RootInputGate::Closed);
}

#[test]
fn a_root_reports_one_result_terminal_once_its_driver_ran() {
    let terminals = || {
        let registry = prometheus::Registry::new();
        novarocks_worker_execution::execution_metrics::register(&registry).unwrap();
        ["finished", "aborted"].map(|terminal| {
            registry
                .gather()
                .iter()
                .filter(|family| family.get_name() == "novarocks_task_result_terminals_total")
                .flat_map(|family| family.get_metric().to_vec())
                .filter(|metric| metric.get_label().iter().any(|l| l.get_value() == terminal))
                .map(|metric| metric.get_counter().get_value() as u64)
                .sum::<u64>()
        })
    };
    let [finished, aborted] = terminals();
    drop(Root::new(client(1), WIDE));
    assert_eq!(
        terminals(),
        [finished, aborted],
        "a rolled back preparation"
    );

    let mut root = Root::new(client(1), WIDE);
    root.feed(strings(&["a"]));
    root.finish();
    root.writer.stop();
    drop(root);
    assert_eq!(terminals(), [finished + 1, aborted]);

    // The upstream may never become ready before the Task stops.
    let mut root = Root::new(client(1), WIDE);
    root.writer.start();
    root.writer.stop();
    drop(root);
    assert_eq!(terminals(), [finished + 1, aborted + 1]);
}

fn write_record_kinds(mut bytes: &[u8]) -> Vec<RootRowKind> {
    let mut kinds = Vec::new();
    while !bytes.is_empty() {
        let header = WriteCommitRecordHeader::parse(bytes).unwrap();
        kinds.push(header.kind());
        bytes = &bytes[header.record_bytes()..];
    }
    kinds
}

/// A physical schema decoded by the shared type table, as Execution builds it.
fn typed_schema(schema: &Schema) -> Arc<ChunkSchema> {
    use novarocks_plan_codec::execution_type_table::{
        ExecutionTypeRoot, ExecutionTypeTableBuilder, ExecutionTypeTableLimits,
        decode_execution_type_table_observed,
    };
    use novarocks_plan_codec::host_projection_v2::AdmissionRefusal;
    use novarocks_scalar_types::{CompileCheckpoints, CompilePhase};
    let declared: Vec<_> = schema
        .fields()
        .iter()
        .map(|field| FunctionValueType::new(field.data_type().clone(), field.is_nullable()))
        .collect();
    let roots: Vec<_> = (1..)
        .zip(&declared)
        .map(|(id, value)| ExecutionTypeRoot { id, value })
        .collect();
    let limits = ExecutionTypeTableLimits::for_validated_root_count(roots.len()).unwrap();
    let control = novarocks_sql::compiler::SqlCompileControl::unbounded();
    let mut work = CompileCheckpoints::try_new(&control, CompilePhase::Encode).unwrap();
    let encoded = ExecutionTypeTableBuilder::new(&roots)
        .encode_observed(
            limits,
            &mut |_| Ok::<_, AdmissionRefusal<()>>(()),
            &mut work,
        )
        .unwrap();
    work.finish().unwrap();
    let mut work = CompileCheckpoints::try_new(&control, CompilePhase::Decode).unwrap();
    let decoded = decode_execution_type_table_observed(
        encoded.wire(),
        limits,
        ValueTypeStorageLifetime::pure(),
        &mut |_| Ok::<_, AdmissionRefusal<()>>(()),
        &mut work,
    )
    .unwrap();
    let slots = (1..)
        .zip(schema.fields())
        .map(|(id, field)| {
            let value = decoded.get_observed(id, &mut work).unwrap().unwrap();
            ChunkSlotSchema::try_new_typed(
                SlotId::new(id),
                Arc::new(Field::new(
                    field.name(),
                    value.data_type().clone(),
                    value.nullable(),
                )),
                value.typed_binding().clone(),
                None,
                ValueTypeStorageLifetime::pure(),
            )
            .unwrap()
        })
        .collect();
    work.finish().unwrap();
    Arc::new(ChunkSchema::try_new_typed(slots, ValueTypeStorageLifetime::pure()).unwrap())
}

/// One statistics row with one body per column.
fn statistics_chunk(bodies: &[&[u8]]) -> Chunk {
    chunk(
        bodies
            .iter()
            .map(|body| Arc::new(BinaryArray::from_vec(vec![*body])) as ArrayRef)
            .collect(),
    )
}

fn write_chunk(fragments: &[(i32, &[u8])], summary: Option<i64>) -> Chunk {
    let schema = typed_schema(&root_write_result_schema(0));
    let arrow = schema.arrow_schema_ref();
    let rows = fragments.len() + usize::from(summary.is_some());
    let mut kinds = vec![2_i8; fragments.len()];
    let mut targets: Vec<_> = fragments.iter().map(|(target, _)| Some(*target)).collect();
    let mut counts = vec![None; fragments.len()];
    let mut bodies: Vec<_> = fragments.iter().map(|(_, bytes)| Some(*bytes)).collect();
    if let Some(count) = summary {
        kinds.push(1);
        targets.push(None);
        counts.push(Some(count));
        bodies.push(None);
    }
    let mut columns: Vec<ArrayRef> = vec![
        Arc::new(Int8Array::from(kinds)),
        Arc::new(Int32Array::from(targets)),
        Arc::new(Int64Array::from(counts)),
        Arc::new(BinaryArray::from(bodies)),
    ];
    columns.extend(
        arrow.fields()[4..]
            .iter()
            .map(|field| arrow::array::new_null_array(field.data_type(), rows)),
    );
    let batch = RecordBatch::try_new(arrow, columns).unwrap();
    Chunk::try_new_with_chunk_schema(batch, schema).unwrap()
}

fn verification_chunk(expected: DeleteVerificationCounts) -> Chunk {
    let (counts, fingerprint) = expected.into_wire();
    let mut columns: Vec<ArrayRef> = counts
        .into_iter()
        .map(|value| Arc::new(Int64Array::from(vec![value])) as ArrayRef)
        .collect();
    let mut builder = FixedSizeBinaryBuilder::with_capacity(1, 16);
    builder.append_value(fingerprint).unwrap();
    columns.push(Arc::new(builder.finish()));
    chunk(columns)
}

#[test]
fn a_second_batch_or_a_batch_after_finish_is_a_caller_error() {
    let mut root = Root::new(client(1), WIDE);
    root.writer.accept(strings(&["held"])).unwrap();
    assert!(root.writer.accept(strings(&["early"])).is_err());
    assert_eq!(root.run(), RootWriterStep::InputDone);
    root.writer.finish();
    assert!(root.writer.accept(strings(&["late"])).is_err());
    assert_eq!(
        root.channel.spec().contract.kind(),
        RootOutputKind::ClientRows
    );
}

/// The selected first publication aliases the exact reader payload, even when
/// the original accepted row needs several segments at zero pool capacity.
#[cfg(novarocks_dev_controls)]
#[tokio::test]
async fn accepted_root_publishes_its_original_segment_while_restricted() {
    use novarocks_execution::{
        exec::pipeline::step::WaitFact,
        runtime::{memory_test_control::RootInputObservation, task::ExecutionResult},
    };
    use std::sync::{Mutex, OnceLock};

    struct Observation {
        scope: MemoryTrackingContext,
        restricted: OnceLock<bool>,
        advanced: OnceLock<()>,
        alias: Mutex<Option<Bytes>>,
    }
    impl RootInputObservation for Observation {
        fn wait(&self) -> ExecutionResult<Option<WaitFact>> {
            Ok(None)
        }
        fn advancing(&self) {
            self.restricted
                .set(self.scope.is_task_restricted())
                .unwrap();
        }
        fn advanced(&self) -> ExecutionResult<()> {
            self.advanced.set(()).unwrap();
            Ok(())
        }
        fn retain_segment(&self) -> bool {
            true
        }
        fn published(
            &self,
            _at: std::time::Instant,
            sequence: u64,
            extended: bool,
            alias: Option<Bytes>,
        ) {
            assert_eq!(sequence, 1);
            assert!(!extended);
            assert!(self.advanced.get().is_some());
            *self.alias.lock().unwrap() = Some(alias.unwrap());
        }
    }

    let (manager, scope, binding) = governed(32 << 20);
    let node = Arc::new(NodeMemory::for_component());
    let pool = manager.pool_handle().unwrap();
    let _pump = node.attach_pool(pool.clone()).unwrap();
    let mut root = Root::open(client(1), 1, node, Some(&binding));
    let observation = Arc::new(Observation {
        scope: scope.clone(),
        restricted: OnceLock::new(),
        advanced: OnceLock::new(),
        alias: Mutex::default(),
    });
    assert_eq!(root.writer.gate().unwrap(), RootInputGate::Open);
    root.writer
        .accept(strings(&[&"\u{1}".repeat(SEGMENT)]))
        .unwrap();
    root.writer.observe_input(observation.clone());
    let mut held = scope.growth();
    held.set_bytes(2 << 20).unwrap();
    pool.publish_capacity_bytes(0);
    assert!(matches!(root.run(), RootWriterStep::Full(_)));
    assert_eq!(observation.restricted.get(), Some(&true));
    let retained = observation.alias.lock().unwrap().take().unwrap();
    let RootReadOutcome::Data(data) = root.read(Some(1), 0).await else {
        panic!("missing first Root segment");
    };
    assert_eq!(data.body().as_ptr(), retained.as_ptr());
    drop(data);
    assert!(matches!(root.read(None, 1).await, RootReadOutcome::AckOnly));
    assert_eq!(root.channel.snapshot().consumed_through, 1);
    assert!(retained.is_unique());
    let mut sequence = 1;
    loop {
        let step = root.run();
        sequence += 1;
        root.segment(sequence).await;
        root.read(None, sequence).await;
        match step {
            RootWriterStep::Full(_) => (),
            RootWriterStep::InputDone => break,
            other => panic!("unexpected step {other:?}"),
        }
    }
    assert!(matches!(
        root.writer.gate().unwrap(),
        RootInputGate::Restricted(_)
    ));
    assert_eq!(retained[4], b'[');
}
