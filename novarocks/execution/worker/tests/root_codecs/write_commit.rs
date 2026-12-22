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

//! Module-only PreparedWriteCommitV1 codec evidence: exact records, limits
//! refused before a byte is written, bounded turns and no cursor allocation.

use super::no_allocation;
use std::sync::Arc;

use arrow::array::{
    ArrayRef, BinaryArray, FixedSizeBinaryBuilder, Int8Array, Int32Array, Int64Array, RecordBatch,
};
use arrow::datatypes::{DataType, Field, Schema};
use novarocks_connector_api::connector::write_stack::{RootRowKind, root_write_result_schema};
use novarocks_result_render::RenderTurnStatus;
use novarocks_rpc_codec::root_write_commit_codec::*;
use novarocks_worker_execution::root_write_commit_codec::*;

#[derive(Clone)]
enum ExpectedRecord {
    RowCount(i64),
    DeleteVerification([i64; 3], [u8; 16]),
    Fragment(i32, Vec<u8>),
    Artifact(i32, Vec<Option<Vec<u8>>>),
    /// Raw kind and presence, for shape refusals.
    Raw {
        kind: i8,
        target: Option<i32>,
        count: Option<i64>,
        fragment: Option<Vec<u8>>,
    },
}

fn artifact(target: i32, bodies: &[&[u8]]) -> ExpectedRecord {
    ExpectedRecord::Artifact(target, bodies.iter().map(|b| Some(b.to_vec())).collect())
}
fn batch(rows: &[ExpectedRecord]) -> RecordBatch {
    let width = rows
        .iter()
        .map(|row| match row {
            ExpectedRecord::Artifact(_, bodies) => bodies.len(),
            _ => 0,
        })
        .max()
        .unwrap_or(0);
    let schema = root_write_result_schema(width);
    let mut requested = Vec::new();
    let mut matched = Vec::new();
    let mut insufficient = Vec::new();
    let mut fingerprints = FixedSizeBinaryBuilder::with_capacity(rows.len(), 16);
    let mut kinds = Vec::new();
    let mut targets = Vec::new();
    let mut counts = Vec::new();
    let mut fragments: Vec<Option<Vec<u8>>> = Vec::new();
    let mut statistics = vec![Vec::new(); width];
    for row in rows {
        if let ExpectedRecord::DeleteVerification(counts, fingerprint) = row {
            requested.push(Some(counts[0]));
            matched.push(Some(counts[1]));
            insufficient.push(Some(counts[2]));
            fingerprints.append_value(fingerprint).unwrap();
        } else {
            requested.push(None);
            matched.push(None);
            insufficient.push(None);
            fingerprints.append_null();
        }
        let (kind, target, count, fragment, artifact) = match row.clone() {
            ExpectedRecord::RowCount(count) => (1, None, Some(count), None, None),
            ExpectedRecord::DeleteVerification(_, _) => (4, None, None, None, None),
            ExpectedRecord::Fragment(target, bytes) => (2, Some(target), None, Some(bytes), None),
            ExpectedRecord::Artifact(target, bodies) => (3, Some(target), None, None, Some(bodies)),
            ExpectedRecord::Raw {
                kind,
                target,
                count,
                fragment,
            } => (kind, target, count, fragment, None),
        };
        kinds.push(kind);
        targets.push(target);
        counts.push(count);
        fragments.push(fragment);
        for (i, column) in statistics.iter_mut().enumerate() {
            column.push(artifact.as_ref().and_then(|b| b.get(i)).cloned().flatten());
        }
    }
    let mut columns: Vec<ArrayRef> = vec![
        Arc::new(Int8Array::from(kinds)),
        Arc::new(Int32Array::from(targets)),
        Arc::new(Int64Array::from(counts)),
        Arc::new(BinaryArray::from_iter(fragments)),
        Arc::new(Int64Array::from(requested)),
        Arc::new(Int64Array::from(matched)),
        Arc::new(Int64Array::from(insufficient)),
        Arc::new(fingerprints.finish()),
    ];
    columns.extend(
        statistics
            .into_iter()
            .map(|values| Arc::new(BinaryArray::from_iter(values)) as ArrayRef),
    );
    RecordBatch::try_new(schema, columns).unwrap()
}

struct Encoded {
    bytes: Vec<u8>,
    totals: WriteCommitTotals,
    completed: u64,
    error: Option<WriteCommitCodecError>,
}
fn encode(batch: RecordBatch, totals: WriteCommitTotals, output: usize) -> Encoded {
    let mut encoder = WriteCommitEncoder::try_new(batch, totals).unwrap();
    let mut buffer = vec![0_u8; output];
    let mut encoded = Encoded {
        bytes: Vec::new(),
        totals,
        completed: 0,
        error: None,
    };
    loop {
        let turn = no_allocation(|| encoder.step(&mut buffer));
        let turn = match turn {
            Ok(turn) => turn,
            Err(error) => {
                encoded.error = Some(error);
                encoded.totals = encoder.totals();
                return encoded;
            }
        };
        assert!(turn.examined_bytes <= WRITE_COMMIT_TURN_BYTES);
        assert!(turn.visited_cells <= WRITE_COMMIT_TURN_WORK);
        encoded
            .bytes
            .extend_from_slice(&buffer[..turn.emitted_bytes]);
        encoded.completed += turn.completed_rows;
        if turn.status == RenderTurnStatus::InputComplete {
            encoded.totals = encoder.totals();
            return encoded;
        }
    }
}
fn records(mut bytes: &[u8]) -> Vec<(WriteCommitRecordHeader, Vec<u8>)> {
    let mut out = Vec::new();
    while !bytes.is_empty() {
        let header = WriteCommitRecordHeader::parse(bytes).unwrap();
        let record = &bytes[..header.record_bytes()];
        header.validate_record_bytes(record.len()).unwrap();
        out.push((header, record[WRITE_COMMIT_HEADER_BYTES..].to_vec()));
        bytes = &bytes[header.record_bytes()..];
    }
    out
}

#[test]
fn one_row_per_target_yields_manifest_records_and_counts_only_complete_frames() {
    let rows = [
        ExpectedRecord::RowCount(11),
        ExpectedRecord::Fragment(1, vec![23]),
        artifact(0, &[b"Sa", b"Sb", b"Sc"]),
        artifact(1, &[b"Tb", b"Ta"]),
        ExpectedRecord::DeleteVerification([6, 5, 1], [4; 16]),
    ];
    let whole = encode(batch(&rows), WriteCommitTotals::default(), 65536);
    assert_eq!(whole.error, None);
    whole.totals.finish().unwrap();
    assert_eq!(whole.completed, 8);
    let encoded = records(&whole.bytes);
    assert_eq!(encoded[0].0.row_count(), 11);
    assert_eq!(encoded[1].0.target(), 1);
    assert_eq!(encoded[1].1, [23]);
    for (i, (target, ordinal, body)) in [
        (0, 0, b"Sa"),
        (0, 1, b"Sb"),
        (0, 2, b"Sc"),
        (1, 0, b"Tb"),
        (1, 1, b"Ta"),
    ]
    .into_iter()
    .enumerate()
    {
        let (h, v) = &encoded[i + 2];
        assert_eq!(h.kind(), RootRowKind::ArtifactDraft);
        assert_eq!(
            (h.target(), h.artifact_ordinal(), h.record_bytes()),
            (target, ordinal, 38)
        );
        assert_eq!(v, body);
    }
    for output in [1, 37, 38, 73 + 38] {
        let split = encode(batch(&rows), WriteCommitTotals::default(), output);
        assert_eq!(split.error, None);
        assert_eq!(split.completed, 8);
        assert_eq!(split.bytes, whole.bytes);
    }
}
#[test]
fn null_padding_yields_and_resumes_without_recounting_or_reading_the_tail_of_fixed_rows() {
    let mut bodies = vec![None; WRITE_COMMIT_TURN_WORK * 3];
    bodies[0] = Some(b"only".to_vec());
    let b = batch(&[
        ExpectedRecord::Artifact(5, bodies),
        ExpectedRecord::RowCount(3),
    ]);
    let mut encoder =
        no_allocation(|| WriteCommitEncoder::try_new(b, WriteCommitTotals::default())).unwrap();
    let mut out = [0; 256];
    let first = no_allocation(|| encoder.step(&mut out)).unwrap();
    assert_eq!(first.status, RenderTurnStatus::Yielded);
    assert_eq!(first.completed_rows, 1);
    let view = WriteCommitRecordView::parse(&out[..first.emitted_bytes]).unwrap();
    assert_eq!(
        (view.header().target(), view.header().artifact_ordinal()),
        (5, 0)
    );
    assert_eq!(view.body(), b"only");
    let middle = no_allocation(|| encoder.step(&mut out)).unwrap();
    assert_eq!(middle.visited_cells, WRITE_COMMIT_TURN_WORK);
    assert_eq!((middle.emitted_bytes, middle.completed_rows), (0, 0));
    assert_eq!(middle.status, RenderTurnStatus::Yielded);
    let mut completed = 0;
    for _ in 0..2 {
        let turn = no_allocation(|| encoder.step(&mut out)).unwrap();
        completed += turn.completed_rows;
        if turn.status == RenderTurnStatus::InputComplete {
            assert_eq!(completed, 1);
            encoder.totals().finish().unwrap();
            return;
        }
    }
    panic!("a fixed row should only visit the prefix");
}

#[test]
fn tiny_outputs_and_large_bodies_produce_identical_bytes_in_bounded_turns() {
    let body = vec![0x5a; 200 * 1024];
    let rows = [
        artifact(1, &[&body]),
        ExpectedRecord::Fragment(1, vec![9; 70 * 1024]),
        ExpectedRecord::RowCount(0),
    ];
    let whole = encode(batch(&rows), WriteCommitTotals::default(), 1 << 20);
    let tiny = encode(batch(&rows), WriteCommitTotals::default(), 7);
    assert!(whole.error.is_none() && tiny.error.is_none());
    assert_eq!(whole.bytes, tiny.bytes);
    assert_eq!(records(&whole.bytes)[0].1.len(), body.len());
}

#[test]
fn write_statistics_preserves_a_body_wider_than_the_old_packet_limit() {
    let body = vec![0x5a; 24 << 20];
    let rows = [artifact(1, &[&body]), ExpectedRecord::RowCount(0)];
    let output = encode(batch(&rows), WriteCommitTotals::default(), 1 << 20);
    assert!(output.error.is_none());
    output.totals.finish().unwrap();
    let records = records(&output.bytes);
    assert_eq!(records[0].0.body_bytes(), body.len());
    assert_eq!(&records[0].1[..], body.as_slice());
}

#[test]
fn a_second_summary_is_refused_before_its_header_and_across_batches() {
    let encoded = encode(
        batch(&[ExpectedRecord::RowCount(1), ExpectedRecord::RowCount(2)]),
        WriteCommitTotals::default(),
        1 << 20,
    );
    // The failing turn's output is discarded by its owner; only the first
    // SUMMARY completed, and the second was refused at its preflight.
    assert_eq!(
        encoded.error,
        Some(WriteCommitCodecError::DuplicateRowCount)
    );
    assert!(encoded.totals.row_count_seen());
    let first = encode(
        batch(&[ExpectedRecord::RowCount(1)]),
        WriteCommitTotals::default(),
        1 << 20,
    );
    let second = encode(batch(&[ExpectedRecord::RowCount(1)]), first.totals, 1 << 20);
    assert_eq!(second.error, Some(WriteCommitCodecError::DuplicateRowCount));
    assert!(second.bytes.is_empty());
    assert_eq!(
        WriteCommitTotals::default().finish(),
        Err(WriteCommitCodecError::MissingRowCount)
    );
}

#[test]
fn fragments_larger_than_one_mib_and_more_than_16384_records_are_emitted() {
    let mut fragments = vec![ExpectedRecord::Fragment(1, vec![1]); 16_384];
    let large = vec![7; 1024 * 1024 + 1];
    fragments.push(ExpectedRecord::Fragment(1, large.clone()));
    let encoded = encode(batch(&fragments), WriteCommitTotals::default(), 1 << 20);
    assert!(encoded.error.is_none());
    let observed = records(&encoded.bytes);
    assert_eq!(observed.len(), fragments.len());
    assert_eq!(observed.last().unwrap().1, large);
}

#[test]
fn shapes_and_targets_are_refused_before_emission() {
    let cases = [
        (
            ExpectedRecord::Raw {
                kind: 1,
                target: Some(1),
                count: Some(1),
                fragment: None,
            },
            WriteCommitCodecError::Shape,
        ),
        (
            ExpectedRecord::Raw {
                kind: 9,
                target: None,
                count: Some(1),
                fragment: None,
            },
            WriteCommitCodecError::Kind,
        ),
        (
            ExpectedRecord::RowCount(-1),
            WriteCommitCodecError::RowCount,
        ),
        (
            ExpectedRecord::Fragment(-3, vec![1]),
            WriteCommitCodecError::Target,
        ),
        (artifact(-1, &[b"x"]), WriteCommitCodecError::Target),
    ];
    for (row, error) in cases {
        let encoded = encode(batch(&[row]), WriteCommitTotals::default(), 1 << 20);
        assert_eq!(encoded.error, Some(error));
        assert!(encoded.bytes.is_empty(), "{error:?} emitted bytes");
    }
}

#[test]
fn foreign_schema_is_refused_at_construction() {
    let schema = Arc::new(Schema::new(vec![Field::new("kind", DataType::Int8, false)]));
    let foreign =
        RecordBatch::try_new(schema, vec![Arc::new(Int8Array::from(vec![1])) as ArrayRef]).unwrap();
    assert!(matches!(
        WriteCommitEncoder::try_new(foreign, WriteCommitTotals::default()),
        Err(WriteCommitCodecError::Schema)
    ));
}

#[test]
fn header_parse_refuses_forged_declarations() {
    let encoded = encode(
        batch(&[ExpectedRecord::Fragment(1, b"x".to_vec())]),
        WriteCommitTotals::default(),
        1 << 20,
    );
    let header = encoded.bytes[..WRITE_COMMIT_HEADER_BYTES].to_vec();
    assert!(WriteCommitRecordHeader::parse(&header).is_ok());
    let forged = |at: usize, value: u8| {
        let mut bytes = header.clone();
        bytes[at] = value;
        WriteCommitRecordHeader::parse(&bytes)
    };
    assert_eq!(forged(0, b'Q'), Err(WriteCommitCodecError::HeaderVersion));
    assert_eq!(forged(10, 1), Err(WriteCommitCodecError::HeaderVersion));
    assert_eq!(forged(8, 7), Err(WriteCommitCodecError::Kind));
    assert_eq!(forged(4, 0), Err(WriteCommitCodecError::RecordLength));
    // A fragment record that also declares an artifact ordinal.
    assert_eq!(forged(28, 1), Err(WriteCommitCodecError::Shape));
    assert_eq!(
        WriteCommitRecordHeader::parse(&header[..WRITE_COMMIT_HEADER_BYTES - 1]),
        Err(WriteCommitCodecError::TruncatedHeader)
    );
    let parsed = WriteCommitRecordHeader::parse(&header).unwrap();
    assert_eq!(
        parsed.validate_record_bytes(WRITE_COMMIT_HEADER_BYTES),
        Err(WriteCommitCodecError::TruncatedRecord)
    );
    assert_eq!(
        parsed.validate_record_bytes(WRITE_COMMIT_HEADER_BYTES + 2),
        Err(WriteCommitCodecError::TrailingRecordBytes)
    );
}

#[test]
fn record_views_use_a_checked_total_and_non_applicable_words_must_be_zero() {
    assert_eq!(
        WriteCommitRecordHeader::artifact(0, 1, u32::MAX as usize),
        Err(WriteCommitCodecError::RecordLength)
    );
    let mut record = WriteCommitRecordHeader::artifact(5, 17, 3)
        .unwrap()
        .bytes()
        .to_vec();
    record.extend_from_slice(b"xyz");
    assert_eq!(&record[28..36], &[17, 0, 0, 0, 3, 0, 0, 0]);
    let view = WriteCommitRecordView::parse(&record).unwrap();
    assert_eq!(view.header().target(), 5);
    assert_eq!(view.header().artifact_ordinal(), 17);
    assert_eq!(view.body(), b"xyz");
    for at in [16, 24] {
        let mut raw = record.clone();
        raw[at] = 1;
        assert_eq!(
            WriteCommitRecordView::parse(&raw).unwrap_err(),
            WriteCommitCodecError::Shape
        );
    }
}

#[test]
fn deletion_verification_roundtrips_fixed_little_endian_payload_across_one_byte_turns() {
    let rows = [
        ExpectedRecord::RowCount(7),
        ExpectedRecord::DeleteVerification([3, 2, 1], [9; 16]),
    ];
    let output = encode(batch(&rows), WriteCommitTotals::default(), 1);
    assert_eq!(output.error, None);
    output.totals.finish().unwrap();
    let first = WriteCommitRecordHeader::parse(&output.bytes)
        .unwrap()
        .record_bytes();
    let record = &output.bytes[first..];
    let view = WriteCommitRecordView::parse(record).unwrap();
    assert_eq!(view.header().kind(), RootRowKind::DeleteVerification);
    assert_eq!(record.len(), 36 + 40);
    assert_eq!(&record[36..44], &[3, 0, 0, 0, 0, 0, 0, 0]);
    assert_eq!(&record[44..52], &[2, 0, 0, 0, 0, 0, 0, 0]);
    assert_eq!(&record[52..60], &[1, 0, 0, 0, 0, 0, 0, 0]);
    assert_eq!(&record[60..76], &[9; 16]);
    assert_eq!(
        view.delete_verification().unwrap().into_wire(),
        ([3, 2, 1], [9; 16])
    );
    let mut negative = record.to_vec();
    negative[36..44].copy_from_slice(&(-1i64).to_le_bytes());
    assert_eq!(
        WriteCommitRecordView::parse(&negative).unwrap_err(),
        WriteCommitCodecError::DeleteVerificationCount
    );
}

#[test]
fn duplicate_or_negative_verification_is_refused_before_its_header() {
    let good = [
        ExpectedRecord::RowCount(0),
        ExpectedRecord::DeleteVerification([0; 3], [0; 16]),
    ];
    let prefix = encode(batch(&good), WriteCommitTotals::default(), 7);
    let mut duplicate =
        WriteCommitEncoder::try_new(batch(&[good[1].clone()]), prefix.totals).unwrap();
    let mut untouched = [0xA5; 64];
    assert_eq!(
        duplicate.step(&mut untouched).unwrap_err(),
        WriteCommitCodecError::DuplicateDeleteVerification
    );
    assert_eq!(untouched, [0xA5; 64]);
    for counts in [[-1, 0, 0], [0, -1, 0], [0, 0, -1]] {
        let output = encode(
            batch(&[ExpectedRecord::DeleteVerification(counts, [0; 16])]),
            WriteCommitTotals::default(),
            1,
        );
        assert_eq!(
            output.error,
            Some(WriteCommitCodecError::DeleteVerificationCount)
        );
        assert!(output.bytes.is_empty());
    }
}
