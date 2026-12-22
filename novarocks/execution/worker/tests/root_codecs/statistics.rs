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

use super::no_allocation;
use arrow::array::{ArrayRef, BinaryArray, Int32Array, RecordBatch};
use arrow::datatypes::{DataType, Field, Schema};
use novarocks_rpc_codec::root_statistics_codec::*;
use novarocks_worker_execution::root_statistics_codec::*;
use std::sync::Arc;

fn batch(bodies: &[Option<&[u8]>]) -> RecordBatch {
    let fields = bodies
        .iter()
        .enumerate()
        .map(|(i, _)| Field::new(format!("analyze_body_{i}"), DataType::Binary, true))
        .collect::<Vec<_>>();
    let columns = bodies
        .iter()
        .map(|body| Arc::new(BinaryArray::from(vec![*body])) as ArrayRef)
        .collect();
    RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).unwrap()
}
fn encode(batch: RecordBatch, output_size: usize) -> (Vec<u8>, StatisticsCodecTotals, usize) {
    let mut encoder = no_allocation(|| {
        StatisticsArtifactEncoder::try_new(batch, StatisticsCodecTotals::default())
    })
    .unwrap();
    let mut output = vec![0; output_size];
    let mut bytes = Vec::new();
    let mut rows = 0;
    let mut turns = 0;
    loop {
        turns += 1;
        assert!(turns <= 100_000, "cursor failed to make bounded progress");
        let turn = no_allocation(|| encoder.step(&mut output)).unwrap();
        assert!(turn.examined_bytes <= STATISTICS_TURN_BYTES);
        assert!(turn.work <= STATISTICS_TURN_WORK);
        assert!(turn.emitted_bytes <= turn.examined_bytes);
        bytes.extend_from_slice(&output[..turn.emitted_bytes]);
        rows += turn.completed_rows;
        if turn.status == StatisticsCodecStatus::InputComplete {
            break;
        }
        assert!(turn.work > 0 || turn.emitted_bytes > 0);
    }
    assert_eq!(rows as usize, encoder.totals().rows);
    (bytes, encoder.totals(), turns)
}

#[test]
fn sliced_binary_columns_are_emitted_in_manifest_order() {
    let batch = RecordBatch::try_from_iter(["a", "b", "c"].into_iter().zip(
        [b"Sa", b"Sb", b"Sc"].map(|value| {
            Arc::new(BinaryArray::from_vec(vec![b"skip", value, b"skip"]).slice(1, 1)) as ArrayRef
        }),
    ))
    .unwrap();
    let expected = [0, 1, 2]
        .into_iter()
        .flat_map(|i| [83, 84, 65, 49, 14, 0, 0, 0, i, 0, 0, 0, b'S', b'a' + i])
        .collect::<Vec<_>>();
    for output in [1, 12, 14, 15, 42, 1024] {
        let (bytes, totals, _) = encode(batch.clone(), output);
        assert_eq!(bytes, expected);
        assert_eq!(
            totals,
            StatisticsCodecTotals {
                rows: 3,
                body_bytes: 6
            }
        );
    }
}

#[test]
fn malformed_or_overflowing_records_are_refused() {
    use StatisticsCodecError::*;
    let header = StatisticsArtifactHeader::try_new(17, 5).unwrap().bytes();
    for n in 0..header.len() {
        assert_eq!(
            no_allocation(|| StatisticsArtifactHeader::parse(&header[..n])),
            Err(TruncatedHeader)
        );
    }
    let mut bytes = header;
    bytes[0] = 0;
    assert_eq!(StatisticsArtifactHeader::parse(&bytes), Err(HeaderVersion));
    bytes = header;
    bytes[4] = 11;
    assert_eq!(StatisticsArtifactHeader::parse(&bytes), Err(RecordLength));
    for n in [usize::MAX, u32::MAX as usize - 11] {
        assert_eq!(StatisticsArtifactHeader::try_new(0, n), Err(RecordLength));
    }
    let max = StatisticsArtifactHeader::try_new(u32::MAX as usize, u32::MAX as usize - 12).unwrap();
    assert_eq!(StatisticsArtifactHeader::parse(&max.bytes()), Ok(max));
    assert_eq!(
        StatisticsArtifactRecordView::parse(&header).unwrap_err(),
        TruncatedRecord
    );
    let bytes = [header.as_slice(), b"123456"].concat();
    assert_eq!(
        StatisticsArtifactRecordView::parse(&bytes).unwrap_err(),
        TrailingRecordBytes
    );
}

#[test]
fn resumable_body_and_cancellation_preserve_complete_record_counts() {
    let body = vec![5; 24 << 20];
    let input = batch(&[Some(&[]), Some(&body)]);
    let mut cursor = StatisticsArtifactEncoder::try_new(input.clone(), Default::default()).unwrap();
    assert_eq!(
        cursor.step(&mut []).unwrap().status,
        StatisticsCodecStatus::NeedsOutput
    );
    assert_eq!(cursor.step(&mut [0; 25]).unwrap().completed_rows, 1);
    cursor.cancel();
    assert_eq!(
        cursor.step(&mut [0; 1]).unwrap_err(),
        StatisticsCodecError::Cancelled
    );
    let (bytes, totals, turns) = encode(input, 1 << 20);
    assert!(turns > 24);
    assert_eq!(
        totals,
        StatisticsCodecTotals {
            rows: 2,
            body_bytes: body.len()
        }
    );
    let view = StatisticsArtifactRecordView::parse(&bytes[12..]).unwrap();
    assert_eq!(view.ordinal(), 1);
    assert_eq!(view.body(), body);
}

#[test]
fn invalid_input_or_totals_stop_before_emitting_the_record() {
    use StatisticsCodecError::*;
    let foreign =
        RecordBatch::try_from_iter([("x", Arc::new(Int32Array::from(vec![1])) as ArrayRef)])
            .unwrap();
    assert!(matches!(
        StatisticsArtifactEncoder::try_new(foreign, Default::default()),
        Err(Schema)
    ));
    for (value, rows, body_bytes, error) in [
        (None, 0, 0, NullValue),
        (Some(b"a".as_slice()), usize::MAX, 0, RowCountOverflow),
        (Some(b"a".as_slice()), 0, usize::MAX, ByteCountOverflow),
    ] {
        let totals = StatisticsCodecTotals { rows, body_bytes };
        let mut encoder = StatisticsArtifactEncoder::try_new(batch(&[value]), totals).unwrap();
        let mut output = [42; 32];
        assert_eq!(no_allocation(|| encoder.step(&mut output)), Err(error));
        assert_eq!(output, [42; 32]);
        assert_eq!(encoder.totals(), totals);
        assert_eq!(encoder.step(&mut output), Err(Failed));
    }
}

#[test]
fn wide_row_yields_at_work_boundary_and_empty_batch_is_complete() {
    let width = 4 * STATISTICS_TURN_WORK + 1;
    let batch = batch(&vec![Some(b"".as_slice()); width]);
    let (bytes, totals, turns) = encode(batch.clone(), 1 << 20);
    assert_eq!(totals.rows, width);
    assert_eq!(turns, width.div_ceil(STATISTICS_TURN_WORK));
    let (records, tail) = bytes.as_chunks::<STATISTICS_HEADER_BYTES>();
    assert!(tail.is_empty());
    assert_eq!(records.len(), width);
    for (ordinal, record) in records.iter().enumerate() {
        assert_eq!(
            StatisticsArtifactRecordView::parse(record)
                .unwrap()
                .ordinal(),
            ordinal
        );
    }
    assert_eq!(
        encode(batch.slice(0, 0), 0),
        (vec![], StatisticsCodecTotals::default(), 1)
    );
}
