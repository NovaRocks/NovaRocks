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

use super::fixtures::*;
use arrow_array::Int32Array;
use novarocks_functions::*;
use novarocks_scalar_types::WindowFrameExclusion::NoOthers;
use std::sync::Arc;

fn ranks(name: &str, arguments: &[FunctionArgument], peers: &[usize]) -> Vec<f64> {
    let prepared = prepare(name, arguments, false);
    let class = prepared
        .access()
        .classify(true, prepared.contract().options(), [None; 2]);
    let control = testkit::EvaluationRecorder::new(false, None);
    let mut cursor = prepared
        .start_stream(
            WindowInvocationContext::partition(0, 0),
            class,
            Arc::new(testkit::CountingAllocator::new(usize::MAX)),
            &control,
        )
        .unwrap();
    let input = Segments::new(
        peers
            .iter()
            .map(|&len| {
                let values: arrow_array::ArrayRef = Arc::new(Int32Array::from(vec![0; len + 1]));
                vec![values]
            })
            .collect(),
    );
    let mut results = Vec::new();
    let mut start = 0;
    for (ordinal, &len) in peers.iter().enumerate() {
        let end = start + len;
        for position in start..end {
            let mut current = row(position, 0..end, NoOthers);
            current.peer_ordinal = ordinal;
            current.peer = WindowRowRange { start, end };
            let result = advance(cursor.as_mut(), &input, current, 0, &control).unwrap();
            results.push(match result {
                WindowProgress::Complete(WindowRowResult::Int64(value)) => value as f64,
                WindowProgress::Complete(WindowRowResult::Float64(value)) => value,
                _ => panic!("rank did not return an immediate number"),
            });
        }
        start = end;
    }
    results
}

#[test]
fn ranks_use_the_current_position_and_complete_peer_geometry() {
    for (name, expected) in [
        ("row_number", [1., 2., 3., 4., 5., 6.]),
        ("rank", [1., 1., 3., 4., 4., 4.]),
        ("dense_rank", [1., 1., 2., 3., 3., 3.]),
        ("percent_rank", [0., 0., 2. / 5., 3. / 5., 3. / 5., 3. / 5.]),
        ("cume_dist", [2. / 6., 2. / 6., 3. / 6., 1., 1., 1.]),
    ] {
        assert_eq!(ranks(name, &[], &[2, 1, 3]), expected);
    }
    assert_eq!(ranks("percent_rank", &[], &[1]), [0.0]);
}

#[test]
fn ntile_respects_partition_size_and_distributes_remainders_first() {
    for (buckets, expected) in [
        (4, [1., 1., 2., 2., 3., 4.]),
        (9, [1., 2., 3., 4., 5., 6.]),
        (i64::MAX, [1., 2., 3., 4., 5., 6.]),
    ] {
        assert_eq!(ranks("ntile", &[bigint(buckets)], &[2, 1, 3]), expected);
    }
}
