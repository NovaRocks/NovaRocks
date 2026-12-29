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

use novarocks_execution::runtime::task_measurements::TaskExecutionMeasurements;
use novarocks_execution_types::{OperatorCounter, SafeDetail};

fn counter(name: &str, value: i64) -> OperatorCounter {
    OperatorCounter::new(SafeDetail::new(name).unwrap(), value)
}

#[test]
fn scan_bindings_share_sources_but_keep_their_own_physical_input() {
    let task = TaskExecutionMeasurements::default();
    let input = task.physical_input_bytes();
    let bind = || {
        task.scan_reader_measurement(7)
            .unwrap()
            .bind_reader_input(&input)
    };
    let cold = bind();
    let hot = bind();
    task.scan_reader_measurement(8).unwrap();

    cold.recorder().record_external(1 << 20);
    cold.recorder().record(65536);
    hot.recorder().record_cache(65536);
    hot.recorder().record(65536);
    assert_eq!(cold.snapshot(), Some(65536));
    assert_eq!(hot.snapshot(), Some(65536));
    assert_eq!(task.snapshot().physical_input_bytes, Some(131072));

    let (rows, truncated) = task.operator_snapshot();
    assert!(!truncated);
    assert_eq!(rows.len(), 2);
    assert!(rows.iter().all(|row| !row.counters_truncated()));
    for (row, external, cache) in [(&rows[0], 1 << 20, 65536), (&rows[1], 0, 0)] {
        assert_eq!(
            row.counters(),
            &[
                counter("bytesReadExternally", external),
                counter("bytesReadFromCache", cache),
                counter("readerCloses", 0),
                counter("readerOpens", 0),
            ]
        );
    }
}

#[test]
fn unavailable_scan_sources_are_omitted_individually_and_mark_the_row_truncated() {
    let task = TaskExecutionMeasurements::default();
    let input = task.physical_input_bytes();
    let bind = |node| {
        task.scan_reader_measurement(node)
            .unwrap()
            .bind_reader_input(&input)
            .recorder()
    };
    let first = bind(1);
    first.record_external(i64::MAX as u64 + 1);
    first.record_cache(7);
    first.record(7);
    let second = bind(2);
    second.record_cache(u64::MAX);
    second.record_cache(1);
    second.record_external(i64::MAX as u64);

    let (rows, truncated) = task.operator_snapshot();
    assert!(!truncated);
    assert_eq!(rows.len(), 2);
    for (row, available) in [
        (&rows[0], counter("bytesReadFromCache", 7)),
        (&rows[1], counter("bytesReadExternally", i64::MAX)),
    ] {
        assert!(row.counters_truncated());
        assert_eq!(
            row.counters(),
            &[
                available,
                counter("readerCloses", 0),
                counter("readerOpens", 0)
            ]
        );
    }
    assert_eq!(task.snapshot().physical_input_bytes, Some(7));
}
