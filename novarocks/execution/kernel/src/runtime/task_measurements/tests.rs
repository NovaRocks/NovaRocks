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

// Private registration is visible only inside this module.
use super::*;

#[test]
fn write_effects_outlive_the_writer_and_keep_pending_changes_in_the_stop_sample() {
    let task = TaskExecutionMeasurements::default();
    let writer = task.write_effects();
    let sent = writer.begin(3);
    let other = task.write_effects().begin(2);
    assert_eq!(task.snapshot().unknown_write_rows, Some(5));
    sent.committed(3);
    drop(other);
    drop(writer);
    let final_sample = task.snapshot();
    assert_eq!(final_sample.committed_write_rows, Some(3));
    assert_eq!(final_sample.unknown_write_rows, Some(2));
}

#[test]
fn memory_samples_integrate_known_intervals_and_preserve_absent_current() {
    let now = Instant::now();
    let mut samples = MemorySamples::default();
    let initial = samples.sample(now, Some(8), 8);
    let later = samples.sample(now + std::time::Duration::from_millis(2), Some(4), 10);
    let missing = samples.sample(now + std::time::Duration::from_millis(4), None, 10);
    let resumed = samples.sample(now + std::time::Duration::from_millis(6), Some(1), 10);
    assert_eq!(initial.cumulative_user_memory_byte_millis(), Some(0.0));
    assert_eq!(later.cumulative_user_memory_byte_millis(), Some(12.0));
    assert_eq!(missing.memory_reservation_bytes(), None);
    assert_eq!(missing.cumulative_user_memory_byte_millis(), Some(12.0));
    assert_eq!(resumed.cumulative_user_memory_byte_millis(), Some(12.0));
    assert_eq!(resumed.peak_memory_reservation_bytes(), Some(10));
}

fn counter(name: &str, value: i64) -> OperatorCounter {
    OperatorCounter::new(SafeDetail::new(name).unwrap(), value)
}

#[test]
fn profile_diagnostics_cannot_replace_actual_operator_measurements() {
    let task = TaskExecutionMeasurements::default();
    let reader = task.scan_reader_measurement(2).unwrap();
    reader.reader_opened();
    for (id, rows) in [(0, 2), (1, 7)] {
        task.register_driver(id, 4)
            .add_operator(0, 2, "scan", "ScanSource", false)
            .unwrap()
            .record_output(DataVolume { rows, bytes: 0 });
    }

    let (without_profile, _) = task.operator_snapshot();
    task.attach_profile_diagnostics(vec![
        OperatorStats::new(2, SafeDetail::new("ScanSource").unwrap())
            .with_rows(99, 99)
            .with_position(OperatorPosition {
                pipeline_id: 4,
                operator_id: 0,
            })
            .with_lane_inputs(novarocks_execution_types::LaneInputStats::NotApplicable)
            .with_peak_memory_bytes(99)
            .with_counters(vec![
                counter("bytesReadExternally", 99),
                counter("bytesReadFromCache", 99),
                counter("readerOpens", 99),
                counter("ConnectorWholeFilesPruned", 3),
            ]),
    ]);
    let (with_profile, truncated) = task.operator_snapshot();
    assert!(!truncated);
    assert_eq!(without_profile[0].lane_inputs(), None);
    assert_eq!(
        without_profile[0].counters(),
        &with_profile[0].counters()[1..]
    );
    assert_eq!(
        with_profile[0].lane_inputs(),
        Some(novarocks_execution_types::LaneInputStats::NotApplicable)
    );
    assert_eq!(without_profile[0].input_rows(), Some(0));
    assert_eq!(
        with_profile[0].peak_memory_bytes(),
        without_profile[0].peak_memory_bytes()
    );
    assert_eq!(without_profile[0].output_rows(), Some(9));
    assert_eq!(
        with_profile[0].input_rows(),
        without_profile[0].input_rows()
    );
    assert_eq!(
        with_profile[0].output_rows(),
        without_profile[0].output_rows()
    );
    assert_eq!(
        with_profile[0].counters(),
        &[
            counter("ConnectorWholeFilesPruned", 3),
            counter("bytesReadExternally", 0),
            counter("bytesReadFromCache", 0),
            counter("readerCloses", 0),
            counter("readerOpens", 1),
        ]
    );
}

#[test]
fn auxiliary_registration_cannot_invent_an_instance_peak() {
    let task = TaskExecutionMeasurements::default();
    task.receiver_measurement(1).unwrap().received_rows(7);
    task.register_profile_operator(&crate::runtime::profile::CompiledOperatorProfile {
        label: "profile".to_owned(),
        sources: Box::from([novarocks_local_program::DiagnosticSourceNodeId::new(2)]),
    });
    task.attach_profile_diagnostics(vec![
        OperatorStats::new(2, SafeDetail::new("profile").unwrap()).with_peak_memory_bytes(12),
    ]);
    let (rows, truncated) = task.operator_snapshot();
    assert!(!truncated);
    assert_eq!(rows.len(), 2);
    assert!(rows.iter().all(|row| row.peak_memory_bytes().is_none()));
}

#[test]
fn too_many_profile_counters_leave_the_measured_peak_alone() {
    let sample = OperatorStats::new(1, SafeDetail::new("scan").unwrap()).with_peak_memory_bytes(64);
    let diagnostics = OperatorStats::new(1, SafeDetail::new("scan").unwrap())
        .with_peak_memory_bytes(128)
        .with_lane_inputs(novarocks_execution_types::LaneInputStats::single(7))
        .with_counters(vec![counter("optional", 7)]);
    let sample = sample.with_counters(
        (0..OPERATOR_COUNTER_BUDGET)
            .map(|index| counter(&format!("measured{index:02}"), 1))
            .collect(),
    );
    let actual = attach_diagnostics(sample, &diagnostics);
    assert_eq!(actual.peak_memory_bytes(), Some(64));
    assert_eq!(actual.lane_inputs(), diagnostics.lane_inputs());
    assert_eq!(actual.counters().len(), OPERATOR_COUNTER_BUDGET);
    assert!(
        actual
            .counters()
            .iter()
            .all(|counter| counter.name().as_str() != "optional")
    );
    assert!(actual.counters_truncated());
}

#[test]
fn operator_inventory_keeps_every_operator_and_reports_missing_metrics() {
    const NODES: i32 = 5_000;
    let task = TaskExecutionMeasurements::default();
    let driver = task.register_driver(0, 0);
    for node in (1..NODES).rev() {
        driver
            .add_operator(node as usize, node, "scan", "scan", false)
            .unwrap();
    }
    let reader = task.receiver_measurement(0).unwrap();
    reader.received_rows(u64::MAX);
    reader.received_rows(1);
    let (rows, truncated) = task.operator_snapshot();
    assert!(!truncated);
    assert!(rows.iter().map(|row| row.plan_node_id()).eq(0..NODES));
    assert!(rows[0].counters_truncated());
    assert!(rows[0].counters().is_empty());
}
