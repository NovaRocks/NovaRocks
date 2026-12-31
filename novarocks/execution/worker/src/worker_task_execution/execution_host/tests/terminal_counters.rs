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

use super::*;
use novarocks_execution_types::TaskExecutionCounters;

fn pause(
    slot: &Mutex<Option<Arc<CallbackGate>>>,
) -> (CallbackPause, std::sync::mpsc::Receiver<()>) {
    let (started, reached) = std::sync::mpsc::sync_channel(1);
    let gate = Arc::new(CallbackGate {
        open: Mutex::new(false),
        changed: std::sync::Condvar::new(),
        started: Mutex::new(Some(started)),
    });
    *slot.lock().unwrap() = Some(gate.clone());
    (CallbackPause(gate), reached)
}

#[test]
fn logical_terminal_refreshes_the_original_sample_before_the_independent_stop() {
    let fixture = OwnerFixture::new(44);
    let task = fixture.identity(1);
    let timeout = Duration::from_secs(5);
    let (execution, retired) = pause(&fixture.host.execution_pause);
    let (receiver, retiring) = pause(&fixture.host.retire_pause);
    let reply = fixture.create(
        &consistent_descriptor(task),
        &Body::bounded_root(novarocks_result_types::FrozenRootOutput::CountOnly, &[1]),
    );
    assert_eq!(reply.outcome(), OperationOutcome::Accepted);
    retired.recv_timeout(timeout).unwrap();
    let control = fixture.host.controls.lock().unwrap()[&task].clone();
    let measurements = control.execution_measurements().unwrap();
    let initial = measurements.snapshot();
    let source = measurements.physical_input_bytes().child();
    let bytes = source.recorder();
    let advance = |n| {
        measurements.add_cpu_time_for_test(n).unwrap();
        bytes.record_read(n, n);
        source.record_page_source(n, 0);
    };
    let matches = |sample: TaskExecutionCounters, n| {
        sample.cpu_time_nanos == Some(initial.cpu_time_nanos.unwrap() + n)
            && sample.physical_input_bytes == Some(initial.physical_input_bytes.unwrap() + n)
            && sample.physical_input_read_nanos == Some(n)
            && sample.physical_input_rows == Some(n)
            && sample.scheduled_nanos >= initial.scheduled_nanos
    };
    advance(2);
    let producer = fixture.host.statistics.lock().unwrap()[&task].clone();
    assert_eq!(
        producer.sample_execution(None),
        novarocks_worker::StatisticsSubmission::Pending
    );
    // An earlier sample may have used up this publication interval.
    fixture
        .node
        .advance_clock(novarocks_worker::METRIC_PUBLISH_MIN_INTERVAL);
    fixture
        .node
        .wait_status(fixture.node_execution, task, timeout, |status| {
            !status.is_terminal() && status.execution_counters().is_some_and(|c| matches(c, 2))
        });
    advance(7);
    drop(execution);
    retiring.recv_timeout(timeout).unwrap();
    let read = fixture.reporter(task);
    let logical = read.current().unwrap();
    assert_eq!(logical.state(), TaskState::Finished);
    assert!(matches(logical.execution_counters().unwrap(), 9));
    let before = read.convergence().unwrap();
    assert!(!before.actual_stopped());
    assert_eq!(before.final_counters(), None);
    advance(3);
    drop(receiver);
    let deadline = std::time::Instant::now() + timeout;
    loop {
        let after = read.convergence().unwrap();
        if after.actual_stopped() {
            assert!(matches(after.final_counters().unwrap(), 12));
            break;
        }
        assert!(std::time::Instant::now() < deadline, "missing actual stop");
        std::thread::yield_now();
    }
    assert_eq!(read.current().unwrap(), logical);
    fixture.abort();
}
