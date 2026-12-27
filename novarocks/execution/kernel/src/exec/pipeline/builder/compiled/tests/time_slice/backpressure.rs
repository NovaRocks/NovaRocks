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

//! Observe actual UNNEST rows handed to the output edge while the sink is
//! waiting. Delivery alone would not detect a third page produced too early.

use std::sync::{
    Mutex,
    atomic::{AtomicBool, AtomicUsize, Ordering},
    mpsc,
};

use super::*;
use crate::{
    exec::{
        operators::family_fixture::delivery::DeliveryEvent,
        pipeline::step::{AdmissionNext, WaitFact, WaitReason},
    },
    runtime::observable::Observable,
};

fn held_unnest_tail(slice: Duration) -> Vec<Vec<Vec<Option<i64>>>> {
    let runtime = test_execution_runtime_with_slice(slice);
    let (program, oracle) = super::super::table_function::sliced_unnest_program();
    let output = DeliveryBuffer::default();
    let event = Arc::new(Observable::new());
    let open = Arc::new(AtomicBool::new(false));
    let batches_delivered = Arc::new(AtomicUsize::new(0));
    let (waiting, wait_seen) = mpsc::channel();
    let waiting = Mutex::new(Some(waiting));
    let sink = RecordingSink::new(output.clone())
        .with_observer(Arc::new({
            let batches = batches_delivered.clone();
            move |event| {
                if event == DeliveryEvent::Batch {
                    batches.fetch_add(1, Ordering::Release);
                }
            }
        }))
        .with_admission(Arc::new({
            let open = open.clone();
            let event = event.clone();
            let batches = batches_delivered.clone();
            move || {
                let observed_generation = event.generation();
                if open.load(Ordering::Acquire) || batches.load(Ordering::Acquire) == 0 {
                    return None;
                }
                if let Some(waiting) = waiting.lock().unwrap().take() {
                    let _ = waiting.send(());
                }
                Some(AdmissionNext::Wait(WaitFact {
                    reason: WaitReason::Output,
                    observable: event.clone(),
                    observed_generation,
                    deadline: None,
                }))
            }
        }));
    let four_rows = ScanOutputPolicy {
        max_rows: NonZeroU32::new(4).unwrap(),
        ..ENGINE_OUTPUT_POLICY
    };
    let profile = crate::runtime::profile::Profiler::new("blocked UNNEST");
    let prepared = prepare_delivery_with_profile(
        program.clone(),
        four_rows,
        &runtime,
        sink,
        Some(profile.clone()),
    );
    let operator = profile
        .children()
        .into_iter()
        .flat_map(|pipeline| pipeline.children())
        .flat_map(|driver| driver.children())
        .find(|operator| operator.name().starts_with("COMPILED_TABLE_FUNCTION"))
        .expect("compiled UNNEST operator profile");
    let counters = operator.get_child("CommonMetrics").unwrap();
    let running = prepared.start();
    let entered = wait_seen.recv_timeout(Duration::from_secs(5));
    // On this single-thread executor an independent original driver can finish
    // while the UNNEST holds the rest of its input. Joining it also places the
    // inspection after the original admission wait was returned.
    let barrier = prepare_delivery(
        program,
        ScanOutputPolicy {
            max_rows: NonZeroU32::new(64).unwrap(),
            ..ENGINE_OUTPUT_POLICY
        },
        &runtime,
        RecordingSink::new(DeliveryBuffer::default()),
    )
    .start();
    let barrier_status = barrier.join();
    let expanded = counters.counter_value("PullRowNum");
    let before = output.take_chunks();
    let before_eof = output.eof_count();
    let before_stop = running.stopped_fact().is_some();
    open.store(true, Ordering::Release);
    event.notify_observers();

    let result = running.join();
    let driver_exit = runtime.shutdown_driver_execution();
    let sink_exit = runtime.shutdown_sink_io();
    assert!(entered.is_ok());
    barrier_status.unwrap();
    assert!(barrier.stopped_fact().is_some());
    assert!(!before_stop);
    assert_eq!(before_eof, 0);
    assert_eq!(
        expanded,
        Some(8),
        "the edge owns the second page and no third page"
    );
    assert_eq!(counters.counter_value("PullRowNum"), Some(13));
    assert_eq!(before.len(), 1);
    assert_eq!(int64_rows(&before), oracle[..4]);
    result.unwrap();
    driver_exit.unwrap();
    sink_exit.unwrap();
    assert!(running.stopped_fact().is_some());
    let after = output.take();
    assert_eq!(after.eof, 1);
    let batches = before
        .into_iter()
        .chain(after.chunks)
        .map(|chunk| int64_rows(&[chunk]))
        .collect::<Vec<_>>();
    assert_eq!(
        batches,
        oracle.chunks(4).map(<[_]>::to_vec).collect::<Vec<_>>()
    );
    batches
}

#[test]
fn time_slice_expiry_during_real_downstream_backpressure_preserves_the_unnest_tail() {
    assert_eq!(
        held_unnest_tail(Duration::ZERO),
        held_unnest_tail(Duration::from_secs(30))
    );
}
