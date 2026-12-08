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

use std::sync::{Mutex, mpsc};

use super::*;
use crate::exec::operators::family_fixture::delivery::DeliveryEvent;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Driver {
    HotProbe,
    Short,
}

fn delivery_order(slice: Duration) -> Vec<(Driver, DeliveryEvent)> {
    let runtime = test_execution_runtime_with_slice(slice);
    let (hot_probe, expected) = super::super::super::join_tests::sliced_probe_program();
    let (short, short_rows) = super::super::table_function::sliced_unnest_program();
    let hot_output = DeliveryBuffer::default();
    let short_output = DeliveryBuffer::default();
    let events = Arc::new(Mutex::new(Vec::new()));
    let (first_batch, first_batch_received) = mpsc::channel();
    let (release, released) = mpsc::channel::<()>();
    let first = Mutex::new(Some((first_batch, released)));
    let hot_sink = RecordingSink::new(hot_output.clone()).with_observer(Arc::new({
        let events = events.clone();
        move |event| {
            events.lock().unwrap().push((Driver::HotProbe, event));
            if event == DeliveryEvent::Batch
                && let Some((sent, permit)) = first.lock().unwrap().take()
            {
                let _ = sent.send(());
                let _ = permit.recv();
            }
        }
    }));
    let short_sink = RecordingSink::new(short_output.clone()).with_observer(Arc::new({
        let events = events.clone();
        move |event| events.lock().unwrap().push((Driver::Short, event))
    }));
    let hot = prepare_delivery(
        hot_probe,
        ScanOutputPolicy {
            max_rows: NonZeroU32::new(4).unwrap(),
            ..ENGINE_OUTPUT_POLICY
        },
        &runtime,
        hot_sink,
    );
    let short = prepare_delivery(
        short,
        ScanOutputPolicy {
            max_rows: NonZeroU32::new(64).unwrap(),
            ..ENGINE_OUTPUT_POLICY
        },
        &runtime,
        short_sink,
    );

    let hot_running = hot.start();
    let had_hot_output = first_batch_received
        .recv_timeout(Duration::from_secs(5))
        .is_ok();
    // The original probe driver is still executing its first delivery step.
    // Submit the short driver before allowing the probe to make its next
    // scheduling decision on the same one-worker queue.
    let short_running = short.start();
    drop(release);
    let hot_result = hot_running.join();
    let short_result = short_running.join();
    let threads_result = runtime.shutdown_driver_execution();
    let io_result = runtime.shutdown_sink_io();

    assert!(had_hot_output);
    hot_result.unwrap();
    short_result.unwrap();
    threads_result.unwrap();
    io_result.unwrap();
    assert!(hot_running.stopped_fact().is_some());
    assert!(short_running.stopped_fact().is_some());
    assert_eq!(short_running.submitted_driver_count(), 1);
    let hot = hot_output.take();
    let short = short_output.take();
    assert_eq!(hot.eof, 1);
    assert_eq!(short.eof, 1);
    assert_eq!(
        hot.chunks.iter().map(Chunk::len).sum::<usize>(),
        expected.len()
    );
    assert!(hot.chunks.len() > 2);
    assert_eq!(int64_rows(&short.chunks), short_rows);
    std::mem::take(&mut *events.lock().unwrap())
}

#[test]
fn an_eligible_short_driver_runs_before_a_hot_probe_drains_with_zero_time_slice() {
    let events = delivery_order(Duration::ZERO);
    assert_eq!(
        events.first(),
        Some(&(Driver::HotProbe, DeliveryEvent::Batch))
    );
    let short_finishes = events
        .iter()
        .position(|event| *event == (Driver::Short, DeliveryEvent::Eof))
        .unwrap();
    let hot_finishes = events
        .iter()
        .position(|event| *event == (Driver::HotProbe, DeliveryEvent::Eof))
        .unwrap();
    assert!(short_finishes < hot_finishes, "{events:?}");
}

#[test]
fn a_large_slice_keeps_runnable_hot_probe_work_in_the_current_turn() {
    let events = delivery_order(Duration::from_secs(30));
    let short_starts = events
        .iter()
        .position(|event| *event == (Driver::Short, DeliveryEvent::Batch))
        .unwrap();
    let hot_finishes = events
        .iter()
        .position(|event| *event == (Driver::HotProbe, DeliveryEvent::Eof))
        .unwrap();
    assert!(hot_finishes < short_starts, "{events:?}");
}
