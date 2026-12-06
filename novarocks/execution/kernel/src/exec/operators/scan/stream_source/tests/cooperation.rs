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

use super::*;
use crate::runtime::scan_stream_metrics::{ScanStreamPending, scan_stream_pending_count};
use std::time::Instant;

#[test]
fn a_cooperating_stream_is_runnable_then_resumes_without_losing_chunks() {
    let state = RuntimeState::default();
    let control = Arc::new(StreamControl::default());
    let (mut scan, source, _) = observed_stream_scan_source_in(&control, &state);
    let (mut host, turn) = ConnectorTurnControl::new();
    let observation = host.observation();
    scan.bind_connector_turn(turn, observation.clone());
    control.push(one_row(21));
    control.push(one_row(34));
    let cooperating = scan_stream_pending_count(ScanStreamPending::Cooperate);
    let waiting = scan_stream_pending_count(ScanStreamPending::Wait);

    host.begin(Instant::now());
    let first = scan.drive_for_test(&state).unwrap();
    assert!(first.output.is_none());
    assert!(matches!(first.next, NextStep::Runnable));
    assert_eq!(observation.yields(), 1);
    assert_eq!(control.polls.load(Ordering::Acquire), 1);
    assert!(scan_stream_pending_count(ScanStreamPending::Cooperate) > cooperating);

    host.begin(Instant::now() + Duration::from_secs(3600));
    for value in [21, 34] {
        let step = scan.drive_for_test(&state).unwrap();
        assert!(matches!(step.next, NextStep::Runnable));
        assert_eq!(value_of(&step.output.unwrap()), value);
    }
    let step = scan.drive_for_test(&state).unwrap();
    assert!(step.output.is_none());
    let NextStep::Wait(wait) = step.next else {
        panic!("empty input without a new cooperation must wait on an event");
    };
    assert!(!wait.is_ready());
    assert_eq!(observation.yields(), 1);
    assert_eq!(source.claims.load(Ordering::Acquire), 1);
    assert_eq!(control.polls.load(Ordering::Acquire), 4);
    assert!(scan_stream_pending_count(ScanStreamPending::Wait) > waiting);
    control.ended.store(true, Ordering::Release);
    control.wake();
    assert!(wait.is_ready());
    assert!(matches!(
        scan.drive_for_test(&state).unwrap().next,
        NextStep::Finished
    ));
}
