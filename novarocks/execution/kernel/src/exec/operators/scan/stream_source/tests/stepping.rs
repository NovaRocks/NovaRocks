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

#[test]
fn a_filtered_empty_chunk_is_its_own_step_and_does_not_end_the_scan() {
    let state = RuntimeState::default();
    let control = Arc::new(StreamControl::default());
    let (mut scan, _, _) = observed_stream_scan_source_in(&control, &state);
    control.push(one_row(0).slice(0, 0));
    control.push(one_row(13));
    control.ended.store(true, Ordering::Release);

    let empty = scan.drive_for_test(&state).unwrap();
    assert!(empty.output.is_none());
    assert!(matches!(empty.next, NextStep::Runnable));
    assert_eq!(control.polls.load(Ordering::Acquire), 1);

    let next = scan.drive_for_test(&state).unwrap();
    assert!(matches!(next.next, NextStep::Runnable));
    assert_eq!(value_of(&next.output.unwrap()), 13);
    assert_eq!(control.polls.load(Ordering::Acquire), 2);

    let end = scan.drive_for_test(&state).unwrap();
    assert!(end.output.is_none());
    assert!(matches!(end.next, NextStep::Finished));
    assert_eq!(control.polls.load(Ordering::Acquire), 3);
}
