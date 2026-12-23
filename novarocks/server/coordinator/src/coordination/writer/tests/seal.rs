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

//! The first definitive prefix of a pending request decides its outcome.

use super::fixtures::*;
use novarocks_attempt::input::AttemptInput;
use novarocks_execution_types::TaskState;

#[test]
fn pending_seal_distinguishes_both_orders_in_one_turn() {
    for root_first in [true, false] {
        let mut s = Script::chain(false);
        s.apply(AttemptInput::Port(s.seal()));
        let mut frames = [
            s.status(s.root, TaskState::Finished, 4),
            s.aborted(s.siblings[0]),
        ];
        if !root_first {
            frames.reverse();
        }
        for frame in frames {
            s.frame(frame);
        }
        s.drive();
        assert_eq!(s.sealed(), Some(root_first), "{:?}", s.ports);
    }
}

#[test]
fn running_and_flushing_do_not_publish_a_successful_seal() {
    let mut s = Script::chain(false);
    s.frame(s.status(s.root, TaskState::Running, 2));
    s.apply(AttemptInput::Port(s.seal()));
    s.drive();
    assert_eq!(s.sealed(), None);
    s.frame(s.status(s.root, TaskState::Flushing, 3));
    s.drive();
    assert_eq!(s.sealed(), None);
    s.frame(s.status(s.root, TaskState::Finished, 4));
    s.drive();
    assert_eq!(s.sealed(), Some(true));
}
