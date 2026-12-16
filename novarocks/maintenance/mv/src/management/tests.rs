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

use super::{EffectDisposition::*, StatementMutation};

#[test]
fn only_the_original_send_can_settle_and_unknown_is_statement_local() {
    let mut attempt = StatementMutation::new([1; 16]);
    assert!(attempt.finish(KnownCommitted).is_err());
    assert!(attempt.mark_send_possible([2; 16]).is_err());
    attempt.mark_send_possible([1; 16]).unwrap();
    assert!(attempt.mark_send_possible([1; 16]).is_err());
    attempt.finish(CommitUnknown).unwrap();
    assert!(attempt.finish(KnownCommitted).is_err());
    let mut later = StatementMutation::new([2; 16]);
    later.mark_send_possible([2; 16]).unwrap();
    later.finish(KnownCommitted).unwrap();
}
#[test]
fn a_cancellation_before_send_cannot_be_replayed() {
    let mut attempt = StatementMutation::new([1; 16]);
    attempt.finish(KnownUncommitted).unwrap();
    assert!(attempt.mark_send_possible([1; 16]).is_err());
}
