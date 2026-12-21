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
fn task_driver_range_can_end_after_the_last_signed_id_without_wrapping() {
    let state = RuntimeState::for_local_execution(None, None, None, None, None, None);
    let ctx = TaskContext::new(None, Arc::new(state), None, None, None, None);
    let last = i32::MAX as u32;
    ctx.next_driver_id.store(last - 1, Ordering::Relaxed);
    assert!(ctx.claim_driver_ids(3).is_err());
    assert_eq!(ctx.claim_driver_ids(2).unwrap(), last - 1..last + 1);
    assert!(ctx.claim_driver_ids(1).is_err());
    assert!(ctx.claim_driver_ids(usize::MAX).is_err());
    assert_eq!(ctx.next_driver_id.load(Ordering::Relaxed), last + 1);
}
