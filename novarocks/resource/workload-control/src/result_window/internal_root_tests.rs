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
use crate::{WorkClass, WorkRequest, WorkloadConfig};

#[test]
fn retention_follows_the_original_root_across_successive_stages() {
    let control = WorkloadControl::try_new_counted(WorkloadConfig::default())
        .unwrap()
        .owner;
    control.mark_ready().unwrap();
    let work = control
        .try_begin_root(WorkRequest::new(WorkClass::Query))
        .unwrap();
    let root = work.owner.scope();
    let stage = root.child_inherited().unwrap();
    assert!(matches!(
        ResultWindowAlias::from_root_owner(&stage),
        Err(WorkError::Conflict)
    ));
    let window = ResultWindowAlias::from_root_owner(&work.owner).unwrap();
    let held = window.for_child(&stage.scope()).unwrap();
    let bytes = held.track_payload_bytes(4096).unwrap();
    stage.complete();
    let next = root.child_inherited().unwrap();
    let second = ResultWindowAlias::from_root_scope(&root)
        .unwrap()
        .for_child(&next.scope())
        .unwrap();
    assert!(held.shares_capacity_with(&second));
    assert!(!held.is_for_scope(&next.scope()));
    assert_eq!(second.retained_payload_bytes(), 4096);
    drop(bytes);
    assert_eq!(second.retained_payload_bytes(), 0);
    next.complete();
    work.owner.cancel(crate::CancellationReason::Requested);
    assert!(matches!(
        ResultWindowAlias::from_root_owner(&work.owner),
        Err(WorkError::Cancelled(_))
    ));
    work.owner.complete();
    work.business.release();
    assert_eq!(control.snapshot().root_responsibilities, 1);
    drop((held, second, window));
    assert_eq!(control.snapshot().root_responsibilities, 0);
}
