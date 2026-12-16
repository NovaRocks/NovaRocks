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

#[test]
fn real_views_survive_detachment_and_never_alias_later_work() {
    let control = WorkloadControl::try_new_counted(WorkloadConfig::default())
        .unwrap()
        .owner;
    control.mark_ready().unwrap();
    let first = control
        .try_begin_root(WorkRequest::new(WorkClass::Query))
        .unwrap();
    let parent = first.owner.retirement_observer().unwrap();
    let child = first.owner.scope().child_inherited().unwrap();
    let leaf = child.retirement_observer().unwrap();
    let view = child.scope().cancellation().unwrap();
    first.owner.cancel(CancellationReason::Requested);
    child.complete();
    first.owner.complete();
    first.business.release();
    let next = control
        .try_begin_root(WorkRequest::new(WorkClass::Query))
        .unwrap();
    let other = next.owner.retirement_observer().unwrap();
    assert!(!parent.is_reclaimed().unwrap() && !leaf.is_reclaimed().unwrap());
    assert!(next.owner.scope().check().is_ok());
    drop(view);
    assert!(parent.is_reclaimed().unwrap() && leaf.is_reclaimed().unwrap());
    assert!(!other.is_reclaimed().unwrap());
    next.owner.complete();
    next.business.release();
    assert!(other.is_reclaimed().unwrap());
    drop(control);
    assert_eq!(other.is_reclaimed(), Err(WorkError::Released));
}
