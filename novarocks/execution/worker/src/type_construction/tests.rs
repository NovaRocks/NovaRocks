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
use novarocks_connector_api::connector::ConnectorStopOwner;
use novarocks_scalar_types::{ValueKind, ValueTypeRef};

#[test]
fn ordinary_creation_checks_control_without_a_layout_probe() {
    let stop = ConnectorStopOwner::new();
    let control = crate::execution_test_support::PureConnectorCompileControl(stop.view());
    let creation = TypeConstruction::try_with_control(&control).unwrap();
    assert!(creation.reservation.is_none());
    assert!(creation.begin_scope().unwrap().reservation.is_none());
}

#[test]
fn independent_type_keeps_actual_creation_requests_until_its_last_reference() {
    let tracker = LayoutProbe::new("type creation test");
    let stop = ConnectorStopOwner::new();
    let control = crate::execution_test_support::PureConnectorCompileControl(stop.view());
    let creator = TypeConstruction::try_observed(tracker.clone(), &control).unwrap();
    creator
        .request_layout(ValueTypeRef::storage_allocation_layout().unwrap())
        .unwrap();
    let value = ValueTypeRef::try_new(ValueKind::String, true, creator.storage_lifetime()).unwrap();
    let independent = value.clone();
    let held = tracker.current();
    assert!(held > 0);
    drop(value);
    drop(creator);
    drop(stop);
    assert_eq!(tracker.current(), held);
    drop(independent);
    assert_eq!(tracker.current(), 0);
}

#[test]
fn original_stop_and_failed_capacity_preserve_prior_successful_requests() {
    let tracker = LayoutProbe::new("type refusal test");
    let stop = ConnectorStopOwner::new();
    let control = crate::execution_test_support::PureConnectorCompileControl(stop.view());
    let creator = TypeConstruction::try_observed(tracker.clone(), &control).unwrap();
    let held = tracker.current();
    tracker.reject_above(held + 8);
    assert!(matches!(
        creator.request(Layout::new::<[u8; 16]>()),
        Err(AdmissionRefusal::Host(TypeConstructionError::Capacity(_)))
    ));
    assert_eq!(tracker.current(), held);
    stop.request_stop();
    assert!(matches!(
        creator.request(Layout::new::<u8>()),
        Err(AdmissionRefusal::Control(CompileControlError::Cancelled))
    ));
    assert_eq!(tracker.current(), held);
    drop(creator);
    assert_eq!(tracker.current(), 0);
}

fn reservation_bytes() -> i64 {
    i64::try_from(arc_layout(Layout::new::<TypeReservation>()).unwrap().size()).unwrap()
}

struct ObservedControl {
    dropped: Arc<std::sync::atomic::AtomicUsize>,
    stopped: std::sync::atomic::AtomicBool,
    visits: Mutex<Vec<(CompilePhase, u32)>>,
}
impl PureCompileControl for ObservedControl {
    fn checkpoint(&self, phase: CompilePhase, node: u32) -> Result<(), CompileControlError> {
        self.visits.lock().unwrap().push((phase, node));
        if self.stopped.load(std::sync::atomic::Ordering::SeqCst) {
            Err(CompileControlError::DeadlineExceeded)
        } else {
            Ok(())
        }
    }
}
impl Drop for ObservedControl {
    fn drop(&mut self) {
        self.dropped
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    }
}
fn observed_control(dropped: Arc<std::sync::atomic::AtomicUsize>) -> ObservedControl {
    ObservedControl {
        dropped,
        stopped: std::sync::atomic::AtomicBool::new(false),
        visits: Mutex::new(Vec::new()),
    }
}

#[test]
fn scoped_scratch_exits_without_retaining_its_parent_or_requests() {
    let tracker = LayoutProbe::new("scratch scope");
    let stop = ConnectorStopOwner::new();
    let control = crate::execution_test_support::PureConnectorCompileControl(stop.view());
    let creator = TypeConstruction::try_observed(tracker.clone(), &control).unwrap();
    let parent = tracker.current();
    let scope = creator.begin_scope().unwrap();
    assert_eq!(tracker.current(), parent + reservation_bytes());
    scope
        .request_layout(Layout::array::<u32>(32).unwrap())
        .unwrap();
    scope.request_opaque_upper_bound(73).unwrap();
    assert_eq!(tracker.current(), parent + reservation_bytes() + 128 + 73);
    drop(scope);
    assert_eq!(tracker.current(), parent);
    drop(creator);
    assert_eq!(tracker.current(), 0);
}

#[test]
fn scoped_late_leaf_holds_only_its_actual_entity_after_unused_and_control_exit() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    let tracker = LayoutProbe::new("late leaf scope");
    let dropped = Arc::new(AtomicUsize::new(0));
    let control = observed_control(dropped.clone());
    let creator = TypeConstruction::try_observed(tracker.clone(), &control).unwrap();
    creator.request_layout(Layout::new::<[u8; 23]>()).unwrap();
    let unused = creator.begin_scope().unwrap();
    unused.request_opaque_upper_bound(4096).unwrap();
    let leaf = creator.begin_scope().unwrap();
    let node = ValueTypeRef::storage_allocation_layout().unwrap();
    leaf.request_layout(node).unwrap();
    let value = ValueTypeRef::try_new(ValueKind::String, false, leaf.storage_lifetime()).unwrap();
    let late = value.clone();
    let own = reservation_bytes() + i64::try_from(node.size()).unwrap();
    drop(value);
    drop(unused);
    drop(leaf);
    drop(creator);
    drop(control);
    assert_eq!(
        dropped.load(Ordering::SeqCst),
        1,
        "leaf storage does not retain control"
    );
    assert_eq!(
        tracker.current(),
        own,
        "leaf does not retain parent or unused requests"
    );
    drop(late);
    assert_eq!(tracker.current(), 0);
}

#[test]
fn scoped_first_tracker_refusal_preserves_original_diagnostic_and_rolls_back() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    let tracker = LayoutProbe::new("RPC scope first refusal");
    let control = observed_control(Arc::new(AtomicUsize::new(0)));
    let creator = TypeConstruction::try_observed(tracker.clone(), &control).unwrap();
    let prior = tracker.current();
    let limit = prior + reservation_bytes() - 1;
    tracker.reject_above(limit);
    let refusal = creator.begin_scope().err().unwrap();
    let TypeConstructionError::Capacity(original) = refusal else {
        panic!("actual tracker cause was replaced");
    };
    assert_eq!(
        original.detail(),
        format!(
            "layout refusal at RPC scope first refusal: current {} bytes, limit {limit} bytes",
            prior + reservation_bytes(),
        )
    );
    assert_eq!(tracker.current(), prior);
    assert_eq!(
        control.visits.lock().unwrap().len(),
        2,
        "no control footer after refusal"
    );
    control.stopped.store(true, Ordering::SeqCst);
    assert!(matches!(
        creator.begin_scope(),
        Err(TypeConstructionError::Control(
            CompileControlError::DeadlineExceeded
        ))
    ));
    assert_eq!(
        tracker.current(),
        prior,
        "original stop precedes a new reservation request"
    );
    drop(creator);
    assert_eq!(tracker.current(), 0);
}

#[test]
fn scopes_share_original_tracker_limit_and_checkpoint_domain() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    let tracker = LayoutProbe::new("shared scope policy");
    let control = observed_control(Arc::new(AtomicUsize::new(0)));
    let creator = TypeConstruction::try_observed(tracker.clone(), &control).unwrap();
    let parent = tracker.current();
    let limit = parent + 2 * reservation_bytes() + 8;
    tracker.reject_above(limit);
    let first = creator.begin_scope().unwrap();
    let second = creator.begin_scope().unwrap();
    first.request_layout(Layout::new::<[u8; 4]>()).unwrap();
    let prior = tracker.current();
    let before = control.visits.lock().unwrap().len();
    assert!(matches!(
        second.request(Layout::new::<[u8; 8]>()),
        Err(AdmissionRefusal::Host(TypeConstructionError::Capacity(_)))
    ));
    assert_eq!(tracker.current(), prior);
    assert_eq!(
        control.visits.lock().unwrap().len(),
        before + 1,
        "one original checkpoint, no refusal footer"
    );
    first.checkpoint(CompilePhase::Decode, 17).unwrap();
    second.checkpoint(CompilePhase::Encode, 19).unwrap();
    let visits = control.visits.lock().unwrap();
    assert_eq!(
        &visits[visits.len() - 2..],
        &[(CompilePhase::Decode, 17), (CompilePhase::Encode, 19)]
    );
    drop(visits);
    control.stopped.store(true, Ordering::SeqCst);
    assert!(matches!(
        first.request(Layout::new::<u8>()),
        Err(AdmissionRefusal::Control(
            CompileControlError::DeadlineExceeded
        ))
    ));
    assert!(matches!(
        second.request_opaque_upper_bound(1),
        Err(TypeConstructionError::Control(
            CompileControlError::DeadlineExceeded
        ))
    ));
    assert_eq!(tracker.current(), prior);
    drop(first);
    drop(second);
    assert_eq!(tracker.current(), parent);
    drop(creator);
    assert_eq!(tracker.current(), 0);
}
