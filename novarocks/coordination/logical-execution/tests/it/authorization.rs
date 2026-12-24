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

use super::support::*;
use novarocks_logical_execution::cancel::LogicalCancellationReason;
use part3_support::started;
use std::time::Duration;
#[test]
fn unconfirmed_required_header_prevents_completion() {
    let mut f = started();
    f.port(AttemptToLogicalBody::AttemptTerminal(
        AttemptTerminal::Completed,
    ));
    assert_eq!(f.core.facts().conclusion(), Some(LogicalConclusion::Failed));
}

#[test]
fn registry_close_shortens_the_existing_remote_bound_without_claiming_local_exit() {
    let mut f = started();
    f.send(LogicalInput::Cancelled(
        novarocks_logical_execution::cancel::LogicalCancellationReason::Requested,
    ));
    let first = f.core.facts().attempt().remote_deadline.unwrap();
    f.now = MonotonicInstant::from_origin(Duration::from_millis(20));
    assert!(f.now < first);
    f.send(LogicalInput::RegistryClose(RegistryClose::Shutdown));
    assert!(!f.core.facts().attempt().remote_tracking_ended);
    f.port(AttemptToLogicalBody::ConvergenceProgress {
        local_exited: false,
        lifecycle_runtime_filters: None,
        closure: Some(RemoteClosure::TrackingEnded),
    });
    let attempt = f.core.facts().attempt();
    assert_eq!(attempt.remote_deadline, Some(f.now));
    assert!(attempt.remote_tracking_ended);
    assert!(!attempt.all_node_executions_closed);
    assert!(!attempt.cleanup_complete);
    assert!(
        f.effects.iter().any(|e| matches!(
            e.body,
            LogicalEffectBody::Governance(GovernanceEffect::EndRemoteTracking { .. })
        )),
        "effects: {:#?}; next: {:?}",
        f.effects,
        f.core.next_deadline()
    );
}
#[test]
fn registry_close_before_the_first_cut_does_not_open_a_new_cleanup_window() {
    let mut f = started();
    f.send(LogicalInput::RegistryClose(RegistryClose::Shutdown));
    f.now = MonotonicInstant::from_origin(Duration::from_millis(20));
    f.send(LogicalInput::Cancelled(
        novarocks_logical_execution::cancel::LogicalCancellationReason::ServerShutdown,
    ));
    assert_eq!(
        f.core.facts().attempt().remote_deadline,
        Some(MonotonicInstant::ORIGIN)
    );
}
#[test]
fn buffered_positive_closure_is_not_overwritten_by_end_of_tracking() {
    let mut f = started();
    f.send(LogicalInput::Cancelled(
        novarocks_logical_execution::cancel::LogicalCancellationReason::Requested,
    ));
    f.all_closed();
    f.now = MonotonicInstant::from_origin(Duration::from_millis(100));
    f.send(LogicalInput::Timer);
    assert!(f.core.facts().attempt().all_node_executions_closed);
    assert!(f.effects.iter().any(|e| matches!(
        e.body,
        LogicalEffectBody::Governance(GovernanceEffect::ResolveObligation { .. })
    )));
    assert!(!f.effects.iter().any(|e| matches!(
        e.body,
        LogicalEffectBody::Governance(GovernanceEffect::EndRemoteTracking { .. })
    )));
}

#[path = "authorization/part3_support.rs"]
pub(crate) mod part3_support;

#[test]
fn logical_deadline_waits_for_the_original_backend_cut_before_choosing_governance() {
    let mut f = started();
    f.send(LogicalInput::Cancelled(
        LogicalCancellationReason::Requested,
    ));
    f.now = f.core.facts().attempt().remote_deadline.unwrap();
    f.send(LogicalInput::Timer);
    assert!(f.core.facts().attempt().cleanup_path.is_none());
    f.all_closed();
    assert!(f.core.facts().attempt().all_node_executions_closed);
    assert!(f.effects.iter().any(|e| matches!(
        e.body,
        LogicalEffectBody::Governance(GovernanceEffect::ResolveObligation { .. })
    )));
}
