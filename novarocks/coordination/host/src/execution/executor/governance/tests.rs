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
use novarocks_execution_types::{AttemptId, QueryExecutionId};
use novarocks_query_admission::AdmissionConfig;
use novarocks_statement_context::deadlines::StatementService;

fn activation() -> AttemptActivationIdentity {
    AttemptActivationIdentity::from_parts(
        3,
        QueryExecutionId::new(
            novarocks_execution_types::QueryId::new(4, 8),
            AttemptId::new(1).unwrap(),
        )
        .unwrap(),
        2,
    )
}
fn original() -> (GovernanceExecutor, RemoteTracking) {
    let service =
        StatementService::new(AdmissionConfig::default(), std::task::Waker::wake).unwrap();
    service.admission.open();
    let executor = GovernanceExecutor::new(activation(), service.statement(None));
    let tracking = RemoteTracking::default();
    executor.observe_with(tracking.clone());
    (executor, tracking)
}

#[test]
fn cancellation_before_activation_does_not_end_a_remote_track() {
    let (executor, tracking) = original();
    executor
        .apply(GovernanceEffect::RequestClientCancellation)
        .unwrap();
    executor
        .apply(GovernanceEffect::RequestShutdownCancellation)
        .unwrap();
    assert_eq!(
        executor.scope().cancellation().reason(),
        Some(CancellationReason::ClientDisconnected)
    );
    assert!(matches!(
        executor
            .apply(GovernanceEffect::StartRemoteTracking {
                activation: activation()
            })
            .unwrap(),
        GovernanceFact::RegistrationCancelled { .. }
    ));
    assert!(executor.cleanup_inventory().is_none());
    assert_eq!(tracking.snapshot(), RemoteTrackingSnapshot::default());
}

#[test]
fn takeover_observes_one_original_end_and_late_evidence_cannot_revise_it() {
    for positive in [true, false] {
        let (executor, tracking) = original();
        let activation = activation();
        let start = GovernanceEffect::StartRemoteTracking { activation };
        let settled = GovernanceEffect::SettleRemoteTracking { activation };
        let unknown = GovernanceEffect::EndRemoteTrackingUnknown { activation };
        assert!(executor.apply(settled.clone()).is_err());
        executor.apply(start.clone()).unwrap();
        executor.apply(start).unwrap();
        assert_eq!(tracking.snapshot().active, 1);
        let entry = executor.cleanup_inventory().unwrap();
        assert_eq!(entry.activation, activation);
        assert_eq!(entry.state, RemoteTrackingState::Active);
        let (first, late) = if positive {
            (settled, unknown)
        } else {
            (unknown, settled)
        };
        executor.apply(first.clone()).unwrap();
        executor.apply(first).unwrap();
        assert!(executor.apply(late).is_err());
        assert_eq!(
            tracking.snapshot(),
            RemoteTrackingSnapshot {
                active: 0,
                settled_with_evidence: positive.into(),
                ended_unknown: (!positive).into()
            }
        );
    }
}
