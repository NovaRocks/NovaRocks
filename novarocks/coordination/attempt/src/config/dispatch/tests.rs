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

//! Control classification depends on the exact frozen Update domains.

use super::*;
use crate::effect::{OperationIntent, TaskDomainIntent};
use novarocks_execution_types::{
    DomainVersion, EdgeOpenVersion, ExchangeEdgeId, OperationEnvelope, OperationKind,
    OperationWaitCaps,
};
#[test]
fn only_nonempty_pure_closing_updates_are_control_progress() {
    let mut execution = crate::test_support::execution_with_strict_input();
    let identity = execution.graph().root_identity();
    let edge = ExchangeEdgeId::new(1).unwrap();
    let close = TaskDomainIntent::CloseExchangeDestination {
        version: DomainVersion::FIRST,
        edge,
        destination: identity,
    };
    let open = TaskDomainIntent::OpenExchangeEdges {
        version: EdgeOpenVersion::FIRST,
        edges: vec![edge],
    };
    for (updates, control) in [
        (vec![], false),
        (vec![open.clone()], false),
        (vec![open, close.clone()], false),
        (vec![close], true),
    ] {
        let kind = OperationKind::UpdateTask;
        let op = OperationIntent::UpdateTask {
            envelope: OperationEnvelope::new(
                execution.issue_operation_id(),
                kind,
                OperationWaitCaps::DEFAULT.for_kind(kind),
            ),
            identity,
            domains: updates.into(),
        };
        assert_eq!(op.requires_control_progress(), control);
        assert_eq!(
            op.lane(),
            if control {
                DispatchLane::Control
            } else {
                DispatchLane::Ordinary
            }
        );
    }
}
