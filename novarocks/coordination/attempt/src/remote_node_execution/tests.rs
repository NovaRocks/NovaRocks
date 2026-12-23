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

//! A rejected later dispatch cannot remove an earlier possible write.

use super::*;
use crate::input::{LocalDispatchResult, OperationReplyResult};
use std::num::NonZeroU64;
#[test]
fn local_refusal_keeps_abort_for_unclosed_or_uncertain_establish() {
    let mut execution = crate::test_support::execution_with_strict_input();
    let p = *execution.graph().node_executions().next().unwrap();
    let mut remote_node_execution = RemoteNodeExecution::new(p);
    let op = execution.issue_operation_id();
    let a = AttemptActionId::new(NonZeroU64::new(1).unwrap());
    let b = AttemptActionId::new(NonZeroU64::new(2).unwrap());
    use novarocks_coordination_types::MonotonicInstant as Time;
    let timer = || {
        Replay::new(
            Time::ORIGIN,
            Time::from_origin(std::time::Duration::from_secs(5)),
            Default::default(),
        )
    };
    let mut header = RemoteOperation::new(HeaderRequest {
        id: op,
        members: vec![],
    });
    header.state.dispatch(a, timer()).unwrap();
    remote_node_execution.header = Some(header);
    let reply = OperationReply {
        kind: OperationKind::CreationHeader,
        operation_id: op,
        result: OperationReplyResult::Local {
            result: LocalDispatchResult::TransportUnknown,
            failure: None,
            protocol_failure: None,
            detail: None,
        },
    };
    assert_eq!(
        remote_node_execution.settle(a, Some(&reply)).unwrap(),
        S::TransportUnknown
    );
    remote_node_execution
        .header
        .as_mut()
        .unwrap()
        .state
        .dispatch(b, timer())
        .unwrap();
    assert!(remote_node_execution.settle(a, None).is_err());
    assert_eq!(
        remote_node_execution.settle(b, None).unwrap(),
        S::DefinitelyUnsent
    );
    assert!(remote_node_execution.may_have_started());
    assert!(!remote_node_execution.acknowledged());
    assert!(!remote_node_execution.closed());
}
