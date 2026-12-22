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

//! Apply each result before consuming its physical join.

use super::{fixtures::Logical, *};
use novarocks_coordination_runtime::{JobExecutor, JobScope};
use novarocks_coordination_types::QueryFailureReason;
use novarocks_execution_types::failure::FailureProjection;
use novarocks_logical_execution::input::{ActionResult, BackendFact};

fn activation(script: &Logical) -> ActionResult {
    ActionResult::Backend(BackendFact::AttemptActivated {
        activation: script.activation,
        root: None,
    })
}

#[test]
fn result_alone_joined_result_and_missing_result_are_distinct() {
    for (result, exit) in [(true, false), (true, true), (false, true)] {
        let mut script = Logical::new(false);
        let mut job = Running::new(StatementJob::Activate);
        if result {
            job.reported = true;
            script.result(activation(&script));
            assert!(script.core.facts().attempt().activated);
        }
        let held = script.core.facts().outstanding_actions();
        if exit {
            if !job.reported {
                script.result(logical::missing(job.kind, script.activation));
            }
            script.apply(LogicalInput::ActionExited {
                action: script.action,
            });
        }
        let facts = script.core.facts();
        if result {
            assert!(facts.failure().is_none());
            assert_eq!(facts.outstanding_actions(), held - usize::from(exit));
        } else {
            assert!(!facts.attempt().activated);
            assert_eq!(
                facts.failure().unwrap().execution_failure().unwrap().fact(),
                QueryFailureReason::BackendFuturePanicked.failure_fact()
            );
        }
    }
}

#[tokio::test]
async fn original_join_cannot_overtake_the_queued_result() {
    let mut script = Logical::new(false);
    let mut scope = JobScope::new(|_| panic!("the original must join here"));
    let mut inbox = Inbox::default();
    let sender = inbox.sender.clone();
    let action = script.action;
    let result = activation(&script);
    assert!(
        scope
            .spawn(
                &JobExecutor::data(tokio::runtime::Handle::current()),
                action,
                async move {
                    sender.emit(Message::Result(action, result));
                }
            )
            .is_ok()
    );
    let (joined, exit) = scope.next().await.unwrap();
    exit.unwrap();
    inbox.mark_batch();
    let Some(Message::Result(id, result)) = inbox.next_in_batch() else {
        panic!("missing result before exit")
    };
    assert_eq!(id, joined);
    script.result(result);
    let count = script.core.facts().outstanding_actions();
    script.apply(LogicalInput::ActionExited { action: joined });
    assert_eq!(script.core.facts().outstanding_actions(), count - 1);
    assert!(scope.is_empty());
}
