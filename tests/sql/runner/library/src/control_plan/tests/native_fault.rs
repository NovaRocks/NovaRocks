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

//! Check the frozen grants independently of any log assertions.

use super::*;

#[test]
fn one_selected_action_and_its_task_observers_belong_to_the_original_submission() {
    use QueryLifecycleFaultKind::*;
    for (kind, observers) in [
        (NodeExecutionCreationHeaderAckDrop, 3),
        (TaskStatusSubscriptionDrop, 3),
        (CreateTaskAckDrop, 0),
        (TaskUpdateTerminalAckDrop, 0),
    ] {
        let meta = QueryMeta {
            query_lifecycle_fault: Some(QueryLifecycleFaultDirective { kind, be_index: 1 }),
            hold_task_status_until_replay: (kind == TaskUpdateTerminalAckDrop).then_some(true),
            ..Default::default()
        };
        let input = inputs(vec![step(1, "SELECT 45", meta)]);
        let (_, execution) = plan(&input).unwrap();
        let control = execution.step("selected", "one", 1).unwrap();
        assert_eq!(control.rpc_faults, [(1, kind.as_str())]);
        assert_eq!(control.submissions.len(), 2);
        let mut actual = Vec::new();
        let mut actions = Vec::new();
        for launch in &execution.planned_launches {
            let RoleSlot::Backend(index) = launch.role else {
                continue;
            };
            for grant in &launch.grants {
                assert_eq!(
                    grant.parameters["statement_run_token"],
                    control.submissions[0].run_token
                );
                match grant.domain.as_str() {
                    "execution-observation" => {
                        assert_eq!(grant.parameters["action"], "task-protocol");
                        actual.push(index);
                    }
                    "native" => {
                        assert_eq!(grant.parameters["action"], kind.as_str());
                        actions.push(index);
                    }
                    other => panic!("unexpected BE grant: {other}"),
                }
            }
        }
        assert_eq!(actual, (0..observers).collect::<Vec<_>>());
        assert_eq!(actions, vec![1]);
    }
}
