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

use novarocks_execution_types::{
    AttemptId, QueryExecutionId, QueryId, StageId, TaskId, TaskIdentity,
};

#[test]
fn task_key_is_stable_and_attempt_bound() {
    let process = novarocks_cluster_types::testkit::worker_process_id();
    let task = |query, attempt, stage, id| {
        TaskIdentity::new(
            QueryExecutionId::new(QueryId::new(41, query), AttemptId::new(attempt).unwrap())
                .unwrap(),
            StageId::new(stage).unwrap(),
            TaskId::new(id).unwrap(),
            process,
        )
    };
    let bytes = |identity: TaskIdentity| {
        let key = identity.task_key();
        [key.high().to_be_bytes(), key.low().to_be_bytes()].concat()
    };
    let first = task(73, 1, 9, 3);
    assert_eq!(
        bytes(first),
        [0, 0, 0, 0, 0, 0, 0, 1, 0, 0, 0, 9, 0, 0, 0, 3]
    );
    assert_eq!(first.task_key(), task(73, 1, 9, 3).task_key());
    assert_ne!(first.task_key(), task(73, 2, 9, 3).task_key());
    let other = task(74, 1, 9, 3);
    assert_ne!(first, other);
    assert_eq!(first.task_key(), other.task_key());
    let max = task(73, 0x8123456789abcdef, u32::MAX, u32::MAX);
    assert_eq!(max.task_key().low(), -1);
    assert_eq!(
        bytes(max),
        [
            0x81, 0x23, 0x45, 0x67, 0x89, 0xab, 0xcd, 0xef, 255, 255, 255, 255, 255, 255, 255, 255
        ]
    );
}
