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

use novarocks_execution::runtime::exchange::ExchangeKey;
use novarocks_execution_types::{
    AttemptId, QueryExecutionId, QueryId, StageId, TaskId, TaskIdentity,
};

fn sample_task() -> TaskIdentity {
    TaskIdentity::new(
        QueryExecutionId::new(QueryId::new(42, 24), AttemptId::new(1).unwrap()).unwrap(),
        StageId::new(2).unwrap(),
        TaskId::new(1).unwrap(),
        novarocks_cluster_types::testkit::worker_process_id(),
    )
}

#[test]
fn receiver_key_includes_node_and_worker_process() {
    let task = sample_task();
    let key = ExchangeKey { task, node_id: 2 };
    assert_eq!(key, ExchangeKey { task, node_id: 2 });
    assert_ne!(key, ExchangeKey { task, node_id: 3 });
    assert_ne!(
        key,
        ExchangeKey {
            task: sample_task(),
            node_id: 2
        }
    );
}
