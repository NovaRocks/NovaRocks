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

use novarocks_execution::runtime::exchange::{ExchangeKey, ExecutionExchangeRegistry};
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
fn cancel_and_late_removal_only_affect_the_original_query() {
    let registry = ExecutionExchangeRegistry::default();
    use novarocks_execution::{
        exec::{
            chunk::ChunkSchema,
            pipeline::operator::input_construction::try_runtime_input_construction_factory,
        },
        runtime::{layout_probe::LayoutProbe, runtime_state::RuntimeErrorState},
    };
    use novarocks_scalar_types::ValueTypeStorageLifetime;
    use std::sync::Arc;
    let first = sample_task();
    let other = TaskIdentity::new(
        QueryExecutionId::new(QueryId::new(42, 25), AttemptId::new(1).unwrap()).unwrap(),
        first.stage_id(),
        first.task_id(),
        first.worker_process_id(),
    );
    let schema =
        Arc::new(ChunkSchema::try_new_typed(vec![], ValueTypeStorageLifetime::pure()).unwrap());
    let factory = try_runtime_input_construction_factory(
        novarocks_execution::exec::pipeline::pipeline::representation_construction_profile()
            .unwrap(),
        LayoutProbe::new("exchange receiver isolation"),
        Arc::new(RuntimeErrorState::default()),
    )
    .unwrap();
    let key = |task, node_id| ExchangeKey { task, node_id };
    for identity in [key(first, 7), key(first, 8), key(other, 7)] {
        registry
            .try_register_expected_chunk_schema(
                identity,
                1,
                schema.clone(),
                schema.clone(),
                factory.clone(),
            )
            .unwrap();
    }
    registry.cancel_task(first);
    assert!(registry.snapshot_receiver_state(key(first, 7)).is_none());
    assert!(registry.snapshot_receiver_state(key(first, 8)).is_none());
    registry.remove_exchange_key(key(first, 7));
    assert!(
        !registry
            .snapshot_receiver_state(key(other, 7))
            .unwrap()
            .canceled
    );
    registry.remove_task(other);
    assert!(registry.snapshot_receiver_state(key(other, 7)).is_none());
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
