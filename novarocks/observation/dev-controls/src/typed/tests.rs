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

//! Replace the trigger between private observation and atomic claim.
use super::*;

#[test]
fn a_replaced_trigger_is_restored_instead_of_firing_on_the_old_attempt() {
    let root = std::env::temp_dir().join(format!(
        "replaced-trigger-{}",
        novarocks_cluster_types::testkit::worker_process_id()
    ));
    fs::create_dir_all(&root).unwrap();
    let kind = QueryLifecycleFaultKind::ConnectorWriteAppendHold;
    let process = novarocks_cluster_types::testkit::worker_process_id();
    let execution = QueryExecutionId::new(
        novarocks_execution_types::QueryId::new(7, 9),
        AttemptId::new(1).unwrap(),
    )
    .unwrap();
    fs::write(
        arm_path(&root, 0, kind),
        "token=original\nbackend_index=0\n",
    )
    .unwrap();
    let observed = bind_armed_fault(&root, kind, execution, 0, process)
        .unwrap()
        .unwrap();
    let replacement = QueryLifecycleFaultScope {
        token: "replacement".to_string(),
        execution_id: QueryExecutionId::new(execution.query_id(), AttemptId::new(2).unwrap())
            .unwrap(),
        ..observed.clone()
    };
    let trigger = trigger_path(&root, 0, kind);
    fs::write(&trigger, serialize_scope(&replacement)).unwrap();
    assert!(claim_observed_scope(&trigger, observed).is_err());
    assert_eq!(
        parse_scope(&fs::read_to_string(&trigger).unwrap()).unwrap(),
        replacement
    );
    assert_eq!(fs::read_dir(&root).unwrap().count(), 1);
    fs::remove_dir_all(root).unwrap();
}
