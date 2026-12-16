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
use novarocks_workload_control::{
    WorkClass, WorkError, WorkRequest, WorkloadConfig, WorkloadControl,
};

fn fixture() -> WorkloadControl {
    let control = WorkloadControl::try_new_counted(WorkloadConfig::default())
        .unwrap()
        .owner;
    control.mark_ready().unwrap();
    control
}
fn root(control: &WorkloadControl) -> novarocks_workload_control::RootWork {
    control
        .try_begin_root(WorkRequest::new(WorkClass::Query))
        .unwrap()
}
fn finish(work: novarocks_workload_control::RootWork) {
    work.business.release();
    work.owner.complete();
}

#[test]
fn streamed_seal_and_exit_wait_for_registered_consumers_on_both_paths() {
    for client in [false, true] {
        let control = fixture();
        let work = root(&control);
        let scope = work.owner.scope();
        let stage = scope.child_inherited().unwrap();
        let window = if client {
            scope
                .result_capacity()
                .unwrap()
                .try_acquire(&scope, ResultWindowClass::Client)
                .unwrap()
                .retain_alias()
        } else {
            ResultWindowAlias::from_root_scope(&scope).unwrap()
        };
        let binding = QueryResultCapacityBinding::streamed(&scope, &stage, &window).unwrap();
        let tail = binding.try_clone().unwrap();
        let cut = binding.streamed_computation_cut_handle().unwrap();
        let producer = binding.streamed_computation_producer().unwrap();
        let receipt = window.track_payload_bytes(8).unwrap();
        let consumer = cut.begin_consumer_activity().unwrap();
        let active = tail.begin_result_activity().unwrap();
        cut.seal_producer().unwrap();
        assert!(tail.begin_result_activity().is_err());
        assert!(cut.begin_consumer_activity().is_err());
        let retired = || {
            tail.activity
                .state
                .lock()
                .unwrap()
                .streamed
                .as_ref()
                .unwrap()
                .retired
        };
        assert!(!retired());
        drop(active);
        producer.body_exited().unwrap();
        assert!(!retired());
        drop(consumer);
        assert!(retired());
        assert_eq!(tail.window.retained_payload_bytes(), 8);
        drop((receipt, tail, binding, producer, cut, window));
        stage.complete();
        finish(work);
    }
}

#[test]
fn root_owner_binding_is_retention_only_and_preserves_same_root_budget() {
    let control = fixture();
    let work = root(&control);
    let scope = work.owner.scope();
    let original = QueryResultCapacityBinding::from_root_owner(&work.owner).unwrap();
    let peer = QueryResultCapacityBinding::from_root_owner(&work.owner).unwrap();
    assert!(original.is_root_backed_internal());
    assert_eq!(original.class(), ResultWindowClass::Internal);
    assert!(original.begin_result_activity().is_err());
    let alias = original.try_window_alias().unwrap();
    let receipt = alias.track_payload_bytes(8).unwrap();
    let bytes = vec![0u8; 8];
    assert_eq!(peer.window.retained_payload_bytes(), 8);
    assert_eq!(control.snapshot().result_windows.held_positions, [0; 4]);
    let execution = QueryExecutionContext::new(
        novarocks_cluster_types::ClusterRole::Coordinator,
        crate::api::WorkerTopologySnapshot::try_new(1, Vec::new()).unwrap(),
        Some(std::time::Instant::now() + std::time::Duration::from_secs(30)),
        crate::cancellation::QueryCancellationSource::new().view(),
        novarocks_sql::compiler::SessionOptimizerSettings::default(),
        novarocks_sql::sql_mode::SqlSemanticSettings::default(),
    )
    .with_result_capacity(original.try_clone().unwrap())
    .unwrap();
    let child = scope.child_inherited().unwrap();
    let admitted = QueryResultCapacityBinding::from_internal_computation(&scope, &child).unwrap();
    assert!(
        execution
            .for_internal_computation(admitted.try_clone().unwrap())
            .is_ok()
    );
    assert!(
        execution
            .for_internal_computation(original.try_clone().unwrap())
            .is_err()
    );
    assert!(admitted.window.shares_capacity_with(&alias));
    let retained = peer.into_statement_retention().unwrap();
    let continued = execution.for_statement_retention(retained).unwrap();
    assert_eq!(
        continued
            .result_capacity()
            .unwrap()
            .window
            .retained_payload_bytes(),
        8
    );
    let foreign = fixture();
    let foreign_work = root(&foreign);
    assert!(matches!(
        alias.for_child(&foreign_work.owner.scope()),
        Err(WorkError::ForeignAuthority)
    ));
    assert!(matches!(
        continued.for_statement_retention(
            QueryResultCapacityBinding::from_root_owner(&foreign_work.owner).unwrap()
        ),
        Err(WorkError::Conflict)
    ));
    finish(foreign_work);
    drop(bytes);
    drop(receipt);
    assert_eq!(admitted.window.retained_payload_bytes(), 0);
    drop(continued);
    drop(execution);
    drop(admitted);
    drop(alias);
    drop(original);
    child.complete();
    finish(work);
}
