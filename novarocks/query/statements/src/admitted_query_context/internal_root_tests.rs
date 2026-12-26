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
use crate::cancellation::deadlines::StatementService;
use crate::statement_error::StatementError;
use novarocks_query_admission::AdmissionConfig;

fn fixture() -> StatementService {
    let control =
        StatementService::new(AdmissionConfig::default(), std::task::Waker::wake).unwrap();
    control.admission.open();
    control
}
fn root(control: &StatementService) -> crate::test_support::AdmittedQuery {
    control.test_query()
}
fn finish(work: crate::test_support::AdmittedQuery) {
    work.statement.settle();
}

#[test]
fn streamed_seal_and_exit_wait_for_registered_consumers_on_both_paths() {
    for client in [false, true] {
        let control = fixture();
        let (work, window) = if client {
            let (work, grant) = control.test_window(ResultWindowClass::Client);
            (work, grant.retain_alias())
        } else {
            let work = root(&control);
            let window = work.statement.results().preparation();
            (work, window)
        };
        let binding = QueryResultCapacityBinding::streamed(&work.statement, &window).unwrap();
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

        finish(work);
    }
}

#[test]
fn root_owner_binding_is_retention_only_and_preserves_same_root_budget() {
    let control = fixture();
    let work = root(&control);
    let scope = work.statement.clone();
    let original = QueryResultCapacityBinding::preparation(&work.statement).unwrap();
    let peer = QueryResultCapacityBinding::preparation(&work.statement).unwrap();
    assert!(original.is_root_backed_internal());
    assert_eq!(original.class(), ResultWindowClass::Internal);
    assert!(original.begin_result_activity().is_err());
    let alias = original.try_window_alias().unwrap();
    let receipt = alias.track_payload_bytes(8).unwrap();
    let bytes = vec![0u8; 8];
    assert_eq!(peer.window.retained_payload_bytes(), 8);
    assert_eq!(control.results.snapshot().held_positions, [0; 4]);
    let execution = QueryExecutionContext::new(
        novarocks_cluster_types::ClusterRole::Coordinator,
        crate::statement_workers::testkit::statement_workers(0),
        Some(std::time::Instant::now() + std::time::Duration::from_secs(30)),
        crate::cancellation::QueryCancellationSource::new().view(),
        novarocks_sql::compiler::SessionOptimizerSettings::default(),
        novarocks_sql::sql_mode::SqlSemanticSettings::default(),
    )
    .with_result_capacity(original.try_clone().unwrap())
    .unwrap();
    let admitted = QueryResultCapacityBinding::internal(&scope).unwrap();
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
    assert!(!alias.belongs_to(foreign_work.statement.results()));
    assert!(matches!(
        continued.for_statement_retention(
            QueryResultCapacityBinding::preparation(&foreign_work.statement).unwrap()
        ),
        Err(StatementError::Conflict)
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

    finish(work);
}
