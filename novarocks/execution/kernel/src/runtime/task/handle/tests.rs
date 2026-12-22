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

use super::*;
use novarocks_cluster_types::UniqueId;

#[test]
fn refused_ready_storage_drains_transferred_stopped_preparation_once() {
    let mut dormant = prepare_compiled_task(
        owner_tests::empty_result_submission(UniqueId::new(893, 894)),
        LocalTaskPrepareContext::default(),
    )
    .unwrap();
    dormant.prepared.refuse_ready_reservation();
    let control = dormant.prepared.failure_control();
    let original: super::super::ExecutionFailure =
        novarocks_functions::KernelFailure::DeadlineExceeded.into();
    control.set_error(original.clone());
    let mut slot = Some(dormant);
    let running = PreparedTaskExecution::try_drain_stopped(&mut slot).unwrap();
    assert!(slot.is_none());
    assert_eq!(running.submitted_driver_count(), 0);
    let fact = running.join();
    let LocalTaskOutcome::Failed(failure) = fact.outcome() else {
        panic!("the original stop remains the execution conclusion")
    };
    assert!(failure.cause().same_occurrence(&original));
    assert!(PreparedTaskExecution::try_drain_stopped(&mut slot).is_err());
}
