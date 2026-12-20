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

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::{Wake, Waker};

use novarocks_execution::runtime::execution_health::ExecutionHealth;
use novarocks_execution::runtime::task::io::{
    RootInputAuthority, RootInputReservationAdmission, RootResultWriteSpec, RootWorkExitProgress,
};
use novarocks_execution_types::{
    AttemptId, QueryExecutionId, QueryId, StageId, TaskId, TaskIdentity,
};
use novarocks_result_types::{FrozenRootOutput, RootOutputContract, RootProfileId};

#[derive(Default)]
struct ExitWake(AtomicUsize);

impl Wake for ExitWake {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

#[test]
fn rollback_and_runtime_observe_the_same_pending_input_exit() {
    let spec = RootResultWriteSpec {
        task: TaskIdentity::new(
            QueryExecutionId::new(QueryId::new(1, 2), AttemptId::new(1).unwrap()).unwrap(),
            StageId::new(1).unwrap(),
            TaskId::new(1).unwrap(),
            novarocks_cluster_types::testkit::worker_process_id(),
        ),
        contract: Arc::new(RootOutputContract::new(
            RootProfileId::V1,
            FrozenRootOutput::CountOnly,
        )),
    };
    let health = Arc::new(ExecutionHealth::new());
    let authority = RootInputAuthority::new(&spec, Arc::clone(&health));
    let readiness = Arc::downgrade(&authority.observable());
    let preparation = Arc::new(ExitWake::default());
    let runtime = Arc::new(ExitWake::default());
    // Hold one real input position across both polls, independent of thread scheduling.
    let RootInputReservationAdmission::Granted(reservation) = authority.try_reserve().unwrap()
    else {
        panic!("expected a pending input reservation")
    };
    assert_eq!(
        authority.poll_preparation_input_exit(&Waker::from(Arc::clone(&preparation))),
        RootWorkExitProgress::Pending
    );
    assert_eq!(
        authority.poll_input_exit(&Waker::from(Arc::clone(&runtime))),
        RootWorkExitProgress::Pending
    );
    assert_eq!(reservation.release_unfunded(), RootWorkExitProgress::Exited);
    assert!(health.is_healthy(), "{:?}", health.failure());
    assert_eq!(preparation.0.load(Ordering::SeqCst), 1);
    assert_eq!(runtime.0.load(Ordering::SeqCst), 1);
    assert_eq!(
        authority.input_exit_progress(),
        RootWorkExitProgress::Exited
    );
    drop(authority);
    assert!(
        readiness.upgrade().is_none(),
        "rollback retained the input registry"
    );
}
