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

use super::{
    super::{finalize::FinalizeWorker, frame::Phase},
    fixtures::{Fixture, turn},
};
use crate::{
    exec::pipeline::{
        driver_step::{StepWork, WorkPages},
        step::NextStep,
    },
    runtime::task::ExecutionFailureCause,
};
use arrow::{array::Int32Array, datatypes::DataType};
use novarocks_functions::KernelFailure;
use novarocks_local_program::SetOpKind;
use novarocks_scalar_types::FunctionValueType;
use novarocks_connector_api::connector::{ENGINE_OUTPUT_POLICY, ScanOutputPolicy};
use std::{num::NonZeroU32, sync::Arc};

const SINGLE_VISIT: WorkPages = WorkPages::new(ScanOutputPolicy {
    max_rows: NonZeroU32::MIN,
    ..ENGINE_OUTPUT_POLICY
});

fn advance(fixture: &Fixture, worker: &mut FinalizeWorker) -> (NextStep, usize) {
    let mut step = StepWork::default();
    let (next, _) = worker
        .step_with_delivery(
            &fixture.frame,
            SINGLE_VISIT,
            &mut step,
            &fixture.work(),
            Default::default(),
        )
        .unwrap();
    assert!(step.visits() <= 1);
    (next, step.visits())
}

#[test]
fn winning_finalizers_page_the_sealed_inputs_and_the_bitmap_directories() {
    let fixture = Fixture::new(
        SetOpKind::Except,
        &FunctionValueType::new(DataType::Int32, false),
        1,
    );
    // Capture-claim order differs from the sealed E slots. The original
    // key assembler still orders these by their private run coordinates.
    fixture.input(1, Arc::new(Int32Array::from_iter_values(80..160)));
    fixture.input(0, Arc::new(Int32Array::from_iter_values(0..80)));
    let mut workers = fixture.workers();

    assert!(matches!(
        advance(&fixture, &mut workers[0]),
        (NextStep::Runnable, 1)
    ));
    let (NextStep::Wait(keys_wait), 0) = advance(&fixture, &mut workers[1]) else {
        panic!("the sibling waits for the winning preparation");
    };
    assert!(!keys_wait.is_ready());
    assert!(matches!(
        advance(&fixture, &mut workers[0]),
        (NextStep::Runnable, 1)
    ));
    assert!(matches!(
        fixture.frame.observe(false).unwrap(),
        Phase::Collecting
    ));
    assert!(!keys_wait.is_ready());

    let mut graph_visits = 0;
    for _ in 0..1024 {
        let (next, visits) = advance(&fixture, &mut workers[0]);
        assert!(matches!(next, NextStep::Runnable));
        graph_visits += visits;
        if matches!(fixture.frame.observe(false).unwrap(), Phase::Keys { .. }) {
            break;
        }
        assert!(!keys_wait.is_ready());
    }
    assert!(graph_visits > 0);
    assert!(matches!(
        fixture.frame.observe(false).unwrap(),
        Phase::Keys { .. }
    ));
    assert!(keys_wait.is_ready());
    assert!(fixture.frame.completion.published().unwrap().is_none());

    let work = fixture.work();
    for _ in 0..2000 {
        workers[0].step(&fixture.frame, &mut turn(), &work).unwrap();
        if workers[0].settled_key_build() {
            break;
        }
    }
    assert!(workers[0].settled_key_build());
    workers[1].step(&fixture.frame, &mut turn(), &work).unwrap();
    assert!(workers[1].settled_key_build());

    assert!(matches!(
        advance(&fixture, &mut workers[2]).0,
        NextStep::Runnable
    ));
    assert!(workers[2].settled_key_build());
    assert!(matches!(
        fixture.frame.observe(false).unwrap(),
        Phase::WaitingForKeyWorkers
    ));
    let (NextStep::Wait(bitmap_wait), 0) = advance(&fixture, &mut workers[0]) else {
        panic!("the settled sibling waits for bitmap preparation");
    };
    assert!(!bitmap_wait.is_ready());
    let mut pages = 1;
    for _ in 0..1024 {
        assert!(matches!(
            advance(&fixture, &mut workers[2]).0,
            NextStep::Runnable
        ));
        pages += 1;
        if matches!(fixture.frame.observe(false).unwrap(), Phase::Bitmap(_)) {
            break;
        }
        assert!(!bitmap_wait.is_ready());
    }
    // At least one key-space partition followed by three bitmap slots.
    assert!(pages >= 4);
    assert!(matches!(
        fixture.frame.observe(false).unwrap(),
        Phase::Bitmap(_)
    ));
    assert!(bitmap_wait.is_ready());
    assert!(fixture.frame.completion.published().unwrap().is_none());

    fixture.finalize(&mut workers);
    let artifact = fixture
        .frame
        .completion
        .published()
        .unwrap()
        .unwrap()
        .artifact;
    assert_eq!(artifact.keys.len(), 160);
    assert_eq!(artifact.bits.word_count(), 3);
}

#[test]
fn sibling_retirement_keeps_the_winners_partial_begin_withdrawable() {
    let fixture = Fixture::new(
        SetOpKind::Intersect,
        &FunctionValueType::new(DataType::Int32, false),
        1,
    );
    let first = Arc::new(Int32Array::from(vec![11]));
    let first_alias = Arc::downgrade(&first);
    let last = Arc::new(Int32Array::from(vec![29]));
    let last_alias = Arc::downgrade(&last);
    fixture.input(0, first);
    fixture.input(1, last);
    let mut workers = fixture.workers();
    assert!(matches!(
        advance(&fixture, &mut workers[0]),
        (NextStep::Runnable, 1)
    ));
    assert!(last_alias.upgrade().is_some());

    fixture.handoff.close_consumer(0);
    fixture.handoff.close_consumer(1);
    assert!(matches!(
        advance(&fixture, &mut workers[1]),
        (NextStep::Finished, 0)
    ));
    assert!(
        last_alias.upgrade().is_some(),
        "the winner still owns the taken receipt"
    );
    assert!(matches!(
        advance(&fixture, &mut workers[0]),
        (NextStep::Finished, 0)
    ));
    assert!(last_alias.upgrade().is_none());
    assert!(
        first_alias.upgrade().is_some(),
        "the original collection holds the untaken slot"
    );
    drop(workers);
    assert!(fixture.frame.completion.published().unwrap().is_none());
    drop(fixture);
    assert!(first_alias.upgrade().is_none());
}

#[test]
fn original_cancellation_between_preparation_pages_stays_first() {
    let fixture = Fixture::new(
        SetOpKind::Except,
        &FunctionValueType::new(DataType::Int32, false),
        1,
    );
    fixture.input(0, Arc::new(Int32Array::from(vec![11])));
    fixture.input(1, Arc::new(Int32Array::from(vec![29])));
    let mut workers = fixture.workers();
    assert!(matches!(
        advance(&fixture, &mut workers[0]),
        (NextStep::Runnable, 1)
    ));

    fixture.frame.fail(KernelFailure::Cancelled.into());
    let cause = workers[0]
        .step(&fixture.frame, &mut turn(), &fixture.work())
        .unwrap_err();
    assert!(matches!(
        cause.cause(),
        ExecutionFailureCause::Kernel(KernelFailure::Cancelled)
    ));
    drop(workers);
    assert!(matches!(
        fixture.frame.completion.published().err().unwrap().cause(),
        ExecutionFailureCause::Kernel(KernelFailure::Cancelled)
    ));
}
