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
    super::frame::Phase,
    fixtures::{Fixture, TEST_TAIL_ROWS, turn},
};
use crate::exec::{
    pipeline::{
        operator::ExitReason,
        operator_exit::test_support::{ExitProbe, exit_now},
        step::NextStep,
        test_driver::TestDriver,
    },
    shared_stage::tail_ranges::TailClaim,
};
use arrow::{array::Int32Array, datatypes::DataType};
use novarocks_local_program::SetOpKind;
use novarocks_scalar_types::FunctionValueType;
use std::{
    sync::{Arc, Mutex, mpsc},
    time::Duration,
};

#[test]
fn missing_probe_seal_is_distinct_from_released_output_demand() {
    let fixture = Fixture::new(
        SetOpKind::Except,
        &FunctionValueType::new(DataType::Int32, true),
        1,
    );
    fixture.input(0, Arc::new(Int32Array::from(vec![None, Some(1)])));
    fixture.input(1, Arc::new(Int32Array::from(Vec::<i32>::new())));
    fixture.finalize(&mut fixture.workers());
    fixture.probe(0, 0, Arc::new(Int32Array::from(Vec::<i32>::new())));
    assert!(fixture.frame.completion.withdraw_if_pending(1).unwrap());
    assert!(matches!(
        fixture
            .frame
            .claim_tail(TEST_TAIL_ROWS, &fixture.work())
            .unwrap(),
        TailClaim::Unavailable
    ));

    fixture.handoff.close_consumer(0);
    assert!(matches!(
        fixture
            .frame
            .claim_tail(TEST_TAIL_ROWS, &fixture.work())
            .unwrap(),
        TailClaim::Unavailable
    ));
    fixture.handoff.close_consumer(1);
    assert!(matches!(
        fixture
            .frame
            .claim_tail(TEST_TAIL_ROWS, &fixture.work())
            .unwrap(),
        TailClaim::Withdrawn
    ));
}

#[test]
fn released_handoff_retires_pending_k_workers_and_probe_slots() {
    let fixture = Fixture::new(
        SetOpKind::Intersect,
        &FunctionValueType::new(DataType::Int32, false),
        1,
    );
    fixture.input(0, Arc::new(Int32Array::from_iter_values(0..4500)));
    fixture.input(1, Arc::new(Int32Array::from_iter_values(2000..6500)));
    let mut workers = fixture.workers();
    let work = fixture.work();
    for _ in 0..1024 {
        if matches!(fixture.frame.observe(false).unwrap(), Phase::Keys { .. }) {
            break;
        }
        workers[0].step(&fixture.frame, &mut turn(), &work).unwrap();
    }
    assert!(matches!(
        fixture.frame.observe(false).unwrap(),
        Phase::Keys { .. }
    ));
    for worker in &mut workers {
        worker.step(&fixture.frame, &mut turn(), &work).unwrap();
    }
    assert!(fixture.frame.completion.published().unwrap().is_none());
    fixture.handoff.close_consumer(0);
    fixture.handoff.close_consumer(1);
    for worker in &mut workers {
        assert!(matches!(
            worker.step(&fixture.frame, &mut turn(), &work).unwrap().0,
            NextStep::Finished
        ));
    }
    assert!(fixture.frame.completion.withdraw_if_pending(0).unwrap());
    assert!(fixture.frame.completion.withdraw_if_pending(1).unwrap());
    assert!(fixture.frame.completion.published().unwrap().is_none());
    assert!(matches!(
        fixture
            .frame
            .claim_tail(TEST_TAIL_ROWS, &fixture.work())
            .unwrap(),
        TailClaim::Withdrawn
    ));
}

#[test]
fn a_finalizer_exit_waits_until_its_sibling_has_withdrawn_the_shared_build() {
    for reason in [ExitReason::Finished, ExitReason::Canceled] {
        let fixture = Fixture::new(
            SetOpKind::Intersect,
            &FunctionValueType::new(DataType::Int32, false),
            1,
        );
        fixture.input(0, Arc::new(Int32Array::from_iter_values(0..4500)));
        fixture.input(1, Arc::new(Int32Array::from_iter_values(2000..6500)));
        let mut finalizers: [_; 3] =
            std::array::from_fn(|slot| fixture.finalize_operator(slot as i32));
        'install: for _ in 0..5000 {
            for operator in &mut finalizers {
                let mut driver = TestDriver::new(operator.as_mut(), &fixture.runtime);
                assert!(!matches!(driver.drive().unwrap().next, NextStep::Finished));
                if matches!(fixture.frame.observe(false).unwrap(), Phase::Bitmap(_)) {
                    break 'install;
                }
            }
        }
        assert!(matches!(
            fixture.frame.observe(false).unwrap(),
            Phase::Bitmap(_)
        ));
        fixture.handoff.close_consumer(0);
        fixture.handoff.close_consumer(1);

        // Withdrawing the bitmap notifies before the build counts as retired.
        // Holding that notification keeps the sibling inside its local work.
        let (entered, reached) = mpsc::channel();
        let (resume, held) = mpsc::channel::<()>();
        let once = Mutex::new(Some((entered, held)));
        let changed = fixture.frame.completion.observable();
        let _hold = changed.subscribe(Arc::new(move || {
            let taken = once.lock().unwrap().take();
            if let Some((entered, held)) = taken {
                entered.send(()).unwrap();
                let _ = held.recv();
            }
        }));
        let [mut first, mut second, mut third] = finalizers;
        let probe = ExitProbe::new();
        std::thread::scope(|scope| {
            let sibling = scope.spawn(|| first.begin_exit(reason));
            reached.recv_timeout(Duration::from_secs(10)).unwrap();
            assert!(matches!(
                fixture.frame.observe(false).unwrap(),
                Phase::Retiring
            ));
            second.begin_exit(reason).unwrap();
            assert!(probe.poll(second.as_mut()).is_pending(), "{reason:?}");
            assert_eq!(probe.wakes(), 0);
            drop(resume);
            sibling.join().unwrap().unwrap();
        });
        assert!(probe.wakes() > 0, "{reason:?}");
        assert!(matches!(
            fixture.frame.observe(false).unwrap(),
            Phase::Retired
        ));
        assert!(matches!(
            probe.poll(second.as_mut()),
            std::task::Poll::Ready(Ok(()))
        ));
        exit_now(third.as_mut(), reason).unwrap();
        assert!(ExitProbe::new().poll(first.as_mut()).is_ready());
        fixture.frame.completion.check().unwrap();
        assert!(fixture.runtime.error().is_none());
    }
}
