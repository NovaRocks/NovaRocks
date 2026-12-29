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

#[test]
fn a_filtered_empty_chunk_is_its_own_step_and_does_not_end_the_scan() {
    let state = RuntimeState::default();
    let control = Arc::new(StreamControl::default());
    let (mut scan, _, _) = observed_stream_scan_source_in(&control, &state);
    control.push(one_row(0).slice(0, 0));
    control.push(one_row(13));
    control.ended.store(true, Ordering::Release);

    let empty = scan.drive_for_test(&state).unwrap();
    assert!(empty.output.is_none());
    assert!(matches!(empty.next, NextStep::Runnable));
    assert_eq!(control.polls.load(Ordering::Acquire), 1);

    let next = scan.drive_for_test(&state).unwrap();
    assert!(matches!(next.next, NextStep::Runnable));
    assert_eq!(value_of(&next.output.unwrap()), 13);
    assert_eq!(control.polls.load(Ordering::Acquire), 2);

    let end = scan.drive_for_test(&state).unwrap();
    assert!(end.output.is_none());
    assert!(matches!(end.next, NextStep::Finished));
    assert_eq!(control.polls.load(Ordering::Acquire), 3);
}

#[test]
fn a_pending_scan_names_the_page_read_apart_from_other_input() {
    let state = RuntimeState::default();
    let control = Arc::new(StreamControl::default());
    let (mut scan, _, _) = observed_stream_scan_source_in(&control, &state);
    // Each pending poll replaces what the previous one waited for.
    for (reading, reason) in [
        (false, WaitReason::Input),
        (true, WaitReason::PageRead),
        (false, WaitReason::Input),
    ] {
        control.reading_page.store(reading, Ordering::Release);
        let NextStep::Wait(wait) = scan.drive_for_test(&state).unwrap().next else {
            panic!("an empty stream waits for its wake");
        };
        assert_eq!(wait.reason, reason);
        control.wake();
        assert!(wait.is_ready());
    }
}

/// Refuses further input once `full`, as a receiver without capacity does.
struct GatedSink {
    full: Arc<AtomicBool>,
    event: Arc<Observable>,
}

impl OperatorLifecycle for GatedSink {
    fn name(&self) -> &str {
        "GATED_SINK"
    }
}

impl GatedSink {
    fn wait(&self) -> Option<WaitFact> {
        let observed_generation = self.event.generation();
        self.full.load(Ordering::Acquire).then(|| WaitFact {
            reason: WaitReason::Output,
            observable: Arc::clone(&self.event),
            observed_generation,
            deadline: None,
        })
    }
}

impl crate::exec::pipeline::shape::StepOperator for GatedSink {
    fn initial_step(&self) -> NextStep {
        NextStep::NeedInput
    }

    fn upstream_wait(&self) -> ExecutionResult<Option<WaitFact>> {
        Ok(self.wait())
    }

    fn try_push(
        &mut self,
        _: &mut crate::exec::pipeline::driver_step::DriverStep<'_>,
        input: crate::exec::pipeline::input::RawInput,
    ) -> crate::exec::pipeline::step::InputResult {
        use crate::exec::pipeline::step::{AdmissionNext, InputResult};
        match self.wait() {
            Some(wait) => InputResult::Deferred {
                input,
                next: AdmissionNext::Wait(wait),
            },
            None => {
                drop(input);
                InputResult::Accepted(Ok(StepResult::new(None, NextStep::NeedInput, 1)))
            }
        }
    }

    fn drive(
        &mut self,
        _: &mut crate::exec::pipeline::driver_step::DriverStep<'_>,
    ) -> ExecutionResult<StepResult> {
        Ok(StepResult::new(None, NextStep::NeedInput, 0))
    }

    fn finish(
        &mut self,
        _: &mut crate::exec::pipeline::driver_step::DriverStep<'_>,
    ) -> ExecutionResult<()> {
        Ok(())
    }
}

#[test]
fn a_full_output_blocks_the_scan_driver_only_after_its_page_arrived() {
    use crate::runtime::runtime_state::RuntimeErrorState;
    let owner = crate::runtime::task_control::test_support::Owner::new_measured();
    let view = Arc::new(owner.view(novarocks_execution_types::TaskFailurePhase::Execution));
    let state = Arc::new(RuntimeState::new(
        None,
        None,
        None,
        None,
        None,
        Arc::new(RuntimeErrorState::for_task(Arc::clone(&view))),
    ));
    let control = Arc::new(StreamControl::default());
    control.reading_page.store(true, Ordering::Release);
    let (scan, _, _) = observed_stream_scan_source_in(&control, &state);
    let full = Arc::new(AtomicBool::new(false));
    let event = Arc::new(Observable::new());
    let mut driver = Driver::new(
        1,
        vec![
            scan,
            Box::new(GatedSink {
                full: Arc::clone(&full),
                event: Arc::clone(&event),
            }),
        ],
        None,
        Vec::new(),
        state,
        None,
    );
    let mut parked = || {
        let turn = run_until_parked(&mut driver);
        assert!(matches!(turn, DriverState::Blocked(_)), "{turn:?}");
        driver.set_in_blocked(true);
        let counters = view.execution_measurements().unwrap().snapshot();
        driver.set_ready();
        driver.set_in_blocked(false);
        assert_eq!(counters.running_drivers, Some(1));
        assert_eq!(counters.waiting_for_memory, Some(false));
        counters.blocked_drivers
    };

    assert_eq!(parked(), Some(0), "the current page is being read");
    full.store(true, Ordering::Release);
    event.notify_observers();
    assert_eq!(parked(), Some(0), "the read goes on behind a full output");
    control.push(one_row(5));
    control.wake();
    assert_eq!(parked(), Some(1), "only the output is left to wait for");
    full.store(false, Ordering::Release);
    event.notify_observers();
    assert_eq!(parked(), Some(0), "the next page is being read");
    control.reading_page.store(false, Ordering::Release);
    control.wake();
    assert_eq!(parked(), Some(1), "no split is being read");
}
