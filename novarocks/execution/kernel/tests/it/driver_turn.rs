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

use std::{
    sync::{
        Arc, Mutex, Weak,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use arrow::{
    array::{Array, ArrayRef, Int64Array},
    datatypes::{DataType, Field},
    record_batch::RecordBatch,
};
use novarocks_execution::{
    exec::{
        chunk::{Chunk, ChunkSchema, ChunkSlotSchema},
        pipeline::{
            driver::{Driver, DriverState},
            driver_step::DriverStep,
            input::{PreparedInput, RawInput},
            operator::{BlockedReason, InputEncodingPolicy, OperatorLifecycle},
            shape::{SinkKernel, SinkStep, Source, SourceKernel, SourceStart, Transform},
            step::{AdmissionNext, NextStep, StepResult, WaitFact, WaitReason},
        },
    },
    runtime::{
        observable::Observable,
        profile::{OperatorProfiles, RuntimeProfile},
        runtime_state::RuntimeState,
        task::ExecutionResult,
    },
};
use novarocks_local_program::SlotId;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Event {
    Produced,
    Deferred,
    Resumed,
    Consumed,
    Eof,
}

type Trace = Arc<Mutex<Vec<Event>>>;

struct OneChunk {
    chunk: Option<Chunk>,
    trace: Trace,
}

impl OperatorLifecycle for OneChunk {
    fn name(&self) -> &str {
        "DriverTurnSource"
    }
}

impl SourceKernel for OneChunk {
    fn start(&self) -> SourceStart {
        SourceStart::Ready
    }

    fn poll_output(&mut self, _: &mut DriverStep<'_>) -> ExecutionResult<StepResult> {
        self.trace.lock().unwrap().push(Event::Produced);
        let chunk = self.chunk.take().expect("one original source chunk");
        Ok(StepResult::new(Some(chunk), NextStep::Finished, 0))
    }
}

enum Admission {
    Wait {
        changed: Arc<Observable>,
        open: Arc<AtomicBool>,
        notify_during_admission: bool,
    },
    Resume {
        completed: bool,
    },
}

struct Receiver {
    admission: Admission,
    original: Weak<dyn Array>,
    trace: Trace,
}

impl OperatorLifecycle for Receiver {
    fn name(&self) -> &str {
        "DriverTurnReceiver"
    }
}

impl InputEncodingPolicy for Receiver {}

impl SinkKernel for Receiver {
    fn admission(
        &self,
        _: &mut DriverStep<'_>,
        input: &RawInput,
    ) -> ExecutionResult<Option<AdmissionNext>> {
        assert_eq!(input.rows(), 1);
        let next = match &self.admission {
            Admission::Wait {
                changed,
                open,
                notify_during_admission,
            } => {
                let observed_generation = changed.generation();
                if open.load(Ordering::Acquire) {
                    return Ok(None);
                }
                if *notify_during_admission {
                    open.store(true, Ordering::Release);
                    changed.notify_observers();
                }
                AdmissionNext::Wait(WaitFact {
                    reason: WaitReason::Output,
                    observable: changed.clone(),
                    observed_generation,
                    deadline: None,
                })
            }
            Admission::Resume { completed: false } => AdmissionNext::ResumeExisting,
            Admission::Resume { completed: true } => return Ok(None),
        };
        self.trace.lock().unwrap().push(Event::Deferred);
        Ok(Some(next))
    }

    fn consume(
        &mut self,
        _: &mut DriverStep<'_>,
        input: PreparedInput,
    ) -> ExecutionResult<SinkStep> {
        let chunk = input.into_chunk();
        assert!(Arc::ptr_eq(
            &self.original.upgrade().expect("original backing"),
            &chunk.columns()[0]
        ));
        assert_eq!(chunk.len(), 1);
        self.trace.lock().unwrap().push(Event::Consumed);
        Ok(SinkStep::new(NextStep::NeedInput, 1))
    }

    fn poll(&mut self, _: &mut DriverStep<'_>) -> ExecutionResult<SinkStep> {
        let Admission::Resume { completed } = &mut self.admission else {
            panic!("a dependency wait cannot advance a receiver continuation");
        };
        assert!(!*completed);
        *completed = true;
        self.trace.lock().unwrap().push(Event::Resumed);
        Ok(SinkStep::new(NextStep::NeedInput, 0))
    }

    fn finish(&mut self, _: &mut DriverStep<'_>) -> ExecutionResult<SinkStep> {
        self.trace.lock().unwrap().push(Event::Eof);
        Ok(SinkStep::new(NextStep::Finished, 0))
    }
}

fn driver(admission: Admission) -> (Driver, Trace, Weak<dyn Array>, RuntimeProfile) {
    let trace = Trace::default();
    let array: ArrayRef = Arc::new(Int64Array::from(vec![42]));
    let original = Arc::downgrade(&array);
    let schema = Arc::new(
        ChunkSchema::try_new(vec![ChunkSlotSchema::new_with_field(
            SlotId::new(1),
            Field::new("value", DataType::Int64, false),
            None,
            None,
        )])
        .unwrap(),
    );
    let batch = RecordBatch::try_new(schema.arrow_schema_ref(), vec![array]).unwrap();
    let chunk = Chunk::try_new_with_chunk_schema(batch, schema).unwrap();
    let profile = RuntimeProfile::new("driver");
    let driver = Driver::new(
        1,
        vec![
            Box::new(Source::new(OneChunk {
                chunk: Some(chunk),
                trace: trace.clone(),
            })),
            Box::new(Transform::hydrating(Receiver {
                admission,
                original: original.clone(),
                trace: trace.clone(),
            })),
        ],
        Some(profile.clone()),
        vec![
            OperatorProfiles::new(profile.child("source")),
            OperatorProfiles::new(profile.child("receiver")),
        ],
        Arc::new(RuntimeState::default()),
        None,
    );
    (driver, trace, original, profile)
}

fn finish(driver: &mut Driver) {
    for _ in 0..16 {
        match driver.process(Duration::ZERO) {
            DriverState::Ready => {}
            DriverState::Finished => return,
            state => panic!("the original wake or continuation must make progress: {state:?}"),
        }
    }
    panic!("the admitted one-chunk driver did not finish");
}

#[test]
fn zero_slice_wait_retains_raw_input_until_the_original_wake() {
    let changed = Arc::new(Observable::new());
    let open = Arc::new(AtomicBool::new(false));
    let (mut driver, trace, original, profile) = driver(Admission::Wait {
        changed: changed.clone(),
        open: open.clone(),
        notify_during_admission: false,
    });
    assert_eq!(driver.process(Duration::ZERO), DriverState::Ready);
    assert_eq!(*trace.lock().unwrap(), [Event::Produced]);
    assert_eq!(
        driver.process(Duration::ZERO),
        DriverState::Blocked(BlockedReason::OutputFull),
        "the last runnable step installed a real wait",
    );
    assert_eq!(*trace.lock().unwrap(), [Event::Produced, Event::Deferred]);
    assert!(original.upgrade().is_some());
    let source = profile.child("source").child("CommonMetrics");
    let receiver = profile.child("receiver").child("CommonMetrics");
    assert_eq!(source.counter_value("PullRowNum"), Some(1));
    assert_eq!(receiver.counter_value("PushRowNum"), Some(0));
    open.store(true, Ordering::Release);
    changed.notify_observers();
    finish(&mut driver);
    assert_eq!(source.counter_value("PullRowNum"), Some(1));
    assert_eq!(receiver.counter_value("PushRowNum"), Some(1));
    assert_eq!(
        *trace.lock().unwrap(),
        [
            Event::Produced,
            Event::Deferred,
            Event::Consumed,
            Event::Eof
        ]
    );
    assert!(original.upgrade().is_none());
}

#[test]
fn zero_slice_does_not_park_on_an_already_notified_admission_generation() {
    let (mut driver, trace, original, _) = driver(Admission::Wait {
        changed: Arc::new(Observable::new()),
        open: Arc::new(AtomicBool::new(false)),
        notify_during_admission: true,
    });
    finish(&mut driver);
    assert_eq!(
        *trace.lock().unwrap(),
        [
            Event::Produced,
            Event::Deferred,
            Event::Consumed,
            Event::Eof
        ]
    );
    assert!(original.upgrade().is_none());
}

#[test]
fn zero_slice_resumes_the_original_continuation_before_accepting_input() {
    let (mut driver, trace, original, _) = driver(Admission::Resume { completed: false });
    finish(&mut driver);
    assert_eq!(
        *trace.lock().unwrap(),
        [
            Event::Produced,
            Event::Deferred,
            Event::Resumed,
            Event::Consumed,
            Event::Eof
        ]
    );
    assert!(original.upgrade().is_none());
}
