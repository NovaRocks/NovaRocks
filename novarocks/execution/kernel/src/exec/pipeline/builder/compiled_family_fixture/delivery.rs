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

use std::sync::{Arc, Mutex};

use crate::exec::{
    chunk::Chunk,
    pipeline::{
        driver_step::DriverStep,
        input::{PreparedInput, RawInput},
        operator::{InputEncodingPolicy, Operator, OperatorLifecycle},
        operator_factory::OperatorFactory,
        shape::{SinkKernel, SinkStep, Transform},
        step::{AdmissionNext, NextStep},
    },
};
use crate::runtime::task::ExecutionResult;

#[derive(Default)]
pub(crate) struct DeliveredBatches {
    pub(crate) chunks: Vec<Chunk>,
    pub(crate) eof: usize,
}

#[derive(Clone, Default)]
pub(crate) struct DeliveryBuffer(Arc<Mutex<DeliveredBatches>>);

impl DeliveryBuffer {
    pub(crate) fn take(&self) -> DeliveredBatches {
        std::mem::take(&mut *self.0.lock().unwrap())
    }

    pub(crate) fn take_chunks(&self) -> Vec<Chunk> {
        std::mem::take(&mut self.0.lock().unwrap().chunks)
    }

    pub(crate) fn eof_count(&self) -> usize {
        self.0.lock().unwrap().eof
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum DeliveryEvent {
    Batch,
    Eof,
}

type DeliveryObserver = Arc<dyn Fn(DeliveryEvent) + Send + Sync>;
type DeliveryAdmission = Arc<dyn Fn() -> Option<AdmissionNext> + Send + Sync>;

pub(crate) struct RecordingSink {
    output: DeliveryBuffer,
    finished: bool,
    observer: Option<DeliveryObserver>,
    admission: Option<DeliveryAdmission>,
}

impl RecordingSink {
    pub(crate) fn new(output: DeliveryBuffer) -> Self {
        Self {
            output,
            finished: false,
            observer: None,
            admission: None,
        }
    }
    pub(crate) fn with_observer(mut self, observe: DeliveryObserver) -> Self {
        self.observer = Some(observe);
        self
    }

    pub(crate) fn with_admission(mut self, admission: DeliveryAdmission) -> Self {
        self.admission = Some(admission);
        self
    }
}

impl OperatorFactory for RecordingSink {
    fn name(&self) -> &str {
        "DELIVERY_RECORDING_SINK"
    }

    fn create(&self, _: i32, _: i32) -> Box<dyn Operator> {
        Box::new(Transform::hydrating(Self {
            output: self.output.clone(),
            finished: false,
            observer: self.observer.clone(),
            admission: self.admission.clone(),
        }))
    }

    fn is_sink(&self) -> bool {
        true
    }
}

impl OperatorLifecycle for RecordingSink {
    fn name(&self) -> &str {
        "DELIVERY_RECORDING_SINK"
    }
}

impl InputEncodingPolicy for RecordingSink {}

impl SinkKernel for RecordingSink {
    fn admission(
        &self,
        _: &mut DriverStep<'_>,
        _: &RawInput,
    ) -> ExecutionResult<Option<AdmissionNext>> {
        Ok(self.admission.as_ref().and_then(|admission| admission()))
    }

    fn consume(
        &mut self,
        _: &mut DriverStep<'_>,
        input: PreparedInput,
    ) -> ExecutionResult<SinkStep> {
        assert!(!self.finished, "output follows EOF");
        let chunk = input.into_uncovered_chunk()?;
        let rows = u64::try_from(chunk.len()).expect("fixture batch row count");
        self.output.0.lock().unwrap().chunks.push(chunk);
        if let Some(observe) = &self.observer {
            observe(DeliveryEvent::Batch);
        }
        Ok(SinkStep::new(NextStep::NeedInput, rows))
    }

    fn finish(&mut self, _: &mut DriverStep<'_>) -> ExecutionResult<SinkStep> {
        assert!(
            !self.finished,
            "only one EOF may be delivered per sink driver"
        );
        self.finished = true;
        self.output.0.lock().unwrap().eof += 1;
        if let Some(observe) = &self.observer {
            observe(DeliveryEvent::Eof);
        }
        Ok(SinkStep::new(NextStep::Finished, 0))
    }
}
