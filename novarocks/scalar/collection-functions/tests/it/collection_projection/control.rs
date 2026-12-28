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
use arrow_buffer::NullBuffer;
use novarocks_failure_types::FailureProjection;
use novarocks_functions::{
    FunctionBindingError, KernelFailure, ScalarEvaluationInstance,
    testkit::{
        CallBinding, CallCase, CountingAllocator, Injection, callback_causes, check_compile,
    },
};

#[test]
fn original_binding_and_preparation_stop_on_each_compile_refusal() {
    for (name, values) in [
        ("cardinality", super::cardinality::list(false)),
        ("cardinality", map(true)),
        ("map_entries", map(false)),
    ] {
        let bad = [argument(FunctionValueType::new(DataType::Int32, false))];
        for rejected in [bad.as_slice(), &[]] {
            let invalid = CallCase::scalar(name, catalogue(), CallBinding::User(name), rejected);
            check_compile(
                |control| invalid.bind(control),
                |result| {
                    assert!(matches!(
                        result,
                        Err(FunctionBindingError::NoMatchingOverload)
                    ));
                    Ok(())
                },
            )
            .unwrap();
        }
        let args = [argument(ty(&values))];
        let case = CallCase::scalar(name, catalogue(), CallBinding::User(name), &args);
        let bound = check_compile(|control| case.bind(control), |_| Ok(()))
            .unwrap()
            .outcome
            .unwrap();
        let fresh = check_compile(|control| case.prepare_fresh(&bound, control), |_| Ok(()))
            .unwrap()
            .outcome
            .unwrap();
        check_compile(
            |control| case.prepare_frozen(&bound, fresh.call_contract().effects(), control),
            |_| Ok(()),
        )
        .unwrap()
        .outcome
        .unwrap();
    }
}

#[test]
fn runtime_preserves_the_first_failure_at_each_observed_copy_or_length_checkpoint() {
    let selection = Selection::try_sparse(5, &[0, 2, 4]).unwrap();
    for (name, values) in [
        ("map_entries", map(false)),
        ("cardinality", map(true)),
        ("cardinality", super::cardinality::list(false)),
    ] {
        replay(name, &values, selection, false);
        let null = values.slice(2, 1);
        replay(name, &null, Selection::all(1), false);
        if name == "cardinality" {
            let foreign: ArrayRef = Arc::new(ForeignCollection(null));
            replay(name, &foreign, Selection::all(1), true);
        }
    }
}

fn replay(name: &str, values: &ArrayRef, selection: Selection<'_>, foreign: bool) {
    let args = [EvaluatedArgument::Column(values)];
    let [kernel, _] = kernels(&prepare(name, &[ty(values)]));
    let baseline = EvaluationRecorder::new(false, None);
    let outcome = instance(kernel.clone()).evaluate_checked(selection, &args, &baseline);
    if foreign {
        let failure = outcome.unwrap_err();
        let KernelFailure::Source(source) = &failure else {
            panic!("foreign collection must retain the original carrier source");
        };
        let original = std::error::Error::source(source)
            .unwrap()
            .downcast_ref::<novarocks_value_arrays::ValueError>()
            .unwrap();
        assert!(matches!(
            original,
            novarocks_value_arrays::ValueError::Invariant(
                novarocks_value_arrays::ValueViolation::Carrier
            )
        ));
        assert_eq!(failure.failure_fact(), original.failure_fact());
    } else {
        outcome.unwrap();
    }
    let trace = baseline.snapshot();
    assert!(trace.violation.is_none());
    assert!(!trace.events.is_empty());
    for position in trace.injectable_positions() {
        for cause in callback_causes(["invalid input", "internal refusal", "operational refusal"]) {
            let injection = Injection {
                position,
                cause: cause.clone(),
            };
            let recorder = EvaluationRecorder::new(false, Some(injection.clone()));
            let host = Arc::new(CountingAllocator::new(usize::MAX));
            let mut runtime = ScalarEvaluationInstance::instantiate_with_allocator(
                kernel.clone(),
                Some(host.clone()),
            )
            .unwrap();
            assert_eq!(
                runtime.evaluate(selection, &args, &recorder).unwrap_err(),
                cause
            );
            let observed = recorder.snapshot();
            assert_eq!(observed.refusal, Some(injection));
            assert!(observed.violation.is_none());
            assert!(observed.matches_prefix(trace.prefix_at(position).unwrap()));
            let after = EvaluationRecorder::new(false, None);
            assert_eq!(
                runtime.evaluate(selection, &args, &after).unwrap_err(),
                KernelFailure::InstanceFailed
            );
            assert!(after.snapshot().events.is_empty());
            drop(runtime);
            assert_eq!(host.outstanding(), 0);
        }
    }
}

#[derive(Debug)]
struct ForeignCollection(ArrayRef);
// SAFETY: Every Arrow layout/buffer method delegates to the real immutable
// collection Array. Only Any identity differs to exercise the concrete-class gate.
unsafe impl Array for ForeignCollection {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
    fn to_data(&self) -> arrow_data::ArrayData {
        self.0.to_data()
    }
    fn into_data(self) -> arrow_data::ArrayData {
        self.0.to_data()
    }
    fn data_type(&self) -> &DataType {
        self.0.data_type()
    }
    fn slice(&self, offset: usize, length: usize) -> ArrayRef {
        self.0.slice(offset, length)
    }
    fn len(&self) -> usize {
        self.0.len()
    }
    fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
    fn offset(&self) -> usize {
        self.0.offset()
    }
    fn nulls(&self) -> Option<&NullBuffer> {
        self.0.nulls()
    }
    fn get_buffer_memory_size(&self) -> usize {
        self.0.get_buffer_memory_size()
    }
    fn get_array_memory_size(&self) -> usize {
        self.0.get_array_memory_size()
    }
}
