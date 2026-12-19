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

//! A state transition consumes the previous result before the next element.
//! Requests own the live state backing, including a state whose value is NULL.
// Design: ADR-0354 (docs/adr/ADR-0354-bind-ordered-lambda-arguments-and-carry-state-between-requests.md)
use super::*;
use novarocks_functions::EvaluatedArgument;

enum Pending {
    Parent,
    Update(Range<usize>),
    Result,
}

pub(super) struct Reduce<'input> {
    contract: Arc<HigherOrderCallContract>,
    selection: Selection<'input>,
    array: &'input EvaluatedArgument<'input>,
    seed: &'input EvaluatedArgument<'input>,
    pending: Pending,
    outputs: Scratch<ArrayRef>,
    segments: Scratch<ExtendSegment>,
    errors: Scratch<ParentError<'input>>,
    storage: Storage,
    _invocation: OpaqueReservation,
}

impl<'input> Reduce<'input> {
    pub(super) fn new(
        input: HigherOrderCallInput<'_, 'input>,
        contract: Arc<HigherOrderCallContract>,
        storage: Storage,
    ) -> Result<Self, KernelFailure> {
        let [array, seed] = input.arguments() else {
            return Err(invalid("reduce requires an array and an initial state"));
        };
        let selection = input.selection();
        Ok(Self {
            contract,
            selection,
            array,
            seed,
            pending: Pending::Parent,
            outputs: storage.vec(selection.len())?,
            segments: storage.vec(selection.len())?,
            errors: storage.vec(0)?,
            _invocation: storage.reserve(size_of::<Self>())?,
            storage,
        })
    }

    fn request(
        &mut self,
        mut remaining: Range<usize>,
        state: &ArrayRef,
        index: usize,
    ) -> Result<HigherOrderStep<'input>, KernelFailure> {
        let parent = self.segments.len();
        if let Some(element) = remaining.next() {
            let list = self
                .array
                .array()
                .as_any()
                .downcast_ref::<ListArray>()
                .ok_or_else(|| invalid("reduce requires a List carrier"))?;
            let mut batch = LambdaBodyBatchBuilder::try_new(
                &self.storage.host,
                &[Arc::clone(state), Arc::clone(list.values())],
                1,
            )?;
            batch.push(parent, &[index, element])?;
            self.pending = Pending::Update(remaining);
            Ok(HigherOrderStep::Request {
                ordinal: 2,
                batch: batch.finish(),
            })
        } else {
            let mut batch = LambdaBodyBatchBuilder::try_new(
                &self.storage.host,
                std::slice::from_ref(state),
                1,
            )?;
            batch.push(parent, &[index])?;
            self.pending = Pending::Result;
            Ok(HigherOrderStep::Request {
                ordinal: 3,
                batch: batch.finish(),
            })
        }
    }

    fn emit(&mut self, output: Option<&ArrayRef>) {
        let source = if let Some(value) = output {
            self.outputs.push(Arc::clone(value));
            self.outputs.len() - 1
        } else {
            0
        };
        self.segments.push(ExtendSegment {
            source,
            start: 0,
            len: usize::from(output.is_some()),
            repeats: 1,
            nulls: usize::from(output.is_none()),
        });
    }

    fn step(
        &mut self,
        completed: Option<LambdaBodyBatchOutput<'input>>,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<HigherOrderStep<'input>, KernelFailure> {
        if let Some(response) = completed {
            match std::mem::replace(&mut self.pending, Pending::Parent) {
                Pending::Parent => {
                    return Err(internal("reduce received an unexpected callback result"));
                }
                _ if !response.errors().is_empty() => {
                    self.storage
                        .push(&mut self.errors, required_error(&response, 0)?)?;
                    self.emit(None);
                }
                Pending::Update(remaining) => return self.request(remaining, response.values(), 0),
                Pending::Result => self.emit(Some(response.values())),
            }
        }
        while let Some(row) = self.selection.row(self.segments.len()) {
            let parent = self.segments.len();
            let array = self.array.array();
            let physical = self.array.value_row(parent, row);
            if let Some(range) = parent_range(array, source_ranges(array)?, physical, work)? {
                return self.request(range, self.seed.array(), self.seed.value_row(parent, row));
            }
            self.emit(None);
        }
        let ty = self.contract.result_type().data_type();
        if self.outputs.is_empty() {
            self.outputs.push(empty_array_in(
                ty,
                &self.storage.host,
                &self.storage.allocator,
                work,
            )?);
        }
        let result = array_from_segments_in(
            &self.outputs,
            &self.segments,
            self.selection.len(),
            &self.storage.host,
            &self.storage.allocator,
            work,
        )?;
        Ok(HigherOrderStep::Complete(finish_output(
            self.selection,
            ty,
            result,
            self.errors.drain(..),
            &self.storage,
            work,
        )?))
    }
}

impl<'input> HigherOrderCall<'input> for Reduce<'input> {
    fn advance(
        &mut self,
        completed: Option<LambdaBodyBatchOutput<'input>>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<HigherOrderStep<'input>, KernelFailure> {
        let mut work = EvaluationCheckpoints::new(control);
        let step = self.step(completed, &mut work)?;
        work.finish()?;
        Ok(step)
    }
    fn instance_retained_bytes(&self) -> usize {
        size_of::<Instance>()
    }
}
