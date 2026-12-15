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

//! Bind both inputs and the invocation-local key space before reading demanded pairs.

use std::cell::RefCell;

use novarocks_scalar_types::CompileCheckpoints;

use super::{
    Boolean, RowFunction, RowInputs, RowKernelFactory, body, private,
    runtime::{Arguments, InputStorage, Inputs, next_argument, validate_input},
};
use crate::{
    ComparisonAllocator, CompositeComparisonResult, FunctionValueType, KernelEvaluationControl,
    KernelFailure, PreparedOperatorComparison, comparison::BoundOperatorComparison,
    kernel_control::invalid, scalar_resources::RowInput,
};

/// A comparison consumes two values as a unit. Only the predicate outcome
/// reaches the row body, including SQL NULL and indeterminate map keys.
pub struct ComparisonPair;

impl private::Inputs for ComparisonPair {}
impl RowInputs for ComparisonPair {
    type Values<'batch, 'row, 'control: 'row> = CompositeComparisonResult;
}

impl RowKernelFactory {
    pub fn comparison<F>(body: F) -> Self
    where
        F: RowFunction<
                Inputs = ComparisonPair,
                State = PreparedOperatorComparison,
                Output = Boolean,
            >,
    {
        fn paired(state: &PreparedOperatorComparison) -> Option<&PreparedOperatorComparison> {
            Some(state)
        }
        body::factory(body::Stateless(body, paired))
    }
}

#[derive(Clone, Copy)]
pub(super) struct ComparisonBinding<'a> {
    pub(super) prepared: &'a PreparedOperatorComparison,
    pub(super) allocator: Option<&'a ComparisonAllocator>,
    pub(super) control: &'a dyn KernelEvaluationControl,
}

pub struct BoundPair<'batch>(RefCell<BoundOperatorComparison<'batch>>);

impl Inputs for ComparisonPair {
    type Bound<'batch> = BoundPair<'batch>;
    const COMPARISON: bool = true;
    const READER: RowInput = RowInput::Pair(&RowInput::Declared, &RowInput::Declared);

    fn validate(
        types: &mut dyn Iterator<Item = &FunctionValueType>,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<InputStorage, KernelFailure> {
        validate_input(types, work, |_| true)?;
        validate_input(types, work, |_| true)
    }

    fn bind<'batch>(
        args: &mut Arguments<'batch>,
        work: &super::RowWork<'_>,
    ) -> Result<BoundPair<'batch>, KernelFailure> {
        work.charge(1)?;
        let binding = args
            .comparison
            .ok_or_else(|| invalid("comparison pair lacks a prepared operation"))?;
        let (left, _) = next_argument(args)?;
        let (right, _) = next_argument(args)?;
        let pair = binding
            .prepared
            .bind([left, right], binding.allocator, binding.control)?;
        Ok(BoundPair(RefCell::new(pair)))
    }

    fn read<'batch, 'row, 'control: 'row>(
        bound: &'row Self::Bound<'batch>,
        ordinal: usize,
        row: usize,
        work: &'row super::RowWork<'control>,
    ) -> Result<<Self as RowInputs>::Values<'batch, 'row, 'control>, KernelFailure> {
        work.checkpoints.borrow_mut().flush()?;
        bound.0.borrow_mut().compare(ordinal, row)
    }
}
