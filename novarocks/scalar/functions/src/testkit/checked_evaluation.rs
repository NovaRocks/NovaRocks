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
//! Evaluate through the checked instances and assert what they delivered.
//!
//! Each method calls the original entry once with the original inputs.
//! Failures pass through unchanged.

use crate::{
    EvaluatedArgument, InvocationScalarEvaluationInstance, KernelEvaluationControl, KernelFailure,
    ScalarEvaluationInstance, ScalarInvocationActivation, ScalarInvocationFailure,
    ScalarInvocationScope, ScalarInvocationSource, SelectedValues, Selection,
};

use super::output_contract::assert_scalar;

pub trait CheckedScalar {
    #[track_caller]
    fn evaluate_checked<'a>(
        &mut self,
        selection: Selection<'a>,
        arguments: &'a [EvaluatedArgument<'a>],
        control: &dyn KernelEvaluationControl,
    ) -> Result<SelectedValues<'a>, KernelFailure>;
}

impl CheckedScalar for ScalarEvaluationInstance {
    #[track_caller]
    fn evaluate_checked<'a>(
        &mut self,
        selection: Selection<'a>,
        arguments: &'a [EvaluatedArgument<'a>],
        control: &dyn KernelEvaluationControl,
    ) -> Result<SelectedValues<'a>, KernelFailure> {
        let output = self.evaluate(selection, arguments, control)?;
        assert_scalar(self.contract(), &output);
        Ok(output)
    }
}

pub trait CheckedInvocation {
    #[track_caller]
    fn evaluate_checked<'a>(
        &mut self,
        selection: Selection<'a>,
        arguments: &'a [EvaluatedArgument<'a>],
        activation: ScalarInvocationActivation,
        control: &dyn KernelEvaluationControl,
    ) -> Result<SelectedValues<'a>, ScalarInvocationFailure>;

    #[track_caller]
    fn evaluate_scoped_checked<'a>(
        &mut self,
        scope: ScalarInvocationScope<'a>,
        sources: &'a [ScalarInvocationSource<'a>],
        activation: ScalarInvocationActivation,
        control: &dyn KernelEvaluationControl,
    ) -> Result<SelectedValues<'a>, ScalarInvocationFailure>;
}

impl CheckedInvocation for InvocationScalarEvaluationInstance {
    #[track_caller]
    fn evaluate_checked<'a>(
        &mut self,
        selection: Selection<'a>,
        arguments: &'a [EvaluatedArgument<'a>],
        activation: ScalarInvocationActivation,
        control: &dyn KernelEvaluationControl,
    ) -> Result<SelectedValues<'a>, ScalarInvocationFailure> {
        let output = self.evaluate(selection, arguments, activation, control)?;
        assert_scalar(self.contract(), &output);
        Ok(output)
    }

    #[track_caller]
    fn evaluate_scoped_checked<'a>(
        &mut self,
        scope: ScalarInvocationScope<'a>,
        sources: &'a [ScalarInvocationSource<'a>],
        activation: ScalarInvocationActivation,
        control: &dyn KernelEvaluationControl,
    ) -> Result<SelectedValues<'a>, ScalarInvocationFailure> {
        let output = self.evaluate_scoped(scope, sources, activation, control)?;
        assert_scalar(self.contract(), &output);
        Ok(output)
    }
}
