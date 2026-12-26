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

//! Static dispatch for both forms of row body.

use std::sync::Arc;

use novarocks_scalar_types::{FunctionInstanceState, PureCompileControl};

use crate::{FunctionBindingRequest, KernelFailure, ScalarCallContract, kernel_control::invalid};

use super::{
    RowFailure, RowFunction, RowInputs, RowKernelFactory, RowOutput, RowResult, RowWork,
    StatefulRowFunction, TextPreflight,
    runtime::{self, Inputs, Output},
};

pub(super) trait Body: Send + Sync + 'static {
    type Inputs: Inputs;
    type Output: Output;
    type State: Send + Sync + 'static;
    type Instance: Default + Send + 'static;
    const INSTANCE: FunctionInstanceState;
    const ARRAY_PREFLIGHT: super::ArrayPreflight = super::ArrayPreflight::None;
    const REQUIRES_SCRATCH_HOST: bool = false;
    const PREFLIGHT: TextPreflight;

    fn prepare(
        &self,
        contract: &ScalarCallContract,
        request: FunctionBindingRequest<'_>,
        control: &dyn PureCompileControl,
    ) -> Result<Self::State, KernelFailure>;

    fn comparison<'a>(
        &self,
        _state: &'a Self::State,
    ) -> Option<&'a crate::PreparedOperatorComparison> {
        None
    }
    fn permits_reuse(&self, state: &Self::State) -> bool;
    fn supports_broadcast(&self, state: &Self::State, ordinal: usize) -> bool;

    fn measure<'batch, 'row, 'control: 'row>(
        &self,
        state: &Self::State,
        inputs: <Self::Inputs as RowInputs>::Values<'batch, 'row, 'control>,
        work: &'row RowWork<'control>,
    ) -> Result<RowResult<usize>, RowFailure>;

    fn evaluate<'batch, 'row, 'control: 'row>(
        &self,
        state: &Self::State,
        instance: &mut Self::Instance,
        inputs: <Self::Inputs as RowInputs>::Values<'batch, 'row, 'control>,
        writer: &mut <Self::Output as RowOutput>::Writer<'row, 'control>,
        work: &'row RowWork<'control>,
    ) -> Result<RowResult<<Self::Output as RowOutput>::Value>, RowFailure>;
}

pub(super) struct Stateless<F, P>(pub(super) F, pub(super) P);
pub(super) struct Stateful<F>(pub(super) F);

impl<F: RowFunction, P> Body for Stateless<F, P>
where
    P: Fn(&F::State) -> Option<&crate::PreparedOperatorComparison> + Send + Sync + 'static,
{
    fn comparison<'a>(
        &self,
        state: &'a Self::State,
    ) -> Option<&'a crate::PreparedOperatorComparison> {
        (self.1)(state)
    }

    type Inputs = F::Inputs;
    type Output = F::Output;
    type State = F::State;
    type Instance = ();
    const INSTANCE: FunctionInstanceState = FunctionInstanceState::None;
    const ARRAY_PREFLIGHT: super::ArrayPreflight = F::ARRAY_PREFLIGHT;
    const REQUIRES_SCRATCH_HOST: bool = F::REQUIRES_SCRATCH_HOST;
    const PREFLIGHT: TextPreflight = F::TEXT_PREFLIGHT;

    fn prepare(
        &self,
        contract: &ScalarCallContract,
        request: FunctionBindingRequest<'_>,
        control: &dyn PureCompileControl,
    ) -> Result<Self::State, KernelFailure> {
        self.0.prepare(contract, request, control)
    }

    fn permits_reuse(&self, state: &Self::State) -> bool {
        self.0.permits_selected_row_reuse(state)
    }

    fn supports_broadcast(&self, state: &Self::State, ordinal: usize) -> bool {
        self.0.supports_scalar_broadcast(state, ordinal)
    }

    fn measure<'batch, 'row, 'control: 'row>(
        &self,
        state: &Self::State,
        inputs: <Self::Inputs as RowInputs>::Values<'batch, 'row, 'control>,
        work: &'row RowWork<'control>,
    ) -> Result<RowResult<usize>, RowFailure> {
        self.0.measure(state, inputs, work)
    }

    fn evaluate<'batch, 'row, 'control: 'row>(
        &self,
        state: &Self::State,
        _: &mut (),
        inputs: <Self::Inputs as RowInputs>::Values<'batch, 'row, 'control>,
        writer: &mut <Self::Output as RowOutput>::Writer<'row, 'control>,
        work: &'row RowWork<'control>,
    ) -> Result<RowResult<<Self::Output as RowOutput>::Value>, RowFailure> {
        self.0.evaluate(state, inputs, writer, work)
    }
}

impl<F: StatefulRowFunction> Body for Stateful<F> {
    type Inputs = F::Inputs;
    type Output = F::Output;
    type State = F::State;
    type Instance = F::Instance;
    const INSTANCE: FunctionInstanceState = FunctionInstanceState::ScalarInstance;
    const PREFLIGHT: TextPreflight = TextPreflight::None;

    fn prepare(
        &self,
        contract: &ScalarCallContract,
        request: FunctionBindingRequest<'_>,
        control: &dyn PureCompileControl,
    ) -> Result<Self::State, KernelFailure> {
        self.0.prepare(contract, request, control)
    }

    fn permits_reuse(&self, _: &Self::State) -> bool {
        false
    }
    fn supports_broadcast(&self, _: &Self::State, _: usize) -> bool {
        false
    }

    fn measure<'batch, 'row, 'control: 'row>(
        &self,
        _: &Self::State,
        _: <Self::Inputs as RowInputs>::Values<'batch, 'row, 'control>,
        _: &'row RowWork<'control>,
    ) -> Result<RowResult<usize>, RowFailure> {
        Err(invalid("stateful row bodies cannot be measured by replay").into())
    }

    fn evaluate<'batch, 'row, 'control: 'row>(
        &self,
        state: &Self::State,
        instance: &mut Self::Instance,
        inputs: <Self::Inputs as RowInputs>::Values<'batch, 'row, 'control>,
        writer: &mut <Self::Output as RowOutput>::Writer<'row, 'control>,
        work: &'row RowWork<'control>,
    ) -> Result<RowResult<<Self::Output as RowOutput>::Value>, RowFailure> {
        self.0.evaluate(state, instance, inputs, writer, work)
    }
}

pub(super) fn factory<F: Body>(body: F) -> RowKernelFactory {
    let body = Arc::new(body);
    RowKernelFactory {
        validate_layout: Box::new(|inputs, result, work| {
            runtime::validate_layout::<F>(inputs, result, work).map(|_| ())
        }),
        prepare: Box::new(move |operations, contract, request, control| {
            runtime::prepare(operations, Arc::clone(&body), contract, request, control)
        }),
    }
}
