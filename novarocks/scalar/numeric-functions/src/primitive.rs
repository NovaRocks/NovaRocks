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

//! Width-preserving operations over one or two primitive values.

use novarocks_functions::{
    FunctionBindingRequest, KernelFailure, ScalarCallContract,
    authoring::{
        PureCompileControl,
        row::{
            Primitive, RowFailure, RowFunction, RowKernelFactory, RowResult, RowWork,
            ScalarPrimitive,
        },
    },
};
use std::marker::PhantomData;

struct Unary<T, F>(F, PhantomData<fn() -> T>);
struct Binary<T, U, F>(F, PhantomData<fn() -> (T, U)>);

pub(super) fn unary<T: ScalarPrimitive>(
    apply: impl Fn(T::Native) -> Result<T::Native, RowFailure> + Send + Sync + 'static,
) -> RowKernelFactory {
    RowKernelFactory::new(Unary::<T, _>(apply, PhantomData))
}

pub(super) fn binary<T: ScalarPrimitive, U: ScalarPrimitive>(
    apply: impl Fn(T::Native, U::Native) -> Result<T::Native, RowFailure> + Send + Sync + 'static,
) -> RowKernelFactory {
    RowKernelFactory::new(Binary::<T, U, _>(apply, PhantomData))
}

impl<T: ScalarPrimitive, F> RowFunction for Unary<T, F>
where
    F: Fn(T::Native) -> Result<T::Native, RowFailure> + Send + Sync + 'static,
{
    type Inputs = Primitive<T>;
    type Output = Primitive<T>;
    type State = ();

    fn prepare(
        &self,
        _: &ScalarCallContract,
        _: FunctionBindingRequest<'_>,
        _: &dyn PureCompileControl,
    ) -> Result<(), KernelFailure> {
        Ok(())
    }

    fn evaluate<'batch, 'row, 'control: 'row>(
        &self,
        _: &(),
        value: Option<T::Native>,
        _: &mut (),
        _: &'row RowWork<'control>,
    ) -> Result<RowResult<T::Native>, RowFailure> {
        let Some(value) = value else {
            return Ok(RowResult::Null);
        };
        (self.0)(value).map(RowResult::Value)
    }
}

impl<T: ScalarPrimitive, U: ScalarPrimitive, F> RowFunction for Binary<T, U, F>
where
    F: Fn(T::Native, U::Native) -> Result<T::Native, RowFailure> + Send + Sync + 'static,
{
    type Inputs = (Primitive<T>, Primitive<U>);
    type Output = Primitive<T>;
    type State = ();

    fn prepare(
        &self,
        _: &ScalarCallContract,
        _: FunctionBindingRequest<'_>,
        _: &dyn PureCompileControl,
    ) -> Result<(), KernelFailure> {
        Ok(())
    }

    fn evaluate<'batch, 'row, 'control: 'row>(
        &self,
        _: &(),
        (left, right): (Option<T::Native>, Option<U::Native>),
        _: &mut (),
        _: &'row RowWork<'control>,
    ) -> Result<RowResult<T::Native>, RowFailure> {
        let Some((left, right)) = left.zip(right) else {
            return Ok(RowResult::Null);
        };
        (self.0)(left, right).map(RowResult::Value)
    }
}
