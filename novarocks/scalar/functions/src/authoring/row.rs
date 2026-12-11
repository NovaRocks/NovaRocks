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

//! Typed row functions. The framework binds readers and output storage once
//! per invocation and applies the selected call's NULL and error contracts.

use std::cell::RefCell;
use std::marker::PhantomData;
use std::sync::Arc;

use arrow_array::types::{
    ArrowPrimitiveType, Date32Type, Decimal128Type, Decimal256Type, Float32Type, Float64Type,
    Int8Type, Int16Type, Int32Type, Int64Type,
};
use novarocks_scalar_types::{PureCompileControl, TemporalValue};

use crate::{
    EvaluationCheckpoints, FunctionBindingRequest, KernelFailure, PreparedScalarKernel,
    RowDataError, ScalarCallContract,
};

pub use novarocks_failure_types::{
    FailureClass, FailureFact, FailureProjection, FailureReason, kernel_reason,
};

/// Work in the current invocation's original evaluation scope.
pub struct RowWork<'control> {
    pub(super) checkpoints: RefCell<EvaluationCheckpoints<'control>>,
}

impl RowWork<'_> {
    /// Report additional algorithm work beyond the ordinary input/output work.
    pub fn charge(&self, units: usize) -> Result<(), KernelFailure> {
        self.checkpoints.borrow_mut().advance(units)
    }

    /// Observe control around a library operation whose progress is opaque.
    pub fn opaque<T>(&self, operation: impl FnOnce() -> T) -> Result<T, KernelFailure> {
        self.checkpoints.borrow_mut().flush()?;
        let result = operation();
        self.checkpoints.borrow_mut().flush()?;
        Ok(result)
    }
}

pub enum RowResult<T> {
    Value(T),
    Null,
}

pub enum RowFailure {
    Data(RowDataError),
    Call(KernelFailure),
}

impl RowFailure {
    pub fn data<E>(cause: E) -> Self
    where
        E: std::error::Error + FailureProjection + Send + Sync + 'static,
    {
        match RowDataError::from_domain(0, cause) {
            Ok(error) => Self::Data(error),
            Err(error) => Self::Call(error),
        }
    }
}

impl From<KernelFailure> for RowFailure {
    fn from(error: KernelFailure) -> Self {
        Self::Call(error)
    }
}

/// The typed values exposed at one selected row. Tuple input lists can be
/// composed to express heterogeneous arguments of any arity.
pub trait RowInputs: private::Inputs + 'static {
    type Values<'batch, 'work, 'control: 'work>;
}

/// Value and writer types of the selected result.
pub trait RowOutput: private::Output + 'static {
    type Value;
    type Writer<'row, 'control: 'row>;
}

mod private {
    pub trait Inputs {}
    pub trait Output {}
}

mod bytes;
mod runtime;

pub use bytes::{ByteRegion, ByteValue, ByteWriter, TextRegion, TextValue, TextWriter};

/// A row body reads its typed arguments and immutable state. A variable
/// result writes through the supplied writer. A primitive returns its value.
pub trait RowFunction: Send + Sync + 'static {
    type Inputs: RowInputs + runtime::Inputs;
    type Output: RowOutput + runtime::Output;
    type State: Send + Sync + 'static;

    fn prepare(
        &self,
        contract: &ScalarCallContract,
        request: FunctionBindingRequest<'_>,
        control: &dyn PureCompileControl,
    ) -> Result<Self::State, KernelFailure>;

    fn evaluate<'batch, 'row, 'control: 'row>(
        &self,
        state: &Self::State,
        inputs: <Self::Inputs as RowInputs>::Values<'batch, 'row, 'control>,
        writer: &mut <Self::Output as RowOutput>::Writer<'row, 'control>,
        work: &'row RowWork<'control>,
    ) -> Result<RowResult<<Self::Output as RowOutput>::Value>, RowFailure>;
}

type PrepareRowKernel = dyn Fn(
        Arc<ScalarCallContract>,
        FunctionBindingRequest<'_>,
        &dyn PureCompileControl,
    ) -> Result<Arc<dyn PreparedScalarKernel>, KernelFailure>
    + Send
    + Sync;

/// Type-erased at registration and preparation. The selected body keeps its
/// concrete input, output and state types during execution.
pub struct RowKernelFactory(Box<PrepareRowKernel>);

impl RowKernelFactory {
    pub fn new<F: RowFunction>(body: F) -> Self {
        let body = Arc::new(body);
        Self(Box::new(move |contract, request, control| {
            runtime::prepare(Arc::clone(&body), contract, request, control)
        }))
    }

    pub(crate) fn prepare(
        &self,
        contract: Arc<ScalarCallContract>,
        request: FunctionBindingRequest<'_>,
        control: &dyn PureCompileControl,
    ) -> Result<Arc<dyn PreparedScalarKernel>, KernelFailure> {
        (self.0)(contract, request, control)
    }
}

pub struct Primitive<T>(PhantomData<T>);
pub type TinyInt = Primitive<Int8Type>;
pub type SmallInt = Primitive<Int16Type>;
pub type Integer = Primitive<Int32Type>;
pub type BigInt = Primitive<Int64Type>;
pub type Real = Primitive<Float32Type>;
pub type Double = Primitive<Float64Type>;
pub type Decimal128 = Primitive<Decimal128Type>;
pub type Decimal256 = Primitive<Decimal256Type>;
pub type Date = Primitive<Date32Type>;

impl<T: ArrowPrimitiveType> private::Inputs for Primitive<T> {}
impl<T: ArrowPrimitiveType> RowInputs for Primitive<T> {
    type Values<'batch, 'work, 'control: 'work> = Option<T::Native>;
}
impl<T: ArrowPrimitiveType> private::Output for Primitive<T> {}
impl<T: ArrowPrimitiveType> RowOutput for Primitive<T> {
    type Value = T::Native;
    type Writer<'row, 'control: 'row> = ();
}

impl private::Inputs for () {}
impl RowInputs for () {
    type Values<'batch, 'work, 'control: 'work> = ();
}

impl<A: RowInputs, B: RowInputs> private::Inputs for (A, B) {}
impl<A: RowInputs, B: RowInputs> RowInputs for (A, B) {
    type Values<'batch, 'work, 'control: 'work> = (
        A::Values<'batch, 'work, 'control>,
        B::Values<'batch, 'work, 'control>,
    );
}

pub struct Boolean;
impl private::Inputs for Boolean {}
impl RowInputs for Boolean {
    type Values<'batch, 'work, 'control: 'work> = Option<bool>;
}
impl private::Output for Boolean {}
impl RowOutput for Boolean {
    type Value = bool;
    type Writer<'row, 'control: 'row> = ();
}

pub struct Temporal;
impl private::Inputs for Temporal {}
impl RowInputs for Temporal {
    type Values<'batch, 'work, 'control: 'work> = Option<TemporalValue>;
}
impl private::Output for Temporal {}
impl RowOutput for Temporal {
    type Value = TemporalValue;
    type Writer<'row, 'control: 'row> = ();
}

/// Select the iterator/region input API and a transactional UTF-8 writer.
pub struct Text;
/// Select the iterator/region input API and a transactional binary writer.
pub struct Bytes;
/// Supply a whole string already metered by the reader, before the row body.
pub struct BorrowedText;
/// Supply a whole binary value already metered by the reader.
pub struct BorrowedBytes;

impl private::Inputs for Text {}
impl RowInputs for Text {
    type Values<'batch, 'work, 'control: 'work> = Option<TextValue<'batch, 'work, 'control>>;
}
impl private::Inputs for Bytes {}
impl RowInputs for Bytes {
    type Values<'batch, 'work, 'control: 'work> = Option<ByteValue<'batch, 'work, 'control>>;
}
impl private::Inputs for BorrowedText {}
impl RowInputs for BorrowedText {
    type Values<'batch, 'work, 'control: 'work> = Option<&'batch str>;
}
impl private::Inputs for BorrowedBytes {}
impl RowInputs for BorrowedBytes {
    type Values<'batch, 'work, 'control: 'work> = Option<&'batch [u8]>;
}

impl private::Output for Text {}
impl RowOutput for Text {
    type Value = ();
    type Writer<'row, 'control: 'row> = TextWriter<'row, 'control>;
}
impl private::Output for Bytes {}
impl RowOutput for Bytes {
    type Value = ();
    type Writer<'row, 'control: 'row> = ByteWriter<'row, 'control>;
}
