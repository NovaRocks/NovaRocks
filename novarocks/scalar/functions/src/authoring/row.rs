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
//!
//! Use `Variadic<Text>` or `Variadic<Bytes>` for a homogeneous suffix. A
//! fresh iterator starts at the first suffix argument, including NULLs. The
//! signature supplies the minimum arity. Declare strict positions separately.
//! For offset output, `TextPreflight::Total` measures successful rows before
//! writing. Keep validation in both paths because views skip that pass.
//! Report invalid input through `RowFailure::Data` only on demand. Preserve
//! cancellation, allocation and contract failures as call failures. Row
//! reuse and per-position broadcast are independent of the writer strategy.

use std::marker::PhantomData;
use std::sync::Arc;
use std::{cell::RefCell, fmt};

use arrow_array::types::{
    ArrowPrimitiveType, Date32Type, Decimal128Type, Decimal256Type, Float32Type, Float64Type,
    Int8Type, Int16Type, Int32Type, Int64Type,
};
use novarocks_scalar_types::{PureCompileControl, TemporalValue};

use crate::{
    AggregateStateAllocator, DataFailureReason, EvaluationCheckpoints, FunctionBindingRequest,
    KernelFailure, PreparedScalarKernel, RowDataError, ScalarCallContract,
};

pub use crate::aggregate_scalar::ExtremaDirection;
pub use novarocks_failure_types::{
    FailureClass, FailureFact, FailureProjection, FailureReason, kernel_reason,
};
pub use novarocks_scalar_types::KeyComparison;

/// Work in the current invocation's original evaluation scope.
pub struct RowWork<'control> {
    pub(super) checkpoints: RefCell<EvaluationCheckpoints<'control>>,
    host: Option<&'control Arc<dyn AggregateStateAllocator>>,
    operations: Option<&'control nested::PreparedOperations>,
    pattern: Option<&'control RefCell<crate::like::LikePatternStorage>>,
}

impl RowWork<'_> {
    /// Report additional algorithm work beyond the ordinary input/output work.
    pub fn charge(&self, units: usize) -> Result<(), KernelFailure> {
        self.checkpoints.borrow_mut().advance(units)
    }

    /// Read Java DOUBLE syntax using the same lexical work and conversion as CAST.
    /// A lexical mismatch is distinct from a failure of the evaluation host.
    pub fn parse_double(&self, text: &str) -> Result<Option<f64>, KernelFailure> {
        crate::cast::parse_double_text(text, &mut *self.checkpoints.borrow_mut())
    }

    /// Format a variable-length row diagnostic under the original host.
    /// Limit any borrowed input included in the message to the diagnostic budget.
    pub fn diagnostic(&self, reason: DataFailureReason, message: fmt::Arguments<'_>) -> RowFailure {
        let result = (|| {
            self.checkpoints.borrow_mut().flush()?;
            let control = self.checkpoints.borrow().control();
            let error = match self.host {
                Some(host) => RowDataError::with_observed_diagnostic(
                    0,
                    reason,
                    message,
                    Arc::clone(host),
                    control,
                )?,
                None => RowDataError::with_reason(0, reason, &message.to_string()),
            };
            self.checkpoints.borrow_mut().flush()?;
            Ok(error)
        })();
        match result {
            Ok(error) => RowFailure::Data(error),
            Err(error) => RowFailure::Call(self.checkpoints.borrow_mut().refuse(error)),
        }
    }

    /// Observe control around a library operation whose progress is opaque.
    pub fn opaque<T>(&self, operation: impl FnOnce() -> T) -> Result<T, KernelFailure> {
        self.checkpoints.borrow_mut().flush()?;
        let result = operation();
        self.checkpoints.borrow_mut().flush()?;
        Ok(result)
    }
}

/// A decoded, row-scoped public value. Consumers cannot retain the host or
/// read the execution clock independently of the operation that needs it.
pub struct RowQDigest<'row, 'control> {
    digest: crate::public_qdigest::PublicQDigest,
    work: &'row RowWork<'control>,
}

impl<'control> RowWork<'control> {
    fn digest_operation<T>(
        &self,
        operation: impl FnOnce(&dyn crate::KernelEvaluationControl) -> Result<T, KernelFailure>,
    ) -> Result<T, RowFailure> {
        self.checkpoints.borrow_mut().flush()?;
        let control = self.checkpoints.borrow().control();
        match operation(control) {
            Err(error)
                if matches!(
                    error.failure_fact().reason(),
                    kernel_reason::INVALID_QDIGEST
                        | kernel_reason::INVALID_QDIGEST_QUANTILE
                        | kernel_reason::INVALID_SETDIGEST
                        | kernel_reason::INVALID_TDIGEST
                        | kernel_reason::INVALID_TDIGEST_QUANTILE
                        | novarocks_function_types::kernel_failure::INVALID_FUNCTION_ARGUMENT
                ) =>
            {
                self.checkpoints.borrow_mut().flush()?;
                Err(RowFailure::data(error))
            }
            Err(error) => Err(RowFailure::Call(
                self.checkpoints.borrow_mut().refuse(error),
            )),
            Ok(value) => Ok(value),
        }
    }

    /// Extract only the declared HLL slice. Its consumer owns HLL validation.
    pub fn setdigest_hll<'a>(
        &self,
        bytes: &'a [u8],
        safe: bool,
    ) -> Result<Option<&'a [u8]>, RowFailure> {
        self.digest_operation(|control| {
            match crate::public_setdigest::setdigest_hll_bytes(bytes, control) {
                Err(error)
                    if safe
                        && error.failure_fact().reason() == kernel_reason::INVALID_SETDIGEST =>
                {
                    Ok(None)
                }
                result => result.map(Some),
            }
        })
    }

    fn read_setdigest(
        &self,
        bytes: &[u8],
    ) -> Result<crate::public_setdigest::PublicSetDigest, RowFailure> {
        let host = self.host.cloned().ok_or_else(|| {
            crate::kernel_control::invalid("SetDigest requires an allocation host")
        })?;
        self.digest_operation(|control| {
            crate::public_setdigest::PublicSetDigest::from_bytes(bytes, host, control)
        })
    }

    pub fn setdigest_cardinality(&self, bytes: &[u8]) -> Result<i64, RowFailure> {
        let sketch = self.read_setdigest(bytes)?;
        self.digest_operation(|control| sketch.cardinality(control))
    }

    pub fn setdigest_jaccard(&self, left: &[u8], right: &[u8]) -> Result<f64, RowFailure> {
        let a = self.read_setdigest(left)?;
        let b = self.read_setdigest(right)?;
        self.digest_operation(|control| a.jaccard_index(&b, control))
    }

    pub fn setdigest_intersection(&self, left: &[u8], right: &[u8]) -> Result<i64, RowFailure> {
        let a = self.read_setdigest(left)?;
        let b = self.read_setdigest(right)?;
        self.digest_operation(|control| a.intersection_cardinality(&b, control))
    }

    /// Keep the allocated sample scoped to this row, including output failure.
    pub fn setdigest_hash_counts(
        &self,
        bytes: &[u8],
        mut append: impl FnMut(i64, i16) -> Result<(), RowFailure>,
    ) -> Result<(), RowFailure> {
        let sketch = self.read_setdigest(bytes)?;
        for entry in sketch.hash_counts() {
            self.charge(1)?;
            append(entry.key, entry.count)?;
        }
        Ok(())
    }

    /// TDigest decodes on CAST. Only malformed input makes TRY_CAST null.
    pub fn tdigest_prefix<'a>(
        &self,
        bytes: &'a [u8],
        safe: bool,
    ) -> Result<Option<&'a [u8]>, RowFailure> {
        self.digest_operation(
            |control| match crate::public_tdigest::PublicTDigest::canonical_bytes(bytes, control) {
                Err(error)
                    if safe && error.failure_fact().reason() == kernel_reason::INVALID_TDIGEST =>
                {
                    Ok(None)
                }
                result => result.map(Some),
            },
        )
    }

    fn read_tdigest(
        &self,
        bytes: &[u8],
    ) -> Result<crate::public_tdigest::PublicTDigest, RowFailure> {
        let host = self
            .host
            .cloned()
            .ok_or_else(|| crate::kernel_control::invalid("TDigest requires an allocation host"))?;
        self.digest_operation(|control| {
            crate::public_tdigest::PublicTDigest::from_bytes(bytes, host, control)
        })
    }

    pub fn tdigest_value_at(&self, bytes: &[u8], q: f64) -> Result<f64, RowFailure> {
        let digest = self.read_tdigest(bytes)?;
        self.digest_operation(|control| digest.value_at(q, control))
    }

    /// Validate and interpolate the complete row before exposing any results.
    /// Both scratch buffers stay under the row's allocator and lifetime.
    pub fn tdigest_values_at(
        &self,
        bytes: &[u8],
        quantiles: impl ExactSizeIterator<Item = Result<f64, KernelFailure>>,
        mut emit: impl FnMut(f64) -> Result<(), RowFailure>,
    ) -> Result<(), RowFailure> {
        let digest = self.read_tdigest(bytes)?;
        let values = self.digest_operation(|control| digest.values_at_iter(quantiles, control))?;
        for &value in values.as_slice() {
            emit(value)?;
        }
        Ok(())
    }

    pub fn read_qdigest(&self, bytes: &[u8]) -> Result<RowQDigest<'_, 'control>, RowFailure> {
        let host = self
            .host
            .cloned()
            .ok_or_else(|| crate::kernel_control::invalid("QDigest requires an allocation host"))?;
        let digest = self.digest_operation(|control| {
            crate::public_qdigest::PublicQDigest::from_bytes(bytes, host, control)
        })?;
        Ok(RowQDigest { digest, work: self })
    }
}

impl RowQDigest<'_, '_> {
    pub fn value_at(&self, quantile: f64) -> Result<i64, RowFailure> {
        self.work
            .digest_operation(|control| self.digest.value_at(quantile, control))
    }
    pub fn quantile_at(&self, value: i64) -> Result<Option<f64>, RowFailure> {
        self.work
            .digest_operation(|control| self.digest.quantile_at(value, control))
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

mod body;
mod comparison;
mod index;
pub use comparison::ComparisonPair;
pub use index::{RowBuffer, RowIndex};
mod bytes;
mod fixed;
mod number;
pub use number::Number;
mod json;
pub use json::{
    Json, JsonArray, JsonBinary, JsonPairs, JsonPath, JsonRowWork, JsonScalar, JsonScalarValue,
    JsonText, JsonValues,
};
mod specialized;
pub use specialized::{ByteWord, LikePattern};
mod nested;
pub use nested::{
    ArgumentValues, Array, ArrayView, CollectionKeyWork, ConversionNode, ConversionStep, KeyColumn,
    Map, MapView, Nested, NestedArguments, NestedValue, NestedWriter, RecursiveConversion, Row,
    RowKeys, RowView, SeriesValue, TemporaryColumn,
};
mod runtime;
pub use runtime::boolean_rows;
mod values;

pub use fixed::{Color, IpAddress, LargeInt, ScalarPrimitive, Uuid};
pub use values::{
    Value, ValueRef, ValueWriter, Variadic, VariadicBytes, VariadicText, VariadicValues,
};

pub use bytes::{
    ByteRegion, ByteValue, ByteWriter, HyperLogLog, HyperLogLogWriter, JsonPathWriter, JsonWriter,
    NestedTextBuffer, QDigestBigint, QDigestBigintWriter, QDigestDouble, QDigestDoubleWriter,
    QDigestReal, QDigestRealWriter, SetDigest, SetDigestWriter, TDigest, TDigestWriter, TextRegion,
    TextValue, TextWriter, Variant, VariantWriter,
};

/// Text and binary results can check a row or measure a complete offset batch.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum TextPreflight {
    None,
    /// Check the current value incrementally before emitting fragments.
    Row,
    /// Measure the selected payload before allocating a Utf8 or Binary result. Views
    /// still use their normal single-pass transactional writer.
    Batch,
    /// Keep only the total and the positions of unsuccessful non-strict
    /// rows. A pure encoder can emit directly without a per-row size table.
    Total,
}

/// Array authors may declare the complete geometry before any children
/// are built. Measure returns a length per successful row using the same
/// readers and control as evaluate. Arguments counts every argument slot.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum ArrayPreflight {
    #[default]
    None,
    Arguments,
    Measure,
}

/// A row body reads its typed arguments and immutable state. A variable
/// result writes through the supplied writer. A primitive returns its value.
pub trait RowFunction: Send + Sync + 'static {
    type Inputs: RowInputs + runtime::Inputs;
    type Output: RowOutput + runtime::Output;
    type State: Send + Sync + 'static;

    /// Request an accounted allocator for private, row-local scratch state
    /// even when the output itself has fixed width.
    const REQUIRES_SCRATCH_HOST: bool = false;
    const ARRAY_PREFLIGHT: ArrayPreflight = ArrayPreflight::None;

    /// Use a preflight only for results whose original layout needs it.
    const TEXT_PREFLIGHT: TextPreflight = TextPreflight::None;

    /// Measure a successful byte value or array length before constructing output. A row
    /// error or NULL here is final and the row body will not run for it.
    fn measure<'batch, 'row, 'control: 'row>(
        &self,
        _state: &Self::State,
        _inputs: <Self::Inputs as RowInputs>::Values<'batch, 'row, 'control>,
        _work: &'row RowWork<'control>,
    ) -> Result<RowResult<usize>, RowFailure> {
        Err(crate::kernel_control::invalid("batch text preflight lacks a measure operation").into())
    }

    fn permits_selected_row_reuse(&self, _state: &Self::State) -> bool {
        true
    }

    fn supports_scalar_broadcast(&self, _state: &Self::State, _ordinal: usize) -> bool {
        true
    }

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

/// The mutable value lives inline in one evaluation instance. It must not
/// own heap allocations. Default constructs the initial state without doing
/// the work of the first demand (such as acquiring entropy).
pub trait StatefulRowFunction: Send + Sync + 'static {
    type Inputs: RowInputs + runtime::Inputs;
    type Output: RowOutput + runtime::Output;
    type State: Send + Sync + 'static;

    type Instance: Default + Send + 'static;

    fn prepare(
        &self,
        contract: &ScalarCallContract,
        request: FunctionBindingRequest<'_>,
        control: &dyn PureCompileControl,
    ) -> Result<Self::State, KernelFailure>;

    fn evaluate<'batch, 'row, 'control: 'row>(
        &self,
        state: &Self::State,
        instance: &mut Self::Instance,
        inputs: <Self::Inputs as RowInputs>::Values<'batch, 'row, 'control>,
        writer: &mut <Self::Output as RowOutput>::Writer<'row, 'control>,
        work: &'row RowWork<'control>,
    ) -> Result<RowResult<<Self::Output as RowOutput>::Value>, RowFailure>;
}

type PrepareRowKernel = dyn Fn(
        &[(super::TypePath, super::NestedOperation)],
        Arc<ScalarCallContract>,
        FunctionBindingRequest<'_>,
        &dyn PureCompileControl,
    ) -> Result<Arc<dyn PreparedScalarKernel>, KernelFailure>
    + Send
    + Sync;

/// Type-erased at registration and preparation. The selected body keeps its
/// concrete input, output and state types during execution.
type ValidateRowLayout = dyn Fn(
        &[crate::FunctionArgumentType],
        &crate::FunctionValueType,
        &mut novarocks_scalar_types::CompileCheckpoints<'_>,
    ) -> Result<(), KernelFailure>
    + Send
    + Sync;

pub struct RowKernelFactory {
    prepare: Box<PrepareRowKernel>,
    pub(super) validate_layout: Box<ValidateRowLayout>,
}

impl RowKernelFactory {
    /// Specialize a single declaration to a concrete row body using only
    /// already selected value types. Admission and preparation use the same
    /// selector. The prepared kernel never dispatches on the overload per row.
    pub fn by_type(
        select: impl Fn(
            &[crate::FunctionArgumentType],
            &crate::FunctionValueType,
        ) -> Result<Self, KernelFailure>
        + Send
        + Sync
        + 'static,
    ) -> Self {
        let select = Arc::new(select);
        let validate = Arc::clone(&select);
        Self {
            validate_layout: Box::new(move |inputs, result, work| {
                (validate(inputs, result)?.validate_layout)(inputs, result, work)
            }),
            prepare: Box::new(move |operations, contract, request, control| {
                let inputs =
                    &contract.selected().argument_types[..contract.value_argument_types().len()];
                select(inputs, contract.result_type())?
                    .prepare_with_operations(operations, contract, request, control)
            }),
        }
    }

    pub fn new<F: RowFunction>(body: F) -> Self {
        fn ordinary<T>(_: &T) -> Option<&crate::PreparedOperatorComparison> {
            None
        }
        body::factory(body::Stateless(body, ordinary::<F::State>))
    }

    pub fn stateful<F: StatefulRowFunction>(body: F) -> Self {
        const {
            assert!(
                !std::mem::needs_drop::<F::Instance>(),
                "row instances must own only inline values"
            );
        }
        body::factory(body::Stateful(body))
    }

    pub(crate) fn prepare(
        &self,
        contract: Arc<ScalarCallContract>,
        request: FunctionBindingRequest<'_>,
        control: &dyn PureCompileControl,
    ) -> Result<Arc<dyn PreparedScalarKernel>, KernelFailure> {
        self.prepare_with_operations(&[], contract, request, control)
    }

    pub(super) fn prepare_with_operations(
        &self,
        operations: &[(super::TypePath, super::NestedOperation)],
        contract: Arc<ScalarCallContract>,
        request: FunctionBindingRequest<'_>,
        control: &dyn PureCompileControl,
    ) -> Result<Arc<dyn PreparedScalarKernel>, KernelFailure> {
        (self.prepare)(operations, contract, request, control)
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

/// Logical temporal values and the exact physical microsecond conversion
/// endpoint have different admission rules but share the same value codec.
pub struct TemporalEndpoint<const LEGACY: bool>;
pub type Temporal = TemporalEndpoint<false>;
pub type LegacyTimestamp = TemporalEndpoint<true>;
impl<const LEGACY: bool> private::Inputs for TemporalEndpoint<LEGACY> {}
impl<const LEGACY: bool> RowInputs for TemporalEndpoint<LEGACY> {
    type Values<'batch, 'work, 'control: 'work> = Option<TemporalValue>;
}
impl<const LEGACY: bool> private::Output for TemporalEndpoint<LEGACY> {}
impl<const LEGACY: bool> RowOutput for TemporalEndpoint<LEGACY> {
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
