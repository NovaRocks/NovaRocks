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

//! Batch membership probes borrow physical values. Execution owns Arrow
//! validity, the final mask, and the distinction between refusals and misses.

use super::controlled::{ControlledRowOutcome, with_controlled_mask};
use super::{
    LogicalVersion, RuntimeFilterArtifactQuery, RuntimeFilterArtifactQueryError,
    RuntimeFilterBindingId, RuntimeFilterContractViolation, RuntimeFilterControlledQueryError,
    RuntimeFilterRowEvaluation, RuntimeFilterRowNotEvaluatedReason, RuntimeFilterRowOutcome,
    borrowed_utf8_value, row_carrier_matches, utf8_value, value_buffer, violation,
};
use crate::runtime::task::ExecutionResult;
use arrow::array::{Array, ArrayData, ArrayRef, BooleanArray};
use arrow::datatypes::DataType;
use arrow_buffer::{BooleanBuffer, Buffer};
use novarocks_connector_types::ConnectorValue;
use novarocks_functions::{
    AggregateStateAllocator, KernelEvaluationControl, KernelFailure, MAX_UNOBSERVED_KERNEL_WORK,
};
use novarocks_value_arrays::{ByteLayout, access::ByteSource, decode::PreparedTemporalArray};
use std::sync::Arc;

/// Physical values after the caller has checked the immutable key declaration.
/// Integer dates and timestamps retain their original unit. Only converted
/// keys and text expose validity, as their null slots must never be decoded.
#[derive(Clone, Copy, Debug)]
pub enum MembershipValuesRef<'a> {
    Int8(&'a [i8]),
    Int16(&'a [i16]),
    Int32(&'a [i32]),
    Int64(&'a [i64]),
    Float32(&'a [f32]),
    Float64(&'a [f64]),
    Decimal128(&'a [i128]),
    LargeInt(&'a [[u8; 16]]),
    Boolean {
        bytes: &'a [u8],
        offset: usize,
        len: usize,
    },
    Temporal(&'a [Option<[u8; 12]>]),
    Utf8(&'a [Option<&'a str>]),
}

impl MembershipValuesRef<'_> {
    pub fn len(&self) -> usize {
        match self {
            Self::Int8(v) => v.len(),
            Self::Int16(v) => v.len(),
            Self::Int32(v) => v.len(),
            Self::Int64(v) => v.len(),
            Self::Float32(v) => v.len(),
            Self::Float64(v) => v.len(),
            Self::Decimal128(v) => v.len(),
            Self::LargeInt(v) => v.len(),
            Self::Boolean { len, .. } => *len,
            Self::Temporal(v) => v.len(),
            Self::Utf8(v) => v.len(),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

// Design: ADR-0443 (docs/adr/ADR-0443-probe-runtime-filter-membership-in-batches.md)
pub trait MembershipBatchQuery: RuntimeFilterArtifactQuery {
    /// Inclusive endpoints in the original comparison order, if available.
    /// A connector can use these to prune without copying the membership set.
    fn enclosing_values(
        &self,
    ) -> Result<(ConnectorValue, ConnectorValue), RuntimeFilterArtifactQueryError> {
        Err(RuntimeFilterArtifactQueryError::Unsupported)
    }

    /// Write native words in logical row order, least significant bit first.
    /// The caller provides ceil(len / 64) zeroed words. Fixed-width physical
    /// values may be arbitrary in null slots. Only non-null hits are consumed.
    fn probe(
        &self,
        values: MembershipValuesRef<'_>,
        hits: &mut [u64],
        control: Option<&dyn KernelEvaluationControl>,
    ) -> Result<(), RuntimeFilterControlledQueryError>;
}

pub fn evaluate_membership_rows(
    binding_id: RuntimeFilterBindingId,
    logical_version: LogicalVersion,
    query: &dyn MembershipBatchQuery,
    input: &ArrayRef,
) -> Result<RuntimeFilterRowOutcome, RuntimeFilterContractViolation> {
    check_input(query, input)?;
    evaluate(binding_id, logical_version, query, input, None, |_| {
        violation("uncontrolled runtime-filter membership returned a kernel failure")
    })
}

pub(crate) fn evaluate_membership_rows_controlled(
    binding_id: RuntimeFilterBindingId,
    logical_version: LogicalVersion,
    query: &dyn MembershipBatchQuery,
    input: &ArrayRef,
    host: Arc<dyn AggregateStateAllocator>,
    control: &dyn KernelEvaluationControl,
) -> ExecutionResult<ControlledRowOutcome> {
    check_input(query, input)?;
    with_controlled_mask(host, input, control, || {
        evaluate(
            binding_id,
            logical_version,
            query,
            input,
            Some(control),
            Into::into,
        )
    })
}

fn check_input(
    query: &dyn MembershipBatchQuery,
    input: &ArrayRef,
) -> Result<(), RuntimeFilterContractViolation> {
    if !row_carrier_matches(query.data_type(), input.data_type()) {
        return Err(violation(
            "runtime-filter row input type differs from the immutable artifact type",
        ));
    }
    Ok(())
}

#[derive(Debug)]
enum ProbeError {
    Invalid(RuntimeFilterContractViolation),
    Interrupted(KernelFailure),
    NotEvaluated(RuntimeFilterRowNotEvaluatedReason),
}

impl From<RuntimeFilterContractViolation> for ProbeError {
    fn from(error: RuntimeFilterContractViolation) -> Self {
        Self::Invalid(error)
    }
}

impl From<RuntimeFilterControlledQueryError> for ProbeError {
    fn from(error: RuntimeFilterControlledQueryError) -> Self {
        match error {
            RuntimeFilterControlledQueryError::Kernel(cause) => Self::Interrupted(cause),
            RuntimeFilterControlledQueryError::Artifact(cause) => match cause {
                RuntimeFilterArtifactQueryError::Unsupported => {
                    Self::NotEvaluated(RuntimeFilterRowNotEvaluatedReason::ArtifactQueryUnsupported)
                }
                RuntimeFilterArtifactQueryError::ResourceUnavailable => {
                    Self::NotEvaluated(RuntimeFilterRowNotEvaluatedReason::ResourceUnavailable)
                }
                RuntimeFilterArtifactQueryError::ContractViolation => Self::Invalid(violation(
                    "runtime-filter artifact query rejected its immutable artifact",
                )),
            },
        }
    }
}

fn evaluate<E: From<RuntimeFilterContractViolation>>(
    binding_id: RuntimeFilterBindingId,
    logical_version: LogicalVersion,
    query: &dyn MembershipBatchQuery,
    input: &ArrayRef,
    control: Option<&dyn KernelEvaluationControl>,
    interrupted: impl FnOnce(KernelFailure) -> E,
) -> Result<RuntimeFilterRowOutcome, E> {
    let evaluation = match probe_mask(query, input, control) {
        Ok((mask, selected)) => RuntimeFilterRowEvaluation::Evaluated {
            mask,
            selected,
            logical_version,
        },
        Err(ProbeError::Invalid(error)) => return Err(error.into()),
        Err(ProbeError::Interrupted(error)) => return Err(interrupted(error)),
        Err(ProbeError::NotEvaluated(reason)) => RuntimeFilterRowEvaluation::NotEvaluated {
            reason,
            observed_version: logical_version,
        },
    };
    Ok(RuntimeFilterRowOutcome {
        binding_id,
        evaluation,
    })
}

fn probe_mask(
    query: &dyn MembershipBatchQuery,
    input: &ArrayRef,
    control: Option<&dyn KernelEvaluationControl>,
) -> Result<(BooleanArray, usize), ProbeError> {
    let rows = input.len();
    let mut words = Vec::new();
    let count = rows.div_ceil(64);
    words.try_reserve_exact(count).map_err(|_| {
        ProbeError::NotEvaluated(RuntimeFilterRowNotEvaluatedReason::ResourceUnavailable)
    })?;
    words.resize(count, 0);
    let matches_null = query
        .matches_null()
        .map_err(RuntimeFilterControlledQueryError::Artifact)?;
    let batch = Batch {
        query,
        control,
        null_mask: if matches_null { u64::MAX } else { 0 },
    };
    let selected = batch.probe(input, &mut words)?;
    let bits = BooleanBuffer::new(Buffer::from_vec(words), 0, rows);
    Ok((BooleanArray::new(bits, None), selected))
}

struct Batch<'a> {
    query: &'a dyn MembershipBatchQuery,
    control: Option<&'a dyn KernelEvaluationControl>,
    null_mask: u64,
}

impl Batch<'_> {
    fn probe(&self, input: &ArrayRef, words: &mut [u64]) -> Result<usize, ProbeError> {
        if let Some(declaration) = self.query.temporal_relation_key_type() {
            let view =
                PreparedTemporalArray::bind(declaration, input.as_ref(), true).map_err(|_| {
                    violation("runtime filter temporal carrier does not match the key type")
                })?;
            return self.converted(
                input.len(),
                words,
                |row| {
                    view.relation_key(row)
                        .map(|key| key.map(|value| value.order_bytes()))
                        .map_err(|_| violation("invalid temporal runtime filter key"))
                },
                |keys, hits| {
                    self.query
                        .probe(MembershipValuesRef::Temporal(keys), hits, self.control)
                },
            );
        }
        if self.query.data_type() == &DataType::Utf8View
            || (self.query.data_type() == &DataType::Utf8
                && matches!(input.data_type(), DataType::Dictionary(..)))
        {
            let layout = ByteLayout::from_data_type(self.query.data_type())
                .ok_or_else(|| violation("runtime-filter text has no byte layout"))?;
            let source = ByteSource::parse(input, layout, None).map_err(|_| {
                violation("runtime-filter text carrier does not match the key type")
            })?;
            return self.converted(
                input.len(),
                words,
                |row| {
                    borrowed_utf8_value(&source, row)
                        .map_err(|_| violation("invalid UTF-8 runtime filter key"))
                },
                |keys, hits| {
                    self.query
                        .probe(MembershipValuesRef::Utf8(keys), hits, self.control)
                },
            );
        }

        let data = input.to_data();
        if data.data_type() != input.data_type() || data.len() != input.len() {
            return Err(violation(
                "runtime-filter Arrow array physical data differs from its declared input type or length",
            ).into());
        }
        if data.data_type() == &DataType::Utf8 {
            return self.converted(
                data.len(),
                words,
                |row| {
                    if data.is_null(row) {
                        Ok(None)
                    } else {
                        utf8_value(&data, row).map(Some)
                    }
                },
                |keys, hits| {
                    self.query
                        .probe(MembershipValuesRef::Utf8(keys), hits, self.control)
                },
            );
        }

        self.fixed(&data, words)
    }

    fn fixed(&self, data: &ArrayData, words: &mut [u64]) -> Result<usize, ProbeError> {
        use MembershipValuesRef as Values;
        let buffer;
        let values = match data.data_type() {
            DataType::Boolean => {
                let bytes = value_buffer(data)?;
                let offset = data.offset();
                let len = data.len();
                if offset
                    .checked_add(len)
                    .is_none_or(|end| end.div_ceil(8) > bytes.len())
                {
                    return Err(
                        violation("runtime-filter boolean values buffer is too short").into(),
                    );
                }
                Values::Boolean { bytes, offset, len }
            }
            DataType::FixedSizeBinary(n) if *n == novarocks_scalar_types::LARGEINT_BYTE_WIDTH => {
                buffer = values_slice(data, 16)?;
                Values::LargeInt(buffer.as_slice().as_chunks::<16>().0)
            }
            ty => {
                let unsupported = ProbeError::NotEvaluated(
                    RuntimeFilterRowNotEvaluatedReason::DataTypeUnsupported,
                );
                let width = ty.primitive_width().ok_or(unsupported)?;
                buffer = values_slice(data, width)?;
                match ty {
                    DataType::Int8 => Values::Int8(buffer.typed_data()),
                    DataType::Int16 => Values::Int16(buffer.typed_data()),
                    DataType::Int32 | DataType::Date32 => Values::Int32(buffer.typed_data()),
                    DataType::Int64 | DataType::Timestamp(..) => Values::Int64(buffer.typed_data()),
                    DataType::Float32 => Values::Float32(buffer.typed_data()),
                    DataType::Float64 => Values::Float64(buffer.typed_data()),
                    DataType::Decimal128(..) => Values::Decimal128(buffer.typed_data()),
                    _ => {
                        return Err(ProbeError::NotEvaluated(
                            RuntimeFilterRowNotEvaluatedReason::DataTypeUnsupported,
                        ));
                    }
                }
            }
        };
        self.query.probe(values, words, self.control)?;
        // NullBuffer already carries its own bit offset, independent of the
        // ArrayData element offset applied to the values.
        match data.nulls() {
            Some(valid) => self.merge(words, data.len(), valid.inner().bit_chunks().iter_padded()),
            None => self.merge(words, data.len(), std::iter::repeat(u64::MAX)),
        }
    }

    fn converted<T: Copy>(
        &self,
        rows: usize,
        words: &mut [u64],
        value: impl Fn(usize) -> Result<Option<T>, RuntimeFilterContractViolation>,
        probe: impl Fn(&[Option<T>], &mut [u64]) -> Result<(), RuntimeFilterControlledQueryError>,
    ) -> Result<usize, ProbeError> {
        const WINDOW: usize = MAX_UNOBSERVED_KERNEL_WORK as usize;
        const WORDS: usize = WINDOW / 64;
        let mut keys = [None; WINDOW];
        let mut selected = 0;
        for (index, hits) in words.chunks_mut(WORDS).enumerate() {
            let start = index * WINDOW;
            let len = (rows - start).min(WINDOW);
            let mut valid = [0_u64; WORDS];
            for (row, slot) in keys[..len].iter_mut().enumerate() {
                *slot = value(start + row)?;
                if slot.is_some() {
                    valid[row / 64] |= 1_u64 << (row % 64);
                }
            }
            if let Some(control) = self.control {
                control
                    .checkpoint(len as u32)
                    .map_err(ProbeError::Interrupted)?;
            }
            probe(&keys[..len], hits)?;
            selected += self.merge(hits, len, valid.into_iter())?;
        }
        Ok(selected)
    }

    fn merge(
        &self,
        words: &mut [u64],
        rows: usize,
        validity: impl Iterator<Item = u64>,
    ) -> Result<usize, ProbeError> {
        let tail = rows % 64;
        let mut selected = 0;
        let mut validity = validity;
        let mut remaining = words.len();
        for window in words.chunks_mut(MAX_UNOBSERVED_KERNEL_WORK as usize) {
            for word in window.iter_mut() {
                let valid = validity
                    .next()
                    .ok_or_else(|| violation("runtime-filter validity is too short"))?;
                let mut keep = (*word & valid) | (self.null_mask & !valid);
                remaining -= 1;
                if remaining == 0 && tail != 0 {
                    keep &= (1_u64 << tail) - 1;
                }
                selected += keep.count_ones() as usize;
                *word = keep.to_le();
            }
            if let Some(control) = self.control {
                control
                    .checkpoint(window.len() as u32)
                    .map_err(ProbeError::Interrupted)?;
            }
        }
        Ok(selected)
    }
}

// Restrict the dynamically typed buffer to its logical byte interval first.
// Arrow permits trailing bytes that are not a multiple of the element width.
fn values_slice(data: &ArrayData, width: usize) -> Result<Buffer, RuntimeFilterContractViolation> {
    let bytes = value_buffer(data)?;
    let end = data
        .offset()
        .checked_add(data.len())
        .and_then(|n| n.checked_mul(width))
        .filter(|&end| end <= bytes.len())
        .ok_or_else(|| violation("runtime-filter fixed-width values buffer is too short"))?;
    let start = data.offset() * width;
    Ok(data.buffers()[0].slice_with_length(start, end - start))
}

#[cfg(test)]
mod tests;
