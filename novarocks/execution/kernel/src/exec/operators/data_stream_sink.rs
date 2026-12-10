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
//! Network stream sink for distributed exchange output.
//!
//! Responsibilities:
//! - Serializes chunks and sends exchange payloads to remote fragment instances over brpc/grpc channels.
//! - Applies batching, backpressure, and destination readiness handling during transmission.
//!
//! Key exported interfaces:
//! - Types: `DataStreamSinkFactory`.
//!
//! Current limitations:
//! - Implements only the execution semantics currently wired by novarocks plan lowering and pipeline builder.
//! - Unsupported states should be surfaced as explicit runtime errors instead of fallback behavior.

#[cfg(test)]
use crate::exec::pipeline::operator::ExitProgress;
use crate::exec::pipeline::operator::OperatorLifecycle;
use crate::runtime::task::{ExecutionFailure, ExecutionResult};

#[derive(Clone, Debug, Eq, PartialEq)]
struct StreamStepContract(novarocks_failure_types::BoundedDetail);
impl std::fmt::Display for StreamStepContract {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(f)
    }
}
impl std::error::Error for StreamStepContract {}
impl novarocks_failure_types::FailureProjection for StreamStepContract {
    fn failure_fact(&self) -> novarocks_failure_types::FailureFact {
        novarocks_failure_types::FailureFact::new(
            novarocks_failure_types::FailureClass::Invariant,
            crate::runtime::task::ExecutionReason::ExchangeStreamContract.reason(),
        )
    }
}
fn stream_contract(detail: impl std::fmt::Display) -> ExecutionFailure {
    ExecutionFailure::from_domain(StreamStepContract(
        novarocks_failure_types::BoundedDetail::truncating_display(detail),
    ))
}

#[derive(Debug)]
struct StreamPartitionArrowFailure(arrow::error::ArrowError);
impl std::fmt::Display for StreamPartitionArrowFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(f)
    }
}
impl std::error::Error for StreamPartitionArrowFailure {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.0)
    }
}
impl novarocks_failure_types::FailureProjection for StreamPartitionArrowFailure {
    fn failure_fact(&self) -> novarocks_failure_types::FailureFact {
        use crate::runtime::task::ExecutionReason;
        use arrow::error::ArrowError;
        use novarocks_failure_types::{
            FailureClass, FailureFact, RepresentationBoundary, RepresentationFacts,
            RepresentationLayout, domain,
        };
        let (class, reason) = match &self.0 {
            ArrowError::MemoryError(_) | ArrowError::ArithmeticOverflow(_) => (
                FailureClass::Resource,
                ExecutionReason::ExchangePartitionAllocation,
            ),
            ArrowError::OffsetOverflowError(_) => (
                FailureClass::Representation,
                ExecutionReason::ExchangePartitionOffset,
            ),
            ArrowError::IoError(..) | ArrowError::ExternalError(_) => (
                FailureClass::Unexpected,
                ExecutionReason::ExchangePartitionUnexpected,
            ),
            _ => (
                FailureClass::Invariant,
                ExecutionReason::ExchangePartitionArrow,
            ),
        };
        let fact = FailureFact::new(class, reason.reason());
        if matches!(self.0, ArrowError::OffsetOverflowError(_)) {
            // The selected Arrow take/cast boundary knows neither the complete
            // required extent nor a safe independent output prefix.
            fact.with_representation(RepresentationFacts {
                boundary: RepresentationBoundary::SingleOutput,
                layout: RepresentationLayout {
                    domain: domain::EXECUTION,
                    code: std::num::NonZeroU16::new(15).unwrap(),
                },
                required: None,
                extent_limit: None,
                representable_prefix: None,
            })
        } else {
            fact
        }
    }
}
fn partition_arrow(source: arrow::error::ArrowError) -> ExecutionFailure {
    ExecutionFailure::from_domain(StreamPartitionArrowFailure(source))
}
#[derive(Debug)]
struct StreamDictionaryKeyFailure {
    row: usize,
    key: i32,
    source: std::num::TryFromIntError,
}
impl std::fmt::Display for StreamDictionaryKeyFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "hash_partition: negative dictionary key {} at row {}",
            self.key, self.row
        )
    }
}
impl std::error::Error for StreamDictionaryKeyFailure {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.source)
    }
}
impl novarocks_failure_types::FailureProjection for StreamDictionaryKeyFailure {
    fn failure_fact(&self) -> novarocks_failure_types::FailureFact {
        novarocks_failure_types::FailureFact::new(
            novarocks_failure_types::FailureClass::Invariant,
            crate::runtime::task::ExecutionReason::ExchangeDictionaryKey.reason(),
        )
    }
}
#[derive(Clone, Copy, Debug)]
struct PartitionRowExtent {
    last_index: u64,
}
impl std::fmt::Display for PartitionRowExtent {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "exchange partition row index {} exceeds UInt32",
            self.last_index
        )
    }
}
impl std::error::Error for PartitionRowExtent {}
impl novarocks_failure_types::FailureProjection for PartitionRowExtent {
    fn failure_fact(&self) -> novarocks_failure_types::FailureFact {
        use novarocks_failure_types::{
            FailureClass, FailureFact, RepresentationBoundary, RepresentationFacts,
            RepresentationLayout, domain,
        };
        FailureFact::new(
            FailureClass::Representation,
            crate::runtime::task::ExecutionReason::ExchangePartitionRowExtent.reason(),
        )
        .with_representation(RepresentationFacts {
            boundary: RepresentationBoundary::SingleOutput,
            layout: RepresentationLayout {
                domain: domain::EXECUTION,
                code: std::num::NonZeroU16::new(16).unwrap(),
            },
            required: Some(self.last_index),
            extent_limit: Some(u64::from(u32::MAX)),
            representable_prefix: None,
        })
    }
}
fn check_partition_row_extent(rows: usize) -> ExecutionResult<()> {
    let last_index = rows.saturating_sub(1);
    if last_index as u128 > u128::from(u32::MAX) {
        return Err(ExecutionFailure::from_domain(PartitionRowExtent {
            last_index: last_index as u64,
        }));
    }
    Ok(())
}

use crate::exec::chunk::Chunk;
use crate::exec::fragment::sink::{DataStreamPartitionType, DataStreamSinkFactoryInput};
use crate::exec::operators::compiled_expression::{
    RuntimeKernelControl, evaluate_all, evaluate_projected_chunk_all,
    evaluate_projected_chunk_rows, evaluate_selected, instances as compiled_instances,
    root_value_type,
};
use crate::runtime::endpoint::TaskDestination;
use crate::runtime::mem_tracker::{MemTracker, TrackedBytes};
use crate::runtime::task::io::exchange_retained_payload::{
    ExchangeRetainedPayload, ExchangeSendBuffer,
};
use crate::runtime::task::io::exchange_sender_group::{ExchangeSenderGroup, GroupPublication};
use crate::runtime::task::io::exchange_stream_sender::ExchangeStreamSenderConfig;
use crate::runtime::task::io::{
    EdgeSendGate, EdgeSendState, ExchangeDestinationKey, ExchangeEdgeGates,
    ExchangeFrameTransmitter,
};
use crate::task_execution::domain::ExchangeEdgeId;
use arrow::array::{Array, ArrayRef, BooleanArray};
use arrow::datatypes::DataType;
use novarocks_expression::{CompiledExpressionInstance, InputColumnProjection};
use novarocks_local_program::{LocalProgram, ProgramRootRef};
use novarocks_types::SlotId;
use novarocks_types::{UniqueId, format_uuid};
use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
#[cfg(test)]
use std::sync::{Mutex, OnceLock};

use crate::exec::pipeline::operator_factory::OperatorFactory;
use crate::exec::pipeline::schedule::observer::Observable;
use crate::exec::pipeline::{
    driver_step::DriverStep,
    input::{PreparedInput, RawInput},
    operator::{ExitObservation, FinishWatch, InputEncodingPolicy, Operator},
    shape::{ControlStep, SinkKernel, SinkStep, Transform},
    step::{AdmissionNext, NextStep, WaitFact, WaitReason},
};
use crate::runtime::profile::{ProfileUnit, clamp_u128_to_i64};
use crate::runtime::runtime_state::{RuntimeErrorState, RuntimeState};

const NEED_INPUT_LOG_EVERY: u64 = 1;

static NEED_INPUT_BLOCKED_LOG_COUNT: AtomicU64 = AtomicU64::new(0);

#[cfg(test)]
static DATA_STREAM_PAYLOAD_IDENTITIES: OnceLock<Mutex<Vec<(UniqueId, i32, bool)>>> =
    OnceLock::new();

#[cfg(test)]
#[allow(
    dead_code,
    reason = "Retained for distributed sink end-of-stream assertions."
)]
pub(crate) fn take_eos_be_number_for_test(task_key: UniqueId) -> Option<i32> {
    let mut identities = DATA_STREAM_PAYLOAD_IDENTITIES
        .get_or_init(|| Mutex::new(Vec::new()))
        .lock()
        .expect("data stream payload identity lock");
    let position = identities
        .iter()
        .position(|(recorded_task_key, _, eos)| *recorded_task_key == task_key && *eos)?;
    Some(identities.swap_remove(position).1)
}

#[cfg(test)]
fn record_payload_identity_for_test(task_key: UniqueId, be_number: i32, eos: bool) {
    DATA_STREAM_PAYLOAD_IDENTITIES
        .get_or_init(|| Mutex::new(Vec::new()))
        .lock()
        .expect("data stream payload identity lock")
        .push((task_key, be_number, eos));
}

fn should_log_need_input() -> bool {
    if NEED_INPUT_LOG_EVERY <= 1 {
        NEED_INPUT_BLOCKED_LOG_COUNT.fetch_add(1, Ordering::Relaxed);
        return true;
    }
    let every = NEED_INPUT_LOG_EVERY.max(2);
    NEED_INPUT_BLOCKED_LOG_COUNT
        .fetch_add(1, Ordering::Relaxed)
        .is_multiple_of(every)
}

fn is_low_cardinality_exchange_dictionary(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Dictionary(key_type, value_type)
            if key_type.as_ref() == &DataType::Int32
                && novarocks_type_contract::dictionary_value_layout(value_type.as_ref()).as_ref()
                    == Some(value_type.as_ref())
    )
}

// Hash partition implementation (vectorized, no row conversion)
mod data_stream_sink_hash_partition {
    use super::{
        Chunk, StreamDictionaryKeyFailure, check_partition_row_extent,
        is_low_cardinality_exchange_dictionary, partition_arrow, stream_contract,
    };
    use crate::exec::hash_table::hash::{canonical_f32_bits, canonical_f64_bits};
    use crate::runtime::task::{ExecutionFailure, ExecutionResult};
    use arrow::array::{
        Array, ArrayRef, BooleanArray, Date32Array, Decimal128Array, Decimal256Array,
        DictionaryArray, FixedSizeBinaryArray, Float32Array, Float64Array, Int16Array, Int32Array,
        Int64Array, ListArray, TimestampMicrosecondArray, TimestampMillisecondArray,
        TimestampNanosecondArray, TimestampSecondArray,
    };
    use arrow::compute::cast;
    use arrow::compute::take;
    use arrow::datatypes::{DataType, Int32Type, TimeUnit};
    use std::sync::Arc;

    use crate::exec::hash_table::key_builder::{
        canonical_group_key_crc32_hash, canonical_group_key_fnv_hash,
        canonical_typed_group_key_hash_observed,
    };
    use crate::exec::hash_table::partition_keys::number_partition_leaf_hash;
    use novarocks_type_contract::ValueLogicalType;
    use novarocks_functions::largeint;
    use novarocks_value_arrays::{ByteLayout, access::ByteSource};

    // FNV hash constants (from StarRocks BE)
    const FNV_SEED: u64 = 0xcbf29ce484222325;
    const FNV_PRIME: u64 = 0x100000001b3;

    // FNV hash for a single value
    fn fnv_hash_value(value: &[u8]) -> u64 {
        let mut hash = FNV_SEED;
        for &byte in value {
            hash ^= byte as u64;
            hash = hash.wrapping_mul(FNV_PRIME);
        }
        hash
    }

    fn crc32_update(mut crc: u32, value: &[u8]) -> u32 {
        for &byte in value {
            crc ^= byte as u32;
            for _ in 0..8 {
                crc = if crc & 1 != 0 {
                    (crc >> 1) ^ 0xedb88320
                } else {
                    crc >> 1
                };
            }
        }
        crc
    }

    fn crc32_hash_value(value: &[u8]) -> u32 {
        crc32_update(0xffff_ffff, value) ^ 0xffff_ffff
    }

    fn text_list_source(array: &ArrayRef) -> ExecutionResult<(&ListArray, ByteSource<'_>)> {
        let list = array
            .as_any()
            .downcast_ref::<ListArray>()
            .ok_or_else(|| stream_contract("failed to downcast to ListArray"))?;
        let values = list.values();
        let layout = ByteLayout::from_data_type(values.data_type())
            .ok_or_else(|| stream_contract("hash_partition: invalid list text layout"))?;
        let source =
            ByteSource::parse(values, layout, None).map_err(ExecutionFailure::from_domain)?;
        Ok((list, source))
    }

    fn fnv_hash_list_utf8_row(
        list: &ListArray,
        values: &ByteSource<'_>,
        row: usize,
    ) -> ExecutionResult<u64> {
        let offsets = list.value_offsets();
        let start = offsets[row] as usize;
        let end = offsets[row + 1] as usize;
        let mut hash = FNV_SEED;
        let count_bytes = (end.saturating_sub(start) as u64).to_le_bytes();
        hash ^= fnv_hash_value(&count_bytes);
        hash = hash.wrapping_mul(FNV_PRIME);
        for idx in start..end {
            if let Some(value) = values.value(idx).map_err(ExecutionFailure::from_domain)? {
                hash ^= fnv_hash_value(value);
            }
            hash = hash.wrapping_mul(FNV_PRIME);
        }
        Ok(hash)
    }

    fn fnv_hash_list_int32_row(list: &ListArray, values: &Int32Array, row: usize) -> u64 {
        let offsets = list.value_offsets();
        let start = offsets[row] as usize;
        let end = offsets[row + 1] as usize;
        let mut hash = FNV_SEED;
        let count_bytes = (end.saturating_sub(start) as u64).to_le_bytes();
        hash ^= fnv_hash_value(&count_bytes);
        hash = hash.wrapping_mul(FNV_PRIME);
        for idx in start..end {
            if values.is_null(idx) {
                hash = hash.wrapping_mul(FNV_PRIME);
            } else {
                let bytes = values.value(idx).to_le_bytes();
                hash ^= fnv_hash_value(&bytes);
                hash = hash.wrapping_mul(FNV_PRIME);
            }
        }
        hash
    }

    fn dictionary_int32_indices(array: &ArrayRef) -> ExecutionResult<&DictionaryArray<Int32Type>> {
        array
            .as_any()
            .downcast_ref::<DictionaryArray<Int32Type>>()
            .ok_or_else(|| {
                stream_contract(format_args!(
                    "hash_partition: failed to downcast dictionary carrier {:?} to DictionaryArray<Int32Type>",
                    array.data_type()
                ))
            })
    }

    fn dictionary_key_index(key: i32, values_len: usize, row: usize) -> ExecutionResult<usize> {
        let idx = usize::try_from(key).map_err(|source| {
            ExecutionFailure::from_domain(StreamDictionaryKeyFailure { row, key, source })
        })?;
        if idx >= values_len {
            return Err(stream_contract(format_args!(
                "hash_partition: dictionary key {key} at row {row} exceeds values len {values_len}"
            )));
        }
        Ok(idx)
    }

    fn compute_fnv_hash_dictionary_array(array: &ArrayRef) -> ExecutionResult<Vec<u64>> {
        let dict = dictionary_int32_indices(array)?;
        let values = dict.values();
        let value_hashes = compute_fnv_hash_array(values)?;
        let keys = dict.keys();
        let mut out = vec![FNV_SEED; dict.len()];
        for (row, hash_value) in out.iter_mut().enumerate().take(dict.len()) {
            if dict.is_null(row) {
                *hash_value = hash_value.wrapping_mul(FNV_PRIME);
            } else {
                let idx = dictionary_key_index(keys.value(row), value_hashes.len(), row)?;
                *hash_value = value_hashes[idx];
            }
        }
        Ok(out)
    }

    fn compute_crc32_hash_dictionary_array(array: &ArrayRef) -> ExecutionResult<Vec<u32>> {
        let dict = dictionary_int32_indices(array)?;
        let values = dict.values();
        let value_hashes = compute_crc32_hash_array(values)?;
        let keys = dict.keys();
        let mut out = vec![0u32; dict.len()];
        for (row, hash_value) in out.iter_mut().enumerate().take(dict.len()) {
            if dict.is_null(row) {
                *hash_value = 0;
            } else {
                let idx = dictionary_key_index(keys.value(row), value_hashes.len(), row)?;
                *hash_value = value_hashes[idx];
            }
        }
        Ok(out)
    }

    // Compute FNV hash for each row in an array
    fn compute_fnv_hash_array(array: &ArrayRef) -> ExecutionResult<Vec<u64>> {
        let len = array.len();
        let mut hash_values = vec![FNV_SEED; len];

        if let Some(layout) = ByteLayout::from_data_type(array.data_type()) {
            let source =
                ByteSource::parse(array, layout, None).map_err(ExecutionFailure::from_domain)?;
            for (row, hash) in hash_values.iter_mut().enumerate() {
                let value = source.value(row).map_err(ExecutionFailure::from_domain)?;
                *hash = (FNV_SEED ^ value.map_or(0, fnv_hash_value)).wrapping_mul(FNV_PRIME);
            }
            return Ok(hash_values);
        }

        match array.data_type() {
            DataType::Boolean => {
                let arr = array
                    .as_any()
                    .downcast_ref::<BooleanArray>()
                    .ok_or_else(|| stream_contract("failed to downcast to BooleanArray"))?;
                for (i, hash_value) in hash_values.iter_mut().enumerate().take(len) {
                    if arr.is_null(i) {
                        *hash_value = hash_value.wrapping_mul(FNV_PRIME);
                    } else {
                        let val = if arr.value(i) { 1u8 } else { 0u8 };
                        *hash_value ^= val as u64;
                        *hash_value = hash_value.wrapping_mul(FNV_PRIME);
                    }
                }
            }
            DataType::Int64 => {
                let arr = array
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .ok_or_else(|| stream_contract("failed to downcast to Int64Array"))?;
                for (i, hash_value) in hash_values.iter_mut().enumerate().take(len) {
                    if arr.is_null(i) {
                        *hash_value = hash_value.wrapping_mul(FNV_PRIME);
                    } else {
                        let val = arr.value(i);
                        let bytes = val.to_le_bytes();
                        *hash_value ^= fnv_hash_value(&bytes);
                        *hash_value = hash_value.wrapping_mul(FNV_PRIME);
                    }
                }
            }
            DataType::Int32 => {
                let arr = array
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .ok_or_else(|| stream_contract("failed to downcast to Int32Array"))?;
                for (i, hash_value) in hash_values.iter_mut().enumerate().take(len) {
                    if arr.is_null(i) {
                        *hash_value = hash_value.wrapping_mul(FNV_PRIME);
                    } else {
                        let val = arr.value(i);
                        let bytes = val.to_le_bytes();
                        *hash_value ^= fnv_hash_value(&bytes);
                        *hash_value = hash_value.wrapping_mul(FNV_PRIME);
                    }
                }
            }
            DataType::Int16 => {
                let arr = array
                    .as_any()
                    .downcast_ref::<Int16Array>()
                    .ok_or_else(|| stream_contract("failed to downcast to Int16Array"))?;
                for (i, hash_value) in hash_values.iter_mut().enumerate().take(len) {
                    if arr.is_null(i) {
                        *hash_value = hash_value.wrapping_mul(FNV_PRIME);
                    } else {
                        let val = arr.value(i);
                        let bytes = val.to_le_bytes();
                        *hash_value ^= fnv_hash_value(&bytes);
                        *hash_value = hash_value.wrapping_mul(FNV_PRIME);
                    }
                }
            }
            DataType::Float64 => {
                let arr = array
                    .as_any()
                    .downcast_ref::<Float64Array>()
                    .ok_or_else(|| stream_contract("failed to downcast to Float64Array"))?;
                for (i, hash_value) in hash_values.iter_mut().enumerate().take(len) {
                    if arr.is_null(i) {
                        *hash_value = hash_value.wrapping_mul(FNV_PRIME);
                    } else {
                        let val = arr.value(i);
                        let bytes = canonical_f64_bits(val).to_le_bytes();
                        *hash_value ^= fnv_hash_value(&bytes);
                        *hash_value = hash_value.wrapping_mul(FNV_PRIME);
                    }
                }
            }
            DataType::Float32 => {
                let arr = array
                    .as_any()
                    .downcast_ref::<Float32Array>()
                    .ok_or_else(|| stream_contract("failed to downcast to Float32Array"))?;
                for (i, hash_value) in hash_values.iter_mut().enumerate().take(len) {
                    if arr.is_null(i) {
                        *hash_value = hash_value.wrapping_mul(FNV_PRIME);
                    } else {
                        let val = arr.value(i);
                        let bytes = canonical_f32_bits(val).to_le_bytes();
                        *hash_value ^= fnv_hash_value(&bytes);
                        *hash_value = hash_value.wrapping_mul(FNV_PRIME);
                    }
                }
            }
            DataType::Date32 => {
                let arr = array
                    .as_any()
                    .downcast_ref::<Date32Array>()
                    .ok_or_else(|| stream_contract("failed to downcast to Date32Array"))?;
                for (i, hash_value) in hash_values.iter_mut().enumerate().take(len) {
                    if arr.is_null(i) {
                        *hash_value = hash_value.wrapping_mul(FNV_PRIME);
                    } else {
                        let val = arr.value(i);
                        let bytes = val.to_le_bytes();
                        *hash_value ^= fnv_hash_value(&bytes);
                        *hash_value = hash_value.wrapping_mul(FNV_PRIME);
                    }
                }
            }
            DataType::Timestamp(unit, _tz) => {
                for (i, hash_value) in hash_values.iter_mut().enumerate().take(len) {
                    if array.is_null(i) {
                        *hash_value = hash_value.wrapping_mul(FNV_PRIME);
                    } else {
                        let val = match unit {
                            TimeUnit::Second => {
                                let arr = array
                                    .as_any()
                                    .downcast_ref::<TimestampSecondArray>()
                                    .ok_or_else(|| {
                                        stream_contract(
                                            "failed to downcast to TimestampSecondArray",
                                        )
                                    })?;
                                arr.value(i)
                            }
                            TimeUnit::Millisecond => {
                                let arr = array
                                    .as_any()
                                    .downcast_ref::<TimestampMillisecondArray>()
                                    .ok_or_else(|| {
                                        stream_contract(
                                            "failed to downcast to TimestampMillisecondArray",
                                        )
                                    })?;
                                arr.value(i)
                            }
                            TimeUnit::Microsecond => {
                                let arr = array
                                    .as_any()
                                    .downcast_ref::<TimestampMicrosecondArray>()
                                    .ok_or_else(|| {
                                        stream_contract(
                                            "failed to downcast to TimestampMicrosecondArray",
                                        )
                                    })?;
                                arr.value(i)
                            }
                            TimeUnit::Nanosecond => {
                                let arr = array
                                    .as_any()
                                    .downcast_ref::<TimestampNanosecondArray>()
                                    .ok_or_else(|| {
                                        stream_contract(
                                            "failed to downcast to TimestampNanosecondArray",
                                        )
                                    })?;
                                arr.value(i)
                            }
                        };
                        let bytes = val.to_le_bytes();
                        *hash_value ^= fnv_hash_value(&bytes);
                        *hash_value = hash_value.wrapping_mul(FNV_PRIME);
                    }
                }
            }
            DataType::Decimal128(_, _) => {
                let arr = array
                    .as_any()
                    .downcast_ref::<Decimal128Array>()
                    .ok_or_else(|| stream_contract("failed to downcast to Decimal128Array"))?;
                for (i, hash_value) in hash_values.iter_mut().enumerate().take(len) {
                    if arr.is_null(i) {
                        *hash_value = hash_value.wrapping_mul(FNV_PRIME);
                    } else {
                        let val = arr.value(i);
                        let bytes = val.to_le_bytes();
                        *hash_value ^= fnv_hash_value(&bytes);
                        *hash_value = hash_value.wrapping_mul(FNV_PRIME);
                    }
                }
            }
            DataType::Decimal256(_, _) => {
                let arr = array
                    .as_any()
                    .downcast_ref::<Decimal256Array>()
                    .ok_or_else(|| stream_contract("failed to downcast to Decimal256Array"))?;
                for (i, hash_value) in hash_values.iter_mut().enumerate().take(len) {
                    if arr.is_null(i) {
                        *hash_value = hash_value.wrapping_mul(FNV_PRIME);
                    } else {
                        let val = arr.value(i);
                        let bytes = val.to_le_bytes();
                        *hash_value ^= fnv_hash_value(&bytes);
                        *hash_value = hash_value.wrapping_mul(FNV_PRIME);
                    }
                }
            }
            DataType::FixedSizeBinary(width) if *width == largeint::LARGEINT_BYTE_WIDTH => {
                let arr = array
                    .as_any()
                    .downcast_ref::<FixedSizeBinaryArray>()
                    .ok_or_else(|| stream_contract("failed to downcast to FixedSizeBinaryArray"))?;
                if arr.value_length() != 16 {
                    return Err(stream_contract(
                        "hash_partition LARGEINT physical width differs from 16",
                    ));
                }
                for (i, hash_value) in hash_values.iter_mut().enumerate().take(len) {
                    if arr.is_null(i) {
                        *hash_value = hash_value.wrapping_mul(FNV_PRIME);
                    } else {
                        // FixedSizeBinaryArray owns this exact fixed-width slice.
                        let fixed: [u8; 16] = arr
                            .value(i)
                            .try_into()
                            .expect("checked LARGEINT physical width");
                        let value = i128::from_be_bytes(fixed);
                        let bytes = value.to_le_bytes();
                        *hash_value ^= fnv_hash_value(&bytes);
                        *hash_value = hash_value.wrapping_mul(FNV_PRIME);
                    }
                }
            }
            DataType::List(field)
                if matches!(field.data_type(), DataType::Utf8 | DataType::Utf8View) =>
            {
                let (list, values) = text_list_source(array)?;
                for (i, hash_value) in hash_values.iter_mut().enumerate().take(len) {
                    if list.is_null(i) {
                        *hash_value = hash_value.wrapping_mul(FNV_PRIME);
                    } else {
                        let row_hash = fnv_hash_list_utf8_row(list, &values, i)?;
                        *hash_value ^= row_hash;
                        *hash_value = hash_value.wrapping_mul(FNV_PRIME);
                    }
                }
            }
            DataType::List(field) if matches!(field.data_type(), DataType::Int32) => {
                let list = array
                    .as_any()
                    .downcast_ref::<ListArray>()
                    .ok_or_else(|| stream_contract("failed to downcast to ListArray"))?;
                let values = list
                    .values()
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .ok_or_else(|| {
                        stream_contract("failed to downcast list values to Int32Array")
                    })?;
                for (i, hash_value) in hash_values.iter_mut().enumerate().take(len) {
                    if list.is_null(i) {
                        *hash_value = hash_value.wrapping_mul(FNV_PRIME);
                    } else {
                        let row_hash = fnv_hash_list_int32_row(list, values, i);
                        *hash_value ^= row_hash;
                        *hash_value = hash_value.wrapping_mul(FNV_PRIME);
                    }
                }
            }
            DataType::List(_) | DataType::Struct(_) | DataType::Map(_, _) => {
                for (row, hash_value) in hash_values.iter_mut().enumerate().take(len) {
                    match canonical_group_key_fnv_hash(array, row)? {
                        Some(row_hash) => {
                            *hash_value ^= row_hash;
                            *hash_value = hash_value.wrapping_mul(FNV_PRIME);
                        }
                        None => {
                            *hash_value = hash_value.wrapping_mul(FNV_PRIME);
                        }
                    }
                }
            }
            dict_type if is_low_cardinality_exchange_dictionary(dict_type) => {
                return compute_fnv_hash_dictionary_array(array);
            }
            _ => {
                return Err(stream_contract(format_args!(
                    "hash_partition: unsupported array type for FNV hash: {:?}",
                    array.data_type()
                )));
            }
        }

        Ok(hash_values)
    }

    // Compute CRC32 hash for each row in an array (for BUCKET_SHUFFLE_HASH_PARTITIONED)
    fn compute_crc32_hash_array(array: &ArrayRef) -> ExecutionResult<Vec<u32>> {
        let len = array.len();
        let mut hash_values = vec![0u32; len];

        if let Some(layout) = ByteLayout::from_data_type(array.data_type()) {
            let source =
                ByteSource::parse(array, layout, None).map_err(ExecutionFailure::from_domain)?;
            for (row, hash) in hash_values.iter_mut().enumerate() {
                if let Some(value) = source.value(row).map_err(ExecutionFailure::from_domain)? {
                    *hash = crc32_hash_value(value);
                }
            }
            return Ok(hash_values);
        }

        match array.data_type() {
            DataType::Boolean => {
                let arr = array
                    .as_any()
                    .downcast_ref::<BooleanArray>()
                    .ok_or_else(|| stream_contract("failed to downcast to BooleanArray"))?;
                for (i, hash_value) in hash_values.iter_mut().enumerate().take(len) {
                    if !arr.is_null(i) {
                        let val = if arr.value(i) { 1u8 } else { 0u8 };
                        *hash_value = crc32_hash_value(&[val]);
                    }
                }
            }
            DataType::Int64 => {
                let arr = array
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .ok_or_else(|| stream_contract("failed to downcast to Int64Array"))?;
                for (i, hash_value) in hash_values.iter_mut().enumerate().take(len) {
                    if !arr.is_null(i) {
                        let val = arr.value(i);
                        let bytes = val.to_le_bytes();
                        *hash_value = crc32_hash_value(&bytes);
                    }
                }
            }
            DataType::Int32 => {
                let arr = array
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .ok_or_else(|| stream_contract("failed to downcast to Int32Array"))?;
                for (i, hash_value) in hash_values.iter_mut().enumerate().take(len) {
                    if !arr.is_null(i) {
                        let val = arr.value(i);
                        let bytes = val.to_le_bytes();
                        *hash_value = crc32_hash_value(&bytes);
                    }
                }
            }
            DataType::Int16 => {
                let arr = array
                    .as_any()
                    .downcast_ref::<Int16Array>()
                    .ok_or_else(|| stream_contract("failed to downcast to Int16Array"))?;
                for (i, hash_value) in hash_values.iter_mut().enumerate().take(len) {
                    if !arr.is_null(i) {
                        let val = arr.value(i);
                        let bytes = val.to_le_bytes();
                        *hash_value = crc32_hash_value(&bytes);
                    }
                }
            }
            DataType::Float64 => {
                let arr = array
                    .as_any()
                    .downcast_ref::<Float64Array>()
                    .ok_or_else(|| stream_contract("failed to downcast to Float64Array"))?;
                for (i, hash_value) in hash_values.iter_mut().enumerate().take(len) {
                    if !arr.is_null(i) {
                        let val = arr.value(i);
                        let bytes = canonical_f64_bits(val).to_le_bytes();
                        *hash_value = crc32_hash_value(&bytes);
                    }
                }
            }
            DataType::Float32 => {
                let arr = array
                    .as_any()
                    .downcast_ref::<Float32Array>()
                    .ok_or_else(|| stream_contract("failed to downcast to Float32Array"))?;
                for (i, hash_value) in hash_values.iter_mut().enumerate().take(len) {
                    if !arr.is_null(i) {
                        let val = arr.value(i);
                        let bytes = canonical_f32_bits(val).to_le_bytes();
                        *hash_value = crc32_hash_value(&bytes);
                    }
                }
            }
            DataType::Date32 => {
                let arr = array
                    .as_any()
                    .downcast_ref::<Date32Array>()
                    .ok_or_else(|| stream_contract("failed to downcast to Date32Array"))?;
                for (i, hash_value) in hash_values.iter_mut().enumerate().take(len) {
                    if !arr.is_null(i) {
                        let val = arr.value(i);
                        let bytes = val.to_le_bytes();
                        *hash_value = crc32_hash_value(&bytes);
                    }
                }
            }
            DataType::Timestamp(unit, _tz) => {
                for (i, hash_value) in hash_values.iter_mut().enumerate().take(len) {
                    if !array.is_null(i) {
                        let val = match unit {
                            TimeUnit::Second => {
                                let arr = array
                                    .as_any()
                                    .downcast_ref::<TimestampSecondArray>()
                                    .ok_or_else(|| {
                                        stream_contract(
                                            "failed to downcast to TimestampSecondArray",
                                        )
                                    })?;
                                arr.value(i)
                            }
                            TimeUnit::Millisecond => {
                                let arr = array
                                    .as_any()
                                    .downcast_ref::<TimestampMillisecondArray>()
                                    .ok_or_else(|| {
                                        stream_contract(
                                            "failed to downcast to TimestampMillisecondArray",
                                        )
                                    })?;
                                arr.value(i)
                            }
                            TimeUnit::Microsecond => {
                                let arr = array
                                    .as_any()
                                    .downcast_ref::<TimestampMicrosecondArray>()
                                    .ok_or_else(|| {
                                        stream_contract(
                                            "failed to downcast to TimestampMicrosecondArray",
                                        )
                                    })?;
                                arr.value(i)
                            }
                            TimeUnit::Nanosecond => {
                                let arr = array
                                    .as_any()
                                    .downcast_ref::<TimestampNanosecondArray>()
                                    .ok_or_else(|| {
                                        stream_contract(
                                            "failed to downcast to TimestampNanosecondArray",
                                        )
                                    })?;
                                arr.value(i)
                            }
                        };
                        let bytes = val.to_le_bytes();
                        *hash_value = crc32_hash_value(&bytes);
                    }
                }
            }
            DataType::Decimal128(_, _) => {
                let arr = array
                    .as_any()
                    .downcast_ref::<Decimal128Array>()
                    .ok_or_else(|| stream_contract("failed to downcast to Decimal128Array"))?;
                for (i, hash_value) in hash_values.iter_mut().enumerate().take(len) {
                    if !arr.is_null(i) {
                        let val = arr.value(i);
                        let bytes = val.to_le_bytes();
                        *hash_value = crc32_hash_value(&bytes);
                    }
                }
            }
            DataType::Decimal256(_, _) => {
                let arr = array
                    .as_any()
                    .downcast_ref::<Decimal256Array>()
                    .ok_or_else(|| stream_contract("failed to downcast to Decimal256Array"))?;
                for (i, hash_value) in hash_values.iter_mut().enumerate().take(len) {
                    if !arr.is_null(i) {
                        let val = arr.value(i);
                        let bytes = val.to_le_bytes();
                        *hash_value = crc32_hash_value(&bytes);
                    }
                }
            }
            DataType::FixedSizeBinary(width) if *width == largeint::LARGEINT_BYTE_WIDTH => {
                let arr = array
                    .as_any()
                    .downcast_ref::<FixedSizeBinaryArray>()
                    .ok_or_else(|| stream_contract("failed to downcast to FixedSizeBinaryArray"))?;
                if arr.value_length() != 16 {
                    return Err(stream_contract(
                        "hash_partition LARGEINT physical width differs from 16",
                    ));
                }
                for (i, hash_value) in hash_values.iter_mut().enumerate().take(len) {
                    if !arr.is_null(i) {
                        // FixedSizeBinaryArray owns this exact fixed-width slice.
                        let fixed: [u8; 16] = arr
                            .value(i)
                            .try_into()
                            .expect("checked LARGEINT physical width");
                        let value = i128::from_be_bytes(fixed);
                        let bytes = value.to_le_bytes();
                        *hash_value = crc32_hash_value(&bytes);
                    }
                }
            }
            DataType::List(field)
                if matches!(field.data_type(), DataType::Utf8 | DataType::Utf8View) =>
            {
                let (list, values) = text_list_source(array)?;
                for (i, hash_value) in hash_values.iter_mut().enumerate().take(len) {
                    if list.is_null(i) {
                        continue;
                    }
                    let offsets = list.value_offsets();
                    let start = offsets[i] as usize;
                    let end = offsets[i + 1] as usize;
                    let mut crc = crc32_update(
                        0xffff_ffff,
                        &(end.saturating_sub(start) as u64).to_le_bytes(),
                    );
                    for idx in start..end {
                        if let Some(value) =
                            values.value(idx).map_err(ExecutionFailure::from_domain)?
                        {
                            crc = crc32_update(crc, &[1]);
                            crc = crc32_update(crc, value);
                        } else {
                            crc = crc32_update(crc, &[0]);
                        }
                    }
                    *hash_value = crc ^ 0xffff_ffff;
                }
            }
            DataType::List(field) if matches!(field.data_type(), DataType::Int32) => {
                let list = array
                    .as_any()
                    .downcast_ref::<ListArray>()
                    .ok_or_else(|| stream_contract("failed to downcast to ListArray"))?;
                let values = list
                    .values()
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .ok_or_else(|| {
                        stream_contract("failed to downcast list values to Int32Array")
                    })?;
                for (i, hash_value) in hash_values.iter_mut().enumerate().take(len) {
                    if list.is_null(i) {
                        continue;
                    }
                    let offsets = list.value_offsets();
                    let start = offsets[i] as usize;
                    let end = offsets[i + 1] as usize;
                    let mut crc = crc32_update(
                        0xffff_ffff,
                        &(end.saturating_sub(start) as u64).to_le_bytes(),
                    );
                    for idx in start..end {
                        if values.is_null(idx) {
                            crc = crc32_update(crc, &[0]);
                        } else {
                            crc = crc32_update(crc, &[1]);
                            crc = crc32_update(crc, &values.value(idx).to_le_bytes());
                        }
                    }
                    *hash_value = crc ^ 0xffff_ffff;
                }
            }
            DataType::List(_) | DataType::Struct(_) | DataType::Map(_, _) => {
                for (row, hash_value) in hash_values.iter_mut().enumerate().take(len) {
                    if let Some(row_hash) = canonical_group_key_crc32_hash(array, row)? {
                        *hash_value = row_hash;
                    }
                }
            }
            dict_type if is_low_cardinality_exchange_dictionary(dict_type) => {
                return compute_crc32_hash_dictionary_array(array);
            }
            _ => {
                return Err(stream_contract(format_args!(
                    "hash_partition: unsupported array type for CRC32 hash: {:?}",
                    array.data_type()
                )));
            }
        }

        Ok(hash_values)
    }

    fn canonicalize_hash_array(array: &ArrayRef) -> ExecutionResult<ArrayRef> {
        match array.data_type() {
            DataType::Int8 | DataType::Int16 | DataType::Int32 => {
                cast(array, &DataType::Int64).map_err(partition_arrow)
            }
            DataType::Float32 => cast(array, &DataType::Float64).map_err(partition_arrow),
            _ => Ok(array.clone()),
        }
    }

    // Partition a chunk based on hash values without converting to rows
    fn take_partition_rows_with<E: From<ExecutionFailure>>(
        source: &Chunk,
        rows: &[u32],
        publish: impl FnOnce(&Chunk, Vec<ArrayRef>, usize) -> Result<Chunk, E>,
    ) -> Result<Chunk, E> {
        let indices = arrow::array::UInt32Array::from(rows.to_vec());
        let indices_ref = Arc::new(indices) as ArrayRef;
        let mut columns = Vec::with_capacity(source.record_batch().num_columns());
        for column in source.record_batch().columns() {
            columns.push(
                take(column.as_ref(), &indices_ref, None)
                    .map_err(partition_arrow)
                    .map_err(E::from)?,
            );
        }
        publish(source, columns, rows.len())
    }

    pub(crate) fn take_partition_rows_created(
        source: &Chunk,
        rows: &[u32],
        factory: &dyn crate::exec::pipeline::operator::InputConstructionFactory,
        checkpoint: &dyn Fn() -> ExecutionResult<()>,
    ) -> crate::runtime::task::ExecutionResult<Chunk> {
        use crate::exec::pipeline::operator::ConstructionFailure;
        checkpoint()?;
        let owner = factory.begin_input_construction(source)?;
        for layout in [
            std::alloc::Layout::array::<u32>(rows.len()),
            std::alloc::Layout::array::<ArrayRef>(source.columns().len()),
        ] {
            owner.request(layout.map_err(|_| {
                ConstructionFailure::from(
                novarocks_type_contract::owned_resources::layout::LayoutResourceError::Arithmetic)
            })?)?;
        }
        owner.observe(
            0,
            &[],
            crate::exec::chunk::ArrayNormalizationStep::InspectConstructionWork {
                units: rows.len(),
            },
        )?;
        let output = take_partition_rows_with::<crate::runtime::task::ExecutionFailure>(
            source,
            rows,
            |source, columns, row_count| {
                owner.observe(
                    0,
                    &[],
                    crate::exec::chunk::ArrayNormalizationStep::OpaqueOperationFinished,
                )?;
                let storage = source.source_storage_lifetime_observed::<ConstructionFailure>(
                    owner.storage_lifetime(),
                    |layout| owner.request(layout),
                )?;
                Ok(Chunk::try_new_typed_with_columns_owned_observed::<
                    ConstructionFailure,
                    _,
                >(
                    source.chunk_schema_ref(),
                    columns,
                    row_count,
                    storage,
                    |step| owner.observe(0, &[], step),
                )?)
            },
        )?;
        checkpoint()?;
        Ok(output)
    }

    #[cfg(test)]
    pub fn partition_chunk_by_hash_arrays(
        chunk: &Chunk,
        keys: &[ArrayRef],
        partitions: usize,
        crc: bool,
    ) -> ExecutionResult<Vec<Chunk>> {
        partition_chunk_by_hash_arrays_with(
            chunk,
            keys,
            |_| Ok(None),
            partitions,
            crc,
            &|| Ok(()),
            |source, rows| {
                take_partition_rows_with(source, rows, |source, columns, _| {
                    Chunk::try_new_with_columns(source.chunk_schema_ref(), columns)
                        .map_err(Into::into)
                })
            },
        )
    }
    pub(crate) fn partition_chunk_by_hash_arrays_created<'a>(
        chunk: &Chunk,
        keys: &[ArrayRef],
        key_type: impl Fn(usize) -> ExecutionResult<&'a novarocks_type_contract::ValueTypeRef>,
        partitions: usize,
        crc: bool,
        factory: &dyn crate::exec::pipeline::operator::InputConstructionFactory,
        checkpoint: &dyn Fn() -> ExecutionResult<()>,
    ) -> ExecutionResult<Vec<Chunk>> {
        partition_chunk_by_hash_arrays_created_with(
            chunk,
            keys,
            key_type,
            partitions,
            crc,
            checkpoint,
            |source, rows| take_partition_rows_created(source, rows, factory, checkpoint),
        )
    }

    pub(crate) fn partition_chunk_by_hash_arrays_created_with<'a, T: Default>(
        chunk: &Chunk,
        keys: &[ArrayRef],
        key_type: impl Fn(usize) -> ExecutionResult<&'a novarocks_type_contract::ValueTypeRef>,
        partitions: usize,
        crc: bool,
        checkpoint: &dyn Fn() -> ExecutionResult<()>,
        take_rows: impl FnMut(&Chunk, &[u32]) -> ExecutionResult<T>,
    ) -> ExecutionResult<Vec<T>> {
        checkpoint()?;
        let output = partition_chunk_by_hash_arrays_with(
            chunk,
            keys,
            |column| key_type(column).map(Some),
            partitions,
            crc,
            checkpoint,
            take_rows,
        )?;
        checkpoint()?;
        Ok(output)
    }
    fn temporal_values<'a>(
        array: &'a ArrayRef,
        ty: Option<&novarocks_type_contract::ValueTypeRef>,
    ) -> ExecutionResult<Option<novarocks_value_arrays::decode::PreparedTemporalArray<'a>>> {
        let Some(ty) = ty else { return Ok(None) };
        ty.temporal()
            .map(|declaration| {
                novarocks_value_arrays::decode::PreparedTemporalArray::bind(
                    declaration,
                    array.as_ref(),
                    ty.nullable(),
                )
                .map_err(ExecutionFailure::from_domain)
            })
            .transpose()
    }

    fn partition_chunk_by_hash_arrays_with<'a, T: Default>(
        chunk: &Chunk,
        partition_arrays: &[ArrayRef],
        key_type: impl Fn(usize) -> ExecutionResult<Option<&'a novarocks_type_contract::ValueTypeRef>>,
        num_partitions: usize,
        use_crc32: bool,
        checkpoint: &dyn Fn() -> ExecutionResult<()>,
        mut take_rows: impl FnMut(&Chunk, &[u32]) -> ExecutionResult<T>,
    ) -> ExecutionResult<Vec<T>> {
        if chunk.is_empty() {
            return Ok((0..num_partitions).map(|_| T::default()).collect());
        }

        check_partition_row_extent(chunk.len())?;
        if num_partitions == 0 {
            return Err(stream_contract(
                "nonempty hash partition requires a destination",
            ));
        }

        let partition_arrays = partition_arrays
            .iter()
            .map(|array| {
                if array.len() != chunk.len() {
                    return Err(stream_contract(format_args!(
                        "hash partition key rows {} differ from input rows {}",
                        array.len(),
                        chunk.len()
                    )));
                }
                canonicalize_hash_array(array)
            })
            .collect::<Result<Vec<_>, _>>()?;

        let num_rows = chunk.len();
        // Compute hash values for each row
        let hash_values = if use_crc32 {
            // CRC32 hash for BUCKET_SHUFFLE_HASH_PARTITIONED
            let mut crc32_hashes = vec![0u32; num_rows];
            for (column, array) in partition_arrays.iter().enumerate() {
                let declaration = key_type(column)?;
                if let Some(values) = temporal_values(array, declaration)? {
                    for (row, total) in crc32_hashes.iter_mut().enumerate() {
                        if row.is_multiple_of(256) {
                            checkpoint()?;
                        }
                        if let Some(key) = values
                            .relation_key(row)
                            .map_err(ExecutionFailure::from_domain)?
                        {
                            *total = total.wrapping_add(crc32_hash_value(&key.order_bytes()));
                        }
                    }
                    continue;
                }
                if let Some(ty) = declaration.filter(|ty| ty.contains_temporal()) {
                    for (row, total) in crc32_hashes.iter_mut().enumerate() {
                        let part = canonical_typed_group_key_hash_observed(
                            array, row, ty, true, checkpoint,
                        )?;
                        *total = total.wrapping_add(part.unwrap_or(0) as u32);
                    }
                    continue;
                }
                let arr_hashes = compute_crc32_hash_array(array)?;
                for i in 0..num_rows {
                    crc32_hashes[i] = crc32_hashes[i].wrapping_add(arr_hashes[i]);
                }
            }
            crc32_hashes.iter().map(|&h| h as u64).collect()
        } else {
            // FNV hash for HASH_PARTITIONED
            let mut fnv_hashes = vec![FNV_SEED; num_rows];
            for (column, array) in partition_arrays.iter().enumerate() {
                let declaration = key_type(column)?;
                if let Some(values) = temporal_values(array, declaration)? {
                    for (row, total) in fnv_hashes.iter_mut().enumerate() {
                        if row.is_multiple_of(256) {
                            checkpoint()?;
                        }
                        let key = values
                            .relation_key(row)
                            .map_err(ExecutionFailure::from_domain)?;
                        let part = key.map_or(FNV_SEED.wrapping_mul(FNV_PRIME), |key| {
                            fnv_hash_value(&key.order_bytes())
                        });
                        *total = (*total ^ part).wrapping_mul(FNV_PRIME);
                    }
                    continue;
                }
                if let Some(ty) =
                    declaration.filter(|ty| ty.domain() == Some(ValueLogicalType::Number))
                {
                    let source = ByteSource::parse(array, ByteLayout::LargeBinary, None)
                        .map_err(ExecutionFailure::from_domain)?;
                    for (row, total) in fnv_hashes.iter_mut().enumerate() {
                        if row.is_multiple_of(256) {
                            checkpoint()?;
                        }
                        let leaf = match source.value(row).map_err(ExecutionFailure::from_domain)? {
                            Some(bytes) => number_partition_leaf_hash(bytes)?,
                            None if ty.nullable() => 0,
                            None => return Err(stream_contract("required NUMBER key is NULL")),
                        };
                        let part = (FNV_SEED ^ leaf).wrapping_mul(FNV_PRIME);
                        *total = (*total ^ part).wrapping_mul(FNV_PRIME);
                    }
                    continue;
                }
                if let Some(ty) =
                    declaration.filter(|ty| ty.contains_temporal() || ty.contains_number_leaf())
                {
                    let legacy_temporal_fold = !ty.contains_number_leaf();
                    for (row, total) in fnv_hashes.iter_mut().enumerate() {
                        let part = canonical_typed_group_key_hash_observed(
                            array, row, ty, false, checkpoint,
                        )?;
                        let part = match part {
                            Some(leaf) if legacy_temporal_fold => leaf,
                            leaf => (FNV_SEED ^ leaf.unwrap_or(0)).wrapping_mul(FNV_PRIME),
                        };
                        *total = (*total ^ part).wrapping_mul(FNV_PRIME);
                    }
                    continue;
                }
                let arr_hashes = compute_fnv_hash_array(array)?;
                for i in 0..num_rows {
                    fnv_hashes[i] ^= arr_hashes[i];
                    fnv_hashes[i] = fnv_hashes[i].wrapping_mul(FNV_PRIME);
                }
            }
            fnv_hashes
        };

        // Compute partition index for each row
        let partition_indices: Vec<usize> = hash_values
            .iter()
            .map(|&h| (h as usize) % num_partitions)
            .collect();

        // Build row index arrays for each partition (similar to StarRocks BE)
        let mut partition_row_indices: Vec<Vec<u32>> = vec![Vec::new(); num_partitions];
        for (row_idx, &part_idx) in partition_indices.iter().enumerate() {
            partition_row_indices[part_idx].push(row_idx as u32);
        }

        let mut partition_chunks = Vec::with_capacity(num_partitions);
        for rows in &partition_row_indices {
            if rows.is_empty() {
                partition_chunks.push(T::default());
            } else {
                partition_chunks.push(take_rows(chunk, rows)?);
            }
        }

        Ok(partition_chunks)
    }

    #[test]
    fn byte_partition_hashes_preserve_fnv_and_bucket_crc32_across_views() {
        use crate::exec::hash_table::partition_keys::{
            exchange_v1_hashes_observed, exchange_v2_hashes_observed,
        };
        use arrow::{
            array::{BinaryArray, BinaryViewArray, StringArray, StringViewArray},
            buffer::{NullBuffer, OffsetBuffer},
            datatypes::Field,
        };
        use novarocks_type_contract::{FunctionValueType, ValueTypeStorageLifetime};
        use novarocks_value_arrays::{decode::ValueConversionContext, reachability::ReachableRows};

        let text = vec![
            Some("alpha"),
            Some(""),
            None,
            Some("a non-inline UTF8 value λ"),
            Some("alpha"),
        ];
        let binary: Vec<Option<&[u8]>> = vec![
            Some(b"\0\xff"),
            Some(b""),
            None,
            Some(b"\0a long binary value\xff"),
            Some(b"\0\xff"),
        ];
        let offsets_text: ArrayRef = Arc::new(StringArray::from(text.clone()));
        let view_text: ArrayRef = Arc::new(StringViewArray::from(text));
        let offsets_binary: ArrayRef = Arc::new(BinaryArray::from(binary.clone()));
        let view_binary: ArrayRef = Arc::new(BinaryViewArray::from(binary));
        let list = |values: ArrayRef| -> ArrayRef {
            Arc::new(ListArray::new(
                Arc::new(Field::new("item", values.data_type().clone(), true)),
                OffsetBuffer::new(vec![0_i32, 1, 1, 2, 5].into()),
                values,
                Some(NullBuffer::from(vec![true, true, false, true])),
            ))
        };

        // Derived from the old byte sequence: raw bytes for a leaf, little-endian
        // element count and the original NULL/element encoding for a list.
        let cases = [
            (
                offsets_text.clone(),
                view_text.clone(),
                &[
                    0x9b9a_0a70_12c2_30ca,
                    0,
                    0xaf63_bd4c_8601_b7df,
                    0xfed9_7544_b571_0c85,
                    0x9b9a_0a70_12c2_30ca,
                ][..],
                &[0xd0e0_396a, 0, 0, 0x72fc_90ac, 0xd0e0_396a][..],
            ),
            (
                offsets_binary,
                view_binary,
                &[
                    0x6cf3_360b_e3e6_0d3f,
                    0,
                    0xaf63_bd4c_8601_b7df,
                    0x6845_e93c_928a_f8e4,
                    0x6cf3_360b_e3e6_0d3f,
                ][..],
                &[0x6cdb_fd72, 0, 0, 0x4461_758e, 0x6cdb_fd72][..],
            ),
            (
                list(offsets_text),
                list(view_text),
                &[
                    0x05a6_bd19_0491_d4b7,
                    0xbae5_6b09_101e_acff,
                    0xaf63_bd4c_8601_b7df,
                    0x43df_311d_4886_158f,
                ][..],
                &[0x912a_8563, 0x6522_df69, 0, 0xbbed_3903][..],
            ),
        ];
        let factory = crate::runtime::task::exchange::test_receiver_creation_factory();
        let schema = crate::exec::chunk::ChunkSchema::try_new_typed(
            Vec::new(),
            ValueTypeStorageLifetime::pure(),
        )
        .unwrap();
        let owner = factory.begin_typed_construction(&schema).unwrap();
        for (offsets, view, fnv, crc) in cases {
            for array in [offsets, view] {
                assert_eq!(compute_fnv_hash_array(&array).unwrap(), fnv);
                assert_eq!(compute_crc32_hash_array(&array).unwrap(), crc);

                // V1, V2 and Hierarchical V1 use the original extra
                // tuple fold over those same FNV components.
                let expected = fnv
                    .iter()
                    .map(|&part| Some((FNV_SEED ^ part).wrapping_mul(FNV_PRIME)))
                    .collect::<Vec<_>>();
                let types = [FunctionValueType::new(array.data_type().clone(), true)];
                let selected = ReachableRows::all(array.len());
                let arrays = [array];
                let original = exchange_v1_hashes_observed(
                    &arrays,
                    &types,
                    &selected,
                    &mut ValueConversionContext::default(),
                    owner.as_ref(),
                    &|| Ok(()),
                )
                .unwrap();
                let exchange = exchange_v2_hashes_observed(
                    &arrays,
                    &types,
                    &selected,
                    &mut ValueConversionContext::default(),
                    owner.as_ref(),
                    &|| Ok(()),
                )
                .unwrap();
                assert_eq!(original.as_slice(), expected);
                assert_eq!(exchange.as_slice(), expected);
            }
        }
    }

    #[test]
    fn number_partition_keys_preserve_v1_placement_for_scalar_and_nested_nulls() {
        use super::CompiledPartitionRoute;
        use crate::exec::hash_table::partition_keys::exchange_v1_hashes_observed;
        use arrow::{
            array::LargeBinaryArray,
            buffer::{NullBuffer, OffsetBuffer},
            datatypes::Field,
        };
        use novarocks_type_contract::{
            FunctionValueType, Number, NumberError, PartitionHashAlgorithm,
        };
        use novarocks_types::SlotId;
        use novarocks_value_arrays::{decode::ValueConversionContext, reachability::ReachableRows};

        let number = FunctionValueType::try_with_logical_type(
            DataType::LargeBinary,
            true,
            ValueLogicalType::Number,
        )
        .unwrap();
        let route = CompiledPartitionRoute::OrdinaryHash(PartitionHashAlgorithm::ExchangeV1);
        assert!(route.admits_key(number.data_type(), &number));
        assert!(!CompiledPartitionRoute::Ordinary.admits_key(number.data_type(), &number));
        for domain in [
            ValueLogicalType::Physical,
            ValueLogicalType::Json,
            ValueLogicalType::Variant,
        ] {
            let other =
                FunctionValueType::try_with_logical_type(DataType::LargeBinary, true, domain)
                    .unwrap();
            assert!(!route.admits_key(other.data_type(), &other));
        }

        let values = ["1.0", "1.00", "NaN", "NaN"]
            .map(|text| Number::parse_observed::<NumberError>(text, || Ok(())).unwrap());
        let bytes = values.iter().map(|number| Some(number.as_bytes()));
        let scalar: ArrayRef = Arc::new(LargeBinaryArray::from(
            bytes.clone().chain([None; 4]).collect::<Vec<_>>(),
        ));
        let item = Arc::new(number.try_to_field("item").unwrap());
        let nested_type = FunctionValueType::try_from_field(&Field::new(
            "numbers",
            DataType::List(item.clone()),
            true,
        ))
        .unwrap();
        let DataType::List(item) = nested_type.data_type() else {
            unreachable!("checked list binding");
        };
        let nested: ArrayRef = Arc::new(ListArray::new(
            item.clone(),
            OffsetBuffer::new((0_i32..=8).collect::<Vec<_>>().into()),
            Arc::new(LargeBinaryArray::from(
                bytes
                    .chain([None, None, Some(b"invalid".as_slice()), None])
                    .collect::<Vec<_>>(),
            )),
            Some(NullBuffer::from(vec![
                true, true, true, true, true, true, false, false,
            ])),
        ));
        let factory = crate::runtime::task::exchange::test_receiver_creation_factory();
        for (array, ty) in [(scalar, number), (nested, nested_type)] {
            let rows = array.len();
            let source = crate::exec::chunk::typed_fixture::columns(
                &["key"],
                &[SlotId::new(1)],
                std::slice::from_ref(&ty),
                vec![array.clone()],
                rows,
            );
            let arrays = [array];
            let owner = factory.begin_input_construction(&source).unwrap();
            let typed = exchange_v1_hashes_observed(
                &arrays,
                std::slice::from_ref(&ty),
                &ReachableRows::all(rows),
                &mut ValueConversionContext::default(),
                owner.as_ref(),
                &|| Ok(()),
            )
            .unwrap();
            let (pairs, remainder) = typed.as_slice().as_chunks::<2>();
            assert!(remainder.is_empty());
            for [left, right] in pairs {
                assert_eq!(left, right);
            }
            let placement = partition_chunk_by_hash_arrays_created_with(
                &source,
                &arrays,
                |_| Ok(ty.value_type()),
                7,
                false,
                &|| Ok(()),
                |_, selection| Ok(selection.to_vec()),
            )
            .unwrap();
            for (index, hash) in typed.as_slice().iter().enumerate() {
                assert!(placement[(hash.unwrap() % 7) as usize].contains(&(index as u32)));
            }
        }
    }
}

#[cfg(test)]
pub(crate) use data_stream_sink_hash_partition::partition_chunk_by_hash_arrays;
pub(crate) use data_stream_sink_hash_partition::{
    partition_chunk_by_hash_arrays_created, take_partition_rows_created,
};

/// The caller freezes the partition algorithm independently of the transport
/// carrier. Bucket routing and legacy fixture routes keep their old mapping.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum CompiledPartitionRoute {
    Ordinary,
    OrdinaryHash(novarocks_type_contract::PartitionHashAlgorithm),
    HierarchicalV1,
    ConditionalKeyV1,
}

impl CompiledPartitionRoute {
    fn uses_typed_hash(self) -> bool {
        matches!(
            self,
            Self::OrdinaryHash(
                novarocks_type_contract::PartitionHashAlgorithm::ExchangeV2
                    | novarocks_type_contract::PartitionHashAlgorithm::VariantV1
                    | novarocks_type_contract::PartitionHashAlgorithm::VariantGroupingV1
            ) | Self::HierarchicalV1
                | Self::ConditionalKeyV1
        )
    }

    fn admits_key(
        self,
        carrier: &DataType,
        declaration: &novarocks_type_contract::FunctionValueType,
    ) -> bool {
        use novarocks_type_contract::{PartitionHashAlgorithm, ValueLogicalType, contains_variant};

        let variant_route = matches!(self, Self::OrdinaryHash(algorithm) if algorithm.is_variant());
        let number_key = self == Self::OrdinaryHash(PartitionHashAlgorithm::ExchangeV1)
            && declaration.logical_type() == ValueLogicalType::Number;
        (self.uses_typed_hash() || carrier != &DataType::LargeBinary || number_key)
            && (variant_route || !contains_variant(declaration.value_type()))
    }
}

/// The partition and optional applicability roots of one exact stream branch.
#[derive(Clone)]
pub(crate) struct CompiledPartitionKeys {
    program: Arc<LocalProgram>,
    sites: Vec<ProgramRootRef>,
    route: CompiledPartitionRoute,
    applies: Option<ProgramRootRef>,
}

impl CompiledPartitionKeys {
    pub(crate) fn new(program: Arc<LocalProgram>, sites: Vec<ProgramRootRef>) -> Self {
        Self {
            program,
            sites,
            route: CompiledPartitionRoute::Ordinary,
            applies: None,
        }
    }

    pub(crate) fn ordinary_hash(
        program: Arc<LocalProgram>,
        sites: Vec<ProgramRootRef>,
        algorithm: novarocks_type_contract::PartitionHashAlgorithm,
    ) -> Self {
        Self {
            program,
            sites,
            route: CompiledPartitionRoute::OrdinaryHash(algorithm),
            applies: None,
        }
    }

    pub(crate) fn hierarchical(program: Arc<LocalProgram>, sites: Vec<ProgramRootRef>) -> Self {
        Self {
            program,
            sites,
            route: CompiledPartitionRoute::HierarchicalV1,
            applies: None,
        }
    }

    pub(crate) fn conditional(
        program: Arc<LocalProgram>,
        sites: Vec<ProgramRootRef>,
        applies: ProgramRootRef,
    ) -> Self {
        Self {
            program,
            sites,
            route: CompiledPartitionRoute::ConditionalKeyV1,
            applies: Some(applies),
        }
    }
}

/// Each driver owns its real compiled root instances. The action root is not
/// evaluated again while keys and routes consume the selected row mapping.
struct CompiledPartitionState {
    keys: CompiledPartitionKeys,
    input_schema: Option<crate::exec::chunk::ChunkSchemaRef>,
    instances: Option<Vec<CompiledExpressionInstance>>,
    applicability_instances: Option<Vec<CompiledExpressionInstance>>,
}

/// Conditional arrays have one element per TRUE row; selected_rows maps that
/// compact domain back to original payload rows. FALSE/NULL rows never enter
/// a key expression or key decoder. The original creation owner keeps all
/// temporary vectors charged through routing and publication of the takes.
struct CompiledPartitionBatch {
    arrays: Vec<ArrayRef>,
    types: Vec<novarocks_type_contract::FunctionValueType>,
    selected_rows: Option<Vec<usize>>,
    route: CompiledPartitionRoute,
    owner: Box<dyn crate::exec::pipeline::operator::InputConstructionOwner>,
}

fn request_partition_vector<T>(
    owner: &dyn crate::exec::pipeline::operator::InputConstructionOwner,
    count: usize,
) -> ExecutionResult<()> {
    owner.request(std::alloc::Layout::array::<T>(count).map_err(|_| {
        crate::exec::pipeline::operator::ConstructionFailure::from(
            novarocks_type_contract::owned_resources::layout::LayoutResourceError::Arithmetic,
        )
    })?)?;
    Ok(())
}

/// Borrow only the input channels demanded by a partition root when the
/// payload carries an encoded descendant. The wire writer still receives the
/// original Chunk, including dictionaries outside the key projection.
struct PartitionExpressionInput<'a> {
    source: &'a Chunk,
    factory: &'a dyn crate::exec::pipeline::operator::InputConstructionFactory,
    owner: &'a dyn crate::exec::pipeline::operator::InputConstructionOwner,
    control: &'a RuntimeKernelControl,
    projection_schema: Option<&'a crate::exec::chunk::ChunkSchemaRef>,
}

impl PartitionExpressionInput<'_> {
    fn evaluate(
        &self,
        instance: &mut CompiledExpressionInstance,
        site: ProgramRootRef,
        rows: Option<&[usize]>,
        conversions: &mut novarocks_value_arrays::decode::ValueConversionContext,
    ) -> ExecutionResult<ArrayRef> {
        let Some(declared) = self.projection_schema else {
            return match rows {
                Some(rows) => evaluate_selected(
                    instance,
                    site,
                    self.source.record_batch(),
                    rows,
                    self.control,
                ),
                None => evaluate_all(instance, site, self.source.record_batch(), self.control),
            };
        };

        let count = instance.required_input_columns().count();
        request_partition_vector::<usize>(self.owner, count)?;
        let mut ordinals = Vec::with_capacity(count);
        for ordinal in instance.required_input_columns() {
            self.factory.observe_input_work(1)?;
            ordinals.push(ordinal);
        }
        ordinals.sort_unstable();
        ordinals.dedup();
        let compact = if ordinals.is_empty() {
            let schema = empty_projection_schema(declared, self.factory)?;
            project_empty_chunk(self.source.len(), &schema, self.factory)?
        } else {
            request_partition_vector::<SlotId>(self.owner, ordinals.len())?;
            let mut slots = Vec::with_capacity(ordinals.len());
            for &ordinal in &ordinals {
                self.factory.observe_input_work(1)?;
                slots.push(*declared.slot_ids().get(ordinal).ok_or_else(|| {
                    stream_contract("compiled partition key references an absent input channel")
                })?);
            }
            project_chunk_by_slot_ids_with_creation(self.source, &slots, None, self.factory)?
        };
        let compact = crate::exec::pipeline::operator::hydrate_for_downstream_with_factory(
            &compact,
            &PartitionExpressionEncoding,
            Some(self.factory),
            conversions,
        )?;
        self.owner.request(
            novarocks_type_contract::owned_resources::layout::arc_layout(
                std::alloc::Layout::new::<InputColumnProjection>(),
            )
            .map_err(crate::exec::pipeline::operator::ConstructionFailure::from)?,
        )?;
        let projection = Arc::new(InputColumnProjection::from_owned(
            ordinals,
            self.owner.storage_lifetime(),
        ));
        match rows {
            Some(rows) => evaluate_projected_chunk_rows(
                instance,
                site,
                &compact,
                declared,
                &projection,
                rows,
                self.control,
            ),
            None => evaluate_projected_chunk_all(
                instance,
                site,
                &compact,
                declared,
                &projection,
                self.control,
            ),
        }
    }
}

struct PartitionExpressionEncoding;
impl InputEncodingPolicy for PartitionExpressionEncoding {
    fn retains_encoded_column(&self, _slot_id: SlotId, carrier: &DataType) -> bool {
        is_low_cardinality_exchange_dictionary(carrier)
    }
}

/// The SQL action decision has already become one Boolean value per row.
fn selected_partition_rows(
    mask: &BooleanArray,
    payload_rows: usize,
    owner: &dyn crate::exec::pipeline::operator::InputConstructionOwner,
    ctx: &DriverStep<'_>,
) -> ExecutionResult<Vec<usize>> {
    if mask.len() != payload_rows {
        return Err(stream_contract(
            "conditional exchange applicability row count differs from payload",
        ));
    }
    request_partition_vector::<usize>(owner, payload_rows)?;
    let mut rows = Vec::with_capacity(payload_rows);
    for row in 0..payload_rows {
        if row.is_multiple_of(256) {
            ctx.checkpoint()?;
        }
        if !mask.is_null(row) && mask.value(row) {
            rows.push(row);
        }
    }
    Ok(rows)
}

/// Form disjoint original-row selections using the shared canonical tuple
/// author and this level's frozen domain. Bypass is per row and per producer,
/// and advances only for bypassed conditional rows or independent grouping
/// occurrences across batch boundaries.
fn instance_partition_rows(
    keys: &CompiledPartitionBatch,
    source: &Chunk,
    input_rows: usize,
    destinations: usize,
    bypass_cursor: &mut usize,
    ctx: &mut DriverStep<'_>,
) -> ExecutionResult<Vec<Vec<u32>>> {
    use crate::exec::hash_table::partition_keys::{
        exchange_v1_hashes_observed, exchange_v2_hashes_observed, require_non_null_keys,
        variant_tuple_hashes_observed,
    };
    use novarocks_type_contract::{PartitionHashAlgorithm, PartitionHashDomain};
    use novarocks_value_arrays::reachability::ReachableRows;
    ctx.checkpoint()?;
    check_partition_row_extent(input_rows)?;
    if destinations == 0 || !keys.route.uses_typed_hash() {
        return Err(stream_contract(
            "typed exchange requires destinations and a typed route",
        ));
    }
    let ordinary_v2 =
        keys.route == CompiledPartitionRoute::OrdinaryHash(PartitionHashAlgorithm::ExchangeV2);
    let variant = matches!(keys.route, CompiledPartitionRoute::OrdinaryHash(algorithm) if algorithm.is_variant());
    let variant_grouping = keys.route
        == CompiledPartitionRoute::OrdinaryHash(PartitionHashAlgorithm::VariantGroupingV1);
    let conditional = keys.route == CompiledPartitionRoute::ConditionalKeyV1;
    if conditional != keys.selected_rows.is_some() {
        return Err(stream_contract(
            "conditional exchange selection differs from its route",
        ));
    }
    if let Some(rows) = &keys.selected_rows
        && (rows.last().is_some_and(|row| *row >= input_rows)
            || rows.windows(2).any(|pair| pair[0] >= pair[1]))
    {
        return Err(stream_contract(
            "conditional exchange rows must be ordered within the payload",
        ));
    }
    let active_rows = keys.selected_rows.as_ref().map_or(input_rows, Vec::len);
    if keys.arrays.len() != keys.types.len()
        || (active_rows != 0 && keys.arrays.is_empty())
        || keys.arrays.iter().any(|array| array.len() != active_rows)
    {
        return Err(stream_contract(
            "compiled exchange key columns differ from their selected row domain",
        ));
    }
    let source_owner =
        crate::exec::hash_table::partition_keys::source_key_owner(source, keys.owner.as_ref())?;
    let owner = source_owner.as_ref();
    let (control, conversions) = ctx.value_conversion_scope();
    let checkpoint = || match control.error() {
        Some(original) => Err(original),
        None if control.is_stopped() => Err(novarocks_functions::KernelFailure::Cancelled.into()),
        None => Ok(()),
    };
    let hashes = if active_rows == 0 {
        None
    } else {
        let selected = ReachableRows::all(active_rows);
        if conditional {
            require_non_null_keys(&keys.arrays, &keys.types, &selected, &checkpoint)?;
        }
        let hash_row = if ordinary_v2 {
            exchange_v2_hashes_observed
        } else if variant {
            variant_tuple_hashes_observed
        } else {
            exchange_v1_hashes_observed
        };
        Some(hash_row(
            &keys.arrays,
            &keys.types,
            &selected,
            conversions,
            owner,
            &checkpoint,
        )?)
    };
    request_partition_vector::<usize>(owner, input_rows)?;
    request_partition_vector::<usize>(owner, destinations)?;
    request_partition_vector::<Vec<u32>>(owner, destinations)?;
    let mut assignment = Vec::with_capacity(input_rows);
    let mut counts = vec![0usize; destinations];
    let mut next_selected = 0usize;
    for row in 0..input_rows {
        if row.is_multiple_of(256) {
            checkpoint()?;
        }
        let selected_index = match &keys.selected_rows {
            None => Some(row),
            Some(rows) if rows.get(next_selected) == Some(&row) => {
                let selected = next_selected;
                next_selected += 1;
                Some(selected)
            }
            Some(_) => None,
        };
        let destination = if let Some(selected) = selected_index {
            let batch = hashes
                .as_ref()
                .ok_or_else(|| stream_contract("selected exchange batch has no canonical hash"))?;
            let hash = batch.as_slice()[selected]
                .ok_or_else(|| stream_contract("selected exchange key has no canonical hash"))?;
            if variant_grouping && !batch.is_matchable(selected) {
                next_partition_destination(bypass_cursor, destinations)
            } else {
                let hash = if ordinary_v2 {
                    hash
                } else {
                    PartitionHashDomain::InstanceV1.mix(hash)
                };
                (hash % destinations as u64) as usize
            }
        } else {
            next_partition_destination(bypass_cursor, destinations)
        };
        counts[destination] += 1;
        assignment.push(destination);
    }
    let mut rows = Vec::with_capacity(destinations);
    for count in counts {
        request_partition_vector::<u32>(owner, count)?;
        rows.push(Vec::with_capacity(count));
    }
    for (row, destination) in assignment.into_iter().enumerate() {
        rows[destination]
            .push(u32::try_from(row).map_err(|_| stream_contract("exchange row exceeds UInt32"))?);
    }
    checkpoint()?;
    Ok(rows)
}

pub(super) fn next_partition_destination(cursor: &mut usize, destinations: usize) -> usize {
    let destination = *cursor % destinations;
    *cursor = (destination + 1) % destinations;
    destination
}

/// Factory for distributed stream sinks that serialize and transmit chunks to remote fragment instances.
#[derive(Clone)]
struct RetainedStreamInput {
    layout: novarocks_local_program::StaticLayout,
    output_sources: Arc<[SlotId]>,
}

pub struct DataStreamSinkFactory {
    name: String,
    init_error: Option<ExecutionFailure>,
    input: DataStreamSinkFactoryInput,
    task_key: UniqueId,
    sender_id: Option<i32>,
    transmitter: Arc<dyn ExchangeFrameTransmitter>,
    plan_node_id: i32,
    finish_state: Arc<DataStreamSinkFinishState>,
    send_group: Arc<ExchangeSenderGroup>,
    send_buffer: Arc<ExchangeSendBuffer>,
    edge_gates: Option<Arc<ExchangeEdgeGates>>,
    compiled_partition: Option<CompiledPartitionKeys>,
    multicast_branch: bool,
    retained_input: Option<RetainedStreamInput>,
    frozen_output: Option<novarocks_local_program::StaticLayout>,
    #[cfg(novarocks_dev_controls)]
    observe_writer_results: bool,
}

impl DataStreamSinkFactory {
    pub(crate) fn new(
        input: DataStreamSinkFactoryInput,
        task_key: UniqueId,
        sender_id: Option<i32>,
        plan_node_id: i32,
        transmitter: Arc<dyn ExchangeFrameTransmitter>,
        send_buffer: Arc<ExchangeSendBuffer>,
    ) -> Self {
        // Align with StarRocks FE ExplainAnalyzer: ExchangeSinkOperator uses the *upstream plan node id*
        // (not the destination exchange node id) as `plan_node_id`.
        let name = if plan_node_id >= 0 {
            format!("EXCHANGE_SINK (id={plan_node_id})")
        } else {
            "EXCHANGE_SINK".to_string()
        };
        let init_error = None;

        Self {
            name,
            init_error,
            input,
            task_key,
            sender_id,
            transmitter,
            plan_node_id,
            finish_state: Arc::new(DataStreamSinkFinishState::default()),
            send_group: ExchangeSenderGroup::new(),
            send_buffer,
            edge_gates: None,
            compiled_partition: None,
            multicast_branch: false,
            retained_input: None,
            frozen_output: None,
            #[cfg(novarocks_dev_controls)]
            observe_writer_results: false,
        }
    }

    pub(crate) fn with_frozen_output(
        mut self,
        output: &novarocks_local_program::StaticLayout,
    ) -> Self {
        self.frozen_output = Some(output.clone());
        self
    }

    pub(crate) fn for_multicast_branch(mut self) -> Self {
        self.multicast_branch = true;
        self
    }

    #[cfg(novarocks_dev_controls)]
    pub(crate) fn with_writer_results_observation(mut self, active: bool) -> Self {
        self.observe_writer_results = active;
        self
    }

    pub(crate) fn with_retained_input(
        mut self,
        layout: &novarocks_local_program::StaticLayout,
        output_sources: Arc<[SlotId]>,
    ) -> Self {
        self.retained_input = Some(RetainedStreamInput {
            layout: layout.clone(),
            output_sources,
        });
        self
    }

    /// Evaluate this sink's partition keys through compiled roots. The
    /// factory retains the exact frozen key sites.
    pub(crate) fn with_compiled_partition_keys(
        mut self,
        keys: CompiledPartitionKeys,
    ) -> ExecutionResult<Self> {
        if !self.input.output_partition_type.requires_exprs() || keys.sites.is_empty() {
            return Err(stream_contract(format_args!(
                "compiled partition keys do not match {} partitioning",
                self.input.output_partition_type.display_name()
            )));
        }
        let conditional = keys.route == CompiledPartitionRoute::ConditionalKeyV1;
        if conditional != keys.applies.is_some()
            || (keys.route != CompiledPartitionRoute::Ordinary
                && self.input.output_partition_type != DataStreamPartitionType::HashPartitioned)
        {
            return Err(stream_contract(
                "compiled partition algorithm differs from its declared branch",
            ));
        }
        if let Some(applies) = keys.applies
            && root_value_type(&keys.program, applies)?.data_type() != &DataType::Boolean
        {
            return Err(stream_contract(
                "conditional partition applicability must be Boolean",
            ));
        }
        self.compiled_partition = Some(keys);
        Ok(self)
    }

    /// Installs the send permission of this producer's outbound edges.
    ///
    /// Every gated edge starts closed, so nothing is sent on it until the
    /// coordinator opens it. Runtime binding requires the complete frozen gate
    /// set, including fixtures that exercise the real stream contract.
    pub fn with_edge_gates(mut self, gates: Arc<ExchangeEdgeGates>) -> Self {
        self.edge_gates = Some(gates);
        self
    }

    /// Whether this sink is bound by a gate set.
    ///
    /// The barrier's behavior is covered at the operator level; this exists so
    /// materialization can be shown to have supplied the gates at all, which
    /// is the failure it actually had.
    #[cfg(test)]
    pub(crate) const fn is_edge_gated(&self) -> bool {
        self.edge_gates.is_some()
    }

    /// The outbound edges a normal downstream cancellation closed, lowest id
    /// first, so a status producer can report normal downstream cancellation
    /// rather than a failure. Empty for an ungated sink.
    pub fn normally_canceled_edges(&self) -> Vec<ExchangeEdgeId> {
        self.edge_gates
            .as_ref()
            .map(|gates| gates.normally_canceled_edges())
            .unwrap_or_default()
    }

    /// How many outbound edges a normal downstream cancellation closed.
    pub fn normally_canceled_edge_count(&self) -> usize {
        self.edge_gates
            .as_ref()
            .map_or(0, |gates| gates.normally_canceled_edge_count())
    }
}

impl OperatorFactory for DataStreamSinkFactory {
    #[cfg(test)]
    fn is_edge_gated(&self) -> bool {
        Self::is_edge_gated(self)
    }

    fn name(&self) -> &str {
        &self.name
    }

    fn create(&self, dop: i32, driver_id: i32) -> Box<dyn Operator> {
        use tracing::debug;

        let sender_id = self
            .sender_id
            .unwrap_or((self.task_key.low() as i32) & 0x7fffffff);
        // Initial value only; overwritten by bind_runtime_state /
        // sync_be_number from RuntimeState.instance_ordinal (the FE-assigned instance
        // index) before the sink sends. At instance 0 this stays 0.
        let be_number = 0i32;

        if driver_id == 0 {
            let part_type = self.input.output_partition_type.display_name();
            let dest_count = self.input.destinations.len();
            let dest_preview = self
                .input
                .destinations
                .iter()
                .take(3)
                .map(|d| format_uuid(d.task_key().high(), d.task_key().low()))
                .collect::<Vec<_>>()
                .join(",");
            debug!(
                "DataStreamSink created: task_key={} plan_node_id={} dest_node_id={} part_type={} dop={} sender_id={} be_number={} destinations={} dest_preview=[{}]",
                format_uuid(self.task_key.high(), self.task_key.low()),
                self.plan_node_id,
                self.input.dest_node_id,
                part_type,
                dop.max(1),
                sender_id,
                be_number,
                dest_count,
                dest_preview
            );
        }

        let init_error = self.init_error.clone();

        let send_observable = Arc::clone(self.send_group.observable());

        Box::new(Transform::hydrating(DataStreamSinkOperator {
            name: self.name.clone(),
            input: self.input.clone(),
            task_key: self.task_key,
            transmitter: Arc::clone(&self.transmitter),
            init_error,
            driver_id,
            sender_id,
            be_number,
            send_group: Arc::clone(&self.send_group),
            random_next: 0,
            pending_per_dest: Vec::new(),
            pending_bytes_per_dest: Vec::new(),
            pending_payloads_per_dest: Vec::new(),
            // Replaced at runtime binding with the host-frozen value.
            max_transmit_batched_bytes: 1,
            max_unit_payload_bytes:
                novarocks_execution_contract::result_support::RPC_GRPC_DECODED_MESSAGE_MAX_BYTES,
            finished: AtomicBool::new(false),
            aborting: AtomicBool::new(false),
            finishing: AtomicBool::new(false),
            finish_counted: AtomicBool::new(false),
            finish_completed_set: AtomicBool::new(false),
            end_of_stream_sent: AtomicBool::new(false),
            send_observable,
            construction_factory: None,
            frozen_output: self.frozen_output.clone(),
            multicast_branch: self.multicast_branch,
            multicast_measurement: None,
            retained_input: self.retained_input.clone(),
            retained_wire_schema: None,
            empty_projection: None,
            recipe: None,
            prepared: false,
            exiting: false,
            compiled_control: None,
            error_state: None,
            #[cfg(novarocks_dev_controls)]
            writer_diagnostics: None,
            #[cfg(novarocks_dev_controls)]
            observe_writer_results: self.observe_writer_results,
            #[cfg(novarocks_dev_controls)]
            multicast_enqueue_observer: None,
            finish_state: Arc::clone(&self.finish_state),
            profile_initialized: false,
            profiles: None,
            pending_chunks_mem_tracker: None,
            pending_payload_mem_tracker: None,
            retained_payload_mem_tracker: None,
            delivery_account: None,
            send_buffer: self.send_buffer.clone(),
            edge_gates: self.edge_gates.clone(),
            compiled_partition: self.compiled_partition.clone().map(|keys| {
                CompiledPartitionState {
                    keys,
                    input_schema: None,
                    instances: None,
                    applicability_instances: None,
                }
            }),
        }))
    }

    fn is_sink(&self) -> bool {
        true
    }
}

struct PendingPayload {
    be_number: i32,
    payload: ExchangeRetainedPayload,
    payload_bytes: usize,
    rows: usize,
}

enum PayloadEnqueue {
    Enqueued,
    NoCapacity(PendingPayload),
    /// The destination's edge was closed by a normal downstream cancellation,
    /// so the payload is dropped rather than parked or sent.
    Discarded,
    /// The encoded payload exceeds this process's unit bound and the chunk has
    /// more than one row. The encoded bytes were dropped and no sequence was
    /// consumed. The caller splits the original chunk and retries.
    Oversized {
        encoded_len: usize,
    },
}

struct DataStreamSinkOperator {
    name: String,
    input: DataStreamSinkFactoryInput,
    task_key: UniqueId,
    transmitter: Arc<dyn ExchangeFrameTransmitter>,
    init_error: Option<ExecutionFailure>,
    driver_id: i32,
    sender_id: i32,
    be_number: i32,
    send_group: Arc<ExchangeSenderGroup>,
    random_next: usize,
    pending_per_dest: Vec<VecDeque<Chunk>>,
    pending_bytes_per_dest: Vec<usize>,
    pending_payloads_per_dest: Vec<Option<PendingPayload>>,
    max_transmit_batched_bytes: usize,
    /// Wire upper bound on one unit payload. Not a memory budget.
    max_unit_payload_bytes: usize,
    finished: AtomicBool,
    aborting: AtomicBool,
    finishing: AtomicBool,
    /// Whether this driver's own finish has already been counted against the
    /// sink's driver set.
    ///
    /// `set_finishing` is retried by the driver for as long as
    /// `finishing_wait` says this operator is still waiting -- which is
    /// exactly what happens while the outbound edge has not been opened yet.
    /// Counting on every retry would let one driver consume the whole set and
    /// latch the sink's one-shot end-of-stream guard, after which no driver
    /// could ever emit end-of-stream and the receiver would wait forever.
    finish_counted: AtomicBool,
    /// Whether this driver was the one that completed the set, remembered so
    /// the retries after the edge opens still know who owes end-of-stream.
    finish_completed_set: AtomicBool,
    /// Whether this driver has handed its destinations the end-of-stream
    /// marker.
    ///
    /// It has to be a latch, because nothing else this operator can read tells
    /// the two sides of that moment apart: "every edge is open and nothing is
    /// parked" is equally true just before the marker is enqueued and just
    /// after. A sink that judged itself finished from those two facts alone
    /// latched `finished` in the window between its edge opening and the
    /// driver's next `set_finishing`, and `set_finishing` then returns early on
    /// `finished` -- so the marker was never sent and the receiver counted
    /// senders until the statement deadline.
    end_of_stream_sent: AtomicBool,
    send_observable: Arc<Observable>,
    error_state: Option<Arc<RuntimeErrorState>>,
    #[cfg(novarocks_dev_controls)]
    writer_diagnostics: Option<crate::runtime::writer_diagnostics::WriterDiagnostics>,
    #[cfg(novarocks_dev_controls)]
    observe_writer_results: bool,
    #[cfg(novarocks_dev_controls)]
    multicast_enqueue_observer: Option<Arc<dyn crate::runtime::exchange::TestEventObserver>>,
    finish_state: Arc<DataStreamSinkFinishState>,
    profile_initialized: bool,
    profiles: Option<crate::runtime::profile::OperatorProfiles>,
    pending_chunks_mem_tracker: Option<Arc<MemTracker>>,
    pending_payload_mem_tracker: Option<Arc<MemTracker>>,
    retained_payload_mem_tracker: Option<Arc<MemTracker>>,
    delivery_account: Option<novarocks_memory::Account>,
    send_buffer: Arc<ExchangeSendBuffer>,
    edge_gates: Option<Arc<ExchangeEdgeGates>>,
    compiled_partition: Option<CompiledPartitionState>,
    construction_factory:
        Option<Arc<dyn crate::exec::pipeline::operator::InputConstructionFactory>>,
    frozen_output: Option<novarocks_local_program::StaticLayout>,
    multicast_branch: bool,
    multicast_measurement: Option<Arc<crate::runtime::task_measurements::OperatorMeasurement>>,
    retained_input: Option<RetainedStreamInput>,
    retained_wire_schema: Option<crate::exec::chunk::ChunkSchemaRef>,
    empty_projection: Option<crate::exec::chunk::ChunkSchemaRef>,
    recipe: Option<Arc<crate::runtime::exchange::online_unit::ExchangeRecipe>>,
    prepared: bool,
    exiting: bool,
    compiled_control: Option<RuntimeKernelControl>,
}

impl OperatorLifecycle for DataStreamSinkOperator {
    fn set_construction_factory(
        &mut self,
        factory: Arc<dyn crate::exec::pipeline::operator::InputConstructionFactory>,
    ) {
        self.construction_factory = Some(factory);
    }
    fn creates_typed_storage(&self) -> bool {
        true
    }

    fn name(&self) -> &str {
        &self.name
    }

    fn set_mem_tracker(&mut self, tracker: Arc<MemTracker>) {
        let pending_chunks = MemTracker::new_child("PendingChunks", &tracker);
        self.pending_chunks_mem_tracker = Some(Arc::clone(&pending_chunks));
        for pending in self.pending_per_dest.iter_mut() {
            for chunk in pending.iter_mut() {
                chunk.transfer_to(&pending_chunks);
            }
        }

        let pending_payloads = MemTracker::new_child("PendingPayloads", &tracker);
        self.pending_payload_mem_tracker = Some(Arc::clone(&pending_payloads));
        for payload in self
            .pending_payloads_per_dest
            .iter_mut()
            .filter_map(|p| p.as_mut())
        {
            payload.payload.transfer_to(Arc::clone(&pending_payloads));
        }

        let send_queue = MemTracker::new_child("RetainedPayloads", &tracker);
        self.retained_payload_mem_tracker = Some(send_queue);
    }

    fn set_profiles(&mut self, profiles: crate::runtime::profile::OperatorProfiles) {
        self.send_group.install_profiles(profiles.clone());
        self.profiles = Some(profiles);
    }

    fn bind_runtime_state(&mut self, state: &RuntimeState) -> ExecutionResult<()> {
        self.error_state = Some(state.error_state());
        if self.multicast_branch {
            self.multicast_measurement = state
                .error_state()
                .execution_measurements()
                .and_then(|task| task.multicast_measurement());
        }
        self.delivery_account = state.query_delivery_account().cloned();
        #[cfg(novarocks_dev_controls)]
        {
            self.writer_diagnostics =
                crate::runtime::writer_diagnostics::WriterDiagnostics::from_runtime(state);
            if self.multicast_branch {
                self.multicast_enqueue_observer = state.exchange_test_observer();
            }
        }
        let mut control = RuntimeKernelControl::new(state.error_state());
        control.bind_runtime_memory(state);
        if let Some(tracker) = &self.pending_chunks_mem_tracker {
            control.bind_mem_tracker(tracker.clone());
        }
        if let Some(factory) = &self.construction_factory {
            control.bind_construction_factory(factory.clone());
        }
        self.compiled_control = Some(control);
        self.be_number = state.instance_ordinal().unwrap_or(0);
        let runtime = state
            .execution_runtime()
            .ok_or(crate::runtime::runtime_state::RuntimeBindingFailure::MissingExecutionRuntime)?;
        self.max_transmit_batched_bytes = runtime.config().exchange_max_transmit_batched_bytes;
        self.max_unit_payload_bytes = runtime.exchange_flow_limits().max_unit_payload_bytes();
        let gates = self
            .edge_gates
            .clone()
            .ok_or_else(|| stream_contract("exchange sender has no frozen Installed barrier"))?;
        let configs = self
            .destinations()
            .iter()
            .filter(|destination| !Self::is_pseudo_destination(destination))
            .map(|destination| {
                Ok(ExchangeStreamSenderConfig {
                    stream: self.stream_for_destination(destination)?,
                    destination: destination.endpoint().clone(),
                    sender_count: destination.sender_count(),
                    sender_id: self.sender_id,
                    backend_number: self.be_number,
                    delivery: self.input.delivery,
                    max_unit_bytes: self.max_unit_payload_bytes,
                    retry_delay: std::time::Duration::from_millis(10),
                })
            })
            .collect::<ExecutionResult<Vec<_>>>()?;
        self.send_group.bind_with_work(
            state.error_state(),
            configs,
            self.transmitter.clone(),
            runtime.exchange_unit_scheduler(),
            gates,
            state.memory_observation(),
            self.delivery_account.as_ref(),
            Some(&self.send_buffer),
        )?;
        Ok(())
    }

    fn prepare(&mut self) -> ExecutionResult<()> {
        if self.prepared {
            return Ok(());
        }
        let factory = self
            .construction_factory
            .as_ref()
            .ok_or(crate::exec::pipeline::operator::ConstructionFailure::MissingOwner)?;
        let output = self
            .frozen_output
            .as_ref()
            .ok_or_else(|| stream_contract("exchange sender has no frozen output declaration"))?;
        let schema = factory.create_compiled_chunk_schema(output)?;
        let partition_schema = if let Some(retained) = &self.retained_input {
            if retained.output_sources.len() != self.input.output_columns.len() {
                return Err(stream_contract(
                    "retained stream output mapping differs from its frozen output",
                ));
            }
            let input = factory.create_compiled_chunk_schema(&retained.layout)?;
            if retained
                .output_sources
                .iter()
                .any(|slot| input.index_of(*slot).is_none())
            {
                return Err(stream_contract(
                    "retained stream output mapping names an absent input",
                ));
            }
            self.retained_wire_schema = Some(Arc::clone(&schema));
            input
        } else {
            Arc::clone(&schema)
        };
        if let Some(partition) = &mut self.compiled_partition {
            partition.input_schema = Some(Arc::clone(&partition_schema));
        }
        if self.multicast_branch
            && self.input.output_columns.is_empty()
            && (!schema.slots().is_empty() || !partition_schema.slots().is_empty())
        {
            self.empty_projection = Some(empty_projection_schema(&schema, factory.as_ref())?);
        }
        self.recipe = Some(
            crate::runtime::exchange::online_unit::prepare_recipe(
                self.empty_projection.as_ref().unwrap_or(&schema),
                &self.input.output_columns,
                factory.as_ref(),
            )
            .map_err(|error| error.into_execution())?,
        );
        self.prepared = true;
        // Align with StarRocks: count actual sink drivers prepared, not planned DOP.
        self.finish_state.register_driver();
        // The factory's shared stream owner registers the one gate observable
        // while binding. Every driver observes that same state transition.
        tracing::debug!(
            "DataStreamSink registered driver: task_key={} driver_id={} dest_node_id={} sender_id={} remaining_drivers={}",
            format_uuid(self.task_key.high(), self.task_key.low()),
            self.driver_id,
            self.input.dest_node_id,
            self.sender_id,
            self.finish_state.remaining_drivers.load(Ordering::SeqCst)
        );
        Ok(())
    }

    #[cfg(test)]
    fn pending_finish(&self) -> Option<crate::exec::pipeline::operator::FinishWatch> {
        (!self.send_group.is_idle()).then(|| {
            crate::exec::pipeline::operator::FinishWatch::Notify(Arc::clone(&self.send_observable))
        })
    }

    fn begin_exit(&mut self) -> ExecutionResult<()> {
        #[cfg(novarocks_dev_controls)]
        self.emit_writer_diagnostic("sink_begin_exit");
        self.exiting = true;
        if !self.finishing.load(Ordering::Acquire) && !self.aborting.load(Ordering::Acquire) {
            self.cancel();
        }
        Ok(())
    }
    fn close(&mut self) -> ExecutionResult<()> {
        self.begin_exit()
    }
    fn observe_exit(&mut self) -> ExitObservation {
        #[cfg(novarocks_dev_controls)]
        self.emit_writer_diagnostic("sink_observe_exit");
        if (self.exiting || self.aborting.load(Ordering::Acquire)) && !self.send_group.is_idle() {
            if tracing::enabled!(tracing::Level::DEBUG) {
                let task = self
                    .error_state
                    .as_ref()
                    .and_then(|state| state.task_identity());
                // Sample only the original frozen sender roster. Busy locks
                // mean unavailable, never an empty group or an exit proof.
                let sender_state = self.send_group.try_diagnostic_state();
                tracing::debug!(?task, task_key = ?self.task_key,
                    driver_id = self.driver_id, dest_node = self.input.dest_node_id,
                    exiting = self.exiting, aborting = self.aborting.load(Ordering::Acquire),
                    finishing = self.finishing.load(Ordering::Acquire), ?sender_state,
                    "DataStreamSink exit remains pending on its original sender group");
            }
            ExitObservation::pending(FinishWatch::Notify(self.send_observable.clone()))
        } else {
            ExitObservation::exited()
        }
    }
    fn cancel(&mut self) {
        #[cfg(novarocks_dev_controls)]
        self.emit_writer_diagnostic("sink_cancel_enter");
        if self.aborting.swap(true, Ordering::AcqRel) {
            return;
        }
        for pending in &mut self.pending_per_dest {
            pending.clear();
        }
        self.pending_bytes_per_dest.fill(0);
        for pending in &mut self.pending_payloads_per_dest {
            *pending = None;
        }
        self.send_group.cancel();
        #[cfg(novarocks_dev_controls)]
        self.emit_writer_diagnostic("sink_cancel_after_stop");
        self.send_observable.defer_notify().arm();
    }
}

impl DataStreamSinkOperator {
    #[cfg(novarocks_dev_controls)]
    fn emit_writer_diagnostic(&self, event: &str) {
        if let Some(scope) = &self.writer_diagnostics {
            scope.emit(event, || format!(
                "task_key={:?} driver_id={} dest_node={} finishing={} aborting={} exiting={} finished={} finish_counted={} last_driver={} remaining_drivers={} end_sent={} pending_chunks={} pending_payloads={} sender_state={}",
                self.task_key, self.driver_id, self.input.dest_node_id,
                self.finishing.load(Ordering::Acquire), self.aborting.load(Ordering::Acquire), self.exiting,
                self.finished.load(Ordering::Acquire), self.finish_counted.load(Ordering::Acquire),
                self.finish_completed_set.load(Ordering::Acquire), self.finish_state.remaining_drivers.load(Ordering::Acquire),
                self.end_of_stream_sent.load(Ordering::Acquire), self.pending_chunk_count_total(), self.pending_payload_count(),
                self.send_group.try_diagnostic_state().unwrap_or_else(|| "unavailable".into())
            ));
        }
    }
    fn stream_for_destination(
        &self,
        destination: &TaskDestination,
    ) -> ExecutionResult<novarocks_execution_contract::ExchangeStreamIdentity> {
        if destination.source_task_key() != self.task_key {
            return Err(stream_contract(
                "exchange destination has another source fragment instance",
            ));
        }
        let source = self
            .error_state
            .as_ref()
            .and_then(|state| state.task_identity())
            .ok_or_else(|| {
                stream_contract("exchange sender requires its original Task identity")
            })?;
        let target = destination.task_identity().ok_or_else(|| {
            stream_contract("exchange destination requires its frozen Task identity")
        })?;
        novarocks_execution_contract::ExchangeStreamIdentity::try_new(
            novarocks_execution_contract::ExchangeSource::new(
                source,
                destination.source_task_key(),
                destination.sender_ordinal(),
            ),
            target,
            *destination.task_key(),
            novarocks_execution_contract::FragmentNodeId::new(self.input.dest_node_id),
        )
        .map_err(stream_contract)
    }

    fn pending_chunk_bytes_total(&self) -> usize {
        self.pending_bytes_per_dest.iter().sum()
    }

    fn pending_chunk_count_total(&self) -> usize {
        self.pending_per_dest.iter().map(VecDeque::len).sum()
    }

    /// The gate of one destination's edge.
    ///
    /// `Ok(None)` means this sink is ungated. An installed gate set that does
    /// not know a destination is a topology error, never an implicit
    /// permission: each destination belongs to exactly one edge, and that is
    /// what keeps a decision about one edge away from another's destinations.
    fn destination_gate(
        &self,
        dest: &TaskDestination,
    ) -> ExecutionResult<Option<Arc<EdgeSendGate>>> {
        let Some(gates) = self.edge_gates.as_ref() else {
            return Ok(None);
        };
        let key = ExchangeDestinationKey::new(*dest.task_key(), self.input.dest_node_id);
        gates
            .gate_for_destination(key)
            .cloned()
            .map(Some)
            .ok_or_else(|| {
                stream_contract(format_args!(
                    "exchange destination {key} is not attributed to any outbound edge of this producer"
                ))
            })
    }

    /// The send state of the destination at `idx` for the read-only
    /// predicates. A destination the gates do not know reports `None`; the
    /// enqueue path is where that becomes an explicit error.
    fn destination_state_at(&self, idx: usize) -> Option<EdgeSendState> {
        let dest = self.destinations().get(idx)?;
        self.destination_gate(dest).ok()?.map(|gate| gate.state())
    }

    /// Whether the destination at `idx` abandoned its frames through a normal
    /// downstream cancellation. Such data is discarded, so it must never hold
    /// this sink open.
    fn destination_withdrawn(&self, idx: usize) -> bool {
        self.destination_state_at(idx) == Some(EdgeSendState::NormallyCanceled)
    }

    /// Whether any destination this sink still owes output to is waiting for
    /// its edge to be opened.
    ///
    /// A producer whose input drains before the coordinator opens its edge is a
    /// normal race, not a failure: the open follows one round trip after every
    /// destination acknowledges creation, and a small fragment can finish
    /// reading in less than that. So finishing waits here rather than failing,
    /// and the driver retries once the edge opens. A blocked driver is polled,
    /// so the wait is bounded even without a wake-up.
    fn awaits_edge_permission(&self) -> bool {
        self.input
            .destinations
            .iter()
            .enumerate()
            .any(|(idx, dest)| {
                !Self::is_pseudo_destination(dest)
                    && self.destination_state_at(idx) == Some(EdgeSendState::AwaitingPermission)
            })
    }

    fn has_pending_chunks(&self) -> bool {
        self.pending_per_dest
            .iter()
            .enumerate()
            .any(|(idx, chunks)| !chunks.is_empty() && !self.destination_withdrawn(idx))
    }

    fn pending_payload_bytes_total(&self) -> usize {
        self.pending_payloads_per_dest
            .iter()
            .map(|p| p.as_ref().map(|v| v.payload_bytes).unwrap_or(0))
            .sum()
    }

    fn pending_payload_count(&self) -> usize {
        self.pending_payloads_per_dest
            .iter()
            .filter(|p| p.is_some())
            .count()
    }

    fn has_pending_payloads(&self) -> bool {
        self.pending_payloads_per_dest
            .iter()
            .enumerate()
            .any(|(idx, payload)| payload.is_some() && !self.destination_withdrawn(idx))
    }

    fn has_pending_data(&self) -> bool {
        self.has_pending_chunks() || self.has_pending_payloads()
    }

    /// Whether this driver still owes its destinations the end-of-stream
    /// marker.
    ///
    /// Only the driver that completed the sink's driver set sends it, so only
    /// that driver can owe it; every other driver's `finish_completed_set` is
    /// false and this is false with it.
    ///
    /// This is output the sink owes exactly like a parked payload, and it is
    /// the one piece of owed output that cannot be derived from edge state or
    /// from what is buffered: an open edge with nothing parked describes both
    /// "the marker has not been sent yet" and "the marker is sent and this sink
    /// is done".
    fn owes_end_of_stream(&self) -> bool {
        self.finish_completed_set.load(Ordering::SeqCst)
            && !self.end_of_stream_sent.load(Ordering::SeqCst)
    }

    fn pending_payloads_can_send(&self) -> bool {
        self.pending_payloads_per_dest
            .iter()
            .enumerate()
            .all(|(index, payload)| payload.is_none() || self.can_flush_parked_payload(index))
    }

    fn can_flush_parked_payload(&self, index: usize) -> bool {
        match self.destination_state_at(index) {
            Some(EdgeSendState::AwaitingPermission) => false,
            Some(EdgeSendState::NormallyCanceled) => true,
            None | Some(EdgeSendState::Open) => self
                .stream_for_destination(&self.destinations()[index])
                .map_or(true, |stream| self.send_group.can_publish(stream)),
        }
    }

    fn should_flush_pending_dest(&self, dest_idx: usize, force: bool) -> bool {
        let Some(pending) = self.pending_per_dest.get(dest_idx) else {
            return false;
        };
        if pending.is_empty() {
            return false;
        }
        if force {
            return true;
        }
        self.pending_bytes_per_dest
            .get(dest_idx)
            .copied()
            .unwrap_or(0)
            >= self.max_transmit_batched_bytes.max(1)
    }

    fn log_need_input_blocked(&self, reason: &str) {
        if !should_log_need_input() {
            return;
        }
        use tracing::debug;
        let retained_bytes = self.send_group.retained_payload_bytes();
        debug!(
            "DataStreamSink need_input blocked: reason={} task_key={} driver_id={} sender_id={} pending_chunk_bytes={} pending_chunks={} pending_payloads={} pending_payload_bytes={} retained_payload_bytes={} finishing={} send_idle={}",
            reason,
            format_uuid(self.task_key.high(), self.task_key.low()),
            self.driver_id,
            self.sender_id,
            self.pending_chunk_bytes_total(),
            self.pending_chunk_count_total(),
            self.pending_payload_count(),
            self.pending_payload_bytes_total(),
            retained_bytes,
            self.finishing.load(Ordering::Acquire),
            self.send_group.is_idle()
        );
    }

    fn current_error(&self) -> Option<ExecutionFailure> {
        if let Some(error) = self.error_state.as_ref().and_then(|state| state.error()) {
            return Some(error);
        }
        if let Some(error) = self.send_group.failure() {
            return Some(error);
        }
        if self.input.delivery
            == novarocks_execution_contract::ExchangeDeliveryRequirement::MustDrain
            && !self.aborting.load(Ordering::Acquire)
            && self.destinations().iter().enumerate().any(|(i, d)| {
                !Self::is_pseudo_destination(d)
                    && self.destination_withdrawn(i)
                    && self
                        .stream_for_destination(d)
                        .is_ok_and(|stream| !self.send_group.has_end(stream))
            })
        {
            return Some(stream_contract(
                "required exchange input withdrew before its End was delivered",
            ));
        }
        None
    }

    fn maybe_mark_finished(&self) -> bool {
        if self.current_error().is_some() {
            return false;
        }
        if self.finished.load(Ordering::Acquire) {
            return true;
        }
        if self.aborting.load(Ordering::Acquire) {
            if self.send_group.is_idle() {
                self.finished.store(true, Ordering::Release);
                return true;
            }
            return false;
        }
        // A destination still awaiting permission is owed its end-of-stream
        // even when no data is parked for it. Finishing without that marker
        // would leave the destination counting senders forever.
        //
        // `owes_end_of_stream` is the same rule for the moment after the edge
        // opens. This predicate is read by `is_finished` and `need_input`,
        // which the scheduler calls between driver turns, so without it the
        // sink declares itself finished as soon as its edge opens -- before the
        // driver has had a turn in which to send the marker, and `set_finishing`
        // returns early once `finished` is latched.
        // A drained buffer is not a completed driver. `set_finishing` may have
        // returned while that buffer was still parked, before this driver
        // could be counted. If a later readiness check finishes it here, the
        // shared count never reaches zero and no driver sends EOS.
        if self.finishing.load(Ordering::Acquire)
            && self.finish_counted.load(Ordering::Acquire)
            && !self.has_pending_data()
            && !self.awaits_edge_permission()
            && !self.owes_end_of_stream()
            && self.send_group.is_idle()
            && self.current_error().is_none()
        {
            if !self.finished.swap(true, Ordering::AcqRel) {
                // The one line that says this sink stopped owing output, and
                // on whose strength the driver terminates. Absent it, a sink
                // that finished with its seal unsent is indistinguishable
                // from one that never got that far.
                tracing::debug!(
                    "DataStreamSink finished: task_key={} driver_id={} dest_node_id={} sender_id={} end_of_stream_sent={} last_driver={}",
                    format_uuid(self.task_key.high(), self.task_key.low()),
                    self.driver_id,
                    self.input.dest_node_id,
                    self.sender_id,
                    self.end_of_stream_sent.load(Ordering::SeqCst),
                    self.finish_completed_set.load(Ordering::SeqCst),
                );
            }
            return true;
        }
        false
    }

    fn init_profile_if_needed(&mut self) {
        if self.profile_initialized {
            return;
        }
        self.profile_initialized = true;

        let channel_num = self.destinations().len() as u128;
        let dest_id = self.input.dest_node_id;
        let part_type = self.input.output_partition_type.display_name();
        if let Some(profile) = self.profiles.as_ref() {
            profile
                .common
                .add_info_string("DestID", format!("{dest_id}"));
            profile.common.add_info_string("PartType", part_type);
            profile.common.counter_add(
                "ChannelNum",
                ProfileUnit::Unit,
                clamp_u128_to_i64(channel_num),
            );
        }
    }

    fn destinations(&self) -> &[TaskDestination] {
        &self.input.destinations
    }

    /// Returns true if the destination at index `i` is a pseudo (pruned-bucket) destination.
    ///
    /// In bucket shuffle joins, FE creates one destination per bucket of the probe-side table.
    /// When predicates prune away all tablets in some buckets, FE still emits destination entries
    /// to keep the bucket index ↔ destination index mapping correct for the hash partitioner,
    /// but marks them with `task_key.lo == -1` and an invalid (zero) port.
    /// No fragment instance runs for these buckets, so the sender must skip them entirely:
    /// no data buffering, no serialization, no EOS packet.
    /// StarRocks BE applies the same `lo == -1` check in DataStreamSender::send_chunk(),
    /// ExchangeSinkOperator::push_chunk(), and Channel::close().
    fn is_pseudo_destination(dest: &TaskDestination) -> bool {
        dest.task_key().low() == -1
    }

    /// Evaluate applicability once over the original payload. Only its TRUE
    /// rows demand key roots; selected INSERT and no-match rows keep their
    /// original payload position without reading a target key.
    fn compiled_partition_keys(
        &mut self,
        ctx: &mut DriverStep<'_>,
        chunk: &Chunk,
    ) -> ExecutionResult<Option<CompiledPartitionBatch>> {
        let Some(state) = self.compiled_partition.as_mut() else {
            return Ok(None);
        };
        ctx.checkpoint()?;
        let control = self
            .compiled_control
            .as_ref()
            .ok_or(crate::exec::pipeline::operator::ConstructionFailure::MissingOwner)?;
        let factory = self
            .construction_factory
            .as_deref()
            .ok_or(crate::exec::pipeline::operator::ConstructionFailure::MissingOwner)?;
        let owner = factory.begin_input_construction(chunk)?;
        let has_nested_dictionary = chunk.chunk_schema().is_typed()
            && crate::exec::chunk::dictionary_hydration_required_observed::<ExecutionFailure, _, _>(
                chunk,
                |_, _, path, _| path.is_empty(),
                |_, path, _| Ok(factory.observe_input_work(1 + path.len())?),
            )?;
        let projection_schema = if has_nested_dictionary {
            Some(state.input_schema.as_ref().ok_or_else(|| {
                stream_contract("compiled partition key input declaration is absent")
            })?)
        } else {
            None
        };
        let input = PartitionExpressionInput {
            source: chunk,
            factory,
            owner: owner.as_ref(),
            control,
            projection_schema,
        };
        let selected_rows = if let Some(applies) = state.keys.applies {
            compiled_instances(
                &mut state.applicability_instances,
                &state.keys.program,
                &[applies],
                control,
            )?;
            let instance = state
                .applicability_instances
                .as_mut()
                .and_then(|items| items.first_mut())
                .ok_or_else(|| {
                    stream_contract("conditional exchange applicability instance is absent")
                })?;
            let array = input.evaluate(instance, applies, None, ctx.value_conversions())?;
            let mask = array
                .as_any()
                .downcast_ref::<BooleanArray>()
                .ok_or_else(|| {
                    stream_contract("conditional exchange applicability is not Boolean")
                })?;
            Some(selected_partition_rows(
                mask,
                chunk.len(),
                owner.as_ref(),
                ctx,
            )?)
        } else {
            None
        };
        let active = selected_rows.as_ref().is_none_or(|rows| !rows.is_empty());
        request_partition_vector::<ArrayRef>(owner.as_ref(), state.keys.sites.len())?;
        request_partition_vector::<novarocks_type_contract::FunctionValueType>(
            owner.as_ref(),
            state.keys.sites.len(),
        )?;
        let mut arrays = Vec::with_capacity(state.keys.sites.len());
        let mut types = Vec::with_capacity(state.keys.sites.len());
        if active {
            compiled_instances(
                &mut state.instances,
                &state.keys.program,
                &state.keys.sites,
                control,
            )?;
            let instances = state
                .instances
                .as_mut()
                .ok_or_else(|| stream_contract("compiled partition key instances are absent"))?;
            for (instance, site) in instances.iter_mut().zip(&state.keys.sites) {
                let ty = root_value_type(&state.keys.program, *site)?;
                let array = input.evaluate(
                    instance,
                    *site,
                    selected_rows.as_deref(),
                    ctx.value_conversions(),
                )?;
                if !state.keys.route.admits_key(array.data_type(), &ty) {
                    return Err(stream_contract(
                        "VARIANT is not supported in HASH_PARTITIONED partition keys",
                    ));
                }
                arrays.push(array);
                types.push(ty);
            }
        }
        ctx.checkpoint()?;
        Ok(Some(CompiledPartitionBatch {
            arrays,
            types,
            selected_rows,
            route: state.keys.route,
            owner,
        }))
    }

    fn partition_chunk(
        &mut self,
        ctx: &mut DriverStep<'_>,
        chunk: &Chunk,
        compiled_keys: Option<&CompiledPartitionBatch>,
    ) -> ExecutionResult<Vec<Vec<Chunk>>> {
        // Get destinations first to avoid borrowing self
        let dests: Vec<TaskDestination> = self.destinations().to_vec();
        if dests.is_empty() {
            return Ok(vec![]);
        }

        if chunk.is_empty() {
            return Ok(vec![Vec::new(); dests.len()]);
        }

        let n = dests.len();
        if let Some(keys) = compiled_keys
            && keys.route.uses_typed_hash()
        {
            let rows =
                instance_partition_rows(keys, chunk, chunk.len(), n, &mut self.random_next, ctx)?;
            let factory = self
                .construction_factory
                .as_deref()
                .ok_or(crate::exec::pipeline::operator::ConstructionFailure::MissingOwner)?;
            request_partition_vector::<Vec<Chunk>>(keys.owner.as_ref(), n)?;
            let mut partitioned = Vec::with_capacity(n);
            for selection in rows {
                if selection.is_empty() {
                    partitioned.push(Vec::new());
                } else {
                    request_partition_vector::<Chunk>(keys.owner.as_ref(), 1)?;
                    partitioned.push(vec![take_partition_rows_created(
                        chunk,
                        &selection,
                        factory,
                        &|| ctx.checkpoint(),
                    )?]);
                }
            }
            return Ok(partitioned);
        }

        match self.input.output_partition_type {
            DataStreamPartitionType::Unpartitioned => {
                // Broadcast to all destinations
                let mut per_dest_chunks: Vec<Vec<Chunk>> = Vec::with_capacity(n);
                for _ in 0..n {
                    per_dest_chunks.push(vec![chunk.clone()]);
                }
                Ok(per_dest_chunks)
            }
            DataStreamPartitionType::Random => {
                // Random partition: use row indices
                let num_rows = chunk.len();
                check_partition_row_extent(num_rows)?;
                let mut partition_row_indices: Vec<Vec<u32>> = vec![Vec::new(); n];

                for row_idx in 0..num_rows {
                    let part_idx = self.random_next % n;
                    self.random_next = self.random_next.wrapping_add(1);
                    partition_row_indices[part_idx].push(row_idx as u32);
                }

                // Create chunks for each partition using Arrow take
                let mut per_dest_chunks: Vec<Vec<Chunk>> = Vec::with_capacity(n);
                for row_indices in partition_row_indices.iter().take(n) {
                    if row_indices.is_empty() {
                        per_dest_chunks.push(Vec::new());
                    } else {
                        let factory = self.construction_factory.as_deref().ok_or(
                            crate::exec::pipeline::operator::ConstructionFailure::MissingOwner,
                        )?;
                        let new_chunk =
                            take_partition_rows_created(chunk, row_indices, factory, &|| {
                                ctx.checkpoint()
                            })?;

                        per_dest_chunks.push(vec![new_chunk]);
                    }
                }
                Ok(per_dest_chunks)
            }
            DataStreamPartitionType::HashPartitioned
            | DataStreamPartitionType::BucketShuffleHashPartitioned => {
                // Use vectorized hash partition without row conversion
                let use_crc32 = matches!(
                    self.input.output_partition_type,
                    DataStreamPartitionType::BucketShuffleHashPartitioned
                );

                let keys = compiled_keys.ok_or_else(|| {
                    stream_contract("HASH_PARTITIONED missing compiled partition keys")
                })?;
                let factory = self
                    .construction_factory
                    .as_deref()
                    .ok_or(crate::exec::pipeline::operator::ConstructionFailure::MissingOwner)?;
                let partition_chunks = partition_chunk_by_hash_arrays_created(
                    chunk,
                    &keys.arrays,
                    |column| {
                        keys.types
                            .get(column)
                            .map(|ty| ty.value_type())
                            .ok_or_else(|| {
                                stream_contract("missing compiled partition key declaration")
                            })
                    },
                    n,
                    use_crc32,
                    factory,
                    &|| ctx.checkpoint(),
                )?;

                // Convert Vec<Chunk> to Vec<Vec<Chunk>>
                let mut per_dest_chunks: Vec<Vec<Chunk>> = Vec::with_capacity(n);
                for part_chunk in partition_chunks {
                    if part_chunk.is_empty() {
                        per_dest_chunks.push(Vec::new());
                    } else {
                        per_dest_chunks.push(vec![part_chunk]);
                    }
                }
                Ok(per_dest_chunks)
            }
        }
    }

    fn try_enqueue_payload(
        &mut self,
        dest: &TaskDestination,
        pending: PendingPayload,
    ) -> ExecutionResult<PayloadEnqueue> {
        let stream = self.stream_for_destination(dest)?;
        if pending.be_number != self.send_group.backend_number(stream)? {
            return Err(stream_contract(
                "encoded exchange backend number differs from its frozen stream metadata",
            ));
        }
        let gate = self.destination_gate(dest)?.ok_or_else(|| {
            stream_contract("exchange publication has no frozen destination gate")
        })?;
        match gate.state() {
            EdgeSendState::AwaitingPermission => {
                return Ok(PayloadEnqueue::NoCapacity(pending));
            }
            EdgeSendState::NormallyCanceled => {
                if self.input.delivery
                    == novarocks_execution_contract::ExchangeDeliveryRequirement::MustDrain
                {
                    return Err(stream_contract(
                        "required exchange destination withdrew before publication",
                    ));
                }
                return Ok(PayloadEnqueue::Discarded);
            }
            EdgeSendState::Open => {}
        }
        let outcome = self.send_group.publish(stream, &pending.payload)?;
        match outcome {
            GroupPublication::Backpressured => Ok(PayloadEnqueue::NoCapacity(pending)),
            GroupPublication::Withdrawn => Ok(PayloadEnqueue::Discarded),
            GroupPublication::Published => {
                if let Some(tracker) = self.retained_payload_mem_tracker.as_ref() {
                    pending.payload.transfer_to(tracker.clone());
                }
                if pending.rows != 0
                    && let Some(measurement) = &self.multicast_measurement
                {
                    measurement.multicast_published(pending.rows as u64);
                }
                if self.multicast_branch
                    && pending.rows != 0
                    && let Some(profile) = self.profiles.as_ref()
                {
                    profile
                        .common
                        .counter_add_unit("RowsPublished", clamp_u128_to_i64(pending.rows as u128));
                }
                #[cfg(novarocks_dev_controls)]
                if pending.rows != 0 {
                    self.observe_first_multicast_enqueue(stream, &gate, pending.rows);
                }
                #[cfg(test)]
                record_payload_identity_for_test(self.task_key, pending.be_number, false);
                Ok(PayloadEnqueue::Enqueued)
            }
        }
    }

    #[cfg(novarocks_dev_controls)]
    fn observe_first_multicast_enqueue(
        &mut self,
        stream: novarocks_execution_contract::ExchangeStreamIdentity,
        gate: &EdgeSendGate,
        rows: usize,
    ) {
        let Some(observer) = self
            .multicast_enqueue_observer
            .take()
            .filter(|observer| observer.is_active())
        else {
            return;
        };
        let source = stream.source();
        let identity = source.task();
        let execution = identity.query_execution_id();
        let task_key = source.task_key();
        let destination_task_key = stream.destination_task_key();
        observer.observe(&format!(
            "{} execution_id={}:{}:{} stage={} task={} backend={} task_key={:x}:{:x} driver_id={} edge_id={} destination_task={} destination_task_key={:x}:{:x} node_id={} rows={rows}",
            novarocks_failpoint::observation_marker::EXCHANGE_MULTICAST_DRIVER_ENQUEUED,
            execution.query_id().high(),
            execution.query_id().low(),
            execution.attempt_id().get(),
            identity.stage_id().get(),
            identity.task_id().get(),
            identity.worker_process_id(),
            task_key.high(),
            task_key.low(),
            self.driver_id,
            gate.edge_id().get(),
            stream.destination(),
            destination_task_key.high(),
            destination_task_key.low(),
            stream.destination_node().get(),
        ));
    }

    fn transmit_partition(
        &mut self,
        dest: &TaskDestination,
        chunk: &Chunk,
    ) -> ExecutionResult<PayloadEnqueue> {
        use tracing::debug;

        self.init_profile_if_needed();
        let destination = UniqueId::new(dest.task_key().high(), dest.task_key().low());
        let row_count = chunk.len();
        debug!(
            "DataStreamSink::transmit_partition: destination_task_key={} node_id={} sender_id={} rows={}",
            destination, self.input.dest_node_id, self.sender_id, row_count
        );

        let factory = self
            .construction_factory
            .as_ref()
            .ok_or(crate::exec::pipeline::operator::ConstructionFailure::MissingOwner)?;
        let projected = if let Some(schema) = &self.empty_projection {
            Some(project_empty_chunk(chunk.len(), schema, factory.as_ref())?)
        } else if !self.input.output_columns.is_empty() {
            let output = self.input.output_columns.as_slice();
            let (sources, wire) = match &self.retained_input {
                Some(input) => (
                    input.output_sources.as_ref(),
                    Some((
                        output,
                        self.retained_wire_schema.as_ref().ok_or_else(|| {
                            stream_contract("retained stream output declaration was not installed")
                        })?,
                    )),
                ),
                None => (output, None),
            };
            Some(project_chunk_by_slot_ids_with_creation(
                chunk,
                sources,
                wire,
                factory.as_ref(),
            )?)
        } else {
            None
        };
        let chunk = projected.as_ref().unwrap_or(chunk);
        let be_number = self.be_number;
        let encode_start = std::time::Instant::now();
        let error_state = self
            .error_state
            .as_ref()
            .ok_or(crate::exec::pipeline::operator::ConstructionFailure::MissingOwner)?;
        let control = RuntimeKernelControl::new(error_state.clone());
        let delivery_account = self.delivery_account.clone();
        let payload =
            crate::exec::pipeline::driver_step::run_work(delivery_account.as_ref(), || {
                crate::runtime::exchange::online_unit::encode(
                    self.recipe.as_deref().ok_or_else(|| {
                        stream_contract(
                            "exchange sender recipe was not installed during preparation",
                        )
                    })?,
                    chunk,
                    factory.as_ref(),
                    &control,
                )
                .map_err(|error| error.into_execution())
            })?;
        let encode_ns = encode_start.elapsed().as_nanos();
        let payload_bytes = payload.len();
        #[cfg(novarocks_dev_controls)]
        if self.observe_writer_results
            && let Some(scope) = self.writer_diagnostics.as_ref()
            && let Some(destination) = dest.task_identity()
            && chunk.len() == 1
            && let [kind, _, _, fragment, ..] = chunk.record_batch().columns()
            && let Some(kind) = kind.as_any().downcast_ref::<arrow::array::Int8Array>()
            && !kind.is_null(0)
            && kind.value(0)
                == novarocks_spi::connector::write_stack::WriterRowKind::CommitFragment.to_wire()
            && let Some(fragment) = fragment
                .as_any()
                .downcast_ref::<arrow::array::BinaryArray>()
            && !fragment.is_null(0)
        {
            scope.observe_fragment_unit(
                destination,
                fragment.value(0),
                payload_bytes,
                self.max_unit_payload_bytes,
            );
        }
        if payload_bytes > self.max_unit_payload_bytes {
            let rows = row_count;
            if rows > 1 {
                // Drop the encoded bytes before any sequence is consumed.
                drop(payload);
                return Ok(PayloadEnqueue::Oversized {
                    encoded_len: payload_bytes,
                });
            }
            return Err(crate::runtime::task::ExecutionFailure::from_domain(
                crate::runtime::task::io::exchange_stream_sender::ExchangeUnitSenderError::UnitTooLarge,
            ));
        }
        let payload_capacity_bytes = payload.capacity().max(payload_bytes);

        if let Some(profile) = self.profiles.as_ref() {
            profile.common.counter_add(
                "OverallTime",
                ProfileUnit::TimeNs,
                clamp_u128_to_i64(encode_ns),
            );
            profile.common.counter_add(
                "SerializeChunkTime",
                ProfileUnit::TimeNs,
                clamp_u128_to_i64(encode_ns),
            );
            profile.common.counter_add(
                "SerializedBytes",
                ProfileUnit::Bytes,
                clamp_u128_to_i64(payload_bytes as u128),
            );
        }

        let accounting = self
            .pending_payload_mem_tracker
            .as_ref()
            .map(|tracker| TrackedBytes::new(payload_capacity_bytes, Arc::clone(tracker)));
        let mut retained = ExchangeRetainedPayload::new(payload, accounting);
        if !retained.charge_send_buffer(&self.send_buffer) {
            return Err(crate::runtime::task::ExecutionFailure::from_domain(
                novarocks_execution_contract::ordered_retained_stream::StreamError::MetadataArithmetic,
            ));
        }
        let payload = PendingPayload {
            be_number,
            payload: retained,
            payload_bytes,
            rows: row_count,
        };

        match self.try_enqueue_payload(dest, payload)? {
            PayloadEnqueue::Enqueued => {
                debug!(
                    "DataStreamSink::transmit_partition enqueued: destination_task_key={} node_id={} bytes={}",
                    destination, self.input.dest_node_id, payload_bytes
                );
                Ok(PayloadEnqueue::Enqueued)
            }
            PayloadEnqueue::Discarded => {
                debug!(
                    "DataStreamSink::transmit_partition discarded: destination_task_key={} node_id={} bytes={} reason=destination_cancelled_normally",
                    destination, self.input.dest_node_id, payload_bytes
                );
                Ok(PayloadEnqueue::Discarded)
            }
            PayloadEnqueue::NoCapacity(payload) => {
                // Parking this unit ends the current production step. The
                // original stream will check again if it later publishes it.
                crate::exec::pipeline::driver_step::check_work(delivery_account.as_ref())?;
                Ok(PayloadEnqueue::NoCapacity(payload))
            }
            PayloadEnqueue::Oversized { .. } => Err(stream_contract(
                "parked exchange payload cannot request another row split",
            )),
        }
    }

    /// Drops everything still owed to one abandoned destination: its buffered
    /// chunks, their byte accounting, and its single parked payload.
    fn requeue_encoded_oversize(
        &mut self,
        dest_idx: usize,
        chunk: Chunk,
        encoded_len: usize,
    ) -> ExecutionResult<()> {
        let rows = chunk.len();
        if rows <= 1 {
            return Err(crate::runtime::task::ExecutionFailure::from_domain(
                crate::runtime::task::io::exchange_stream_sender::ExchangeUnitSenderError::UnitTooLarge,
            ));
        }
        let per_row = encoded_len.div_ceil(rows).max(1);
        let rows_per_slice = (self.max_unit_payload_bytes / per_row).max(1);
        let factory = self
            .construction_factory
            .as_ref()
            .ok_or(crate::exec::pipeline::operator::ConstructionFailure::MissingOwner)?;
        let split = split_oversized_chunks_with_creation(
            vec![chunk],
            1,
            Some(rows_per_slice),
            factory.as_ref(),
        )?;
        if split.chunks.len() <= 1 {
            return Err(crate::runtime::task::ExecutionFailure::from_domain(
                crate::runtime::task::io::exchange_stream_sender::ExchangeUnitSenderError::UnitTooLarge,
            ));
        }
        let mut slices = split.chunks;
        if let Some(tracker) = self.pending_chunks_mem_tracker.as_ref() {
            for slice in slices.iter_mut() {
                slice.transfer_to(tracker);
            }
        }
        let added = slices
            .iter()
            .map(|slice| slice.record_batch().get_array_memory_size())
            .sum::<usize>();
        let pending = self
            .pending_per_dest
            .get_mut(dest_idx)
            .ok_or_else(|| stream_contract("pending buffer index out of range"))?;
        for slice in slices.into_iter().rev() {
            pending.push_front(slice);
        }
        if let Some(total) = self.pending_bytes_per_dest.get_mut(dest_idx) {
            *total = total.saturating_add(added);
        }
        Ok(())
    }

    fn discard_pending_for_dest(&mut self, dest_idx: usize) {
        if let Some(chunks) = self.pending_per_dest.get_mut(dest_idx) {
            chunks.clear();
        }
        if let Some(bytes) = self.pending_bytes_per_dest.get_mut(dest_idx) {
            *bytes = 0;
        }
        if let Some(payload) = self.pending_payloads_per_dest.get_mut(dest_idx) {
            *payload = None;
        }
    }

    fn ensure_pending_buffers_initialized(&mut self) {
        let dest_count = self.destinations().len();
        if self.pending_per_dest.len() == dest_count {
            return;
        }
        self.pending_per_dest = (0..dest_count).map(|_| VecDeque::new()).collect();
        self.pending_bytes_per_dest = vec![0; dest_count];
        self.pending_payloads_per_dest = (0..dest_count).map(|_| None).collect();
    }

    #[cfg(test)]
    fn buffer_chunk(&mut self, chunk: Chunk) -> ExecutionResult<()> {
        let control = self
            .error_state
            .clone()
            .ok_or(crate::exec::pipeline::operator::ConstructionFailure::MissingOwner)?;
        let mut work =
            crate::exec::pipeline::driver_step::DriverTurn::new(std::num::NonZeroU64::MIN);
        let mut value_conversions =
            novarocks_value_arrays::decode::ValueConversionContext::default();
        let mut ctx = DriverStep::new(&control, &mut work, &mut value_conversions);
        self.buffer_chunk_with_keys(&mut ctx, chunk, None)
    }

    fn buffer_chunk_with_keys(
        &mut self,
        ctx: &mut DriverStep<'_>,
        chunk: Chunk,
        compiled_keys: Option<CompiledPartitionBatch>,
    ) -> ExecutionResult<()> {
        self.ensure_pending_buffers_initialized();
        let dests = self.destinations().to_vec();
        let per_dest_chunks = self.partition_chunk(ctx, &chunk, compiled_keys.as_ref())?;
        for (i, chunks) in per_dest_chunks.into_iter().enumerate() {
            if chunks.is_empty() || Self::is_pseudo_destination(&dests[i]) {
                continue;
            }
            // Memory estimate is an efficiency granularity. It never exceeds
            // this process's unit payload bound. Encoding can still overshoot,
            // and that path splits again by encoded size.
            let max_chunk_bytes =
                OVERSIZED_CHUNK_SPLIT_TARGET_BYTES.min(self.max_unit_payload_bytes.max(1));
            let factory = self
                .construction_factory
                .as_ref()
                .ok_or(crate::exec::pipeline::operator::ConstructionFailure::MissingOwner)?;
            let split = split_oversized_chunks_with_creation(
                chunks,
                max_chunk_bytes,
                None,
                factory.as_ref(),
            )?;
            let mut chunks = split.chunks;
            if let Some(tracker) = self.pending_chunks_mem_tracker.as_ref() {
                for chunk in chunks.iter_mut() {
                    chunk.transfer_to(tracker);
                }
            }
            let bytes = chunks
                .iter()
                .map(|c| c.record_batch().get_array_memory_size())
                .sum::<usize>();
            self.pending_per_dest[i].extend(chunks);
            self.pending_bytes_per_dest[i] = self.pending_bytes_per_dest[i].saturating_add(bytes);
        }
        Ok(())
    }

    fn drain_pending_chunk(&mut self, dest_idx: usize) -> ExecutionResult<Option<Chunk>> {
        let pending = self
            .pending_per_dest
            .get_mut(dest_idx)
            .ok_or_else(|| stream_contract("pending buffer index out of range"))?;
        let Some(chunk) = pending.pop_front() else {
            return Ok(None);
        };
        let bytes = chunk.record_batch().get_array_memory_size();
        if let Some(total) = self.pending_bytes_per_dest.get_mut(dest_idx) {
            *total = total.saturating_sub(bytes);
        }
        // Each original chunk is one independently decodable Unit. Remaining
        // chunks stay queued under the existing sender backpressure owner.
        Ok(Some(chunk))
    }

    fn can_start_publication(&self) -> bool {
        self.send_buffer.can_start_publication()
    }

    fn flush_pending(&mut self, force: bool) -> ExecutionResult<()> {
        self.ensure_pending_buffers_initialized();
        let mut destinations = self
            .destinations()
            .iter()
            .cloned()
            .map(|destination| (destination, false))
            .collect::<Vec<_>>();
        // Every staged allocation has already started publication. Move or
        // discard it even if its output is now at the soft threshold.
        for (index, (destination, retried)) in destinations.iter_mut().enumerate() {
            if Self::is_pseudo_destination(destination) {
                continue;
            }
            if self.destination_state_at(index) == Some(EdgeSendState::NormallyCanceled) {
                if self.input.delivery
                    == novarocks_execution_contract::ExchangeDeliveryRequirement::MustDrain
                {
                    return Err(stream_contract(
                        "required exchange input withdrew while output was pending",
                    ));
                }
                self.discard_pending_for_dest(index);
                continue;
            }
            if let Some(payload) = self.pending_payloads_per_dest[index].take() {
                let outcome = self.try_enqueue_payload(destination, payload)?;
                self.settle_enqueue(index, outcome)?;
                *retried = true;
            }
        }

        let broadcast = self.input.output_partition_type == DataStreamPartitionType::Unpartitioned;
        if broadcast && !self.can_start_publication() {
            return Ok(());
        }
        for (index, (destination, retried)) in destinations.iter().enumerate() {
            if Self::is_pseudo_destination(destination)
                || (force && *retried)
                || self.pending_payloads_per_dest[index].is_some()
                || self.destination_withdrawn(index)
            {
                continue;
            }
            if !broadcast && !self.can_start_publication() {
                return Ok(());
            }
            self.flush_one_unit(index, destination, force)?;
        }
        Ok(())
    }

    fn flush_one_unit(
        &mut self,
        index: usize,
        destination: &TaskDestination,
        force: bool,
    ) -> ExecutionResult<()> {
        while self.should_flush_pending_dest(index, force) {
            let Some(chunk) = self.drain_pending_chunk(index)? else {
                break;
            };
            let outcome = self.transmit_partition(destination, &chunk)?;
            if let PayloadEnqueue::Oversized { encoded_len } = outcome {
                self.requeue_encoded_oversize(index, chunk, encoded_len)?;
                if force {
                    // The first original slice is runnable on the next
                    // finishing step and has not consumed a sequence.
                    break;
                }
                continue;
            }
            self.settle_enqueue(index, outcome)?;
            break;
        }
        Ok(())
    }

    fn settle_enqueue(&mut self, index: usize, outcome: PayloadEnqueue) -> ExecutionResult<()> {
        match outcome {
            PayloadEnqueue::Enqueued => {}
            PayloadEnqueue::Discarded => self.discard_pending_for_dest(index),
            PayloadEnqueue::NoCapacity(payload) => {
                self.pending_payloads_per_dest[index] = Some(payload);
            }
            PayloadEnqueue::Oversized { .. } => {
                return Err(stream_contract(
                    "parked exchange payload cannot request another row split",
                ));
            }
        }
        Ok(())
    }

    fn pending_chunks_can_encode(&self, force: bool) -> bool {
        self.can_start_publication()
            && (0..self.pending_per_dest.len()).any(|index| {
                self.pending_payloads_per_dest[index].is_none()
                    && !self.destination_withdrawn(index)
                    && self.should_flush_pending_dest(index, force)
            })
    }

    fn end_can_publish(&self) -> bool {
        !self.awaits_edge_permission()
            && self
                .destinations()
                .iter()
                .enumerate()
                .all(|(index, destination)| {
                    Self::is_pseudo_destination(destination)
                        || self.destination_withdrawn(index)
                        || self
                            .stream_for_destination(destination)
                            .map_or(true, |stream| self.send_group.can_publish(stream))
                })
    }

    /// Hands every destination this sink still owes one the end-of-stream
    /// marker.
    ///
    /// Only the driver that completed the sink's driver set calls it, and only
    /// once every edge is open and nothing is parked -- so a destination
    /// skipped here is skipped for a reason that is permanent (it is a pruned
    /// pseudo destination, or it withdrew), never because it is not ready yet.
    /// That is what makes it sound to latch "the seal is sent" on return.
    fn send_eos(&mut self) -> ExecutionResult<()> {
        // The latched last-driver verdict survives every continuation. Once
        // every exact destination received its marker, no later poll resends it.
        if self.end_of_stream_sent.load(Ordering::Acquire) {
            return Ok(());
        }
        self.ensure_pending_buffers_initialized();
        let dests: Vec<TaskDestination> = self.destinations().to_vec();
        let mut sealed = 0_usize;
        let mut skipped = 0_usize;
        for (i, dest) in dests.iter().enumerate() {
            // No fragment instance is running for pseudo destinations — do not send EOS.
            if Self::is_pseudo_destination(dest) {
                skipped += 1;
                continue;
            }
            match self.destination_state_at(i) {
                // A destination that left normally is not owed an
                // end-of-stream marker either.
                Some(EdgeSendState::NormallyCanceled) => {
                    if self.input.delivery
                        == novarocks_execution_contract::ExchangeDeliveryRequirement::MustDrain
                        && !self.send_group.has_end(self.stream_for_destination(dest)?)
                    {
                        return Err(stream_contract(
                            "required exchange input withdrew before End admission",
                        ));
                    }
                    self.discard_pending_for_dest(i);
                    skipped += 1;
                    continue;
                }
                // End-of-stream is output like any other frame, so it needs
                // permission. The caller checks that no edge awaits permission
                // before it calls this, and an edge never returns to awaiting
                // permission once it leaves that state -- so this is
                // unreachable, and it is refused rather than skipped: sealing
                // some destinations and silently not others would latch "the
                // seal is sent" over a sender the receiver keeps counting.
                Some(EdgeSendState::AwaitingPermission) => {
                    return Err(stream_contract(format_args!(
                        "exchange send EOS reached destination {} whose edge is still awaiting permission",
                        dest.task_key()
                    )));
                }
                None | Some(EdgeSendState::Open) => {}
            }
            let stream = self.stream_for_destination(dest)?;
            if self.destination_gate(dest)?.is_none() {
                return Err(stream_contract(
                    "exchange End has no frozen destination gate",
                ));
            }
            match self.send_group.finish(stream)? {
                GroupPublication::Published => {
                    sealed += 1;
                    #[cfg(test)]
                    record_payload_identity_for_test(
                        self.task_key,
                        self.send_group.backend_number(stream)?,
                        true,
                    );
                }
                GroupPublication::Withdrawn => skipped += 1,
                GroupPublication::Backpressured => return Ok(()),
            }
        }
        // Latched only now that every destination this sink owes has its
        // marker: the receiver's sender count closes on this and on nothing
        // else, so the latch has to describe the send that happened rather
        // than the intent to send.
        self.end_of_stream_sent.store(true, Ordering::SeqCst);
        tracing::debug!(
            "DataStreamSink end-of-stream sent: task_key={} driver_id={} dest_node_id={} sender_id={} sealed={} skipped={}",
            format_uuid(self.task_key.high(), self.task_key.low()),
            self.driver_id,
            self.input.dest_node_id,
            self.sender_id,
            sealed,
            skipped,
        );
        Ok(())
    }
}

impl InputEncodingPolicy for DataStreamSinkOperator {
    fn retains_encoded_path(
        &self,
        value: crate::exec::pipeline::operator::EncodedValueOccurrence<'_>,
    ) -> bool {
        if self
            .compiled_partition
            .as_ref()
            .is_some_and(|state| state.keys.route.uses_typed_hash())
        {
            // The selected key evaluator and decoder own reachability. Eager
            // Transform hydration must not inspect excluded dictionary rows.
            return true;
        }
        // The online writer flattens each admitted nested occurrence only
        // after partitioning and selecting the actual outgoing row window.
        self.retains_encoded_column(value.slot, value.carrier)
    }
    fn retains_encoded_column(&self, _slot_id: SlotId, data_type: &DataType) -> bool {
        is_low_cardinality_exchange_dictionary(data_type)
            && matches!(
                self.input.output_partition_type,
                DataStreamPartitionType::Unpartitioned
                    | DataStreamPartitionType::Random
                    | DataStreamPartitionType::HashPartitioned
                    | DataStreamPartitionType::BucketShuffleHashPartitioned
            )
    }
}
impl DataStreamSinkOperator {
    fn input_admissible(&self) -> bool {
        if self.aborting.load(Ordering::Acquire) {
            return false;
        }
        if self.maybe_mark_finished() {
            return false;
        }
        if self.finishing.load(Ordering::Acquire) {
            let ready = !self.has_pending_data() && self.send_group.is_idle();
            if !ready {
                self.log_need_input_blocked("finishing_wait");
            }
            return ready;
        }
        if self.has_pending_payloads() && !self.pending_payloads_can_send() {
            self.log_need_input_blocked("pending_payloads");
            return false;
        }

        self.can_start_publication()
    }
    fn advance_finish(&mut self) -> ExecutionResult<()> {
        use tracing::debug;
        #[cfg(novarocks_dev_controls)]
        self.emit_writer_diagnostic("sink_advance_finish_enter");

        if self.aborting.load(Ordering::Acquire) {
            return Ok(());
        }

        if let Some(err) = self.init_error.as_ref() {
            return Err(err.clone());
        }
        if self.finished.load(Ordering::Acquire) {
            return Ok(());
        }
        if let Some(err) = self.current_error() {
            return Err(err);
        }
        self.init_profile_if_needed();
        self.finishing.store(true, Ordering::Release);

        debug!(
            "DataStreamSink set_finishing: task_key={} driver_id={} dest_node_id={} sender_id={} be_number={} destinations={} pending_dests={} pending_chunk_bytes_total={} pending_payload_bytes_total={}",
            format_uuid(self.task_key.high(), self.task_key.low()),
            self.driver_id,
            self.input.dest_node_id,
            self.sender_id,
            self.be_number,
            self.destinations().len(),
            self.pending_per_dest.len(),
            self.pending_chunk_bytes_total(),
            self.pending_payload_bytes_total()
        );

        self.flush_pending(true)?;
        // The gate state per outbound edge, and the state of the gate each
        // destination of THIS sink resolves to. A sink that waits forever is
        // waiting on one of these, and without both halves it cannot be told
        // apart from a sink whose edge opened but whose data never drained.
        debug!(
            "DataStreamSink finishing gates: task_key={} driver_id={} dest_node_id={} edges={:?} destination_gates={:?} awaits_permission={} has_pending_data={}",
            format_uuid(self.task_key.high(), self.task_key.low()),
            self.driver_id,
            self.input.dest_node_id,
            self.edge_gates
                .as_ref()
                .map(|gates| gates.edges().collect::<Vec<_>>()),
            self.destinations()
                .iter()
                .enumerate()
                .map(|(idx, dest)| (
                    dest.task_key().low(),
                    Self::is_pseudo_destination(dest),
                    self.destination_state_at(idx)
                ))
                .collect::<Vec<_>>(),
            self.awaits_edge_permission(),
            self.has_pending_data(),
        );
        // A driver holding rows is not finished, whatever the driver set's
        // arithmetic says.
        //
        // The pending buffers are per driver, but the end-of-stream is per
        // sender: whichever driver completes the set sends one marker for all
        // of them, and the receiver's sender count closes on that one marker.
        // A driver that counted itself while still holding rows would let a
        // sibling seal the sender over frames nobody has sent, and the
        // receiver would report the exchange complete and silently short --
        // no error anywhere, just fewer rows.
        //
        // So the count means "this driver has handed over everything it
        // holds", which is what earns the last-driver verdict the right to
        // speak for the others. `finishing_wait` already reports owed output
        // for a driver with pending data and parks one whose edge is still
        // closed, so returning here costs a turn, not the rows. Permission
        // deliberately does not withhold the count: an edge that is closed
        // with nothing behind it owes nothing, and withholding on that would
        // stall the seal on a driver that has no rows to lose.
        if self.has_pending_data() {
            return Ok(());
        }
        // One driver reports its own finish exactly once, however many times
        // the driver retries this call while waiting for its edge to open.
        let is_last_driver = if self.finish_counted.swap(true, Ordering::SeqCst) {
            self.finish_completed_set.load(Ordering::SeqCst)
        } else {
            let completed_set = self.finish_state.driver_finished();
            self.finish_completed_set
                .store(completed_set, Ordering::SeqCst);
            completed_set
        };
        debug!(
            "DataStreamSink finishing progressed: task_key={} driver_id={} dest_node_id={} sender_id={} last_driver={} (only last driver sends EOS)",
            format_uuid(self.task_key.high(), self.task_key.low()),
            self.driver_id,
            self.input.dest_node_id,
            self.sender_id,
            is_last_driver
        );
        if !is_last_driver {
            return Ok(());
        }
        // The marker is output like any other frame, so it needs this
        // driver's edges open. The last-driver verdict is latched, so
        // returning here keeps it for the retry that `finishing_wait` asks
        // for. Pending data needs no second check: no driver reaches the
        // count while it still holds any.
        if self.awaits_edge_permission() {
            return Ok(());
        }
        self.send_eos()?;
        #[cfg(novarocks_dev_controls)]
        self.emit_writer_diagnostic("sink_end_publication_returned");
        self.maybe_mark_finished();
        Ok(())
    }
    fn next_work(&self, observed_generation: u64) -> NextStep {
        if self.aborting.load(Ordering::Acquire) {
            return NextStep::Finished;
        }
        let finishing = self.finishing.load(Ordering::Acquire);
        // A non-last drained driver owes no sender EOS. The last driver keeps
        // the mandatory marker until its exact destinations permit it.
        if finishing
            && self.finish_counted.load(Ordering::Acquire)
            && !self.has_pending_data()
            && !self.owes_end_of_stream()
        {
            return NextStep::Finished;
        }
        if self.pending_chunks_can_encode(finishing)
            || self
                .pending_payloads_per_dest
                .iter()
                .enumerate()
                .any(|(index, payload)| payload.is_some() && self.can_flush_parked_payload(index))
            || (finishing
                && !self.has_pending_data()
                && self.owes_end_of_stream()
                && self.end_can_publish())
        {
            return NextStep::Runnable;
        }
        if !finishing && self.input_admissible() {
            return NextStep::NeedInput;
        }
        NextStep::Wait(WaitFact {
            reason: if finishing {
                WaitReason::Finish
            } else {
                WaitReason::Output
            },
            observable: self.send_observable.clone(),
            observed_generation,
            deadline: None,
        })
    }
}
impl SinkKernel for DataStreamSinkOperator {
    fn control_observable(&self) -> Option<Arc<Observable>> {
        Some(self.send_observable.clone())
    }
    fn poll_control(&mut self, _: &mut DriverStep<'_>) -> ExecutionResult<ControlStep> {
        if let Some(error) = self.current_error() {
            return Err(error);
        }
        if !self.destinations().is_empty()
            && self.destinations().iter().enumerate().all(|(index, dest)| {
                Self::is_pseudo_destination(dest) || self.destination_withdrawn(index)
            })
        {
            self.cancel();
            if self.multicast_branch
                && let Some(profile) = self.profiles.as_ref()
                && !self
                    .finish_state
                    .withdrawal_recorded
                    .swap(true, Ordering::AcqRel)
            {
                profile.common.counter_add_unit("BranchWithdrawn", 1);
            }
            return Ok(ControlStep::Withdrawn);
        }
        Ok(ControlStep::Active)
    }
    fn admission(
        &self,
        _: &mut DriverStep<'_>,
        _: &RawInput,
    ) -> ExecutionResult<Option<AdmissionNext>> {
        if !self.prepared {
            return Err(crate::exec::pipeline::operator::ConstructionFailure::MissingOwner.into());
        }
        if let Some(error) = self.current_error() {
            return Err(error);
        }
        let observed_generation = self.send_observable.generation();
        if self.input_admissible() {
            Ok(None)
        } else {
            Ok(Some(AdmissionNext::Wait(WaitFact {
                reason: WaitReason::Output,
                observable: self.send_observable.clone(),
                observed_generation,
                deadline: None,
            })))
        }
    }
    fn consume(
        &mut self,
        _ctx: &mut DriverStep<'_>,
        chunk: PreparedInput,
    ) -> ExecutionResult<SinkStep> {
        let generation = self.send_observable.generation();
        let rows = chunk.chunk().len() as u64;
        let chunk = chunk.into_uncovered_chunk()?;
        if !self.prepared {
            return Err(crate::exec::pipeline::operator::ConstructionFailure::MissingOwner.into());
        }
        if self.aborting.load(Ordering::Acquire) {
            return Err(novarocks_functions::KernelFailure::Cancelled.into());
        }
        if let Some(err) = self.init_error.as_ref() {
            return Err(err.clone());
        }
        if self.finished.load(Ordering::Acquire) {
            return Ok(SinkStep::new(self.next_work(generation), 0));
        }
        if let Some(err) = self.current_error() {
            return Err(err);
        }
        self.init_profile_if_needed();
        self.flush_pending(false)?;
        if chunk.is_empty() {
            return Ok(SinkStep::new(self.next_work(generation), 0));
        }
        let compiled_keys = self.compiled_partition_keys(_ctx, &chunk)?;
        self.buffer_chunk_with_keys(_ctx, chunk, compiled_keys)?;
        self.flush_pending(false)?;
        Ok(SinkStep::new(self.next_work(generation), rows))
    }
    fn poll(&mut self, _: &mut DriverStep<'_>) -> ExecutionResult<SinkStep> {
        let generation = self.send_observable.generation();
        if let Some(error) = self.current_error() {
            return Err(error);
        }
        if self.finishing.load(Ordering::Acquire) {
            self.advance_finish()?;
        } else {
            self.flush_pending(false)?;
        }
        Ok(SinkStep::new(self.next_work(generation), 0))
    }
    fn finish(&mut self, ctx: &mut DriverStep<'_>) -> ExecutionResult<SinkStep> {
        self.finishing.store(true, Ordering::Release);
        SinkKernel::poll(self, ctx)
    }
}

struct DataStreamSinkFinishState {
    remaining_drivers: AtomicUsize,
    force_eos_sent: AtomicBool,
    withdrawal_recorded: AtomicBool,
}

impl Default for DataStreamSinkFinishState {
    fn default() -> Self {
        Self {
            remaining_drivers: AtomicUsize::new(0),
            force_eos_sent: AtomicBool::new(false),
            withdrawal_recorded: AtomicBool::new(false),
        }
    }
}

impl DataStreamSinkFinishState {
    fn register_driver(&self) {
        self.remaining_drivers.fetch_add(1, Ordering::SeqCst);
    }

    fn driver_finished(&self) -> bool {
        let mut current = self.remaining_drivers.load(Ordering::SeqCst);
        loop {
            if current == 0 {
                // Should not happen; allow only one EOS to avoid hangs.
                return !self.force_eos_sent.swap(true, Ordering::SeqCst);
            }
            match self.remaining_drivers.compare_exchange(
                current,
                current - 1,
                Ordering::SeqCst,
                Ordering::SeqCst,
            ) {
                Ok(_) => return current == 1,
                Err(next) => current = next,
            }
        }
    }
}

/// Efficiency granularity for the memory estimate split. It is not a wire
/// guarantee: the caller caps it by the unit payload bound, and an encoded
/// payload that still exceeds that bound is split again by row.
const OVERSIZED_CHUNK_SPLIT_TARGET_BYTES: usize = 16 * 1024 * 1024;

/// Slice each chunk that exceeds `target_bytes` in memory into a series of
/// smaller chunks whose individual in-memory size sits at or below the
/// target. The split row count is derived from the chunk's average per-row
/// memory footprint, so wide rows yield smaller slices and narrow rows yield
/// larger ones. Chunks already under the target are returned untouched.
fn split_oversized_chunks_core<E>(
    chunks: Vec<Chunk>,
    target_bytes: usize,
    rows_per_slice_override: Option<usize>,
    mut initial: impl FnMut(usize) -> Result<(), E>,
    mut before_push: impl FnMut(&Vec<Chunk>) -> Result<(), E>,
    mut measure: impl FnMut(&Chunk) -> Result<(usize, usize), E>,
    mut slice: impl FnMut(&Chunk, usize, usize) -> Result<Chunk, E>,
) -> Result<Vec<Chunk>, E> {
    let target_bytes = target_bytes.max(1);
    initial(chunks.len())?;
    let mut out = Vec::with_capacity(chunks.len());
    for chunk in chunks {
        let (bytes, rows) = measure(&chunk)?;
        if rows <= 1 || (rows_per_slice_override.is_none() && bytes <= target_bytes) {
            before_push(&out)?;
            out.push(chunk);
            continue;
        }
        // ceil_div(bytes, target_bytes) — number of slices needed for the
        // chunk to fit under the target. `bytes_per_row` is the implied
        // per-row footprint; rows_per_slice is sized so that one slice is
        // ~target_bytes. An encoded-size retry passes the row count directly.
        let bytes_per_row = bytes.div_ceil(rows).max(1);
        let rows_per_slice = rows_per_slice_override
            .unwrap_or_else(|| target_bytes / bytes_per_row)
            .max(1);
        let mut offset = 0;
        while offset < rows {
            let len = rows_per_slice.min(rows - offset);
            let value = slice(&chunk, offset, len)?;
            before_push(&out)?;
            out.push(value);
            offset += len;
        }
    }
    Ok(out)
}

fn empty_projection_schema(
    source: &crate::exec::chunk::ChunkSchemaRef,
    factory: &dyn crate::exec::pipeline::operator::InputConstructionFactory,
) -> ExecutionResult<crate::exec::chunk::ChunkSchemaRef> {
    use crate::exec::chunk::ChunkSchema;
    use crate::exec::pipeline::operator::ConstructionFailure;
    use novarocks_type_contract::owned_resources::layout::arc_layout;

    let owner = factory.begin_typed_construction(source)?;
    let schema = ChunkSchema::try_new_typed_observed::<ConstructionFailure>(
        Vec::new(),
        owner.storage_lifetime(),
        |layout| owner.request(layout),
        |units| factory.observe_input_work(units),
    )?;
    owner.request(
        arc_layout(std::alloc::Layout::new::<ChunkSchema>()).map_err(ConstructionFailure::from)?,
    )?;
    Ok(Arc::new(schema))
}

fn project_empty_chunk(
    rows: usize,
    schema: &crate::exec::chunk::ChunkSchemaRef,
    factory: &dyn crate::exec::pipeline::operator::InputConstructionFactory,
) -> ExecutionResult<Chunk> {
    use crate::exec::pipeline::operator::ConstructionFailure;

    let owner = factory.begin_typed_construction(schema)?;
    Ok(Chunk::try_new_typed_with_columns_owned_observed::<
        ConstructionFailure,
        _,
    >(
        schema.clone(),
        Vec::new(),
        rows,
        owner.storage_lifetime(),
        |step| owner.observe(0, &[], step),
    )?)
}

fn project_chunk_by_slot_ids_with_creation(
    chunk: &Chunk,
    slot_ids: &[SlotId],
    wire: Option<(&[SlotId], &crate::exec::chunk::ChunkSchemaRef)>,
    factory: &dyn crate::exec::pipeline::operator::InputConstructionFactory,
) -> ExecutionResult<Chunk> {
    use crate::exec::chunk::{ArrayNormalizationStep, ChunkSchema, ChunkSlotSchema};
    use crate::exec::pipeline::operator::ConstructionFailure;
    use novarocks_type_contract::owned_resources::layout::{LayoutResourceError, arc_layout};
    if slot_ids.is_empty() {
        return Ok(chunk.clone());
    }
    let owner = factory.begin_input_construction(chunk)?;
    let storage = chunk.source_storage_lifetime_observed(owner.storage_lifetime(), |layout| {
        owner.request(layout)
    })?;
    owner.request(
        std::alloc::Layout::array::<ChunkSlotSchema>(slot_ids.len())
            .map_err(|_| LayoutResourceError::Arithmetic)
            .map_err(ConstructionFailure::from)?,
    )?;
    let mut slots = Vec::with_capacity(slot_ids.len());
    owner.request(
        std::alloc::Layout::array::<ArrayRef>(slot_ids.len())
            .map_err(|_| LayoutResourceError::Arithmetic)
            .map_err(ConstructionFailure::from)?,
    )?;
    let mut columns = Vec::with_capacity(slot_ids.len());
    for (ordinal, slot_id) in slot_ids.iter().enumerate() {
        owner.observe(
            0,
            &[],
            ArrayNormalizationStep::InspectConstructionWork { units: 1 },
        )?;
        let index = chunk.chunk_schema().index_of(*slot_id).ok_or_else(|| {
            stream_contract(format_args!(
                "output_columns slot id {slot_id} missing from chunk schema"
            ))
        })?;
        let slot = match wire {
            Some((output, schema)) => {
                let target = schema.index_of(output[ordinal]).ok_or_else(|| {
                    stream_contract("retained stream output slot is absent from its frozen schema")
                })?;
                &schema.slots()[target]
            }
            None => &chunk.chunk_schema().slots()[index],
        };
        slots.push(slot.clone());
        columns.push(chunk.columns()[index].clone());
    }
    let schema = ChunkSchema::try_new_typed_observed::<ConstructionFailure>(
        slots,
        storage.clone(),
        |layout| owner.request(layout),
        |units| {
            owner.observe(
                0,
                &[],
                ArrayNormalizationStep::InspectConstructionWork { units },
            )
        },
    )?;
    owner.request(
        arc_layout(std::alloc::Layout::new::<ChunkSchema>()).map_err(ConstructionFailure::from)?,
    )?;
    Ok(Chunk::try_new_typed_with_columns_owned_observed::<
        ConstructionFailure,
        _,
    >(
        Arc::new(schema),
        columns,
        chunk.len(),
        storage,
        |step| owner.observe(0, &[], step),
    )?)
}

#[cfg(test)]
fn split_oversized_chunks(chunks: Vec<Chunk>, target_bytes: usize) -> Vec<Chunk> {
    // Genuine legacy algorithm reference, not a production creator fallback.
    split_oversized_chunks_core::<std::convert::Infallible>(
        chunks,
        target_bytes,
        None,
        |_| Ok(()),
        |_| Ok(()),
        |chunk| Ok((chunk.record_batch().get_array_memory_size(), chunk.len())),
        |chunk, offset, length| Ok(chunk.slice(offset, length)),
    )
    .unwrap()
}
struct SplitChunkHeaders {
    chunks: Vec<Chunk>,
    _storage: novarocks_type_contract::ValueTypeStorageLifetime,
}
fn split_oversized_chunks_with_creation(
    chunks: Vec<Chunk>,
    target_bytes: usize,
    rows_per_slice: Option<usize>,
    factory: &dyn crate::exec::pipeline::operator::InputConstructionFactory,
) -> ExecutionResult<SplitChunkHeaders> {
    use crate::exec::pipeline::operator::ConstructionFailure;
    use novarocks_type_contract::owned_resources::layout::LayoutResourceError;
    use novarocks_type_contract::{ControlResourceError, ValueTypeStorageLifetime};
    let Some(first) = chunks.first() else {
        return Ok(SplitChunkHeaders {
            chunks,
            _storage: ValueTypeStorageLifetime::pure(),
        });
    };
    let headers = factory.begin_input_construction(first)?;
    let result =
        split_oversized_chunks_core::<ExecutionFailure>(
            chunks,
            target_bytes,
            rows_per_slice,
            |count| {
                headers.request(std::alloc::Layout::array::<Chunk>(count).map_err(|_| {
                    ConstructionFailure::Resource(LayoutResourceError::Arithmetic)
                })?)?;
                Ok(())
            },
            |out| {
                let growth = novarocks_type_contract::owned_resources::vec::push_growth(out)
                    .map_err(|error| -> ExecutionFailure {
                        match error {
                            ControlResourceError::Control(cause) => {
                                ConstructionFailure::Control(cause).into()
                            }
                            ControlResourceError::SourceModel(message) => {
                                ConstructionFailure::InvalidSource(message.into()).into()
                            }
                        }
                    })?;
                if let Some(layout) = growth.requested_backing {
                    headers.request(layout)?;
                }
                Ok(())
            },
            |chunk| {
                factory.observe_input_work(0)?;
                // Existing estimate selects the original row split; it is never an
                // allocation invoice, payload grant or retained-byte measurement.
                let shape = (chunk.record_batch().get_array_memory_size(), chunk.len());
                factory.observe_input_work(0)?;
                Ok(shape)
            },
            |chunk, offset, length| {
                let owner = factory.begin_input_construction(chunk)?;
                Ok(chunk.slice_typed_observed::<ConstructionFailure, _>(
                    offset,
                    length,
                    owner.storage_lifetime(),
                    |step| owner.observe(0, &[], step),
                )?)
            },
        )?;
    Ok(SplitChunkHeaders {
        chunks: result,
        _storage: headers.storage_lifetime(),
    })
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod partition_extent_failure_tests {
    use super::*;
    use novarocks_failure_types::{FailureClass, FailureProjection, RepresentationBoundary};
    #[test]
    fn selection_address_extent_is_representation_not_sql_numeric_overflow() {
        assert!(check_partition_row_extent(0).is_ok());
        assert!(check_partition_row_extent(1).is_ok());
        if usize::BITS > 32 {
            let last_legal_rows = (u64::from(u32::MAX) + 1) as usize;
            assert!(check_partition_row_extent(last_legal_rows).is_ok());
            let failure = check_partition_row_extent(last_legal_rows + 1).unwrap_err();
            let fact = failure.failure_fact();
            assert_eq!(fact.class(), FailureClass::Representation);
            assert_eq!(fact.reason().code(), 364);
            let extent = fact.representation().unwrap();
            assert_eq!(extent.boundary, RepresentationBoundary::SingleOutput);
            assert_eq!(extent.required, Some(u64::from(u32::MAX) + 1));
            assert_eq!(extent.extent_limit, Some(u64::from(u32::MAX)));
        }
    }
}

#[cfg(test)]
mod created_partition_regressions {
    use super::*;
    use arrow::array::{Array, Int32Array};
    use arrow::datatypes::{Field, Schema};
    use novarocks_types::SlotId;

    fn input() -> Chunk {
        let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int32, false)]));
        let batch = arrow::record_batch::RecordBatch::try_new(
            schema,
            vec![Arc::new(Int32Array::from(vec![7, 2, 9, 2, 11])) as ArrayRef],
        )
        .unwrap();
        crate::exec::chunk::typed_fixture::chunk(
            batch,
            &[SlotId::new(1)],
            &[novarocks_type_contract::FunctionValueType::new(
                DataType::Int32,
                false,
            )],
        )
    }
    fn factory() -> Arc<dyn crate::exec::pipeline::operator::InputConstructionFactory> {
        crate::exec::pipeline::operator::input_construction::try_runtime_input_construction_factory(
            crate::exec::pipeline::pipeline::representation_construction_profile().unwrap(),
            crate::runtime::mem_tracker::MemTracker::new_root("partition regression construction"),
            Arc::new(crate::runtime::runtime_state::RuntimeErrorState::default()),
        )
        .unwrap()
    }
    fn values(chunk: &Chunk) -> Vec<i32> {
        if chunk.is_empty() {
            return Vec::new();
        }
        chunk.columns()[0]
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap()
            .values()
            .to_vec()
    }
    #[test]
    fn real_partition_creator_preserves_hash_placement_order_and_binding() {
        let source = input();
        let factory = factory();
        let state = RuntimeState::default();
        let control = RuntimeKernelControl::new(state.error_state());
        for crc in [false, true] {
            let keys = vec![source.columns()[0].clone()];
            let expected = partition_chunk_by_hash_arrays(&source, &keys, 3, crc).unwrap();
            let actual = partition_chunk_by_hash_arrays_created(
                &source,
                &keys,
                |column| {
                    Ok(source.chunk_schema().slots()[column]
                        .field_schema()
                        .value_type())
                },
                3,
                crc,
                factory.as_ref(),
                &|| control.checkpoint_execution(),
            )
            .unwrap();
            for (expected, actual) in expected.iter().zip(actual.iter()) {
                assert_eq!(values(actual), values(expected));
                if !actual.is_empty() {
                    assert_eq!(
                        actual.chunk_schema().slots()[0].typed_binding(),
                        source.chunk_schema().slots()[0].typed_binding()
                    );
                }
            }
        }
    }
    #[test]
    fn actual_partition_creator_preserves_original_stopped_failure() {
        let source = input();
        let factory = factory();
        let state = RuntimeState::default();
        let original = crate::runtime::task::ExecutionFailure::from(
            novarocks_functions::KernelFailure::Operational(
                novarocks_functions::KernelDiagnostic::new("partition fragment failed"),
            ),
        );
        state.error_state().set_error(original.clone());
        let control = RuntimeKernelControl::new(state.error_state());
        let error = take_partition_rows_created(&source, &[1, 3], factory.as_ref(), &|| {
            control.checkpoint_execution()
        })
        .unwrap_err();
        assert_eq!(error, original);
    }
}
