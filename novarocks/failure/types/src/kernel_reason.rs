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

//! Stable row-data reasons authored by kernels and retained by their consumers.

use crate::{FailureReason, domain};
use std::num::NonZeroU16;

pub const NUMERIC_OUT_OF_RANGE: FailureReason =
    FailureReason::new(domain::KERNEL, NonZeroU16::new(41).unwrap());
pub const DIVISION_BY_ZERO: FailureReason =
    FailureReason::new(domain::KERNEL, NonZeroU16::new(43).unwrap());
pub const INVALID_CAST_ARGUMENT: FailureReason =
    FailureReason::new(domain::KERNEL, NonZeroU16::new(44).unwrap());

pub const INVALID_FUNCTION_ARGUMENT: FailureReason =
    FailureReason::new(domain::KERNEL, NonZeroU16::new(45).unwrap());
pub const MAP_KEY_INDETERMINATE: FailureReason =
    FailureReason::new(domain::KERNEL, NonZeroU16::new(56).unwrap());
pub const ARRAY_ELEMENT_COMPARISON_INDETERMINATE: FailureReason =
    FailureReason::new(domain::KERNEL, NonZeroU16::new(59).unwrap());

pub const INVALID_JSON_LITERAL: FailureReason =
    FailureReason::new(domain::KERNEL, NonZeroU16::new(46).unwrap());
pub const JSON_INPUT_CONVERSION_ERROR: FailureReason =
    FailureReason::new(domain::KERNEL, NonZeroU16::new(47).unwrap());
pub const JSON_OUTPUT_CONVERSION_ERROR: FailureReason =
    FailureReason::new(domain::KERNEL, NonZeroU16::new(48).unwrap());
pub const JSON_VALUE_RESULT_ERROR: FailureReason =
    FailureReason::new(domain::KERNEL, NonZeroU16::new(49).unwrap());
// Kernel reason 53 is retired. DATE overflow uses NUMERIC_OUT_OF_RANGE.
// Kernel reason 167 is retired.
pub const EXCEEDED_FUNCTION_MEMORY_LIMIT: FailureReason =
    FailureReason::new(domain::KERNEL, NonZeroU16::new(55).unwrap());

// These are distinct from INVALID_FUNCTION_ARGUMENT. TRY must preserve them.
pub const INVALID_ARGUMENTS: FailureReason =
    FailureReason::new(domain::KERNEL, NonZeroU16::new(60).unwrap());
pub const UNSUPPORTED_TEMPORAL: FailureReason =
    FailureReason::new(domain::KERNEL, NonZeroU16::new(61).unwrap());
pub const INVALID_WINDOW_FRAME: FailureReason =
    FailureReason::new(domain::KERNEL, NonZeroU16::new(63).unwrap());
pub const TEMPORAL_INTERNAL: FailureReason =
    FailureReason::new(domain::KERNEL, NonZeroU16::new(62).unwrap());
/// A public HyperLogLog payload failed decoding or has incompatible precision.
pub const INVALID_HYPER_LOG_LOG: FailureReason =
    FailureReason::new(domain::KERNEL, NonZeroU16::new(64).unwrap());
/// A public QDigest payload, merge or rank failed in an evaluated row.
/// Preserve the Trino internal error code, even under TRY.
pub const INVALID_QDIGEST: FailureReason =
    FailureReason::new(domain::KERNEL, NonZeroU16::new(65).unwrap());
/// A QDigest rank was outside [0, 1], including NaN.
pub const INVALID_QDIGEST_QUANTILE: FailureReason =
    FailureReason::new(domain::KERNEL, NonZeroU16::new(66).unwrap());
/// A public SetDigest value cannot be decoded.
pub const INVALID_SETDIGEST: FailureReason =
    FailureReason::new(domain::KERNEL, NonZeroU16::new(70).unwrap());
/// A public TDigest value cannot be decoded.
pub const INVALID_TDIGEST: FailureReason =
    FailureReason::new(domain::KERNEL, NonZeroU16::new(67).unwrap());
/// A TDigest quantile is outside the closed unit interval.
pub const INVALID_TDIGEST_QUANTILE: FailureReason =
    FailureReason::new(domain::KERNEL, NonZeroU16::new(68).unwrap());
/// A TDigest observation is not finite.
pub const INVALID_TDIGEST_SAMPLE: FailureReason =
    FailureReason::new(domain::KERNEL, NonZeroU16::new(69).unwrap());

pub const UNKNOWN_EPOCH_TIME_ZONE: FailureReason =
    FailureReason::new(domain::KERNEL, NonZeroU16::new(54).unwrap());

pub const PATH_EVALUATION_ERROR: FailureReason =
    FailureReason::new(domain::KERNEL, NonZeroU16::new(50).unwrap());

/// An assigned INSERT row failed its target policy. This is never caught by TRY.
pub const INSERT_ROW_FILTER_VIOLATION: FailureReason =
    FailureReason::new(domain::KERNEL, NonZeroU16::new(423).unwrap());
pub const INSERT_ROW_FILTER_MESSAGE: &str =
    "Access Denied: Cannot insert row that does not match a row filter";
