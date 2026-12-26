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

use super::{FunctionBindingError, FunctionValueType};
use novarocks_scalar_types::{CompileCheckpoints, SemanticParameterKey};

/// Nominal sketches whose public encoding can cross a VARBINARY boundary.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SketchDomain {
    HyperLogLog,
    QDigestBigint,
    QDigestReal,
    QDigestDouble,
    TDigest,
    SetDigest,
}

impl SketchDomain {
    fn for_value(value: &novarocks_scalar_types::ValueLogicalType) -> Option<Self> {
        use novarocks_scalar_types::ValueLogicalType as Type;
        Some(match value {
            Type::HyperLogLog => Self::HyperLogLog,
            Type::QDigestBigint => Self::QDigestBigint,
            Type::QDigestReal => Self::QDigestReal,
            Type::QDigestDouble => Self::QDigestDouble,
            Type::TDigest => Self::TDigest,
            Type::SetDigest => Self::SetDigest,
            _ => return None,
        })
    }
}

/// Parameterized conversion relations, independent of the installed catalogue.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Conversion {
    OpaqueBinary,
    SignedLargeInt,
    BooleanLargeInt,
    Decimal128LargeInt,
    Decimal256LargeInt,
    Float32LargeInt,
    Float64LargeInt,
    LargeIntSigned,
    LargeIntDecimal,
    LargeIntFloat,
    LargeIntText,
    TextLargeInt,
    NullLift,
    Temporal,
    TemporalWiden,
    TemporalZone,
    TemporalClock,
    TryTemporal,
    TryTemporalZone,
    TryTemporalClock,
    ArrayCommon,
    TemporalWriteAssignment,
    OperatorDecimalFloat,
    TextJsonPath,
    TryTextJsonPath,
    BinaryToSketch(SketchDomain),
    TryBinaryToSketch(SketchDomain),
    SketchToBinary(SketchDomain),
    TrySketchToBinary(SketchDomain),
    SetDigestToHll,
    TrySetDigestToHll,
}

impl Conversion {
    pub(crate) fn canonical(self) -> &'static str {
        use SketchDomain::*;
        match self {
            Self::SetDigestToHll => "cast(setdigest)->hyperloglog",
            Self::TrySetDigestToHll => "try_cast(setdigest)->hyperloglog",
            Self::BinaryToSketch(HyperLogLog) => "cast(varbinary)->hyperloglog",
            Self::TryBinaryToSketch(HyperLogLog) => "try_cast(varbinary)->hyperloglog",
            Self::SketchToBinary(HyperLogLog) => "cast(hyperloglog)->varbinary",
            Self::TrySketchToBinary(HyperLogLog) => "try_cast(hyperloglog)->varbinary",
            Self::BinaryToSketch(QDigestBigint) => "cast(varbinary)->qdigest(bigint)",
            Self::TryBinaryToSketch(QDigestBigint) => "try_cast(varbinary)->qdigest(bigint)",
            Self::SketchToBinary(QDigestBigint) => "cast(qdigest(bigint))->varbinary",
            Self::TrySketchToBinary(QDigestBigint) => "try_cast(qdigest(bigint))->varbinary",
            Self::BinaryToSketch(QDigestReal) => "cast(varbinary)->qdigest(real)",
            Self::TryBinaryToSketch(QDigestReal) => "try_cast(varbinary)->qdigest(real)",
            Self::SketchToBinary(QDigestReal) => "cast(qdigest(real))->varbinary",
            Self::TrySketchToBinary(QDigestReal) => "try_cast(qdigest(real))->varbinary",
            Self::BinaryToSketch(QDigestDouble) => "cast(varbinary)->qdigest(double)",
            Self::BinaryToSketch(TDigest) => "cast(varbinary)->tdigest",
            Self::BinaryToSketch(SetDigest) => "cast(varbinary)->setdigest",
            Self::TryBinaryToSketch(QDigestDouble) => "try_cast(varbinary)->qdigest(double)",
            Self::TryBinaryToSketch(TDigest) => "try_cast(varbinary)->tdigest",
            Self::TryBinaryToSketch(SetDigest) => "try_cast(varbinary)->setdigest",
            Self::SketchToBinary(QDigestDouble) => "cast(qdigest(double))->varbinary",
            Self::SketchToBinary(TDigest) => "cast(tdigest)->varbinary",
            Self::SketchToBinary(SetDigest) => "cast(setdigest)->varbinary",
            Self::TrySketchToBinary(QDigestDouble) => "try_cast(qdigest(double))->varbinary",
            Self::TrySketchToBinary(TDigest) => "try_cast(tdigest)->varbinary",
            Self::TrySketchToBinary(SetDigest) => "try_cast(setdigest)->varbinary",
            Self::TextJsonPath => "cast(character(x))->jsonpath",
            Self::TryTextJsonPath => "try_cast(character(x))->jsonpath",
            Self::OpaqueBinary => "erase(opaque_tree)->binary_tree",
            Self::SignedLargeInt => "cast(signed)->largeint",
            Self::BooleanLargeInt => "cast(boolean)->largeint",
            Self::Decimal128LargeInt => "cast(decimal128(p,s))->largeint",
            Self::Decimal256LargeInt => "cast(decimal256(p,s))->largeint",
            Self::Float32LargeInt => "cast(real)->largeint",
            Self::Float64LargeInt => "cast(double)->largeint",
            Self::LargeIntSigned => "cast(largeint)->signed",
            Self::LargeIntDecimal => "cast(largeint)->decimal(p,s)",
            Self::LargeIntFloat => "cast(largeint)->float(w)",
            Self::LargeIntText => "cast(largeint)->utf8",
            Self::TextLargeInt => "cast(varchar(x))->largeint",
            Self::NullLift => "lift(unknown)->nullable(t)",
            Self::Temporal => "cast(temporal_source)->temporal_target",
            Self::TemporalWiden => "widen(datetime(p))->datetime(q)",
            Self::TemporalZone => "cast_zone(temporal_source)->temporal_target",
            Self::TemporalClock => "cast_clock(temporal_source)->temporal_target",
            Self::TryTemporal => "try_cast(temporal_source)->temporal_target",
            Self::TryTemporalZone => "try_cast_zone(temporal_source)->temporal_target",
            Self::TryTemporalClock => "try_cast_clock(temporal_source)->temporal_target",
            Self::ArrayCommon => "array_common(t)->common(t)",
            Self::TemporalWriteAssignment => "write(temporal_tree)->temporal_tree",
            Self::OperatorDecimalFloat => "operator(decimal128(p,s))->float(w)",
        }
    }

    pub(crate) fn automatic(self) -> bool {
        !matches!(
            self,
            Self::TryTextJsonPath
                | Self::BinaryToSketch(_)
                | Self::TryBinaryToSketch(_)
                | Self::SketchToBinary(_)
                | Self::TrySketchToBinary(_)
                | Self::SetDigestToHll
                | Self::TrySetDigestToHll
                | Self::TryTemporal
                | Self::TryTemporalZone
                | Self::TryTemporalClock
                | Self::ArrayCommon
                | Self::TemporalWriteAssignment
                | Self::OperatorDecimalFloat
        )
    }

    pub fn dependencies(self) -> &'static [SemanticParameterKey] {
        self.temporal_mode().map_or(&[], |(deps, _)| deps.keys())
    }

    /// Only an explicit SQL cast may cross this nominal boundary.
    pub fn sketch(
        source: &FunctionValueType,
        target: &FunctionValueType,
        safe: bool,
    ) -> Option<Self> {
        use novarocks_scalar_types::{
            ValueKind::{Binary, Nominal},
            ValueLogicalType as L,
        };
        Some(
            match (source.value_type().kind(), target.value_type().kind(), safe) {
                (Nominal(L::SetDigest), Nominal(L::HyperLogLog), false) => Self::SetDigestToHll,
                (Nominal(L::SetDigest), Nominal(L::HyperLogLog), true) => Self::TrySetDigestToHll,
                (Binary, Nominal(t), false) => Self::BinaryToSketch(SketchDomain::for_value(t)?),
                (Binary, Nominal(t), true) => Self::TryBinaryToSketch(SketchDomain::for_value(t)?),
                (Nominal(t), Binary, false) => Self::SketchToBinary(SketchDomain::for_value(t)?),
                (Nominal(t), Binary, true) => Self::TrySketchToBinary(SketchDomain::for_value(t)?),
                _ => return None,
            },
        )
    }

    pub(crate) fn matches(
        self,
        source: &FunctionValueType,
        target: &FunctionValueType,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<bool, FunctionBindingError> {
        super::relation_observed(self, source, target, work)
    }

    pub fn temporal_mode(self) -> Option<(crate::temporal_cast::Dependencies, bool)> {
        use crate::temporal_cast::Dependencies as D;
        Some(match self {
            Self::Temporal | Self::TemporalWiden => (D::None, false),
            Self::TemporalZone => (D::Zone, false),
            Self::TemporalClock => (D::Clock, false),
            Self::TryTemporal => (D::None, true),
            Self::TryTemporalZone => (D::Zone, true),
            Self::TryTemporalClock => (D::Clock, true),
            _ => return None,
        })
    }
    pub fn temporal(
        source: &FunctionValueType,
        target: &FunctionValueType,
        safe: bool,
    ) -> Option<Self> {
        if !safe
            && let (Some(source), Some(target)) = (
                source.value_type().temporal(),
                target.value_type().temporal(),
            )
            && source.is_lossless_widening_to(target)
        {
            return Some(Conversion::TemporalWiden);
        }
        use crate::temporal_cast::Dependencies as D;
        Some(
            match (
                crate::temporal_cast::Pair::bind(source, target)?.dependencies(),
                safe,
            ) {
                (D::None, false) => Conversion::Temporal,
                (D::Zone, false) => Conversion::TemporalZone,
                (D::Clock, false) => Conversion::TemporalClock,
                (D::None, true) => Conversion::TryTemporal,
                (D::Zone, true) => Conversion::TryTemporalZone,
                (D::Clock, true) => Conversion::TryTemporalClock,
            },
        )
    }
}
