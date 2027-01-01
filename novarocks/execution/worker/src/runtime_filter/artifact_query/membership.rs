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

//! Exact membership over a single validated artifact.
use super::integer::IntegerIndex;
use super::{
    Arc, ArtifactBundle, ArtifactKind, BTreeSet, ConnectorScalarValue, ConsumerArtifactProfile,
    DataType, KernelEvaluationControl, PhysicalArtifact, RuntimeFilterArtifactQuery,
    RuntimeFilterArtifactQueryError, RuntimeFilterControlledQueryError,
};
use crate::runtime_filter::artifact::ResidentMembershipIndex;
use crate::runtime_filter::codec::leaf::{
    ArtifactCodecError, ControlledMembershipProbeError, MembershipProbe,
    indexed_membership_range_may_match, resident_contains,
};
use novarocks_connector_types::ConnectorValue;
use novarocks_execution::runtime_filter::{
    MembershipBatchQuery, MembershipValuesRef, RuntimeFilterMembershipSchema,
    RuntimeFilterNullSemantics,
};

pub struct WorkerMembershipQuery {
    artifact: Arc<PhysicalArtifact>,
    data_type: DataType,
    matches_null: bool,
    temporal: Option<novarocks_scalar_types::TemporalType>,
    index: Option<IntegerIndex>,
}
impl WorkerMembershipQuery {
    pub fn membership(
        bundle: &ArtifactBundle,
        data_type: DataType,
        null_semantics: RuntimeFilterNullSemantics,
    ) -> Result<Self, RuntimeFilterArtifactQueryError> {
        let schema = RuntimeFilterMembershipSchema::new(&data_type, null_semantics)
            .map_err(|_| RuntimeFilterArtifactQueryError::ContractViolation)?;
        Self::membership_typed(bundle, &schema)
    }

    pub fn membership_typed(
        bundle: &ArtifactBundle,
        schema: &RuntimeFilterMembershipSchema,
    ) -> Result<Self, RuntimeFilterArtifactQueryError> {
        let data_type = schema.key_data_type();
        let null_semantics = schema.null_semantics();
        let temporal = schema
            .value_type()
            .and_then(|value_type| value_type.value_type().temporal());
        if matches!(data_type, DataType::FixedSizeBinary(10 | 12 | 14)) && temporal.is_none() {
            return Err(RuntimeFilterArtifactQueryError::ContractViolation);
        }
        let profile = ConsumerArtifactProfile::new(
            BTreeSet::from([ArtifactKind::ValueSet, ArtifactKind::EmptyDomain]),
            None,
        )
        .map_err(|_| RuntimeFilterArtifactQueryError::ContractViolation)?;
        if bundle.profile_id() != profile.id() {
            return Err(RuntimeFilterArtifactQueryError::ContractViolation);
        }
        let [(kind, artifact)] = bundle.artifacts() else {
            return Err(RuntimeFilterArtifactQueryError::ContractViolation);
        };
        let Some(index) = artifact.membership_index() else {
            return Err(RuntimeFilterArtifactQueryError::ContractViolation);
        };
        let empty = matches!(index, ResidentMembershipIndex::EmptyDomain);
        if !matches!(kind, ArtifactKind::ValueSet | ArtifactKind::EmptyDomain)
            || artifact.kind() != *kind
            || artifact.version() != bundle.version()
            || artifact.schema_digest().bytes() != schema.digest()
            || (artifact.contains_null()
                && null_semantics != RuntimeFilterNullSemantics::NullSafeEqual)
            || (matches!(kind, ArtifactKind::EmptyDomain) != empty)
        {
            return Err(RuntimeFilterArtifactQueryError::ContractViolation);
        }
        Ok(Self {
            index: IntegerIndex::prepare(artifact, data_type)?,
            artifact: Arc::clone(artifact),
            data_type: data_type.clone(),
            matches_null: null_semantics == RuntimeFilterNullSemantics::NullSafeEqual
                && artifact.contains_null(),
            temporal,
        })
    }
}
impl RuntimeFilterArtifactQuery for WorkerMembershipQuery {
    fn data_type(&self) -> &DataType {
        &self.data_type
    }
    fn temporal_type(&self) -> Option<novarocks_scalar_types::TemporalType> {
        self.temporal
    }
    fn temporal_relation_key_type(&self) -> Option<novarocks_scalar_types::TemporalType> {
        match self.data_type {
            DataType::FixedSizeBinary(10 | 12 | 14) => self.temporal,
            _ => None,
        }
    }
    fn matches_null(&self) -> Result<bool, RuntimeFilterArtifactQueryError> {
        Ok(self.matches_null)
    }
    fn has_non_null_matches(&self) -> Result<bool, RuntimeFilterArtifactQueryError> {
        Ok(
            match self
                .artifact
                .membership_index()
                .ok_or(RuntimeFilterArtifactQueryError::ContractViolation)?
            {
                ResidentMembershipIndex::EmptyDomain => false,
                ResidentMembershipIndex::Fixed { count, .. } => *count != 0,
                ResidentMembershipIndex::Utf8 { length_offsets, .. } => !length_offsets.is_empty(),
            },
        )
    }
    fn non_null_range_may_match(
        &self,
        inclusive_min: &ConnectorScalarValue,
        inclusive_max: &ConnectorScalarValue,
    ) -> Result<bool, RuntimeFilterArtifactQueryError> {
        indexed_membership_range_may_match(
            self.artifact.canonical_bytes(),
            self.artifact
                .membership_index()
                .ok_or(RuntimeFilterArtifactQueryError::ContractViolation)?,
            connector_membership_probe(inclusive_min, &self.data_type)?,
            connector_membership_probe(inclusive_max, &self.data_type)?,
        )
        .map_err(map_query_error)
    }
}

fn map_query_error(error: ArtifactCodecError) -> RuntimeFilterArtifactQueryError {
    match error {
        ArtifactCodecError::ResourceLimit => RuntimeFilterArtifactQueryError::ResourceUnavailable,
        ArtifactCodecError::ContractViolation
        | ArtifactCodecError::Malformed
        | ArtifactCodecError::Truncated
        | ArtifactCodecError::InvalidLogicalVersion
        | ArtifactCodecError::UnknownVersion
        | ArtifactCodecError::UnknownKind
        | ArtifactCodecError::InvalidFlags
        | ArtifactCodecError::InvalidHashContract
        | ArtifactCodecError::KindMismatch
        | ArtifactCodecError::SchemaMismatch
        | ArtifactCodecError::VersionMismatch
        | ArtifactCodecError::HashContractMismatch
        | ArtifactCodecError::LengthOverflow
        | ArtifactCodecError::TrailingBytes
        | ArtifactCodecError::NonCanonicalPayload
        | ArtifactCodecError::EncodedSizeExceeded => {
            RuntimeFilterArtifactQueryError::ContractViolation
        }
    }
}

fn connector_membership_probe<'a>(
    value: &'a ConnectorScalarValue,
    expected: &DataType,
) -> Result<MembershipProbe<'a>, RuntimeFilterArtifactQueryError> {
    match (value, expected) {
        (ConnectorScalarValue::Boolean(value), DataType::Boolean) => {
            Ok(MembershipProbe::Boolean(*value))
        }
        (ConnectorScalarValue::Int8(value), DataType::Int8) => Ok(MembershipProbe::Int8(*value)),
        (ConnectorScalarValue::Int16(value), DataType::Int16) => Ok(MembershipProbe::Int16(*value)),
        (ConnectorScalarValue::Int32(value), DataType::Int32) => Ok(MembershipProbe::Int32(*value)),
        (ConnectorScalarValue::Int64(value), DataType::Int64) => Ok(MembershipProbe::Int64(*value)),
        (ConnectorScalarValue::Date32(value), DataType::Date32) => {
            Ok(MembershipProbe::Date32(*value))
        }
        (
            ConnectorScalarValue::TimestampMillis(value),
            DataType::Timestamp(arrow::datatypes::TimeUnit::Millisecond, None),
        )
        | (
            ConnectorScalarValue::TimestampMicros(value),
            DataType::Timestamp(arrow::datatypes::TimeUnit::Microsecond, None),
        )
        | (
            ConnectorScalarValue::TimestampNanos(value),
            DataType::Timestamp(arrow::datatypes::TimeUnit::Nanosecond, None),
        ) => Ok(MembershipProbe::Timestamp(*value)),
        (ConnectorScalarValue::Utf8(value), DataType::Utf8 | DataType::Utf8View) => {
            Ok(MembershipProbe::Utf8(value))
        }
        _ => Err(RuntimeFilterArtifactQueryError::Unsupported),
    }
}

impl MembershipBatchQuery for WorkerMembershipQuery {
    fn enclosing_values(
        &self,
    ) -> Result<(ConnectorValue, ConnectorValue), RuntimeFilterArtifactQueryError> {
        use crate::runtime_filter::codec::leaf::{fixed_value_at, read_indexed_utf8};
        use RuntimeFilterArtifactQueryError::{ContractViolation, Unsupported};
        use novarocks_connector_types::MAX_CONNECTOR_VALUE_BYTES;

        // The validated ValueSet is sorted. Only inspect its two endpoints,
        // even for a large build side. Equality and order must agree with
        // the declared column, so never expose a temporal carrier as an int.
        if self.temporal.is_some() {
            return Err(Unsupported);
        }
        let bytes = self.artifact.canonical_bytes();
        match self.artifact.membership_index().ok_or(ContractViolation)? {
            ResidentMembershipIndex::EmptyDomain => Err(Unsupported),
            ResidentMembershipIndex::Fixed {
                count,
                values,
                width,
                ..
            } => {
                let bytes = bytes.get(values.clone()).ok_or(ContractViolation)?;
                let value = |index| {
                    let raw = fixed_value_at(bytes, index, *width).map_err(map_query_error)?;
                    Ok(match &self.data_type {
                        DataType::Boolean => ConnectorValue::Boolean(raw == [1]),
                        DataType::Int8 => ConnectorValue::TinyInt(i8::from_be_bytes(
                            raw.try_into().map_err(|_| ContractViolation)?,
                        )),
                        DataType::Int16 => ConnectorValue::SmallInt(i16::from_be_bytes(
                            raw.try_into().map_err(|_| ContractViolation)?,
                        )),
                        DataType::Int32 => ConnectorValue::Integer(i32::from_be_bytes(
                            raw.try_into().map_err(|_| ContractViolation)?,
                        )),
                        DataType::Date32 => ConnectorValue::Date(i32::from_be_bytes(
                            raw.try_into().map_err(|_| ContractViolation)?,
                        )),
                        DataType::Int64 => ConnectorValue::BigInt(i64::from_be_bytes(
                            raw.try_into().map_err(|_| ContractViolation)?,
                        )),
                        _ => return Err(Unsupported),
                    })
                };
                let last = count.checked_sub(1).ok_or(Unsupported)?;
                Ok((value(0)?, value(last)?))
            }
            ResidentMembershipIndex::Utf8 { length_offsets, .. } => {
                let value = |offset| {
                    let text = read_indexed_utf8(bytes, offset).map_err(map_query_error)?;
                    if text.len() > MAX_CONNECTOR_VALUE_BYTES {
                        return Err(Unsupported);
                    }
                    Ok(ConnectorValue::Varchar(text.into()))
                };
                Ok((
                    value(*length_offsets.first().ok_or(Unsupported)?)?,
                    value(*length_offsets.last().ok_or(Unsupported)?)?,
                ))
            }
        }
    }

    fn probe(
        &self,
        values: MembershipValuesRef<'_>,
        hits: &mut [u64],
        control: Option<&dyn KernelEvaluationControl>,
    ) -> Result<(), RuntimeFilterControlledQueryError> {
        if let Some(control) = control {
            control.checkpoint(0)?;
        }
        let len = values.len();
        if hits.len() != len.div_ceil(64) {
            return Err(RuntimeFilterArtifactQueryError::ContractViolation.into());
        }
        if let Some(index) = &self.index {
            return index.probe(values, hits, control);
        }
        use MembershipValuesRef as V;
        match (&self.data_type, values) {
            (DataType::Boolean, V::Boolean { bytes, offset, len }) => {
                if offset
                    .checked_add(len)
                    .is_none_or(|end| end.div_ceil(8) > bytes.len())
                {
                    return Err(RuntimeFilterArtifactQueryError::ContractViolation.into());
                }
                self.probe_values(hits, control, len, |i| {
                    let bit = offset + i;
                    Some(MembershipProbe::Boolean(
                        bytes[bit / 8] & (1 << (bit % 8)) != 0,
                    ))
                })
            }
            (DataType::Float32, V::Float32(v)) => {
                self.probe_values(hits, control, len, |i| Some(MembershipProbe::Float32(v[i])))
            }
            (DataType::Float64, V::Float64(v)) => {
                self.probe_values(hits, control, len, |i| Some(MembershipProbe::Float64(v[i])))
            }
            (DataType::Decimal128(..), V::Decimal128(v)) => {
                self.probe_values(hits, control, len, |i| {
                    Some(MembershipProbe::Decimal128(v[i]))
                })
            }
            (DataType::FixedSizeBinary(16), V::LargeInt(v)) => {
                self.probe_values(hits, control, len, |i| {
                    Some(MembershipProbe::LargeInt(i128::from_be_bytes(v[i])))
                })
            }
            (DataType::FixedSizeBinary(10 | 12 | 14), V::Temporal(v)) => {
                self.probe_values(hits, control, len, |i| v[i].map(MembershipProbe::Temporal))
            }
            (DataType::Utf8 | DataType::Utf8View, V::Utf8(v)) => {
                self.probe_values(hits, control, len, |i| v[i].map(MembershipProbe::Utf8))
            }
            // Nonempty integer sets always install their own index.
            (DataType::Int8, V::Int8(_))
            | (DataType::Int16, V::Int16(_))
            | (DataType::Int32 | DataType::Date32, V::Int32(_))
            | (DataType::Int64 | DataType::Timestamp(_, None), V::Int64(_)) => {
                const BLOCK: usize =
                    novarocks_execution::runtime_filter::MAX_UNOBSERVED_KERNEL_WORK as usize;
                for (i, chunk) in hits.chunks_mut(BLOCK / 64).enumerate() {
                    chunk.fill(0);
                    if let Some(control) = control {
                        control.checkpoint((len - i * BLOCK).min(BLOCK) as u32)?;
                    }
                }
                Ok(())
            }
            _ => Err(RuntimeFilterArtifactQueryError::Unsupported.into()),
        }
    }
}

impl WorkerMembershipQuery {
    fn probe_values<'a>(
        &self,
        hits: &mut [u64],
        control: Option<&dyn KernelEvaluationControl>,
        len: usize,
        mut value: impl FnMut(usize) -> Option<MembershipProbe<'a>>,
    ) -> Result<(), RuntimeFilterControlledQueryError> {
        for (i, word) in hits.iter_mut().enumerate() {
            let base = i * 64;
            let rows = (len - base).min(64);
            let mut result = 0;
            for bit in 0..rows {
                let Some(probe) = value(base + bit) else {
                    continue;
                };
                let matched = resident_contains(&self.artifact, probe, control).map_err(
                    |cause| match cause {
                        ControlledMembershipProbeError::Codec(error) => {
                            RuntimeFilterControlledQueryError::Artifact(map_query_error(error))
                        }
                        ControlledMembershipProbeError::Kernel(error) => {
                            RuntimeFilterControlledQueryError::Kernel(error)
                        }
                    },
                )?;
                result |= u64::from(matched) << bit;
            }
            if let Some(control) = control {
                control.checkpoint(rows as u32)?;
            }
            *word = result;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests;
