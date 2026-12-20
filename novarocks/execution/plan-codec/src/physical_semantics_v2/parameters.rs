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

//! Exact parameter DTO projection after carrier admission. The caller owns
//! entry/tail checkpoints; this leaf observes each bounded item. It does not
//! establish raw-byte first-allocation bounds or host allocation authority.

use super::{SemanticsCodecError, required_id};
use novarocks_proto::physical_semantics_v2 as wire;
use novarocks_scalar_types::{
    CompileCheckpoints, MAX_SEMANTIC_PARAMETERS, SemanticParameterError, SemanticParameterId,
    SemanticParameterKey, SemanticParameterRef, SemanticParameterValue, SemanticParameters,
    StatementStartUtc, TemporalLocale, TimeZoneKey,
};

pub(super) fn encode_key(key: SemanticParameterKey) -> i32 {
    (match key {
        SemanticParameterKey::StatementStartUtc => wire::SemanticParameterKey::StatementStartUtc,
        SemanticParameterKey::TimeZone => wire::SemanticParameterKey::TimeZone,
        SemanticParameterKey::Locale => wire::SemanticParameterKey::Locale,
    }) as i32
}

pub(super) fn decode_key(key: i32) -> Result<SemanticParameterKey, SemanticsCodecError> {
    match wire::SemanticParameterKey::try_from(key) {
        Ok(wire::SemanticParameterKey::StatementStartUtc) => {
            Ok(SemanticParameterKey::StatementStartUtc)
        }
        Ok(wire::SemanticParameterKey::TimeZone) => Ok(SemanticParameterKey::TimeZone),
        Ok(wire::SemanticParameterKey::Locale) => Ok(SemanticParameterKey::Locale),
        _ => Err(SemanticsCodecError::InvalidShape(
            "unknown or unspecified semantic parameter key",
        )),
    }
}

pub fn encode_reference(
    reference: &SemanticParameterRef,
    work: &mut CompileCheckpoints<'_>,
) -> Result<wire::SemanticParameterRef, SemanticsCodecError> {
    work.step()?;
    Ok(wire::SemanticParameterRef {
        id: Some(reference.id.get()),
        expected_key: encode_key(reference.expected_key),
    })
}

pub fn decode_reference(
    reference: &wire::SemanticParameterRef,
    work: &mut CompileCheckpoints<'_>,
) -> Result<SemanticParameterRef, SemanticsCodecError> {
    work.step()?;
    Ok(SemanticParameterRef {
        id: SemanticParameterId::new(required_id(
            reference.id,
            "semantic parameter reference is missing its ID",
        )?),
        expected_key: decode_key(reference.expected_key)?,
    })
}

pub(super) fn encode_parameters(
    parameters: &SemanticParameters,
    work: &mut CompileCheckpoints<'_>,
) -> Result<wire::SemanticParameters, SemanticsCodecError> {
    if parameters.entries().len() > MAX_SEMANTIC_PARAMETERS {
        return Err(SemanticsCodecError::from(
            SemanticParameterError::TooManyParameters,
        ));
    }
    emit_parameter_entries(
        parameters,
        Vec::with_capacity(parameters.entries().len()),
        work,
        false,
    )
}

/// Same wire grammar as the legacy component, with a preadmitted fallible Vec
/// and original checkpoints around the actual iterator/string copy exits.
pub(super) fn encode_parameters_observed(
    parameters: &SemanticParameters,
    work: &mut CompileCheckpoints<'_>,
) -> Result<wire::SemanticParameters, SemanticsCodecError> {
    work.flush()?;
    let mut entries = Vec::new();
    let request = entries.try_reserve_exact(parameters.entries().len());
    crate::allocation_exit_v2::reserve_exit::<SemanticsCodecError>(request, work)?;
    emit_parameter_entries(parameters, entries, work, true)
}

fn emit_parameter_entries(
    parameters: &SemanticParameters,
    mut entries: Vec<wire::SemanticParameter>,
    work: &mut CompileCheckpoints<'_>,
    observed: bool,
) -> Result<wire::SemanticParameters, SemanticsCodecError> {
    let mut input = parameters.entries().iter();
    loop {
        if observed {
            work.flush()?;
        }
        let next = input.next();
        if observed {
            work.step()?;
            work.flush()?;
        }
        let Some((id, value)) = next else {
            break;
        };
        // A single item includes at most 255 bytes of owned text and bounded
        // table work. Do not let a future unchecked text source expand it.
        work.step()?;
        let value = match value {
            SemanticParameterValue::StatementStartUtc(value) => {
                wire::semantic_parameter::Value::StatementStartUtc(wire::StatementStartUtc {
                    seconds: Some(value.seconds()),
                    nanos: Some(value.nanos()),
                })
            }
            SemanticParameterValue::Locale(value) => {
                let locale = match value {
                    TemporalLocale::English => wire::TemporalLocale::English,
                    TemporalLocale::Chinese => wire::TemporalLocale::Chinese,
                    TemporalLocale::French => wire::TemporalLocale::French,
                    TemporalLocale::Unsupported => wire::TemporalLocale::Unsupported,
                };
                wire::semantic_parameter::Value::Locale(locale as i32)
            }
            SemanticParameterValue::TimeZone(value) => {
                if observed {
                    work.flush()?;
                }
                let name = value.name().to_owned();
                if observed {
                    work.step()?;
                    work.flush()?;
                }
                wire::semantic_parameter::Value::TimeZone(name)
            }
        };
        entries.push(wire::SemanticParameter {
            id: id.get(),
            value: Some(value),
        });
    }
    Ok(wire::SemanticParameters { entries })
}

fn decode_value(
    value: Option<&wire::semantic_parameter::Value>,
) -> Result<SemanticParameterValue, SemanticsCodecError> {
    use wire::semantic_parameter::Value;
    match value {
        Some(Value::StatementStartUtc(value)) => {
            let start = value
                .seconds
                .zip(value.nanos)
                .and_then(|(seconds, nanos)| StatementStartUtc::try_new(seconds, nanos))
                .ok_or(SemanticsCodecError::InvalidShape(
                    "statement start must contain UTC seconds and normalized nanoseconds",
                ))?;
            Ok(SemanticParameterValue::StatementStartUtc(start))
        }
        Some(Value::Locale(value)) => {
            let locale = match wire::TemporalLocale::try_from(*value) {
                Ok(wire::TemporalLocale::English) => TemporalLocale::English,
                Ok(wire::TemporalLocale::Chinese) => TemporalLocale::Chinese,
                Ok(wire::TemporalLocale::French) => TemporalLocale::French,
                Ok(wire::TemporalLocale::Unsupported) => TemporalLocale::Unsupported,
                _ => {
                    return Err(SemanticsCodecError::InvalidShape(
                        "unknown or unspecified temporal locale",
                    ));
                }
            };
            Ok(SemanticParameterValue::Locale(locale))
        }
        Some(Value::TimeZone(value)) => {
            if value.len() > 255 {
                return Err(SemanticParameterError::InvalidTimeZone.into());
            }
            let key = TimeZoneKey::parse(value)
                .filter(|key| key.name() == value)
                .ok_or(SemanticParameterError::InvalidTimeZone)?;
            Ok(SemanticParameterValue::TimeZone(key))
        }
        None => Err(SemanticsCodecError::InvalidShape(
            "semantic parameter is missing its value variant",
        )),
    }
}

pub(super) fn decode_parameters(
    parameters: &wire::SemanticParameters,
    work: &mut CompileCheckpoints<'_>,
) -> Result<SemanticParameters, SemanticsCodecError> {
    if parameters.entries.len() > MAX_SEMANTIC_PARAMETERS {
        return Err(SemanticsCodecError::from(
            SemanticParameterError::TooManyParameters,
        ));
    }
    let mut input = parameters.entries.iter();
    let mut projection_error = None;
    // Feed the actual checked owner lazily. Its bounded per-item validation
    // and insertion cannot become an unobserved second walk over a Vec.
    let checked = SemanticParameters::try_new(std::iter::from_fn(|| {
        if projection_error.is_some() {
            return None;
        }
        let entry = input.next()?;
        let decoded = (|| {
            work.step()?;
            Ok((
                SemanticParameterId::new(entry.id),
                decode_value(entry.value.as_ref())?,
            ))
        })();
        match decoded {
            Ok(entry) => Some(entry),
            Err(error) => {
                projection_error = Some(error);
                None
            }
        }
    }));
    // Iterator termination after a refused projection can produce a valid
    // prefix in the owner. Never publish that prefix or replace its failure.
    if let Some(error) = projection_error {
        return Err(error);
    }
    checked.map_err(Into::into)
}

/// Same wire value grammar, fed lazily into the original observed constructor.
/// Pulling the iterator brackets the bounded value projection with the caller's
/// existing work scope, so no temporary entries Vec or second meter is needed.
pub(super) fn decode_parameters_observed(
    parameters: &wire::SemanticParameters,
    work: &mut CompileCheckpoints<'_>,
) -> Result<SemanticParameters, SemanticsCodecError> {
    use novarocks_scalar_types::SemanticParameterProjectionError;
    if parameters.entries.len() > MAX_SEMANTIC_PARAMETERS {
        return Err(SemanticsCodecError::from(
            SemanticParameterError::TooManyParameters,
        ));
    }
    let mut input = parameters.entries.iter();
    let mut projection_error = None;
    let entries = std::iter::from_fn(|| {
        if projection_error.is_some() {
            return None;
        }
        let entry = input.next()?;
        match decode_value(entry.value.as_ref()) {
            Ok(value) => Some((SemanticParameterId::new(entry.id), value)),
            Err(error) => {
                projection_error = Some(error);
                None
            }
        }
    });
    let checked = SemanticParameters::try_new_observed(entries, work);
    // The constructor's originating control refusal must outrank a lazy
    // decoder latch. An ordinary terminated prefix is never publication.
    match checked {
        Err(SemanticParameterProjectionError::Control(cause)) => Err(cause.into()),
        checked => {
            if let Some(error) = projection_error {
                return Err(error);
            }
            checked.map_err(|error| match error {
                SemanticParameterProjectionError::Parameter(error) => error.into(),
                SemanticParameterProjectionError::Control(cause) => cause.into(),
            })
        }
    }
}

/// Source values and their actual construction responsibility. Borrowing does
/// not publish a naked independently owning parameter table.
pub struct CreatedWriterSemanticParameters {
    parameters: SemanticParameters,
    _storage: novarocks_scalar_types::ValueTypeStorageLifetime,
}
impl CreatedWriterSemanticParameters {
    pub fn parameters(&self) -> &SemanticParameters {
        &self.parameters
    }
}

/// Keep the original parameter grammar/constructor. Known timezone boxes and
/// the locked insertion-only BTree operation are observed separately before
/// the stock constructor; the bound is not an allocator receipt or grant.
pub fn decode_writer_semantic_parameters_with_creator_in<H>(
    source: &wire::SemanticParameters,
    creation: &mut novarocks_scalar_types::ValueSchemaCreation<'_, H>,
    work: &mut CompileCheckpoints<'_>,
) -> Result<
    std::sync::Arc<CreatedWriterSemanticParameters>,
    crate::host_projection_v2::ProjectionFailure<SemanticsCodecError, H>,
> {
    use crate::host_projection_v2::ProjectionFailure;
    use novarocks_scalar_types::{SemanticParameterId, owned_resources::layout::arc_layout};
    use std::{alloc::Layout, sync::Arc};
    if source.entries.len() > MAX_SEMANTIC_PARAMETERS {
        return Err(SemanticsCodecError::from(SemanticParameterError::TooManyParameters).into());
    }
    let tree = crate::btree_resources_v2::insertion_only::<
        SemanticParameterId,
        SemanticParameterValue,
    >(source.entries.len())
    .map_err(|_| {
        SemanticsCodecError::SourceModel("writer parameter tree bound is unrepresentable")
    })?;
    work.flush().map_err(SemanticsCodecError::from)?;
    if tree.request_bytes_upper_bound != 0 {
        creation
            .observe_opaque_upper_bound(tree.request_bytes_upper_bound)
            .map_err(ProjectionFailure::Host)?;
    }
    for entry in &source.entries {
        work.step().map_err(SemanticsCodecError::from)?;
        if let Some(wire::semantic_parameter::Value::TimeZone(value)) = &entry.value
            && value.len() > 255
        {
            return Err(SemanticsCodecError::from(SemanticParameterError::InvalidTimeZone).into());
        }
    }
    let parameters = decode_parameters_observed(source, work)?;
    work.flush().map_err(SemanticsCodecError::from)?;
    let layout = arc_layout(Layout::new::<CreatedWriterSemanticParameters>()).map_err(|_| {
        SemanticsCodecError::SourceModel("writer parameter holder layout is unrepresentable")
    })?;
    creation
        .request_layout(layout)
        .map_err(ProjectionFailure::Host)?;
    let holder = Arc::new(CreatedWriterSemanticParameters {
        parameters,
        _storage: creation.storage_lifetime(),
    });
    work.step().map_err(SemanticsCodecError::from)?;
    work.flush().map_err(SemanticsCodecError::from)?;
    Ok(holder)
}

#[cfg(test)]
mod tests;
