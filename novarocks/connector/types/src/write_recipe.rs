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

//! Bounded pure writer recipes. Sealing proves connector-private semantics
//! without opening a writer, resolving credentials or retaining a runtime handle.

use crate::owned_copy::{CreatedWriteCopy, ObservedCopy, OwnedCopy, PlainCopy};
use crate::{
    ConnectorCodecCategory, ConnectorCodecContractError, ConnectorEncodedPayload, ConnectorError,
    ConnectorErrorKind, ConnectorWriteBinding, ConnectorWriteInputRef, ConnectorWriteInputShape,
    PureConnectorCompileError, WriteSchemaVisit, WriterOwnedResourceFacts,
};
use novarocks_scalar_types::{CompileCheckpoints, CompileControlError};
use std::sync::Arc;

pub const MAX_CONNECTOR_WRITER_HANDLE_BYTES: usize = 16 * 1024 * 1024;

#[derive(Clone)]
pub struct ConnectorWriteRecipeDraft {
    binding: ConnectorWriteBinding,
    payload: Arc<ConnectorEncodedPayload>,
    input: Arc<ConnectorWriteInputShape>,
    _storage: novarocks_scalar_types::ValueTypeStorageLifetime,
    charged_bytes: usize,
    original_metadata_namespace: Option<novarocks_scalar_types::owned_resources::metadata_materialization::MaterializedFieldNamespace>,
}

impl std::fmt::Debug for ConnectorWriteRecipeDraft {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ConnectorWriteRecipeDraft")
            .field("binding", &self.binding)
            .field("payload", &self.payload)
            .field("input", &self.input)
            .field("charged_bytes", &self.charged_bytes)
            .finish()
    }
}
impl PartialEq for ConnectorWriteRecipeDraft {
    fn eq(&self, other: &Self) -> bool {
        self.binding == other.binding
            && self.payload == other.payload
            && self.input == other.input
            && self.charged_bytes == other.charged_bytes
    }
}
impl Eq for ConnectorWriteRecipeDraft {}

enum PayloadSource<'a> {
    Borrowed(&'a ConnectorEncodedPayload),
    Shared(&'a Arc<ConnectorEncodedPayload>),
}

impl ConnectorWriteRecipeDraft {
    pub fn try_new(
        binding: ConnectorWriteBinding,
        payload: impl Into<Arc<ConnectorEncodedPayload>>,
        input: ConnectorWriteInputShape,
    ) -> Result<Self, ConnectorError> {
        Self::try_new_core(
            &binding,
            PayloadSource::Shared(&payload.into()),
            &input,
            &mut PlainCopy,
        )
    }

    /// Construct through the original writer law and sole owned-copy grammar,
    /// borrowing the caller's entry/footer and existing checkpoints. `admit`
    /// must compose these contributions with all other known parent facts and
    /// reject before any callback or next request. It is not an allocator grant.
    /// The source invoice includes full retained backing, not visible lengths.
    /// Source arguments are borrowed, so interruption does not destroy a raw
    /// caller-owned graph before its original owner can observe the outcome.
    pub fn try_new_observed(
        binding: &ConnectorWriteBinding,
        payload: &ConnectorEncodedPayload,
        input: &ConnectorWriteInputShape,
        source_retained_bytes: usize,
        admit: &mut impl FnMut(&WriterOwnedResourceFacts) -> Result<(), CompileControlError>,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<Self, PureConnectorCompileError<ConnectorError>> {
        let mut observer = ObservedCopy::new(source_retained_bytes, admit, work)?;
        let mut materialization =
            crate::metadata_materialization_copy::MetadataMaterializationCopy::new(&mut observer);
        let mut result = Self::try_new_core(
            binding,
            PayloadSource::Borrowed(payload),
            input,
            &mut materialization,
        )?;
        result.original_metadata_namespace = Some(materialization.finish_namespace()?);
        Ok(result)
    }

    /// Resolve original borrowed field loans through the same writer law and
    /// single owned-copy body as the owned-input entrypoint. No intermediate
    /// owned fields, entry/footer scope, or connector-private seal is created.
    /// The source invoice covers the live loan slices as well as their complete
    /// original Arrow backing and all other retained caller sources.
    pub fn try_new_from_borrowed_input_observed(
        binding: &ConnectorWriteBinding,
        payload: &ConnectorEncodedPayload,
        input: &ConnectorWriteInputRef<'_>,
        source_retained_bytes: usize,
        admit: &mut impl FnMut(&WriterOwnedResourceFacts) -> Result<(), CompileControlError>,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<Self, PureConnectorCompileError<ConnectorError>> {
        let mut observer = ObservedCopy::new(source_retained_bytes, admit, work)?;
        let mut materialization =
            crate::metadata_materialization_copy::MetadataMaterializationCopy::new(&mut observer);
        let mut result = Self::try_new_core(
            binding,
            PayloadSource::Borrowed(payload),
            input,
            &mut materialization,
        )?;
        result.original_metadata_namespace = Some(materialization.finish_namespace()?);
        Ok(result)
    }

    /// Package decoding already owns the detached payload in its definition table.
    pub fn try_new_from_shared_payload_observed(
        binding: &ConnectorWriteBinding,
        payload: &Arc<ConnectorEncodedPayload>,
        input: &ConnectorWriteInputRef<'_>,
        source_retained_bytes: usize,
        admit: &mut impl FnMut(&WriterOwnedResourceFacts) -> Result<(), CompileControlError>,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<Self, PureConnectorCompileError<ConnectorError>> {
        let mut observer = ObservedCopy::new(source_retained_bytes, admit, work)?;
        let mut materialization =
            crate::metadata_materialization_copy::MetadataMaterializationCopy::new(&mut observer);
        let mut result = Self::try_new_core(
            binding,
            PayloadSource::Shared(payload),
            input,
            &mut materialization,
        )?;
        result.original_metadata_namespace = Some(materialization.finish_namespace()?);
        Ok(result)
    }

    /// The same complete writer law and copy body with actual independent
    /// temporary, recipe and reachable Field construction responsibility.
    /// Numeric admission remains separate from this genuine factory.
    pub fn try_new_from_borrowed_input_with_factory_in<
        H,
        F: novarocks_scalar_types::ValueSchemaCreationFactory<H>,
    >(
        binding: &ConnectorWriteBinding,
        payload: &Arc<ConnectorEncodedPayload>,
        input: &ConnectorWriteInputRef<'_>,
        source_retained_bytes: usize,
        factory: &F,
        admit: &mut impl FnMut(&WriterOwnedResourceFacts) -> Result<(), CompileControlError>,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<Self, crate::WriterOwnedCreationFailure<H>> {
        let mut observer = CreatedWriteCopy::new(source_retained_bytes, factory, admit, work)?;
        let mut materialization =
            crate::metadata_materialization_copy::MetadataMaterializationCopy::new(&mut observer);
        let mut result = Self::try_new_core(
            binding,
            PayloadSource::Shared(payload),
            input,
            &mut materialization,
        )?;
        result.original_metadata_namespace = Some(materialization.finish_namespace()?);
        Ok(result)
    }

    fn try_new_core<F: crate::write_input::WriteInputFields, O: OwnedCopy>(
        binding: &ConnectorWriteBinding,
        source: PayloadSource<'_>,
        input: &crate::write_input::ConnectorWriteInput<F>,
        observer: &mut O,
    ) -> Result<Self, O::Error> {
        // O(1) original-owner counts and requests before touching source fields.
        input.preflight_owned_roles(observer)?;
        let payload = match source {
            PayloadSource::Borrowed(value) => {
                observer.array::<u8>(value.payload().len(), 1)?;
                observer.arc::<ConnectorEncodedPayload>()?;
                observer.work(observer.mul(value.payload().len(), 2)?)?;
                value
            }
            PayloadSource::Shared(value) => value.as_ref(),
        };
        observer.source_floor(payload.payload().len())?;
        observer.arc::<ConnectorWriteInputShape>()?;
        observer.work(128)?;
        if let Some(source) = observer.source_invoice() {
            // All identity spellings are inside the truthful source union.
            // String equality and header validation are opaque library work.
            observer.work(observer.add(observer.mul(source, 8)?, 128)?)?;
        }
        observer.flush()?;
        payload
            .header()
            .validate_expected::<ConnectorCodecContractError>(
                binding.connector_name(),
                binding.catalog_handle(),
                ConnectorCodecCategory::WriteHandle,
            )
            .map_err(|error| invalid(error.to_string()))?;
        observer.step()?;
        if payload.payload().len() > MAX_CONNECTOR_WRITER_HANDLE_BYTES {
            return Err(resource("writer recipe handle exceeds the byte limit").into());
        }
        input.validate_with(observer)?;
        let mut schema_bytes = 0;
        for field in input.field_refs() {
            observer.work(1)?;
            if field.field().name().is_empty() {
                return Err(invalid("writer recipe input field name is empty").into());
            }
            crate::write_schema::validate_write_bound_field_schema_events::<O::Error>(
                field,
                1,
                &mut schema_bytes,
                |event| {
                    match event {
                        WriteSchemaVisit::BeforeField(field) => {
                            observer.work(128)?;
                            observer.source_floor(observer.add(
                                size_of::<arrow_schema::Field>(),
                                field.name().capacity(),
                            )?)?;
                            if let Some(source) = observer.source_invoice() {
                                let lookup = if field.metadata().is_empty() {
                                    64
                                } else {
                                    let key_bytes =
                                        novarocks_scalar_types::NR_LOGICAL_TYPE_KEY.len();
                                    novarocks_scalar_types::owned_resources::hashmap::string_operations_work_upper_bound(
                                    source, 1, key_bytes, key_bytes,
                                ).map_err(|error| observer.hash_error(error))?
                                };
                                observer.work(lookup)?;
                            }
                            observer.metadata_iteration(field.metadata().len(), 1)?;
                        }
                        WriteSchemaVisit::BeforeType(_) => {
                            observer.work(64)?;
                            observer.flush()?;
                        }
                        WriteSchemaVisit::Completed => observer.step()?,
                    }
                    Ok(())
                },
            )?;
            if let Some(input_type) = field.execution_type() {
                let matches = crate::write_field_matches_execution_type_observed::<
                    WriteFieldValidationFailure<O::Error>,
                >(field.field(), input_type, |units| {
                    observer
                        .work(units)
                        .map_err(WriteFieldValidationFailure::Caller)
                })
                .map_err(|error| match error {
                    WriteFieldValidationFailure::Caller(cause) => cause,
                    WriteFieldValidationFailure::Value(error) => invalid(format!(
                        "writer input Field has an invalid execution layout: {error}"
                    ))
                    .into(),
                })?;
                if !matches {
                    return Err(invalid(
                        "writer input Field conflicts with its complete execution declaration",
                    )
                    .into());
                }
            }
        }
        // One payload definition backs the target and its recipe. Include its
        // Arc allocation once in the retained size, independent of copy work.
        let charged_bytes = schema_bytes
            .checked_add(payload.payload().len())
            .and_then(|bytes| {
                bytes.checked_add(size_of::<ConnectorEncodedPayload>() + 2 * size_of::<usize>())
            })
            .and_then(|bytes| bytes.checked_add(size_of::<Self>()))
            .and_then(|bytes| {
                bytes.checked_add(size_of::<ConnectorWriteInputShape>() + 2 * size_of::<usize>())
            })
            .and_then(|bytes| {
                input
                    .source_field_count()
                    .checked_mul(size_of::<crate::ConnectorWriteFieldToken>())
                    .and_then(|token_bytes| bytes.checked_add(token_bytes))
            })
            .ok_or_else(|| resource("writer recipe retained charge overflowed"))?;
        // Count uses the same physical grammar without constructing fields.
        // The actual Arrow Union constructor remains the sole identity judge
        // during materialization, after all original child copies.
        if !observer.materializes() {
            let counted = input.owned_bounded_core(observer)?;
            debug_assert!(counted.is_none());
        }
        observer.begin_copy()?;
        let input = input
            .owned_bounded_core(observer)?
            .ok_or_else(|| invalid("writer owned copy did not materialize its input"))?;
        let payload = match source {
            PayloadSource::Shared(value) => Arc::clone(value),
            PayloadSource::Borrowed(_) => {
                observer.prefunded_request(
                    std::alloc::Layout::array::<u8>(payload.payload().len())
                        .map_err(|_| observer.arithmetic())?,
                    1,
                )?;
                let mut copied_payload = Vec::new();
                observer.flush()?;
                let reservation = copied_payload.try_reserve_exact(payload.payload().len());
                observer.reserve_exit(reservation)?;
                for segment in payload.payload().chunks(256) {
                    copied_payload.extend_from_slice(segment);
                    observer.step()?;
                }
                observer.flush()?;
                let payload = ConnectorEncodedPayload::new(
                    payload.header().clone(),
                    bytes::Bytes::from(copied_payload),
                );
                observer.step()?;
                observer.flush()?;
                let layout = novarocks_scalar_types::owned_resources::layout::arc_layout(
                    std::alloc::Layout::new::<ConnectorEncodedPayload>(),
                )
                .map_err(|_| observer.arithmetic())?;
                observer.prefunded_request(layout, 1)?;
                Arc::new(payload)
            }
        };
        let request =
            novarocks_scalar_types::owned_resources::layout::arc_layout(std::alloc::Layout::new::<
                ConnectorWriteInputShape,
            >())
            .map_err(|_| observer.arithmetic())?;
        observer.prefunded_request(request, 1)?;
        let input = Arc::new(input);
        observer.step()?;
        Ok(Self {
            binding: binding.clone(),
            payload,
            input,
            _storage: observer.storage_lifetime(),
            charged_bytes,
            original_metadata_namespace: None,
        })
    }

    pub const fn binding(&self) -> &ConnectorWriteBinding {
        &self.binding
    }
    pub const fn payload(&self) -> &Arc<ConnectorEncodedPayload> {
        &self.payload
    }
    pub fn input(&self) -> &ConnectorWriteInputShape {
        &self.input
    }
    pub fn original_metadata_namespace(&self) -> Option<&novarocks_scalar_types::owned_resources::metadata_materialization::MaterializedFieldNamespace>{
        self.original_metadata_namespace.as_ref()
    }

    pub const fn charged_bytes(&self) -> usize {
        self.charged_bytes
    }
}

enum WriteFieldValidationFailure<E> {
    Caller(E),
    Value(novarocks_scalar_types::ValueTypeError),
}
impl<E> From<novarocks_scalar_types::ValueTypeError> for WriteFieldValidationFailure<E> {
    fn from(error: novarocks_scalar_types::ValueTypeError) -> Self {
        Self::Value(error)
    }
}

fn invalid(message: impl Into<String>) -> ConnectorError {
    ConnectorError::new(ConnectorErrorKind::InvalidRequest, message)
}
fn resource(message: &'static str) -> ConnectorError {
    ConnectorError::new(ConnectorErrorKind::ResourceExhausted, message)
}

#[cfg(test)]
mod tests;
