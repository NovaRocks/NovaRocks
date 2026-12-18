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

//! Relation recipe drafts for connector validation.
//!
//! The neutral carrier never interprets private bytes. An exact connector codec
//! decodes every field of a draft, checks its private facts, and re-encodes a
//! canonical draft before sealing it as a program recipe. A recipe holds no
//! reader, catalog client, credential, task, or runtime adapter.

use crate::owned_copy::{ObservedCopy, OwnedCopy};
use crate::{ConnectorError, PureConnectorCompileError, WriterOwnedResourceFacts};
use novarocks_scalar_types::{CompileCheckpoints, CompileControlError};
use std::{error::Error, fmt, sync::Arc};

use crate::{
    ConnectorCodecCategory, ConnectorCodecContractError, ConnectorEncodedPayload,
    ConnectorReadBinding, ConnectorReadRelationPayload,
};

const RECIPE_IDENTITY_AND_ALLOCATION_CHARGE: usize = 1_024;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ConnectorReadRelationRecipeError {
    Header(ConnectorCodecContractError),
    BindingMismatch,
    PublicFactsMismatch,
    RetainedSizeOverflow,
}

impl fmt::Display for ConnectorReadRelationRecipeError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::Header(_) => "connector read recipe header does not match its binding",
            Self::BindingMismatch => "connector read recipe binding does not match its compiler",
            Self::PublicFactsMismatch => {
                "connector read recipe public facts changed during canonicalization"
            }
            Self::RetainedSizeOverflow => "connector read recipe retained size overflow",
        })
    }
}

impl std::error::Error for ConnectorReadRelationRecipeError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Header(source) => Some(source),
            _ => None,
        }
    }
}

/// Structurally checked input. Private payloads have not been interpreted yet.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ConnectorReadRelationRecipeDraft {
    binding: ConnectorReadBinding,
    relation: ConnectorReadRelationPayload,
    columns: Arc<[ConnectorEncodedPayload]>,
    payload_bytes: usize,
    charged_bytes: usize,
}

impl ConnectorReadRelationRecipeDraft {
    pub fn try_new(
        binding: ConnectorReadBinding,
        relation: ConnectorReadRelationPayload,
        columns: Vec<ConnectorEncodedPayload>,
    ) -> Result<Self, ConnectorReadRelationRecipeError> {
        let (payload_bytes, charged_bytes) =
            match validate_read_recipe(&binding, &relation, &columns, &mut || {
                Ok::<(), std::convert::Infallible>(())
            }) {
                Ok(facts) => facts,
                Err(ReadRecipeValidationError::Contract(error)) => return Err(error),
                Err(ReadRecipeValidationError::Observer(never)) => match never {},
            };
        let (relation, columns) = match copy_read_recipe(&relation, &columns, &mut PlainPayloadCopy)
        {
            Ok(owned) => owned,
            Err(never) => match never {},
        };
        Ok(Self {
            binding,
            relation,
            columns,
            payload_bytes,
            charged_bytes,
        })
    }

    /// Original structurally checked recipe law plus one detached owned copy.
    /// The caller owns the true source union, admission and checkpoint footer.
    pub fn try_new_observed(
        binding: &ConnectorReadBinding,
        relation: ConnectorReadRelationPayload,
        columns: Vec<ConnectorEncodedPayload>,
        source_retained_bytes: usize,
        admit: &mut impl FnMut(&WriterOwnedResourceFacts) -> Result<(), CompileControlError>,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<Self, PureConnectorCompileError<ReadRecipeOwnedError>> {
        let mut observer =
            ObservedCopy::new(source_retained_bytes, admit, work).map_err(lift_read_owned_error)?;
        let identity = preflight_read_recipe_header(binding, &columns, &mut observer)
            .map_err(lift_read_owned_error)?;
        observer.flush().map_err(lift_read_owned_error)?;
        let header = validate_read_recipe_header(binding, &mut || {
            observer.step()?;
            observer.flush()
        });
        match header {
            Ok(()) => {}
            Err(ReadRecipeValidationError::Contract(error)) => {
                return Err(PureConnectorCompileError::Connector(
                    ReadRecipeOwnedError::Contract(error),
                ));
            }
            Err(ReadRecipeValidationError::Observer(error)) => {
                return Err(lift_read_owned_error(error));
            }
        }
        preflight_read_recipe_payloads(&relation, &columns, identity, &mut observer)
            .map_err(lift_read_owned_error)?;
        observer.flush().map_err(lift_read_owned_error)?;
        let result = validate_read_recipe_payloads(binding, &relation, &columns, &mut || {
            observer.step()?;
            observer.flush()
        });
        let (payload_bytes, charged_bytes) = match result {
            Ok(facts) => facts,
            Err(ReadRecipeValidationError::Contract(error)) => {
                return Err(PureConnectorCompileError::Connector(
                    ReadRecipeOwnedError::Contract(error),
                ));
            }
            Err(ReadRecipeValidationError::Observer(error)) => {
                return Err(lift_read_owned_error(error));
            }
        };
        observer.begin_copy().map_err(lift_read_owned_error)?;
        let (relation, columns) =
            copy_read_recipe(&relation, &columns, &mut ObservedPayloadCopy(&mut observer))
                .map_err(lift_read_owned_error)?;
        observer.flush().map_err(lift_read_owned_error)?;
        let binding = binding.clone();
        observer.step().map_err(lift_read_owned_error)?;
        observer.flush().map_err(lift_read_owned_error)?;
        Ok(Self {
            binding,
            relation,
            columns,
            payload_bytes,
            charged_bytes,
        })
    }

    pub const fn binding(&self) -> &ConnectorReadBinding {
        &self.binding
    }

    pub const fn relation(&self) -> &ConnectorReadRelationPayload {
        &self.relation
    }

    pub fn columns(&self) -> &[ConnectorEncodedPayload] {
        &self.columns
    }

    pub const fn payload_bytes(&self) -> usize {
        self.payload_bytes
    }

    pub const fn charged_bytes(&self) -> usize {
        self.charged_bytes
    }

    pub fn into_parts(
        self,
    ) -> (
        ConnectorReadBinding,
        ConnectorReadRelationPayload,
        Vec<ConnectorEncodedPayload>,
    ) {
        (self.binding, self.relation, self.columns.to_vec())
    }
}

/// The original recipe contract and the original owned-resource rejection stay
/// distinct. Neither branch certifies connector-private payload semantics.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ReadRecipeOwnedError {
    Contract(ConnectorReadRelationRecipeError),
    Resources(ConnectorError),
}
impl fmt::Display for ReadRecipeOwnedError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Contract(error) => error.fmt(f),
            Self::Resources(error) => error.fmt(f),
        }
    }
}
impl Error for ReadRecipeOwnedError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        Some(match self {
            Self::Contract(error) => error,
            Self::Resources(error) => error,
        })
    }
}
fn lift_read_owned_error(
    error: PureConnectorCompileError<ConnectorError>,
) -> PureConnectorCompileError<ReadRecipeOwnedError> {
    match error {
        PureConnectorCompileError::Control(cause) => PureConnectorCompileError::Control(cause),
        PureConnectorCompileError::Connector(error) => {
            PureConnectorCompileError::Connector(ReadRecipeOwnedError::Resources(error))
        }
    }
}
enum ReadRecipeValidationError<E> {
    Contract(ConnectorReadRelationRecipeError),
    Observer(E),
}
fn validate_read_recipe<E>(
    binding: &ConnectorReadBinding,
    relation: &ConnectorReadRelationPayload,
    columns: &[ConnectorEncodedPayload],
    observe: &mut impl FnMut() -> Result<(), E>,
) -> Result<(usize, usize), ReadRecipeValidationError<E>> {
    validate_read_recipe_header(binding, observe)?;
    validate_read_recipe_payloads(binding, relation, columns, observe)
}
fn validate_read_recipe_header<E>(
    binding: &ConnectorReadBinding,
    observe: &mut impl FnMut() -> Result<(), E>,
) -> Result<(), ReadRecipeValidationError<E>> {
    let same_instance =
        binding.descriptor().catalog_name == *binding.catalog_handle().catalog_name();
    observe().map_err(ReadRecipeValidationError::Observer)?;
    if !same_instance {
        return Err(ReadRecipeValidationError::Contract(
            ConnectorReadRelationRecipeError::BindingMismatch,
        ));
    }
    Ok(())
}
fn validate_read_recipe_payloads<E>(
    binding: &ConnectorReadBinding,
    relation: &ConnectorReadRelationPayload,
    columns: &[ConnectorEncodedPayload],
    observe: &mut impl FnMut() -> Result<(), E>,
) -> Result<(usize, usize), ReadRecipeValidationError<E>> {
    let mut payload_bytes = 0usize;
    // The fixed charge covers the binding's bounded identity allocation.
    // Element sizes include each embedded header; its variable string
    // backing and allocation overhead are charged in the loop below.
    let initial = (|| {
        let charged_bytes = std::mem::size_of::<ConnectorReadRelationRecipeDraft>()
            .checked_add(RECIPE_IDENTITY_AND_ALLOCATION_CHARGE)
            .ok_or(ConnectorReadRelationRecipeError::RetainedSizeOverflow)?
            .checked_add(
                columns
                    .len()
                    .checked_mul(std::mem::size_of::<ConnectorEncodedPayload>())
                    .ok_or(ConnectorReadRelationRecipeError::RetainedSizeOverflow)?,
            )
            .ok_or(ConnectorReadRelationRecipeError::RetainedSizeOverflow)?;
        Ok::<usize, ConnectorReadRelationRecipeError>(charged_bytes)
    })();
    observe().map_err(ReadRecipeValidationError::Observer)?;
    let mut charged_bytes = initial.map_err(ReadRecipeValidationError::Contract)?;
    for (payload, category) in [
        (relation.table(), ConnectorCodecCategory::ReadTable),
        (relation.view(), ConnectorCodecCategory::ReadView),
    ]
    .into_iter()
    .chain(
        columns
            .iter()
            .map(|payload| (payload, ConnectorCodecCategory::ReadColumn)),
    ) {
        let header = payload
            .header()
            .validate_expected::<ConnectorCodecContractError>(
                &binding.descriptor().connector_name,
                binding.catalog_handle(),
                category,
            )
            .map_err(ConnectorReadRelationRecipeError::Header);
        observe().map_err(ReadRecipeValidationError::Observer)?;
        header.map_err(ReadRecipeValidationError::Contract)?;
        let charge = (|| {
            let next_payload_bytes = payload_bytes
                .checked_add(payload.payload().len())
                .ok_or(ConnectorReadRelationRecipeError::RetainedSizeOverflow)?;
            let next_charged_bytes = charged_bytes
                .checked_add(payload.payload().len())
                .and_then(|bytes| {
                    bytes.checked_add(payload.header().connector_name().as_str().len())
                })
                .and_then(|bytes| {
                    bytes.checked_add(payload.header().catalog().catalog_name().as_str().len())
                })
                .and_then(|bytes| bytes.checked_add(2 * std::mem::size_of::<usize>()))
                .ok_or(ConnectorReadRelationRecipeError::RetainedSizeOverflow)?;
            Ok::<_, ConnectorReadRelationRecipeError>((next_payload_bytes, next_charged_bytes))
        })();
        observe().map_err(ReadRecipeValidationError::Observer)?;
        (payload_bytes, charged_bytes) = charge.map_err(ReadRecipeValidationError::Contract)?;
    }
    Ok((payload_bytes, charged_bytes))
}

fn preflight_read_recipe_header<O: OwnedCopy>(
    binding: &ConnectorReadBinding,
    columns: &Vec<ConnectorEncodedPayload>,
    observer: &mut O,
) -> Result<usize, O::Error> {
    // The caller's input Vec is source backing, not a fresh-output request.
    observer.source_floor(observer.add(
        size_of::<Vec<ConnectorEncodedPayload>>(),
        observer.mul(columns.capacity(), size_of::<ConnectorEncodedPayload>())?,
    )?)?;
    observer.source_floor(size_of::<ConnectorReadRelationPayload>())?;
    observer.source_floor(size_of::<ConnectorReadBinding>())?;
    observer.array::<ConnectorEncodedPayload>(columns.len(), 2)?;
    observer.arc_slice::<ConnectorEncodedPayload>(columns.len())?;
    observer.work(observer.add(
        observer.mul(columns.len(), 2 * size_of::<ConnectorEncodedPayload>())?,
        256,
    )?)?;
    let identity = observer.add(
        binding.descriptor().connector_name.as_str().len(),
        observer.add(
            binding.descriptor().catalog_name.as_str().len(),
            binding.catalog_handle().catalog_name().as_str().len(),
        )?,
    )?;
    observer.work(observer.add(observer.mul(identity, 8)?, 128)?)?;
    Ok(identity)
}
fn preflight_read_recipe_payloads<O: OwnedCopy>(
    relation: &ConnectorReadRelationPayload,
    columns: &[ConnectorEncodedPayload],
    identity: usize,
    observer: &mut O,
) -> Result<(), O::Error> {
    for payload in [relation.table(), relation.view()]
        .into_iter()
        .chain(columns.iter())
    {
        observer.source_floor(payload.payload().len())?;
        observer.array::<u8>(payload.payload().len(), 1)?;
        if !payload.payload().is_empty() {
            let shared = novarocks_scalar_types::owned_resources::layout::bytes_shared_upper()
                .map_err(|error| match error {
                    novarocks_scalar_types::owned_resources::layout::LayoutResourceError::SourceModel =>
                        O::Error::from(ConnectorError::new(crate::ConnectorErrorKind::InvalidRequest,
                            "read recipe bytes request source model differs from the locked implementation")),
                    _ => observer.arithmetic(),
                })?;
            observer.array::<u8>(shared, 1)?;
        }
        let text = observer.add(
            payload.header().connector_name().as_str().len(),
            payload.header().catalog().catalog_name().as_str().len(),
        )?;
        observer.source_floor(text)?;
        observer.work(observer.add(
            observer.mul(payload.payload().len(), 2)?,
            observer.add(observer.mul(observer.add(identity, text)?, 8)?, 256)?,
        )?)?;
        observer.step()?;
    }
    Ok(())
}

trait PayloadCopy {
    type Error;
    fn reserve<T>(&mut self, count: usize) -> Result<Vec<T>, Self::Error>;
    fn step(&mut self) -> Result<(), Self::Error>;
    fn flush(&mut self) -> Result<(), Self::Error>;
}
struct PlainPayloadCopy;
impl PayloadCopy for PlainPayloadCopy {
    type Error = std::convert::Infallible;
    fn reserve<T>(&mut self, count: usize) -> Result<Vec<T>, Self::Error> {
        Ok(Vec::with_capacity(count))
    }
    fn step(&mut self) -> Result<(), Self::Error> {
        Ok(())
    }
    fn flush(&mut self) -> Result<(), Self::Error> {
        Ok(())
    }
}
struct ObservedPayloadCopy<'a, O>(&'a mut O);
impl<O: OwnedCopy> PayloadCopy for ObservedPayloadCopy<'_, O> {
    type Error = O::Error;
    fn reserve<T>(&mut self, count: usize) -> Result<Vec<T>, Self::Error> {
        self.0.flush()?;
        let mut output = Vec::new();
        let result = output.try_reserve_exact(count);
        self.0.reserve_exit(result)?;
        Ok(output)
    }
    fn step(&mut self) -> Result<(), Self::Error> {
        self.0.step()
    }
    fn flush(&mut self) -> Result<(), Self::Error> {
        self.0.flush()
    }
}
fn owned_payload_with<P: PayloadCopy>(
    payload: &ConnectorEncodedPayload,
    policy: &mut P,
) -> Result<ConnectorEncodedPayload, P::Error> {
    policy.flush()?;
    let header = payload.header().clone();
    policy.step()?;
    policy.flush()?;
    let mut bytes = policy.reserve(payload.payload().len())?;
    for segment in payload.payload().chunks(256) {
        bytes.extend_from_slice(segment);
        policy.step()?;
    }
    policy.flush()?;
    let output = ConnectorEncodedPayload::new(header, bytes::Bytes::from(bytes));
    policy.step()?;
    policy.flush()?;
    Ok(output)
}
fn copy_read_recipe<P: PayloadCopy>(
    relation: &ConnectorReadRelationPayload,
    columns: &[ConnectorEncodedPayload],
    policy: &mut P,
) -> Result<(ConnectorReadRelationPayload, Arc<[ConnectorEncodedPayload]>), P::Error> {
    let relation = ConnectorReadRelationPayload::new(
        relation.kind(),
        owned_payload_with(relation.table(), policy)?,
        owned_payload_with(relation.view(), policy)?,
    );
    policy.step()?;
    let mut output = policy.reserve(columns.len())?;
    for column in columns {
        output.push(owned_payload_with(column, policy)?);
        policy.step()?;
    }
    policy.flush()?;
    let output = output.into_boxed_slice().into_vec();
    policy.step()?;
    policy.flush()?;
    let output = Arc::from(output);
    policy.step()?;
    policy.flush()?;
    Ok((relation, output))
}
impl AsRef<ConnectorReadRelationRecipeDraft> for ConnectorReadRelationRecipeDraft {
    fn as_ref(&self) -> &ConnectorReadRelationRecipeDraft {
        self
    }
}

#[cfg(test)]
#[path = "recipe/owned_tests.rs"]
mod owned_tests;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        CatalogConnectorBinding, CatalogHandle, CatalogName, CatalogVersion,
        ConnectorEnvelopeHeader, ConnectorName, ConnectorReadRelationKind,
    };
    use bytes::Bytes;
    pub(super) fn binding(version: u8) -> ConnectorReadBinding {
        let catalog_name = CatalogName::try_from_canonical("lake").unwrap();
        ConnectorReadBinding::new(
            CatalogConnectorBinding {
                connector_name: ConnectorName::parse("iceberg").unwrap(),
                catalog_name: catalog_name.clone(),
            },
            CatalogHandle::new(catalog_name, CatalogVersion::from_bytes([version; 32])),
        )
    }

    pub(super) fn payload(
        binding: &ConnectorReadBinding,
        category: ConnectorCodecCategory,
        bytes: Bytes,
    ) -> ConnectorEncodedPayload {
        ConnectorEncodedPayload::new(
            ConnectorEnvelopeHeader::new(
                binding.descriptor().connector_name.clone(),
                binding.catalog_handle().clone(),
                category,
            ),
            bytes,
        )
    }

    #[test]
    fn draft_rejects_cross_generation_and_charges_large_payload() {
        let current = binding(1);
        let other = binding(2);
        let relation = ConnectorReadRelationPayload::new(
            ConnectorReadRelationKind::Table,
            payload(&current, ConnectorCodecCategory::ReadTable, Bytes::new()),
            payload(
                &other,
                ConnectorCodecCategory::ReadView,
                Bytes::from_static(b"view"),
            ),
        );
        assert_eq!(
            ConnectorReadRelationRecipeDraft::try_new(current.clone(), relation, vec![]),
            Err(ConnectorReadRelationRecipeError::Header(
                ConnectorCodecContractError::CatalogMismatch
            ))
        );
        let len = 16 * 1024 * 1024 + 1;
        let large = payload(
            &current,
            ConnectorCodecCategory::ReadTable,
            Bytes::from(vec![0; len]),
        );
        let relation = ConnectorReadRelationPayload::new(
            ConnectorReadRelationKind::Table,
            large,
            payload(&current, ConnectorCodecCategory::ReadView, Bytes::new()),
        );
        let draft = ConnectorReadRelationRecipeDraft::try_new(current, relation, vec![]).unwrap();
        assert_eq!(draft.payload_bytes(), len);
        assert!(draft.charged_bytes() > len);
    }
}
