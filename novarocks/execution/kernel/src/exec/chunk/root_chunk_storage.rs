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

//! Check the original Arrow schema and each physical carrier at handoff.
use super::root_array_storage::validate_carriers;
use super::root_schema_backing::{
    RootFieldSource, RootSchemaBackingError, RootSchemaInspection, RootSchemaSource,
};

/// Explicit construction namespaces attached to this same ChunkSchema.
/// Missing positive sources remain a refusal; equal schemas cannot elect one.
fn sources(
    schema: &ChunkSchema,
) -> Result<(RootSchemaSource<'_>, RootFieldSource<'_>), RootArrayStorageError> {
    if schema.is_typed() {
        // The private typed author guarantees metadata-free representation;
        // the inspector independently checks every actual zero capacity. This
        // is no receipt for a connector or arbitrary empty-map history.
        return Ok((
            RootSchemaSource::CanonicalExecution,
            RootFieldSource::CanonicalExecution,
        ));
    }
    if let Some(original) = schema.metadata_materializations() {
        if !original.schema_owner().lends(&schema.arrow_schema_ref()) {
            return Err(RootArrayStorageError::UnknownMetadataOwner);
        }
        if original.fields().len() > 65_536 {
            return Err(RootArrayStorageError::WorkExceeded);
        }
        let index = original
            .checked_field_index()
            .ok_or(RootArrayStorageError::UnknownMetadataOwner)?;
        let fields = RootFieldSource::Original {
            index,
            attached: schema.field_metadata_origins(),
        };
        let root = match schema.schema_metadata_origin() {
            Some(owner) => RootSchemaSource::M07(owner),
            None => RootSchemaSource::Original(original.schema_owner()),
        };
        return Ok((root, fields));
    }
    Ok((
        RootSchemaSource::M07(
            schema
                .schema_metadata_origin()
                .ok_or(RootArrayStorageError::UnknownMetadataOwner)?,
        ),
        RootFieldSource::M07(
            schema
                .field_metadata_origins()
                .ok_or(RootArrayStorageError::UnknownMetadataOwner)?,
        ),
    ))
}

fn inspect_indices<'a>(
    schema: &'a ChunkSchema,
    fields: RootFieldSource<'a>,
    inspection: &mut RootSchemaInspection<'a>,
) -> Result<(), RootArrayStorageError> {
    if matches!(fields, RootFieldSource::CanonicalExecution) {
        // Canonical metadata has no provenance index; the complete schema
        // walk below independently checks the zero-capacity representation.
        return Ok(());
    }
    for slot in schema.slots() {
        if let Some(local) = slot.metadata_origins() {
            inspection.inspect_origin_index(local).map_err(map_error)?;
        } else if schema.metadata_materializations().is_none() {
            return Err(RootArrayStorageError::UnknownMetadataOwner);
        }
    }
    match fields {
        RootFieldSource::M07(origins) => {
            inspection.inspect_origin_index(origins).map_err(map_error)
        }
        RootFieldSource::CanonicalExecution => Ok(()),
        RootFieldSource::Original { index, attached } => {
            if let Some(origins) = attached {
                inspection
                    .inspect_origin_index(origins)
                    .map_err(map_error)?;
            }
            inspection
                .inspect_original_index(index, attached)
                .map_err(map_error)
        }
    }
}
use super::{Chunk, ChunkSchema, RootArrayStorageError};
use novarocks_result_types::{RootOutputKind, RootProfileV1};

/// All roots validate provenance, nesting depth and concrete carriers. The
/// client profile also limits the width and structural work of a result.
pub fn validate_root_chunk(
    kind: RootOutputKind,
    chunk: &Chunk,
) -> Result<(), RootArrayStorageError> {
    let client = kind == RootOutputKind::ClientRows;
    if client
        && (chunk.record_batch().num_columns() > RootProfileV1::MAX_COLUMNS
            || chunk.chunk_schema().slots().len() > RootProfileV1::MAX_COLUMNS)
    {
        return Err(RootArrayStorageError::WorkExceeded);
    }
    let schema = chunk.chunk_schema();
    let (top, origins) = sources(schema)?;
    // Validate the ACTUAL batch Arc first. Expected equality is not provenance;
    // an independently allocated equal map can have arbitrary table history.
    let actual = chunk.record_batch().schema();
    match top {
        RootSchemaSource::M07(owner) if owner.backing_bytes_for(&actual).is_some() => {}
        RootSchemaSource::Original(owner) if owner.lends(&actual) => {}
        RootSchemaSource::CanonicalExecution
            if std::sync::Arc::ptr_eq(&actual, &schema.arrow_schema_ref()) => {}
        _ => return Err(RootArrayStorageError::UnknownMetadataOwner),
    }
    let mut metadata = RootSchemaInspection::for_root(client);
    inspect_indices(schema, origins, &mut metadata)?;
    metadata
        .inspect_schema_source(&actual, top, origins)
        .map_err(map_error)?;
    validate_carriers(client, chunk.record_batch(), &mut |ty| {
        metadata
            .inspect_data_type_source(ty, origins)
            .map_err(map_error)
    })
}
fn map_error(error: RootSchemaBackingError) -> RootArrayStorageError {
    match error {
        RootSchemaBackingError::WorkExceeded => RootArrayStorageError::WorkExceeded,
        RootSchemaBackingError::UnsupportedType => RootArrayStorageError::UnsupportedSchemaType,
        RootSchemaBackingError::UnknownSchemaMetadataOwner
        | RootSchemaBackingError::UnknownFieldMetadataOwner
        | RootSchemaBackingError::UninspectedOriginIndex => {
            RootArrayStorageError::UnknownMetadataOwner
        }
    }
}

#[cfg(test)]
#[path = "root_positive_source_tests.rs"]
mod root_positive_source_tests;

#[cfg(test)]
#[path = "canonical_root_source_tests.rs"]
mod canonical_root_source_tests;
