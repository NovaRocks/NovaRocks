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

//! Protect retained ID-less data when a schema edit changes the interpretation
//! of physical names. Read the original table through its request-bound FileIO.
use super::{
    ConnectorError, ConnectorRequestContext, ConnectorSchemaChange, IcebergMetadataContext,
    TableRequirement, TableUpdate, find_field_id, internal, invalid, unavailable, unsupported,
    validate_context,
};
use crate::commit::{manifest_sources::SnapshotSources, staging::PreparedChange};
use crate::iceberg::{
    io::FileRead,
    spec::{DataContentType, DataFileFormat, NameMapping, TableMetadata},
    table::Table,
};
use crate::schema_mapping::{
    encode_name_mapping,
    evolution::{self, PROPERTY},
    parse_name_mapping,
};
use crate::typed_read::FileFieldIdCoverage;
use parquet::{
    arrow::{
        arrow_reader::{ArrowReaderMetadata, ArrowReaderOptions},
        async_reader::MetadataFetch,
    },
    errors::ParquetError,
    file::metadata::ParquetMetaDataReader,
};
use std::collections::{BTreeMap, HashMap, HashSet};

pub(super) fn prepare(
    runtime: &IcebergMetadataContext,
    table: &Table,
    change: &ConnectorSchemaChange,
    prepared: &mut PreparedChange,
    context: &ConnectorRequestContext,
) -> Result<(), ConnectorError> {
    let metadata = table.metadata();
    let Some((before, after)) = stage(metadata, change, prepared)? else {
        return Ok(());
    };
    if metadata.snapshots().len() == 0 {
        return Ok(());
    }
    let table = table.clone();
    let read = context.clone();
    let checked = runtime
        .resources()
        .catalog_runtime()
        .block_on(async move { check_history(&table, &before, &after, &read).await });
    validate_context(context)?;
    checked.map_err(unavailable)?
}

// Design: ADR-0461 (docs/adr/ADR-0461-preserve-iceberg-logical-types-and-retained-field-identity.md)
fn stage(
    metadata: &TableMetadata,
    change: &ConnectorSchemaChange,
    prepared: &mut PreparedChange,
) -> Result<Option<(NameMapping, NameMapping)>, ConnectorError> {
    let (path, added) = match change {
        ConnectorSchemaChange::RenameColumn { path, .. } => (path.clone(), false),
        ConnectorSchemaChange::AddColumn { parent, column, .. } => {
            let mut path = parent.clone();
            path.segments.push(column.name.clone());
            (path, true)
        }
        _ => return Ok(None),
    };
    let raw = metadata.properties().get(PROPERTY);
    if raw.is_none() && added {
        return Ok(None);
    }
    // A concurrent first mapping installed with an append must invalidate
    // even a rename prepared against a table with no snapshot.
    let mut refs = BTreeMap::from([("main", metadata.current_snapshot_id())]);
    if raw.is_some() {
        for (name, reference) in metadata.refs() {
            refs.insert(name, Some(reference.snapshot_id));
        }
    }
    prepared
        .requirements
        .extend(
            refs.into_iter()
                .map(|(name, snapshot_id)| TableRequirement::RefSnapshotIdMatch {
                    r#ref: name.to_owned(),
                    snapshot_id,
                }),
        );
    let Some(raw) = raw else { return Ok(None) };
    let schema = prepared
        .updates
        .iter()
        .find_map(|update| match update {
            TableUpdate::AddSchema { schema } => Some(schema),
            _ => None,
        })
        .ok_or_else(|| internal("missing evolved Iceberg schema"))?;
    let source = if added {
        schema
    } else {
        metadata.current_schema().as_ref()
    };
    let changed = find_field_id(source.as_struct().fields(), &path)?;
    let before = parse_name_mapping(raw).map_err(invalid)?;
    let after = evolution::evolve(&before, schema, changed, added)
        .map_err(|message| unsupported(message).with_public_failure_detail())?;
    if before == after {
        return Ok(None);
    }
    let encoded = encode_name_mapping(&after).map_err(invalid)?;
    if let Some(TableUpdate::SetProperties { updates }) = prepared
        .updates
        .iter_mut()
        .find(|update| matches!(update, TableUpdate::SetProperties { .. }))
    {
        updates.insert(PROPERTY.to_owned(), encoded);
    } else {
        prepared.updates.push(TableUpdate::SetProperties {
            updates: HashMap::from([(PROPERTY.to_owned(), encoded)]),
        });
    }
    Ok(Some((before, after)))
}

fn read_error(error: crate::iceberg::Error) -> ConnectorError {
    unavailable(format!(
        "read retained Iceberg data for name mapping: {error}"
    ))
}

pub(in crate::catalog_control) async fn check_history(
    table: &Table,
    before: &NameMapping,
    after: &NameMapping,
    context: &ConnectorRequestContext,
) -> Result<(), ConnectorError> {
    let io = table.file_io();
    let metadata = table.metadata();
    let mut manifests = HashSet::new();
    let mut files = HashSet::new();
    for snapshot in metadata.snapshots() {
        validate_context(context)?;
        let sources = SnapshotSources::load(metadata, snapshot, io, || {
            validate_context(context).map_err(|e| {
                crate::iceberg::Error::new(crate::iceberg::ErrorKind::Unexpected, e.to_string())
            })
        })
        .await
        .map_err(read_error)?;
        for source in sources.sources() {
            validate_context(context)?;
            if !manifests.insert(source.descriptor.manifest_path.clone()) {
                continue;
            }
            let raw = source.load(io).await.map_err(read_error)?;
            // A removed entry can still be read through a change window.
            for bound in source.bind(&raw).map_err(read_error)? {
                validate_context(context)?;
                let entry = bound.map_err(read_error)?.raw;
                if entry.content_type() != DataContentType::Data
                    || !files.insert(entry.file_path().to_owned())
                {
                    continue;
                }
                if entry.file_format() != DataFileFormat::Parquet {
                    return Err(unsupported(format!(
                        "cannot verify retained {:?} fields for an Iceberg name mapping change",
                        entry.file_format()
                    )));
                }
                let input = io.new_input(entry.file_path()).map_err(read_error)?;
                let reader = input.reader().await.map_err(read_error)?;
                let footer = ParquetMetaDataReader::new()
                    .load_and_finish(Footer(reader), entry.file_size_in_bytes())
                    .await
                    .map_err(|error| {
                        unavailable(format!(
                            "read retained Parquet footer for name mapping: {error}"
                        ))
                    })?;
                let arrow = ArrowReaderMetadata::try_new(
                    footer.into(),
                    ArrowReaderOptions::new().with_skip_arrow_metadata(true),
                )
                .map_err(|error| invalid(format!("resolve retained Parquet fields: {error}")))?;
                let coverage =
                    crate::file_reader::field_identity::original_field_id_coverage(arrow.schema())
                        .map_err(
                            crate::file_reader::field_identity::FieldIdentityError::into_read_error,
                        )?;
                if coverage == FileFieldIdCoverage::None {
                    evolution::check_retained_file(arrow.schema(), before, after).map_err(
                        |message| {
                            unsupported(format!("{message} in snapshot {}", snapshot.snapshot_id()))
                                .with_public_failure_detail()
                        },
                    )?;
                }
            }
        }
    }
    Ok(())
}

struct Footer(Box<dyn FileRead>);
impl MetadataFetch for Footer {
    fn fetch(
        &mut self,
        range: std::ops::Range<u64>,
    ) -> futures::future::BoxFuture<'_, parquet::errors::Result<bytes::Bytes>> {
        Box::pin(async move {
            self.0
                .read(range)
                .await
                .map_err(|e| ParquetError::External(Box::new(e)))
        })
    }
}

#[cfg(test)]
#[path = "mapping/tests.rs"]
mod tests;
