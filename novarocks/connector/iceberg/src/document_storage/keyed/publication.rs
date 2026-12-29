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

//! Shared publication path for lazy reads, commit preparation and retention.

use super::view;
use crate::iceberg::spec::TableMetadata;
use novarocks_connector_api::connector::{KeyedDocumentReadError, KeyedMvPublicationPath};
use novarocks_connector_types::{ConnectorError, ConnectorErrorKind};

pub(crate) fn observe<E>(
    metadata: &TableMetadata,
    check_active: impl Fn() -> Result<(), E>,
    error: impl Fn(KeyedDocumentReadError) -> E,
) -> Result<KeyedMvPublicationPath, E> {
    let path = KeyedMvPublicationPath::observe(
        metadata.current_snapshot_id(),
        |id| {
            check_active()?;
            metadata
                .snapshot_by_id(id)
                .map(|snapshot| {
                    view::project_snapshot_scope(
                        snapshot,
                        Some(id) == metadata.current_snapshot_id(),
                        true,
                    )
                })
                .transpose()
                .map_err(&error)
        },
        |message| error(ConnectorError::new(ConnectorErrorKind::CorruptData, message).into()),
    )?;
    if let Ok(boundary) = &path.boundary {
        for record in &boundary.records {
            view::validate_record_binding(metadata, record).map_err(|e| error(e.into()))?;
        }
    }
    Ok(path)
}
