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

use novarocks_connector_api::connector::{KeyedMvStorageReset, KeyedPublication};

use crate::document_storage::keyed::{envelope, keys, write};
use crate::iceberg::{Error, ErrorKind, Result, TableUpdate, spec::Operation};

use super::model::{CommitProtocol, OperationIntent, OperationToken};
use super::slot_change::document_error;
use super::staging::{PreparedChange, Preparer, StagedView};

pub(crate) struct StorageResetPreparer(pub(crate) KeyedMvStorageReset);

#[async_trait::async_trait]
impl Preparer for StorageResetPreparer {
    async fn prepare(
        &self,
        view: &StagedView<'_>,
        intent: &OperationIntent,
    ) -> Result<PreparedChange> {
        let original = self.0.layout.base();
        if !matches!(intent.protocol(), CommitProtocol::MvStorageReset { .. })
            || intent.token() != OperationToken::from_mutation(original.admission.operation_id())
            || view.round_parent() != original.metadata.snapshot_id()
            || !intent.changes().added.is_empty()
            || !intent.changes().removed.is_empty()
        {
            return Err(Error::new(
                ErrorKind::DataInvalid,
                "MV storage reset lost its original zero-file main intent",
            ));
        }
        let snapshot_id = view.stage_snapshot_id()?;
        let documents = &self.0.documents;
        let observed =
            crate::document_storage::keyed::view::parse_properties(view.metadata().properties())
                .map_err(crate::document_storage::observation::keyed_read_error)
                .map_err(document_error)?;
        for (key, expected) in &self.0.resolved_markers {
            if observed.markers.get(key).map(|marker| marker.digest(key)) != Some(*expected) {
                return Err(super::new_manifests::commit_validation_error_for(
                    intent.protocol().operation(),
                    "MV storage reset resolved marker changed since admission",
                ));
            }
        }
        let keyed = KeyedPublication {
            records: vec![self.0.record().map_err(document_error)?],
            versions: documents.versions.clone(),
            roots: documents.roots.clone(),
            markers_remove: self.0.resolved_markers.keys().cloned().collect(),
            ..Default::default()
        };
        let prepared =
            write::publication_updates(view.metadata(), &keyed).map_err(document_error)?;
        // The previous manifest list is still held by the old snapshot. A
        // whole-table reset needs no deleted-entry manifests in the new head.
        let mut change = super::overwrite::prepare_snapshot_change(
            view,
            intent,
            snapshot_id,
            Operation::Delete,
            Vec::new(),
            prepared.summary.into_iter().collect(),
            true,
        )
        .await?;
        change.updates.extend(prepared.updates);
        if !documents.slots.is_empty() {
            let updates = documents
                .slots
                .iter()
                .map(|(name, value)| {
                    Ok((
                        keys::slot_key(name),
                        envelope::encode_slot(name, value, Some(snapshot_id))?,
                    ))
                })
                .collect::<std::result::Result<_, novarocks_connector_types::ConnectorError>>()
                .map_err(document_error)?;
            change.updates.push(TableUpdate::SetProperties { updates });
        }
        Ok(change)
    }
}
