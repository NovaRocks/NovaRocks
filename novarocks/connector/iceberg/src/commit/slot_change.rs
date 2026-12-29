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

//! Zero-file slot changes carry the observed round's records and assert its main.
// Design: ADR-0180 (docs/adr/ADR-0180-inline-keyed-documents-and-snapshot-records.md)

use super::{
    model::{CommitProtocol, OperationIntent, RequestShape},
    staging::{PreparedChange, Preparer, StagedView},
};
use crate::document_storage::keyed::{envelope, keys, record, view};
use crate::document_storage::refresh_state;
use crate::iceberg::spec::{Operation, TableMetadata};
use crate::iceberg::{Error, ErrorKind, Result, TableUpdate};
use async_trait::async_trait;
use novarocks_connector_api::connector::{
    ConnectorSnapshotRecord, KeyedDocumentReadError, KeyedSlotChange, MV_RESULT_DOCUMENT_OWNER,
};
use novarocks_connector_types::{ConnectorError, ConnectorErrorKind};
use std::collections::{BTreeSet, HashMap};

pub(crate) fn document_error(error: impl std::error::Error + Send + Sync + 'static) -> Error {
    Error::new(
        ErrorKind::DataInvalid,
        format!("keyed document commit: {error}"),
    )
    .with_source(error)
}
fn read_error(error: KeyedDocumentReadError) -> Error {
    match error {
        KeyedDocumentReadError::Invalid(error) => document_error(error),
        legacy @ KeyedDocumentReadError::LegacyFormat { .. } => {
            Error::new(ErrorKind::FeatureUnsupported, legacy.to_string()).with_source(legacy)
        }
    }
}

pub(crate) struct ResultPublicationCarrier<'a> {
    pub snapshot: i64,
    pub standard: &'a str,
    pub publication: ConnectorSnapshotRecord,
}

pub(crate) fn result_publication_carrier(
    metadata: &TableMetadata,
    check_active: impl Fn() -> Result<()>,
) -> Result<Option<ResultPublicationCarrier<'_>>> {
    Ok(result_publication_path(metadata, check_active)?.carrier)
}

pub(crate) struct ResultPublicationPath<'a> {
    carrier: Option<ResultPublicationCarrier<'a>>,
    protected: BTreeSet<i64>,
}

impl ResultPublicationPath<'_> {
    pub(crate) fn protected(self) -> BTreeSet<i64> {
        self.protected
    }
}

/// Walk the same publication boundaries as the lazy reader. Only a complete
/// history observation can distinguish an expired parent from a partial load.
pub(crate) fn result_publication_path(
    metadata: &TableMetadata,
    check_active: impl Fn() -> Result<()>,
) -> Result<ResultPublicationPath<'_>> {
    let path =
        crate::document_storage::keyed::publication::observe(metadata, check_active, read_error)?;
    if let Ok(observed) = path.boundary {
        let id = observed.snapshot_id;
        let protected = path.visited.into_iter().collect();
        let snapshot = metadata
            .snapshot_by_id(id)
            .ok_or_else(|| invalid_publication("Missing publication boundary"))?;
        let standard = snapshot
            .summary()
            .additional_properties
            .get(refresh_state::SUMMARY_KEY);
        observed.refresh_state.map_err(document_error)?;
        let records = novarocks_connector_api::connector::mv_publication_records(
            Some(id),
            &observed.records,
            standard.is_some(),
        )
        .map_err(document_error)?;
        let carrier = standard
            .zip(records.publication)
            .map(|(standard, publication)| ResultPublicationCarrier {
                snapshot: id,
                standard,
                publication: publication.clone(),
            });
        return Ok(ResultPublicationPath { carrier, protected });
    }
    // There is no surviving boundary to preserve beyond normal retention.
    Ok(ResultPublicationPath {
        carrier: None,
        protected: BTreeSet::new(),
    })
}

fn invalid_publication(message: &str) -> Error {
    document_error(ConnectorError::new(
        ConnectorErrorKind::CorruptData,
        message,
    ))
}

pub(crate) struct RecordCarry {
    pub summary: HashMap<String, String>,
    pub properties: HashMap<String, String>,
}
/// Reassert the parent's records and root closures. A managed MV carries
/// its applicable publication across content-preserving replacement ancestry.
pub(crate) fn carry_records_and_closure(
    metadata: &TableMetadata,
    check_active: impl Fn() -> Result<()>,
) -> Result<RecordCarry> {
    carry_for_rewrite(metadata, check_active, false)
}

pub(crate) fn carry_for_rewrite(
    metadata: &TableMetadata,
    check_active: impl Fn() -> Result<()>,
    result_maintenance: bool,
) -> Result<RecordCarry> {
    let properties = view::parse_properties(metadata.properties()).map_err(read_error)?;
    if result_maintenance
        && properties
            .roots
            .get(MV_RESULT_DOCUMENT_OWNER)
            .is_none_or(|root| root.dangling)
    {
        return Err(invalid_publication(
            "MV maintenance requires a current storage binding",
        ));
    }
    let mut records = metadata
        .current_snapshot()
        .map(|snapshot| view::parse_snapshot_records(snapshot, true))
        .transpose()
        .map_err(read_error)?
        .unwrap_or_default();
    let mut live = BTreeSet::new();
    let mut rewrites = HashMap::new();
    let mut summary = HashMap::new();
    if let Some(root) = properties.roots.get(MV_RESULT_DOCUMENT_OWNER)
        && let Some(carrier) = result_publication_carrier(metadata, check_active)?
    {
        if !result_maintenance
            && !root.dangling
            && carrier.publication.binding != Some(root.identity)
        {
            return Err(invalid_publication(
                "MV publication binding no longer matches its storage root",
            ));
        }
        if Some(carrier.snapshot) != metadata.current_snapshot_id() {
            records.push(carrier.publication);
        }
    }
    for entry in &records {
        live.extend(
            view::reference_closure(&properties.versions, entry.binding).map_err(document_error)?,
        );
        // Replacement snapshots keep the binding alive without duplicating the publication.
        if entry.owner == MV_RESULT_DOCUMENT_OWNER
            && matches!(
                entry.name.as_str(),
                "publication" | novarocks_connector_api::connector::MV_STORAGE_RESET_RECORD_NAME
            )
        {
            continue;
        }
        summary.insert(
            keys::record_key(&entry.owner, &entry.name),
            record::encode_record(entry).map_err(document_error)?,
        );
    }
    for (owner, root) in &properties.roots {
        if !root.dangling {
            live.extend(
                view::reference_closure(&properties.versions, Some(root.identity))
                    .map_err(document_error)?,
            );
        } else {
            let candidates: BTreeSet<_> = records
                .iter()
                .filter(|record| &record.owner == owner)
                .filter_map(|record| record.binding)
                .collect();
            if candidates.len() > 1 {
                return Err(document_error(ConnectorError::new(
                    ConnectorErrorKind::CorruptData,
                    format!("ambiguous carried bindings for {}", keys::root_key(owner)),
                )));
            }
            if let Some(binding) = candidates.first() {
                rewrites.insert(keys::root_key(owner), binding.to_hex());
            }
        }
    }
    for id in live {
        let version = properties.versions.get(&id).ok_or_else(|| {
            document_error(ConnectorError::new(
                ConnectorErrorKind::CorruptData,
                format!("missing document version {}", id.to_hex()),
            ))
        })?;
        rewrites.insert(
            keys::version_key(id),
            envelope::encode_version(version).map_err(document_error)?,
        );
    }
    Ok(RecordCarry {
        summary,
        properties: rewrites,
    })
}

/// Immutable snapshot summary key authored by an admitted combined catalog mutation.
pub(crate) const SLOT_STORAGE_EFFECT_SUMMARY_KEY: &str = "novarocks.mv.slot-storage-effect.v1";
pub(crate) const SLOT_CHANGE_SNAPSHOT_SUMMARY_KEY: &str = "novarocks.document.slot-change.v1";

pub(crate) struct SlotChangePreparer {
    pub change: KeyedSlotChange,
}
#[async_trait]
impl Preparer for SlotChangePreparer {
    async fn prepare(
        &self,
        view: &StagedView<'_>,
        intent: &OperationIntent,
    ) -> Result<PreparedChange> {
        self.change.validate().map_err(document_error)?;
        if intent.shape() != RequestShape::SnapshotProducing
            || intent.target_ref() != "main"
            || !matches!(intent.protocol(), CommitProtocol::MvAlterProperties { .. })
            || !intent.changes().added.is_empty()
            || !intent.changes().removed.is_empty()
        {
            return Err(Error::new(
                ErrorKind::DataInvalid,
                "Slot change requires a zero-file alter materialized view properties intent on main",
            ));
        }
        if intent.summary().keys().any(|key| {
            key.starts_with(keys::PREFIX)
                || keys::is_legacy_key(key)
                || key == refresh_state::SUMMARY_KEY
        }) {
            return Err(Error::new(
                ErrorKind::DataInvalid,
                "Slot change summary cannot introduce document records or legacy document state",
            ));
        }
        let metadata = view.metadata();
        let parent = metadata.current_snapshot();
        let manifests = if let Some(parent) = &parent {
            view.artifacts().check_active()?;
            let list =
                crate::manifest::load_manifest_list(parent, view.artifacts().file_io(), metadata)
                    .await?;
            view.artifacts().check_active()?;
            list.entries().to_vec()
        } else {
            vec![]
        };
        let snapshot_id = view.stage_snapshot_id()?;
        let mut carry = carry_records_and_closure(metadata, || view.artifacts().check_active())?;
        let mut rewrites = carry.properties;
        for (name, value) in &self.change.slots {
            rewrites.insert(
                keys::slot_key(name),
                envelope::encode_slot(name, value, Some(snapshot_id)).map_err(document_error)?,
            );
        }
        let operation = if parent.is_some() {
            Operation::Replace
        } else {
            Operation::Append
        };
        let carried_record_bytes = carry
            .summary
            .iter()
            .map(|(key, value)| key.len() + value.len())
            .sum();
        carry.summary.insert(
            SLOT_CHANGE_SNAPSHOT_SUMMARY_KEY.to_owned(),
            "true".to_owned(),
        );
        let mut change = super::overwrite::prepare_snapshot_change(
            view,
            intent,
            snapshot_id,
            operation,
            manifests,
            carry.summary,
            false,
        )
        .await?;
        change
            .updates
            .push(TableUpdate::SetProperties { updates: rewrites });
        for name in self.change.slots.keys() {
            tracing::info!(slot = %keys::slot_key(name), preselected_snapshot_id = snapshot_id, "Prepared ordered document slot change");
        }
        crate::document_storage::keyed::write::trace_updates(
            metadata.properties(),
            &change.updates,
            carried_record_bytes,
        );
        Ok(change)
    }
}

#[cfg(test)]
mod tests;
