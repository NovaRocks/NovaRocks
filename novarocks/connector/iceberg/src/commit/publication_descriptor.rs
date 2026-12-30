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

//! Immutable request and attribution facts; no live client or credential.
pub(crate) const CTAS_OPERATION_MARKER: &str = "novarocks.ctas.operation-id";

use super::model::{BaseIdentity, FrozenRequest};
use crate::iceberg::{Error, ErrorKind, Result};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use uuid::Uuid;

/// The journal keeps the condition and exact file identity, independent of
/// Iceberg snapshot markers and Glue's optional table version archive.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct GluePublication {
    pub table_uuid: Uuid,
    pub location: String,
    pub snapshot: Option<i64>,
    pub previous: Option<String>,
    pub version: Option<String>,
    pub expired: Vec<String>,
}

impl GluePublication {
    pub(crate) fn from_request(request: &FrozenRequest) -> Option<Self> {
        let snapshot = request.ref_snapshot_after(request.target_ref());
        if let (
            BaseIdentity::Existing {
                uuid,
                metadata_location,
                ..
            },
            Some(commit),
        ) = (request.base(), request.glue.as_ref())
        {
            return Some(Self {
                table_uuid: *uuid,
                location: commit.location.clone(),
                previous: Some(metadata_location.clone()),
                version: commit.baseline.version.clone(),
                expired: commit.expired.clone(),
                snapshot,
            });
        }
        let (metadata, location) = request.create_metadata.as_ref()?;
        Some(Self {
            table_uuid: metadata.uuid(),
            location: location.clone(),
            previous: None,
            version: None,
            expired: Vec::new(),
            snapshot: metadata.current_snapshot_id(),
        })
    }

    pub(crate) fn confirms(
        &self,
        metadata: &crate::iceberg::spec::TableMetadata,
        pointer: Option<&str>,
    ) -> bool {
        self.table_uuid == metadata.uuid()
            && (self.previous.is_none()
                || pointer == Some(self.location.as_str())
                || metadata
                    .metadata_log()
                    .iter()
                    .any(|log| log.metadata_file == self.location))
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum AttributionPlan {
    Glue(Box<GluePublication>),
    ObserveOnly,
    KeyedSnapshot(super::mv_send::KeyedSnapshotSelection),
    KeyedSlotChange {
        table_uuid: Uuid,
        snapshot_id: i64,
        parent: Option<i64>,
        slots: Vec<(String, String)>,
    },
    Snapshot {
        table_uuid: Uuid,
        snapshot_id: i64,
        marker_key: String,
        marker_value: String,
    },
    ManagedRepartition {
        table_uuid: Uuid,
        snapshot_id: i64,
        parent: Option<i64>,
        operation: crate::iceberg::spec::Operation,
        session: String,
        effect: String,
    },
    Property {
        table_uuid: Uuid,
        key: String,
        value: String,
    },
    ViewOperation {
        view_uuid: Option<Uuid>,
        operation_id: String,
    },
}

/// Facts returned by the exact read-only probe declared in AttributionPlan.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum PositiveAttributionObservation {
    Glue {
        table_uuid: Uuid,
        location: String,
        snapshot: Option<i64>,
    },
    KeyedSnapshot {
        table_uuid: Uuid,
        observed: super::mv_send::KeyedSnapshotObservation,
    },
    KeyedSlotWriter(KeyedSlotWriterObservation),
    SnapshotMarker {
        table_uuid: Uuid,
        snapshot_id: i64,
        marker_key: String,
        marker_value: String,
    },
    ManagedRepartitionSnapshot {
        table_uuid: Uuid,
        snapshot_id: i64,
        parent: Option<i64>,
        operation: crate::iceberg::spec::Operation,
        session: String,
        effect: String,
    },
    PropertyMarker {
        table_uuid: Uuid,
        key: String,
        value: String,
    },
    ViewOperation {
        view_uuid: Option<Uuid>,
        operation_id: String,
    },
}
/// The connector's D14 resolver compares this exact selected snapshot and slot
/// against a fresh observation of the original table.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct KeyedSlotWriterObservation {
    pub table_uuid: Uuid,
    pub snapshot_id: i64,
    pub parent: Option<i64>,
    pub slot: (String, String),
}

use super::write_stack::control::{
    ICEBERG_WRITE_SESSION_MARKER_PROPERTY, MANAGED_REPARTITION_EFFECT_SUMMARY_KEY,
};

impl AttributionPlan {
    pub(crate) fn observe_at_pointer(
        &self,
        metadata: &crate::iceberg::spec::TableMetadata,
        pointer: Option<&str>,
    ) -> Option<PositiveAttributionObservation> {
        match self {
            Self::Glue(_) => self.observe_glue(metadata, pointer),
            _ => self.observe_table_metadata(metadata),
        }
    }

    pub(crate) fn observe_glue(
        &self,
        metadata: &crate::iceberg::spec::TableMetadata,
        pointer: Option<&str>,
    ) -> Option<PositiveAttributionObservation> {
        let Self::Glue(expected) = self else {
            return None;
        };
        expected
            .confirms(metadata, pointer)
            .then(|| PositiveAttributionObservation::Glue {
                table_uuid: metadata.uuid(),
                location: expected.location.clone(),
                snapshot: expected.snapshot,
            })
    }

    /// Extract only the positive probe frozen for this request. Missing markers
    /// and current ref state provide no observation; the journal checks exact
    /// UUID, snapshot and marker bytes before accepting the returned facts.
    pub(crate) fn observe_table_metadata(
        &self,
        metadata: &crate::iceberg::spec::TableMetadata,
    ) -> Option<PositiveAttributionObservation> {
        match self {
            Self::KeyedSnapshot(selection) => selection.observe(metadata).map(|observed| {
                PositiveAttributionObservation::KeyedSnapshot {
                    table_uuid: metadata.uuid(),
                    observed,
                }
            }),
            Self::Snapshot {
                snapshot_id,
                marker_key,
                ..
            } => {
                let snapshot = metadata.snapshot_by_id(*snapshot_id)?;
                Some(PositiveAttributionObservation::SnapshotMarker {
                    table_uuid: metadata.uuid(),
                    snapshot_id: *snapshot_id,
                    marker_key: marker_key.clone(),
                    marker_value: snapshot
                        .summary()
                        .additional_properties
                        .get(marker_key)?
                        .clone(),
                })
            }
            Self::ManagedRepartition {
                snapshot_id,
                session,
                ..
            } => {
                let snapshot = metadata.snapshot_by_id(*snapshot_id)?;
                if metadata.snapshots().any(|candidate| {
                    candidate.snapshot_id() != *snapshot_id
                        && candidate
                            .summary()
                            .additional_properties
                            .get(ICEBERG_WRITE_SESSION_MARKER_PROPERTY)
                            == Some(session)
                }) {
                    return None;
                }
                let summary = &snapshot.summary().additional_properties;
                Some(PositiveAttributionObservation::ManagedRepartitionSnapshot {
                    table_uuid: metadata.uuid(),
                    snapshot_id: snapshot.snapshot_id(),
                    parent: snapshot.parent_snapshot_id(),
                    operation: snapshot.summary().operation.clone(),
                    session: summary.get(ICEBERG_WRITE_SESSION_MARKER_PROPERTY)?.clone(),
                    effect: summary.get(MANAGED_REPARTITION_EFFECT_SUMMARY_KEY)?.clone(),
                })
            }
            Self::Property { key, .. } => Some(PositiveAttributionObservation::PropertyMarker {
                table_uuid: metadata.uuid(),
                key: key.clone(),
                value: metadata.properties().get(key)?.clone(),
            }),
            _ => None,
        }
    }

    pub(crate) fn matches_observation(&self, observation: &PositiveAttributionObservation) -> bool {
        match (self, observation) {
            (
                Self::Glue(expected),
                PositiveAttributionObservation::Glue {
                    table_uuid,
                    location,
                    snapshot,
                },
            ) => {
                (expected.table_uuid, &expected.location, expected.snapshot)
                    == (*table_uuid, location, *snapshot)
            }
            (
                Self::KeyedSnapshot(selection),
                PositiveAttributionObservation::KeyedSnapshot {
                    table_uuid,
                    observed,
                },
            ) => *table_uuid == selection.table_uuid && selection.matches(observed),
            (
                Self::KeyedSlotChange {
                    table_uuid,
                    snapshot_id,
                    parent,
                    slots,
                },
                PositiveAttributionObservation::KeyedSlotWriter(observed),
            ) => {
                *table_uuid == observed.table_uuid
                    && *snapshot_id == observed.snapshot_id
                    && *parent == observed.parent
                    && slots.binary_search(&observed.slot).is_ok()
            }
            (
                Self::Snapshot {
                    table_uuid: a,
                    snapshot_id: b,
                    marker_key: c,
                    marker_value: d,
                },
                PositiveAttributionObservation::SnapshotMarker {
                    table_uuid: w,
                    snapshot_id: x,
                    marker_key: y,
                    marker_value: z,
                },
            ) => (a, b, c, d) == (w, x, y, z),
            (
                Self::ManagedRepartition {
                    table_uuid: a,
                    snapshot_id: b,
                    parent: c,
                    operation: op,
                    session: d,
                    effect: e,
                },
                PositiveAttributionObservation::ManagedRepartitionSnapshot {
                    table_uuid: v,
                    snapshot_id: w,
                    parent: x,
                    operation: actual,
                    session: y,
                    effect: z,
                },
            ) => (a, b, c, d, e, op) == (v, w, x, y, z, actual),
            (
                Self::Property {
                    table_uuid: a,
                    key: b,
                    value: c,
                },
                PositiveAttributionObservation::PropertyMarker {
                    table_uuid: x,
                    key: y,
                    value: z,
                },
            ) => (a, b, c) == (x, y, z),
            (
                Self::ViewOperation {
                    view_uuid: a,
                    operation_id: b,
                },
                PositiveAttributionObservation::ViewOperation {
                    view_uuid: x,
                    operation_id: y,
                },
            ) => (a, b) == (x, y),
            _ => false,
        }
    }
    fn table_uuid(&self) -> Option<Uuid> {
        match self {
            Self::Glue(expected) => Some(expected.table_uuid),
            Self::KeyedSnapshot(selection) => Some(selection.table_uuid),
            Self::KeyedSlotChange { table_uuid, .. }
            | Self::Snapshot { table_uuid, .. }
            | Self::ManagedRepartition { table_uuid, .. }
            | Self::Property { table_uuid, .. } => Some(*table_uuid),
            _ => None,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum RecoveryPrincipalScope {
    Anonymous,
    CatalogGeneration { generation: [u8; 16] },
    // The enclosing recovery binding already fixes the catalog generation.
    Operation { operation: [u8; 16] },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct RecoveryBinding {
    pub generation: [u8; 16],
    pub method: String,
    pub endpoint: String,
    pub warehouse: Option<String>,
    pub query: Vec<(String, String)>,
    pub principal_scope: RecoveryPrincipalScope,
    pub deduplication_domain: String,
    pub lifetime: Option<std::time::Duration>,
}

impl RecoveryBinding {
    pub(crate) fn validate_generation(&self, generation: [u8; 16]) -> Result<()> {
        let url = reqwest::Url::parse(&self.endpoint)
            .map_err(|_| Error::new(ErrorKind::DataInvalid, "Invalid REST recovery endpoint"))?;
        let query: Vec<_> = url
            .query_pairs()
            .map(|(key, value)| (key.into_owned(), value.into_owned()))
            .collect();
        if self.generation != generation
            || matches!(&self.principal_scope, RecoveryPrincipalScope::CatalogGeneration { generation: principal } if *principal != generation)
            || !matches!(self.method.as_str(), "POST" | "DELETE")
            || !matches!(url.scheme(), "http" | "https")
            || !url.username().is_empty()
            || url.password().is_some()
            || url.fragment().is_some()
            || self.deduplication_domain.is_empty()
            || query != self.query
            || self.lifetime.is_some_and(|duration| duration.is_zero())
        {
            return Err(Error::new(
                ErrorKind::DataInvalid,
                "REST recovery binding differs from its exact generation or request scope",
            ));
        }
        Ok(())
    }
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct PublicationDescriptor {
    pub operation_id: [u8; 16],
    pub key: Uuid,
    pub targets: Vec<String>,
    pub table_uuid: Option<Uuid>,
    pub request: Vec<u8>,
    pub fingerprint: [u8; 32],
    pub attribution: AttributionPlan,
    pub binding: Option<RecoveryBinding>,
    pub first_send_started_ms: Option<i64>,
    // Recovery cannot infer monotonic guard consumption from the wire alone.
    pub base_format_version: Option<u8>,
    pub base_last_sequence_number: Option<i64>,
    pub base_next_row_id: Option<u64>,
}
impl std::fmt::Debug for PublicationDescriptor {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("PublicationDescriptor")
            .field("key", &self.key)
            .field("table_uuid", &self.table_uuid)
            .field("request_bytes", &self.request.len())
            .field("fingerprint", &self.fingerprint)
            .field("bound", &self.binding.is_some())
            .field("first_send_started_ms", &self.first_send_started_ms)
            .finish_non_exhaustive()
    }
}

impl PublicationDescriptor {
    pub(crate) fn catalog(
        operation_id: [u8; 16],
        targets: Vec<String>,
        request: Vec<u8>,
        attribution: AttributionPlan,
    ) -> Result<Self> {
        Self::catalog_with_key(operation_id, targets, request, attribution, Uuid::now_v7())
    }
    fn catalog_with_key(
        operation_id: [u8; 16],
        targets: Vec<String>,
        request: Vec<u8>,
        attribution: AttributionPlan,
        key: Uuid,
    ) -> Result<Self> {
        if targets.is_empty() || targets.iter().any(|target| target.is_empty()) {
            return Err(Error::new(
                ErrorKind::DataInvalid,
                "Publication requires exact nonempty targets",
            ));
        }
        let fingerprint = Sha256::digest(&request).into();
        Ok(Self {
            operation_id,
            key,
            targets,
            table_uuid: attribution.table_uuid(),
            request,
            fingerprint,
            attribution,
            binding: None,
            first_send_started_ms: None,
            base_format_version: None,
            base_last_sequence_number: None,
            base_next_row_id: None,
        })
    }
    pub(crate) fn frozen(request: &FrozenRequest) -> Result<Self> {
        Self::frozen_with_key(request, Uuid::now_v7())
    }
    pub(crate) fn validate_catalog(
        &self,
        operation_id: [u8; 16],
        targets: Vec<String>,
        request: Vec<u8>,
        attribution: AttributionPlan,
    ) -> Result<()> {
        self.validate()?;
        let mut expected =
            Self::catalog_with_key(operation_id, targets, request, attribution, self.key)?;
        expected.binding = self.binding.clone();
        if self != &expected {
            return Err(Error::new(
                ErrorKind::DataInvalid,
                "Catalog publication descriptor differs from its exact request facts",
            ));
        }
        Ok(())
    }
    pub(crate) fn validate_frozen(&self, request: &FrozenRequest) -> Result<()> {
        self.validate()?;
        let mut expected = Self::frozen_with_key(request, self.key)?;
        expected.binding = self.binding.clone();
        if self != &expected {
            return Err(Error::new(
                ErrorKind::DataInvalid,
                "Frozen publication descriptor differs from its exact request facts",
            ));
        }
        Ok(())
    }
    fn frozen_with_key(request: &FrozenRequest, key: Uuid) -> Result<Self> {
        let table_uuid = match request.base() {
            BaseIdentity::Existing { uuid, .. } => *uuid,
            BaseIdentity::Create { staged } => staged.initial_metadata().uuid(),
        };
        // Presence of an old snapshot or a matching ref is not operation
        // attribution. Only markers written by this exact request are probes.
        let mut attribution = AttributionPlan::ObserveOnly;
        let mut managed = None;
        for update in request.updates() {
            match update {
                crate::iceberg::TableUpdate::AddSnapshot { snapshot } => {
                    let summary = &snapshot.summary().additional_properties;
                    if let Some(effect) = summary.get(MANAGED_REPARTITION_EFFECT_SUMMARY_KEY) {
                        let BaseIdentity::Existing { parent, .. } = request.base() else {
                            return Err(Error::new(
                                ErrorKind::DataInvalid,
                                "Managed repartition attribution requires its original table",
                            ));
                        };
                        if request.target_ref() != "main"
                            || request.ref_snapshot_after("main") != Some(snapshot.snapshot_id())
                            || snapshot.summary().operation
                                == crate::iceberg::spec::Operation::Replace
                            || snapshot.parent_snapshot_id() != *parent
                            || managed.is_some()
                        {
                            return Err(Error::new(
                                ErrorKind::DataInvalid,
                                "Managed repartition attribution differs from its selected snapshot or parent",
                            ));
                        }
                        let session = summary
                            .get(ICEBERG_WRITE_SESSION_MARKER_PROPERTY)
                            .ok_or_else(|| {
                                Error::new(
                                    ErrorKind::DataInvalid,
                                    "Managed repartition attribution lacks its write session",
                                )
                            })?;
                        managed = Some(AttributionPlan::ManagedRepartition {
                            table_uuid,
                            snapshot_id: snapshot.snapshot_id(),
                            parent: snapshot.parent_snapshot_id(),
                            operation: snapshot.summary().operation.clone(),
                            session: session.clone(),
                            effect: effect.clone(),
                        });
                        continue;
                    }
                    if let Some((key, value)) = snapshot
                        .summary()
                        .additional_properties
                        .iter()
                        .find(|(key, _)| {
                            matches!(
                                key.as_str(),
                                "novarocks.write.session.v1"
                                    | "novarocks.connector.data-mutation.v1"
                                    | "novarocks.connector.maintenance.v1"
                                    | "novarocks.connector.maintenance.v2"
                                    | "novarocks.mv.publication_id"
                                    | CTAS_OPERATION_MARKER
                                    | crate::commit::slot_change::SLOT_STORAGE_EFFECT_SUMMARY_KEY
                                    | crate::commit::mv_view_version_carry::VERSION_CARRY_WITNESS
                            )
                        })
                    {
                        attribution = AttributionPlan::Snapshot {
                            table_uuid,
                            snapshot_id: snapshot.snapshot_id(),
                            marker_key: key.clone(),
                            marker_value: value.clone(),
                        };
                    }
                }
                crate::iceberg::TableUpdate::SetProperties { updates } => {
                    // A persisted creation property must not supersede the
                    // snapshot proof when the request publishes both.
                    if matches!(&attribution,AttributionPlan::Snapshot{marker_key,..} if marker_key==CTAS_OPERATION_MARKER)
                    {
                        continue;
                    }
                    if let Some((key, value)) = updates.iter().find(|(key, _)| {
                        matches!(
                            key.as_str(),
                            "novarocks.connector.maintenance.v1"
                                | "novarocks.connector.maintenance.v2"
                                | CTAS_OPERATION_MARKER
                                | "novarocks.documents.update.operation-id.v1"
                        )
                    }) {
                        attribution = AttributionPlan::Property {
                            table_uuid,
                            key: key.clone(),
                            value: value.clone(),
                        };
                    }
                }
                _ => {}
            }
        }
        if matches!(attribution, AttributionPlan::ObserveOnly)
            && let Some(keyed) = keyed_slot_attribution(request, table_uuid)?
        {
            attribution = keyed;
        }
        let bytes = request.canonical_rest_bytes()?;
        let mut descriptor = Self::catalog_with_key(
            request.artifacts().attempt().operation().to_bytes(),
            vec![format!("{}", request.identifier())],
            bytes,
            super::mv_send::KeyedSnapshotSelection::frozen(request)?
                .map(AttributionPlan::KeyedSnapshot)
                .or(managed)
                .unwrap_or(attribution),
            key,
        )?;
        if let Some(glue) = GluePublication::from_request(request) {
            descriptor.attribution = AttributionPlan::Glue(Box::new(glue));
        }
        descriptor.table_uuid = Some(table_uuid);
        if let Some(facts) = request.base_facts() {
            descriptor.base_format_version = Some(facts.format_version);
            descriptor.base_last_sequence_number = Some(facts.last_sequence_number);
            descriptor.base_next_row_id = Some(facts.next_row_id);
        }
        Ok(descriptor)
    }
    pub(crate) fn validate(&self) -> Result<()> {
        if self.key.get_version_num() != 7
            || self.targets.is_empty()
            || self.targets.iter().any(|target| target.is_empty())
            || <[u8; 32]>::from(Sha256::digest(&self.request)) != self.fingerprint
        {
            return Err(Error::new(
                ErrorKind::DataInvalid,
                "Invalid frozen publication descriptor",
            ));
        }
        if let Some(binding) = &self.binding {
            binding.validate_generation(binding.generation)?;
        }
        Ok(())
    }
}
fn keyed_slot_attribution(
    request: &FrozenRequest,
    table_uuid: Uuid,
) -> Result<Option<AttributionPlan>> {
    use crate::commit::slot_change::SLOT_CHANGE_SNAPSHOT_SUMMARY_KEY;
    use crate::document_storage::keyed::{envelope, keys};
    use crate::iceberg::TableUpdate;

    let Some(snapshot_id) = request.ref_snapshot_after("main") else {
        return Ok(None);
    };
    let Some(parent) = request.updates().iter().find_map(|update| match update {
        TableUpdate::AddSnapshot { snapshot }
            if snapshot.snapshot_id() == snapshot_id
                && snapshot
                    .summary()
                    .additional_properties
                    .get(SLOT_CHANGE_SNAPSHOT_SUMMARY_KEY)
                    .is_some_and(|value| value == "true") =>
        {
            Some(snapshot.parent_snapshot_id())
        }
        _ => None,
    }) else {
        return Ok(None);
    };
    let mut slots = Vec::new();
    for update in request.updates() {
        if let TableUpdate::SetProperties { updates } = update {
            for (key, value) in updates {
                if !matches!(
                    keys::parse_key(key, false).map_err(super::slot_change::document_error)?,
                    Some(keys::DocumentKey::Slot(_))
                ) {
                    continue;
                }
                let (name, slot) = envelope::decode_slot(key, value)
                    .map_err(super::slot_change::document_error)?;
                if slot.writer == Some(snapshot_id) {
                    slots.push((name.owner, name.name));
                }
            }
        }
    }
    if slots.is_empty() {
        return Ok(None);
    }
    slots.sort_unstable();
    slots.dedup();
    Ok(Some(AttributionPlan::KeyedSlotChange {
        table_uuid,
        snapshot_id,
        parent,
        slots,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn exact_request_round_trip_has_unique_v7_key_and_checked_fingerprint() {
        let mut original = PublicationDescriptor::catalog(
            [1; 16],
            vec!["namespace:db".into()],
            br#"{"namespace":["db"]}"#.to_vec(),
            AttributionPlan::ObserveOnly,
        )
        .unwrap();
        original.first_send_started_ms = Some(1234);
        assert_eq!(
            serde_json::to_value(&original).unwrap()["first_send_started_ms"],
            1234
        );
        let restored: PublicationDescriptor =
            serde_json::from_slice(&serde_json::to_vec(&original).unwrap()).unwrap();
        restored.validate().unwrap();
        assert_eq!(original, restored);
        let next = PublicationDescriptor::catalog(
            [1; 16],
            vec!["namespace:db".into()],
            original.request.clone(),
            AttributionPlan::ObserveOnly,
        )
        .unwrap();
        assert_ne!(original.key, next.key);
        let mut changed = restored;
        changed.request.push(b' ');
        assert!(changed.validate().is_err());
    }
    #[test]
    fn recovery_binding_preserves_submillisecond_lifetime_without_exposing_request_debug() {
        let mut descriptor = PublicationDescriptor::catalog(
            [1; 16],
            vec!["namespace:db".into()],
            br#"{"credential":"request-canary"}"#.to_vec(),
            AttributionPlan::ObserveOnly,
        )
        .unwrap();
        descriptor.binding = Some(RecoveryBinding {
            generation: [2; 16],
            method: "POST".into(),
            endpoint: "https://catalog.example/v1/namespaces".into(),
            warehouse: None,
            query: vec![],
            principal_scope: RecoveryPrincipalScope::CatalogGeneration {
                generation: [2; 16],
            },
            deduplication_domain: "catalog.example".into(),
            lifetime: Some(std::time::Duration::from_nanos(1)),
        });
        let restored: PublicationDescriptor =
            serde_json::from_slice(&serde_json::to_vec(&descriptor).unwrap()).unwrap();
        assert_eq!(
            restored.binding.unwrap().lifetime,
            Some(std::time::Duration::from_nanos(1))
        );
        for debug in [format!("{descriptor:?}"), format!("{descriptor:#?}")] {
            assert!(!debug.contains("request-canary"));
            assert!(!debug.contains("credential"));
        }
    }

    #[tokio::test]
    async fn metadata_descriptors_capture_baseline_and_actual_ctas_document_markers() {
        use crate::commit::model::*;
        use crate::commit::staging::{PreparedChange, StagingBase, StagingEngine};
        use crate::iceberg::spec::FormatVersion;
        use crate::iceberg::{NamespaceIdent, TableIdent, TableUpdate};
        use std::collections::{BTreeMap, HashMap};
        let fixture = crate::commit::overwrite::preparer_tests::Fixture::new();
        let metadata = fixture.metadata(FormatVersion::V3);
        for key in [
            "novarocks.ctas.operation-id",
            "novarocks.documents.update.operation-id.v1",
        ] {
            let attempt = fixture.operation.begin_attempt().unwrap();
            let intent = OperationIntent::new(OperationIntentParts {
                target: TableTarget {
                    ident: TableIdent::new(NamespaceIdent::new("db".into()), "t".into()),
                    uuid: Some(metadata.uuid()),
                },
                target_ref: "main".into(),
                start: None,
                changes: FileChanges::default(),
                dependencies: vec![],
                protocol: crate::commit::model::CommitProtocol::Legacy,
                shape: RequestShape::MetadataOnly,
                summary: BTreeMap::new(),
                token: fixture.operation.token(),
            })
            .unwrap();
            let mut engine = StagingEngine::begin(
                StagingBase::Existing {
                    metadata: metadata.clone(),
                    metadata_location: "s3://bucket/metadata/base.json".into(),
                },
                &intent,
                &attempt,
            )
            .unwrap();
            engine
                .stage_change(PreparedChange {
                    updates: vec![TableUpdate::SetProperties {
                        updates: HashMap::from([(key.into(), "operation-1".into())]),
                    }],
                    requirements: vec![],
                })
                .unwrap();
            let request = engine.freeze().unwrap();
            let descriptor = PublicationDescriptor::frozen(&request).unwrap();
            assert_eq!(descriptor.base_format_version, Some(3));
            assert_eq!(
                descriptor.base_last_sequence_number,
                Some(metadata.last_sequence_number())
            );
            assert_eq!(descriptor.base_next_row_id, Some(metadata.next_row_id()));
            assert_eq!(
                descriptor.attribution,
                AttributionPlan::Property {
                    table_uuid: metadata.uuid(),
                    key: key.into(),
                    value: "operation-1".into()
                }
            );
        }
        let request = FrozenRequest::new(FrozenRequestParts {
            shape: RequestShape::RefRetention,
            target: TableIdent::new(NamespaceIdent::new("db".into()), "t".into()),
            target_ref: "main".into(),
            base: BaseIdentity::Existing {
                uuid: metadata.uuid(),
                parent: None,
                metadata_location: "s3://bucket/metadata/base.json".into(),
            },
            requirements: vec![crate::iceberg::TableRequirement::UuidMatch {
                uuid: metadata.uuid(),
            }],
            updates: vec![],
            artifacts: AttemptArtifacts::empty(
                fixture.operation.begin_attempt().unwrap().attempt_token(),
            ),
        })
        .unwrap()
        .with_base_facts(&metadata)
        .unwrap();
        assert_eq!(
            PublicationDescriptor::frozen(&request).unwrap().attribution,
            AttributionPlan::ObserveOnly
        );
    }
}
