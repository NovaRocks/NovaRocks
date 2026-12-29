// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file distributed
// with this work for additional information regarding copyright ownership.
// The ASF licenses this file to you under the Apache License, Version 2.0.

//! MV-owned keyed document mapping.

use super::{
    aggregate_state::{AggregateStateBinding, AggregateStateLayout, BINDING_LAYOUT_REFERENCE},
    binding_envelope::inspect_view_binding,
    codec::keyed::*,
    codec::*,
    documents::MvDocumentError,
    exact_revision::restore_exact_query_revision,
    identity::DocumentRevision,
    publication_facts::MvPublicationInputs,
    resolution::{
        ApplicablePublication, MvNativeCarrier, MvPublicationSearch, MvPublicationUnavailable,
        current_publication_records, resolve_refresh_state,
    },
};
use crate::management::ManagedMvTarget;
use bytes::Bytes;
use novarocks_connector_api::connector::*;
use novarocks_connector_types::{
    CatalogHandle, CatalogName, CatalogVersion, ConnectorCommittedVersion,
    ConnectorControlRuntimeId, ConnectorCurrentView, ConnectorDocumentFormat, ConnectorError,
    ConnectorErrorKind, ConnectorExactSemanticRevision, ConnectorIcebergViewVersion, ConnectorName,
    ConnectorObjectKind, ConnectorTableIdentity, ConnectorTableObjectBindingFailure,
    ConnectorViewDialect, ConnectorViewIdentity, LocalConnectorBindingEpoch,
    LocalConnectorBindingKey,
};
use std::collections::BTreeMap;

pub const MV_DOCUMENT_OWNER: &str = "novarocks.mv";
pub const CONFIGURATION_SLOT_OWNER: &str = MV_DOCUMENT_OWNER;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MvKeyedVersions {
    definition: DocumentRevision,
    pub interpretation: ConnectorDocumentVersion,
    pub mapping: ConnectorDocumentVersion,
    pub binding: ConnectorDocumentVersion,
    pub binding_document: BindingDocument,
    pub mapping_document: StorageMappingDocument,
    pub aggregate_layout: Option<ConnectorDocumentVersion>,
}
impl MvKeyedVersions {
    pub fn for_view_publication(
        &self,
        interpretation: &InterpretationDocument,
        public: &MvPublicViewObservation,
        inputs: &MvPublicationInputs,
    ) -> Result<Self, MvDocumentError> {
        let binding = self.binding_document.view.as_ref().ok_or_else(|| {
            MvDocumentError::Contract("MV publication lacks its view binding".into())
        })?;
        if binding
            .view_uuid
            .is_some_and(|uuid| uuid != public.version.uuid)
        {
            return contract("MV publication belongs to a different public view");
        }
        let inputs = inputs.inputs();
        if inputs.len() != self.binding_document.occurrences.len() {
            return contract("MV publication does not cover every source occurrence");
        }
        for (occurrence, input) in self.binding_document.occurrences.iter().zip(inputs) {
            let revision =
                restore_exact_query_revision(&input.object_id, &input.native_data_version)?;
            if occurrence.occurrence_id != input.relation_occurrence_id
                || !crate::freshness::binding_covers_source_revision(occurrence, &revision)?
            {
                return contract("MV publication input differs from its admitted source");
            }
        }
        if binding.view_uuid.is_some() {
            return Ok(self.clone());
        }
        let mut document = self.binding_document.clone();
        document
            .view
            .as_mut()
            .expect("validated view binding")
            .view_uuid = Some(public.version.uuid);
        build_view_keyed_versions(
            interpretation,
            document,
            self.mapping_document.clone(),
            self.aggregate_layout.clone(),
        )
    }

    pub fn definition_revision(&self) -> DocumentRevision {
        self.definition
    }
    pub fn interpretation_revision(&self) -> DocumentRevision {
        revision(self.interpretation.identity())
    }
    pub fn versions(&self) -> Vec<ConnectorDocumentVersion> {
        let mut versions = Vec::new();

        versions.extend([
            self.interpretation.clone(),
            self.mapping.clone(),
            self.binding.clone(),
        ]);
        if let Some(layout) = &self.aggregate_layout {
            versions.push(layout.clone());
        }
        versions
    }

    /// Publish a changed S interpretation with the installed source binding,
    /// storage mapping and exact private T layout, if any.
    pub fn with_interpretation(
        &self,
        interpretation: &InterpretationDocument,
    ) -> Result<Self, MvDocumentError> {
        build_view_keyed_versions(
            interpretation,
            self.binding_document.clone(),
            self.mapping_document.clone(),
            self.aggregate_layout.clone(),
        )
    }

    pub fn decode_aggregate_layout(&self) -> Result<Option<AggregateStateLayout>, MvDocumentError> {
        match (
            self.binding_document.active_state_layout(),
            &self.aggregate_layout,
        ) {
            (None, None) => Ok(None),
            (Some(reference), Some(layout)) => Ok(Some(reference.decode(layout)?)),
            _ => contract("MV binding and aggregate state layout disagree"),
        }
    }
}

fn contract<T>(message: impl Into<String>) -> Result<T, MvDocumentError> {
    Err(MvDocumentError::Contract(message.into()))
}
fn format(name: &str, version: u32) -> Result<ConnectorDocumentFormat, MvDocumentError> {
    Ok(ConnectorDocumentFormat::try_new(
        MV_DOCUMENT_OWNER,
        name,
        version,
    )?)
}
fn revision(id: DocumentIdentity) -> DocumentRevision {
    DocumentRevision::try_from_bytes(&id.to_bytes())
        .expect("SPI and MV identities are both 32 bytes")
}
fn version(
    name: &str,
    format_version: u32,
    refs: Vec<(String, DocumentIdentity)>,
    content: Vec<u8>,
) -> Result<ConnectorDocumentVersion, MvDocumentError> {
    let value = ConnectorDocumentVersion::try_new(
        MV_DOCUMENT_OWNER,
        name,
        format(name, format_version)?,
        refs,
        Bytes::from(content),
    )?;
    Ok(value)
}

/// Build D with its complete MV-owned semantic identity.
pub(crate) fn definition_version(
    definition: &DefinitionDocument,
) -> Result<ConnectorDocumentVersion, MvDocumentError> {
    version(
        "definition",
        DEFINITION_FORMAT_VERSION,
        vec![],
        encode_definition(definition)
            .map_err(|e| MvDocumentError::Contract(format!("document version definition: {e}")))?
            .into_bytes(),
    )
}

/// The same complete D identity consumed by CREATE and keyed L references.
pub(crate) fn definition_revision(
    definition: &DefinitionDocument,
) -> Result<DocumentRevision, MvDocumentError> {
    Ok(revision(definition_version(definition)?.identity()))
}

pub fn build_view_keyed_versions(
    interpretation: &InterpretationDocument,
    binding: BindingDocument,
    mapping: StorageMappingDocument,
    aggregate_layout: Option<ConnectorDocumentVersion>,
) -> Result<MvKeyedVersions, MvDocumentError> {
    let definition = binding.view_definition_revision().ok_or_else(|| {
        MvDocumentError::Contract("MV binding has no public view definition".into())
    })?;
    let mut interpretation = interpretation.clone();
    interpretation.definition_revision = definition;
    super::validation::validate_binding_interpretation(
        &binding,
        interpretation.definition_revision,
        &interpretation,
        &mapping,
    )?;
    let l = version(
        "interpretation",
        VIEW_INTERPRETATION_FORMAT_VERSION,
        vec![],
        encode_view_interpretation(&interpretation)?.into_bytes(),
    )?;
    let m = version(
        "mapping",
        STORAGE_MAPPING_FORMAT_VERSION,
        vec![],
        encode_storage_mapping(&mapping)?.into_bytes(),
    )?;
    let mut references = vec![
        ("interpretation".into(), l.identity()),
        ("mapping".into(), m.identity()),
    ];
    validate_state_binding(&binding, &interpretation, aggregate_layout.as_ref())?;
    if let Some(layout) = &aggregate_layout {
        references.push((BINDING_LAYOUT_REFERENCE.into(), layout.identity()));
    }
    let b = version(
        "binding",
        binding.format_version(),
        references,
        encode_binding(&binding)?.into_bytes(),
    )?;
    Ok(MvKeyedVersions {
        definition,
        interpretation: l,
        mapping: m,
        binding: b,
        binding_document: binding,
        mapping_document: mapping,
        aggregate_layout,
    })
}

fn validate_state_binding(
    binding: &BindingDocument,
    interpretation: &InterpretationDocument,
    layout: Option<&ConnectorDocumentVersion>,
) -> Result<(), MvDocumentError> {
    if let Some(state) = &binding.aggregate_state {
        if !state.matches_storage_object(interpretation.target.object_id.as_bytes()) {
            return contract("aggregate state binding names a different result table UUID");
        }
        if interpretation.apply_key.is_some()
            || interpretation.is_aggregate()
            || interpretation.target.fields.iter().any(|field| {
                !matches!(
                    field.logical_identity,
                    PhysicalFieldLogicalIdentity::Output(_)
                )
            })
        {
            return contract("aggregate result interpretation must have only visible outputs");
        }
    }
    match (binding.active_state_layout(), layout) {
        (None, None) => Ok(()),
        (Some(reference), Some(layout)) => {
            reference.decode(layout)?;
            Ok(())
        }
        _ => contract("MV binding and aggregate state layout disagree"),
    }
}

/// Change only the public UUID in the staged B. In particular its aggregate
/// layout and private state identity come from the published CREATE payload.
pub fn bind_created_view(
    staged: &KeyedCreateIntent,
    uuid: [u8; 16],
) -> Result<KeyedMvCreateBinding, MvDocumentError> {
    let initial = staged
        .documents
        .versions
        .iter()
        .find(|version| {
            version.owner() == MV_DOCUMENT_OWNER
                && version.name() == "binding"
                && staged.documents.roots.get(MV_DOCUMENT_OWNER) == Some(&version.identity())
        })
        .ok_or_else(|| MvDocumentError::Contract("CREATE has no original MV binding".into()))?;
    let bound = bind_unpublished(initial, uuid)?;
    Ok(KeyedMvCreateBinding {
        target: staged.target.clone(),
        create_operation: staged.admission.operation_id(),
        initial: initial.clone(),
        bound,
    })
}

fn bind_unpublished(
    initial: &ConnectorDocumentVersion,
    uuid: [u8; 16],
) -> Result<ConnectorDocumentVersion, MvDocumentError> {
    let mut document = decode_binding(initial.content())?;
    let view = document
        .view
        .as_mut()
        .ok_or_else(|| MvDocumentError::Contract("CREATE has no public definition".into()))?;
    if view.view_uuid.is_some() {
        return contract("CREATE storage already has a public UUID");
    }
    view.view_uuid = Some(uuid);
    version(
        "binding",
        document.format_version(),
        initial
            .references()
            .iter()
            .map(|(name, id)| (name.clone(), *id))
            .collect(),
        encode_binding(&document)?.into_bytes(),
    )
}

pub fn keyed_view_create_document_set(
    interpretation: &InterpretationDocument,
    configuration: &ConfigurationDocument,
    binding: BindingDocument,
    mapping: StorageMappingDocument,
    target: &ConnectorPreparedCreateDocumentTarget,
    layout: Option<ConnectorDocumentVersion>,
) -> Result<KeyedCreate, MvDocumentError> {
    super::documents::validate_create_target(interpretation, target)?;
    let versions = build_view_keyed_versions(interpretation, binding, mapping, layout)?;
    keyed_create(versions, configuration)
}

pub fn keyed_view_reset_document_set(
    interpretation: &InterpretationDocument,
    configuration: Option<&ConfigurationDocument>,
    binding: BindingDocument,
    mapping: StorageMappingDocument,
    layout: Option<ConnectorDocumentVersion>,
) -> Result<KeyedCreate, MvDocumentError> {
    let versions = build_view_keyed_versions(interpretation, binding, mapping, layout)?;
    let Some(configuration) = configuration else {
        return Ok(KeyedCreate {
            versions: versions.versions(),
            roots: BTreeMap::from([(MV_DOCUMENT_OWNER.into(), versions.binding.identity())]),
            slots: BTreeMap::new(),
        });
    };
    keyed_create(versions, configuration)
}

fn keyed_create(
    versions: MvKeyedVersions,
    configuration: &ConfigurationDocument,
) -> Result<KeyedCreate, MvDocumentError> {
    Ok(KeyedCreate {
        versions: versions.versions(),
        slots: BTreeMap::from([(
            configuration_slot_name()?,
            configuration_slot(configuration)?,
        )]),
        roots: BTreeMap::from([(MV_DOCUMENT_OWNER.into(), versions.binding.identity())]),
    })
}
pub fn keyed_publication_document_set(
    versions: &MvKeyedVersions,
    publication: &KeyedPublicationDocument,
) -> Result<KeyedPublication, MvDocumentError> {
    if publication.definition_revision != versions.definition_revision()
        || publication.interpretation_revision != versions.interpretation_revision()
    {
        return contract(
            "publication revisions do not bind the exact definition and interpretation",
        );
    }
    if versions
        .binding_document
        .view
        .as_ref()
        .is_some_and(|view| view.view_uuid.is_none())
    {
        return contract("publication lacks its public view UUID");
    }
    let payload = encode_publication_payload(publication, &versions.binding_document)?;
    let record = ConnectorSnapshotRecord {
        owner: MV_DOCUMENT_OWNER.into(),
        name: "publication".into(),
        binding: Some(versions.binding.identity()),
        payload: Bytes::from(payload),
    };
    Ok(KeyedPublication {
        records: vec![record],
        versions: versions.versions(),
        roots: BTreeMap::from([(MV_DOCUMENT_OWNER.into(), versions.binding.identity())]),
    })
}

pub fn configuration_slot_name() -> Result<ConnectorSlotName, MvDocumentError> {
    Ok(ConnectorSlotName::try_new(
        MV_DOCUMENT_OWNER,
        "configuration",
    )?)
}
pub fn configuration_slot(
    value: &ConfigurationDocument,
) -> Result<ConnectorSlotValue, MvDocumentError> {
    Ok(ConnectorSlotValue {
        format: format("configuration", CONFIGURATION_FORMAT_VERSION)?,
        content: Bytes::from(encode_configuration(value)?.into_bytes()),
    })
}
pub fn keyed_configuration_slot_change(
    configuration: &ConfigurationDocument,
) -> Result<KeyedSlotChange, MvDocumentError> {
    Ok(KeyedSlotChange {
        slots: BTreeMap::from([(
            configuration_slot_name()?,
            configuration_slot(configuration)?,
        )]),
    })
}
/// Same-value handovers remain real commits; only the connector fills writer.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MvPublicViewObservation {
    pub identity: ConnectorViewIdentity,
    pub version: ConnectorIcebergViewVersion,
    pub root_binding: DocumentIdentity,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MvKeyedObservedCurrentDocuments {
    pub public_view: MvPublicViewObservation,
    pub management_target: ManagedMvTarget,
    pub view: KeyedDocumentView,
    pub definition: DefinitionDocument,
    pub interpretation: InterpretationDocument,
    pub versions: MvKeyedVersions,
    pub configuration: ConfigurationDocument,
    pub configuration_revision: DocumentRevision,
    pub publication: Option<KeyedPublicationDocument>,
    pub publication_revision: Option<DocumentRevision>,
    pub publication_record: Option<ConnectorSnapshotRecord>,
    /// Row scanning uses this snapshot. The retained view still names metadata main.
    pub scan_snapshot: Option<i64>,
    /// The snapshot carrying the current record, including maintenance/slot copies.
    pub publication_snapshot: Option<i64>,
    pub publication_snapshot_path: Vec<i64>,
    pub publication_unavailable: Option<MvPublicationUnavailable>,
    applicable_publication: ApplicablePublication,
}
impl MvKeyedObservedCurrentDocuments {
    pub fn root_binding_revision(&self) -> DocumentRevision {
        revision(self.public_view.root_binding)
    }

    /// Resolve the current root separately from an applicable P. The root
    /// identifies T even before the first refresh; P only authorizes its own
    /// historical T snapshot and layout. An applicable nonaggregate P can
    /// still repair a dangling root after a rollback.
    pub fn root_aggregate_state_binding(
        &self,
    ) -> Result<Option<AggregateStateBinding>, MvDocumentError> {
        let root = match self.view.roots.get(MV_DOCUMENT_OWNER) {
            Some(root) if !root.dangling => root,
            Some(_)
                if matches!(
                    self.applicable_publication(),
                    ApplicablePublication::Bound(_)
                ) && self.versions.binding_document.aggregate_state.is_none()
                    && !self.interpretation.is_aggregate() =>
            {
                return Ok(None);
            }
            _ => return contract("MV binding root is absent or dangling"),
        };
        if root.identity == self.versions.binding.identity() {
            return Ok(self.versions.binding_document.aggregate_state.clone());
        }
        let (_, versions) = decode_view_keyed_versions(&self.view, root.identity)?;
        Ok(versions.binding_document.aggregate_state)
    }

    pub fn is_never_published(&self) -> bool {
        matches!(
            self.applicable_publication,
            ApplicablePublication::NeverPublished(_)
        )
    }

    /// The root and the current snapshot together prove that this is an
    /// empty reset epoch awaiting its first result publication.
    pub fn is_before_first_view_publication(&self) -> bool {
        let public = &self.public_view;
        let versions = &self.versions;
        let Some(binding) = versions.binding_document.view.as_ref() else {
            return false;
        };
        if self.publication.is_some() || public.root_binding != versions.binding.identity() {
            return false;
        }
        if binding.reset_operation_id.is_none() {
            return self.is_never_published();
        }
        self.scan_snapshot == self.view.current_snapshot
            && self.view.current_snapshot_file_totals.is_empty()
            && matches!(
                self.publication_unavailable,
                Some(MvPublicationUnavailable::Reset { binding }) if binding == public.root_binding
            )
    }

    pub fn applicable_publication(&self) -> &ApplicablePublication {
        &self.applicable_publication
    }

    pub fn requires_unattributed_full_refresh(&self) -> bool {
        !self.interpretation.is_aggregate()
            && matches!(
                self.applicable_publication(),
                ApplicablePublication::Unattributed
            )
    }

    /// Resolution selected the binding referenced by this publication, even
    /// when the public root points at a later definition.
    pub fn publication_policy_applied(&self) -> bool {
        self.publication.is_some()
            && self
                .versions
                .binding_document
                .view
                .as_ref()
                .is_some_and(|view| view.policy_applied)
    }

    pub fn servable_publication(&self) -> Option<&KeyedPublicationDocument> {
        let binding = self.versions.binding_document.view.as_ref()?;
        if binding.view_uuid != Some(self.public_view.version.uuid) {
            return None;
        }
        self.publication.as_ref()
    }

    fn source_revision(&self) -> super::definition::MvSourceRevision {
        use super::definition::MvSourceRevision;
        MvSourceRevision {
            target: self.view.table.clone(),
            target_object_id: self.view.object_id.clone(),

            definition_revision: self.versions.definition_revision(),
            interpretation_revision: self.versions.interpretation_revision(),
            publication_revision: self.publication_revision,

            configuration_revision: self.configuration_revision,
        }
    }

    pub fn management_dependencies(
        &self,
        control: ConnectorControlRuntimeId,
    ) -> crate::management::ManagementDependencySet {
        crate::management::ManagementDependencySet::new(
            *self.versions.definition_revision().as_bytes(),
            *self.versions.interpretation_revision().as_bytes(),
            self.publication_revision.map(|r| *r.as_bytes()),
            control,
        )
    }
}
pub fn never_published(view: &KeyedDocumentView) -> bool {
    view.before_first_data_publication
        && matches!(view.current_refresh_state, Ok(None))
        && !view.current_records.iter().any(|record| {
            record.owner == MV_DOCUMENT_OWNER
                && matches!(
                    record.name.as_str(),
                    "publication" | MV_STORAGE_RESET_RECORD_NAME
                )
        })
        && (view.current_snapshot.is_none() || view.current_snapshot_file_totals.is_empty())
}
/// Resolve one binding and its layouts by immutable identity. The caller
/// chooses the current root or the exact binding referenced by a publication.
pub fn decode_view_keyed_versions(
    view: &KeyedDocumentView,
    binding_id: DocumentIdentity,
) -> Result<(InterpretationDocument, MvKeyedVersions), MvDocumentError> {
    let envelope = inspect_view_binding(view, binding_id)?;
    let b = envelope.binding;
    let l = envelope.interpretation;
    let m = envelope.mapping;
    let binding = decode_binding(b.content())?;
    if binding.format_version() != b.format().version() {
        return contract("MV binding envelope and payload formats differ");
    }
    let definition = binding.view_definition_revision().ok_or_else(|| {
        MvDocumentError::Contract("binding has no view definition evidence".into())
    })?;
    let interpretation = decode_view_interpretation(l.content())?;
    let mapping = decode_storage_mapping(m.content())?;
    super::validation::validate_binding_interpretation(
        &binding,
        definition,
        &interpretation,
        &mapping,
    )?;
    if interpretation.target.object_id.as_bytes() != view.object_id.as_bytes().as_ref() {
        return contract("interpretation binds a different target object");
    }
    validate_state_binding(&binding, &interpretation, envelope.aggregate_layout)?;
    Ok((
        interpretation,
        MvKeyedVersions {
            definition,
            interpretation: l.clone(),
            mapping: m.clone(),
            binding: b.clone(),
            binding_document: binding,
            mapping_document: mapping,
            aggregate_layout: envelope.aggregate_layout.cloned(),
        },
    ))
}

/// Exact deletion identity established independently of the local Accelerator.
pub(crate) fn require_current_configuration_slot(
    view: &KeyedDocumentView,
) -> Result<&ConnectorObservedSlot, MvDocumentError> {
    let slot = view
        .slots
        .get(&configuration_slot_name()?)
        .ok_or_else(|| MvDocumentError::Contract("missing MV configuration slot".into()))?;
    if slot.value.format != format("configuration", CONFIGURATION_FORMAT_VERSION)? {
        return contract("unsupported MV configuration slot format");
    }
    Ok(slot)
}

/// Resolve one historical publication from its explicit snapshot pointer.
pub struct MvHistoricalPublication {
    pub interpretation: InterpretationDocument,
    pub versions: MvKeyedVersions,
    pub publication: KeyedPublicationDocument,
    pub record: novarocks_connector_api::connector::ConnectorSnapshotRecord,
    pub carrier_snapshot: i64,
    pub visited_snapshots: Vec<i64>,
}

pub fn resolve_historical_keyed_publication(
    full: &novarocks_connector_api::connector::FullKeyedDocumentView,
    snapshot: i64,
) -> Result<MvHistoricalPublication, MvDocumentError> {
    resolve_historical_view_publication(&full.current, snapshot, |requested| {
        let mut matches = full
            .snapshots
            .iter()
            .filter(|entry| entry.snapshot_id == requested);
        let result = matches.next().cloned();
        if matches.next().is_some() {
            return Err(ConnectorError::new(
                ConnectorErrorKind::CorruptData,
                "MV historical snapshot has duplicate observation entries",
            )
            .into());
        }
        Ok(result)
    })
}

pub fn resolve_historical_view_publication(
    view: &KeyedDocumentView,
    snapshot: i64,
    observe: impl FnMut(i64) -> Result<Option<KeyedSnapshotObservation>, KeyedDocumentReadError>,
) -> Result<MvHistoricalPublication, MvDocumentError> {
    let search = resolve_refresh_state(Some(snapshot), observe, true)?;
    let carrier = search.resolution.map_err(|reason| {
        MvDocumentError::Contract(format!(
            "MV history from snapshot {snapshot} has no applicable publication: {reason:?}"
        ))
    })?;
    let carrier_snapshot = carrier.carrier_snapshot;
    let original = carrier.publication.ok_or_else(|| {
        MvDocumentError::Contract("Historical MV has no original MV publication record".into())
    })?;
    let binding = original.binding.ok_or_else(|| {
        MvDocumentError::Contract("Historical MV publication has no binding identity".into())
    })?;
    let (interpretation, versions) = decode_view_keyed_versions(view, binding)?;
    let publication = decode_publication_payload_with_state(
        &original.payload,
        versions.definition_revision(),
        versions.interpretation_revision(),
        &versions.binding_document,
        &carrier.refresh_state,
    )?;
    Ok(MvHistoricalPublication {
        interpretation,
        versions,
        publication,
        record: original,
        carrier_snapshot,
        visited_snapshots: search.visited,
    })
}

/// Decodes exact management documents from the connector's storage observation.
/// Whether the data publication can serve a rewrite is decided independently.
// Design: ADR-0278 (docs/adr/ADR-0278-mv-maintains-visible-tuples-and-replays-verification.md)
pub fn resolve_current_view_documents(
    view: KeyedDocumentView,
    catalog: CatalogHandle,
    public_view: &ConnectorCurrentView,
) -> Result<MvKeyedObservedCurrentDocuments, MvDocumentError> {
    resolve_current_view_documents_impl(
        view,
        catalog,
        public_view,
        CurrentPublicationSelection::Head,
    )
}

pub(crate) fn resolve_observed_publication(
    observed: novarocks_connector_api::connector::KeyedMvPublicationObservation,
    catalog: CatalogHandle,
    public_view: &ConnectorCurrentView,
) -> Result<MvKeyedObservedCurrentDocuments, MvDocumentError> {
    let Some(path) = observed.path else {
        return resolve_current_view_documents(observed.view, catalog, public_view);
    };
    let search = super::resolution::resolve_path(path, true)?;
    resolve_current_view_documents_impl(
        observed.view,
        catalog,
        public_view,
        CurrentPublicationSelection::Search(Box::new(search)),
    )
}

pub fn resolve_current_view_documents_with_history(
    view: KeyedDocumentView,
    catalog: CatalogHandle,
    public_view: &ConnectorCurrentView,
    observe: impl FnMut(i64) -> Result<Option<KeyedSnapshotObservation>, KeyedDocumentReadError>,
) -> Result<MvKeyedObservedCurrentDocuments, MvDocumentError> {
    if view.current_snapshot.is_none() {
        return resolve_current_view_documents(view, catalog, public_view);
    }
    let search = resolve_refresh_state(view.current_snapshot, observe, true)?;
    resolve_current_view_documents_impl(
        view,
        catalog,
        public_view,
        CurrentPublicationSelection::Search(Box::new(search)),
    )
}

/// Project the original publication used by a historical nested MV edge. The
/// retained metadata is unchanged, and a missing historical publication never
/// acquires the head's records or publication eligibility.
pub fn resolve_view_documents_at_snapshot(
    view: KeyedDocumentView,
    catalog: CatalogHandle,
    public_view: &ConnectorCurrentView,
    scan_snapshot: i64,
    observe: impl FnMut(i64) -> Result<Option<KeyedSnapshotObservation>, KeyedDocumentReadError>,
) -> Result<MvKeyedObservedCurrentDocuments, MvDocumentError> {
    let search = resolve_refresh_state(Some(scan_snapshot), observe, true)?;
    resolve_current_view_documents_impl(
        view,
        catalog,
        public_view,
        CurrentPublicationSelection::Search(Box::new(search)),
    )
}

enum CurrentPublicationSelection {
    Head,
    Search(Box<MvPublicationSearch<MvNativeCarrier>>),
}

fn resolve_current_view_documents_impl(
    view: KeyedDocumentView,
    catalog: CatalogHandle,
    public_view: &ConnectorCurrentView,
    selection: CurrentPublicationSelection,
) -> Result<MvKeyedObservedCurrentDocuments, MvDocumentError> {
    let ConnectorObjectKind::MaterializedView { storage_table } = &public_view.kind else {
        return contract("public object is not a materialized view");
    };
    if storage_table.catalog.is_some()
        || storage_table.namespace.as_ref() != [view.table.namespace.clone()]
        || storage_table.name != view.table.table
        || public_view.identity.catalog_name != view.table.catalog_name
    {
        return contract("public view does not name the observed storage table");
    }
    let metadata = public_view.metadata.as_ref().map_err(Clone::clone)?;
    if metadata.identity != public_view.identity
        || metadata.iceberg_version != Some(public_view.version)
        || metadata.definition.dialect != ConnectorViewDialect::Trino
    {
        return contract("current MV view definition has different object evidence");
    }
    let version_time = public_view
        .version_timestamp_ms
        .and_then(|value| u64::try_from(value).ok())
        .ok_or_else(|| {
            MvDocumentError::Contract("current MV view version lacks its exact timestamp".into())
        })?;
    let definition = build_definition(
        version_time,
        QuerySource {
            effective_sql: metadata.definition.raw_sql.to_string(),
            dialect: QueryDialect::Trino,
            resolution: ResolutionContext {
                default_catalog: metadata
                    .definition
                    .default_catalog
                    .as_deref()
                    .unwrap_or(public_view.identity.catalog_name.as_str())
                    .to_owned(),
                default_namespace: metadata.definition.default_namespace.to_string(),
            },
        },
    )?;
    resolve_current_documents(view, catalog, public_view, definition, selection)
}

fn resolve_current_documents(
    view: KeyedDocumentView,
    catalog: CatalogHandle,
    public: &ConnectorCurrentView,
    definition: DefinitionDocument,
    selection: CurrentPublicationSelection,
) -> Result<MvKeyedObservedCurrentDocuments, MvDocumentError> {
    if view.metadata_version.snapshot_id() != view.current_snapshot {
        return contract("MV keyed metadata version and current snapshot disagree");
    }
    if catalog.catalog_name() != &view.table.catalog_name
        || view.owner.catalog_name != view.table.catalog_name
    {
        return contract("keyed view catalog owner mismatch");
    }
    let c = require_current_configuration_slot(&view)?;
    let management_target =
        ManagedMvTarget::try_new(catalog, view.table.clone(), view.object_id.clone())
            .map_err(|e| MvDocumentError::Contract(e.to_string()))?;
    let configuration = decode_configuration(&c.value.content)?;
    let configuration_revision = DocumentRevision::from_canonical_bytes(&c.value.content);
    let mut scan_snapshot = view.current_snapshot;
    let mut publication_unavailable = None;
    let (record_snapshot, record, refresh_state, publication_snapshot_path) = match &selection {
        CurrentPublicationSelection::Head => {
            let state = view.current_refresh_state.as_ref().map_err(Clone::clone)?;
            let records = current_publication_records(
                view.current_snapshot,
                &view.current_records,
                state.is_some(),
            )?;
            if let Some(binding) = records.reset {
                publication_unavailable = Some(MvPublicationUnavailable::Reset { binding });
            } else if view.current_snapshot.is_none() {
                publication_unavailable = Some(MvPublicationUnavailable::NoSnapshot);
            }
            (
                view.current_snapshot,
                records.publication,
                state.as_ref(),
                view.current_snapshot.into_iter().collect(),
            )
        }
        CurrentPublicationSelection::Search(search) => {
            scan_snapshot = search.scan_snapshot;
            match &search.resolution {
                Ok(carrier) => (
                    Some(carrier.carrier_snapshot),
                    carrier.publication.as_ref(),
                    Some(&carrier.refresh_state),
                    search.visited.clone(),
                ),
                Err(reason) => {
                    publication_unavailable = Some(*reason);
                    (None, None, None, search.visited.clone())
                }
            }
        }
    };
    let binding_id = match record {
        Some(r) => r.binding.ok_or_else(|| {
            MvDocumentError::Contract("publication has no binding identity".into())
        })?,
        None => view
            .roots
            .get(MV_DOCUMENT_OWNER)
            .filter(|r| !r.dangling)
            .map(|r| r.identity)
            .ok_or_else(|| {
                MvDocumentError::Contract("MV binding root is absent or dangling".into())
            })?,
    };
    let (interpretation, versions) = decode_view_keyed_versions(&view, binding_id)?;
    verify_view_binding_uuid(
        &versions.binding_document,
        public.version.uuid,
        record.is_some(),
    )?;
    let root = view
        .roots
        .get(MV_DOCUMENT_OWNER)
        .ok_or_else(|| MvDocumentError::Contract("MV storage binding root is absent".into()))?;
    let root_binding = if root.dangling {
        binding_id
    } else {
        root.identity
    };
    if root_binding != binding_id {
        let (_, root_versions) = decode_view_keyed_versions(&view, root_binding)?;
        verify_view_binding_uuid(
            &root_versions.binding_document,
            public.version.uuid,
            record.is_some(),
        )?;
    }
    if let Some(MvPublicationUnavailable::Reset { binding }) = publication_unavailable {
        if scan_snapshot == view.current_snapshot
            && (binding != root_binding || !view.current_snapshot_file_totals.is_empty())
        {
            return contract("MV storage reset does not match the empty current generation");
        }
        let historical;
        let reset = if binding == binding_id {
            &versions.binding_document
        } else {
            historical = decode_view_keyed_versions(&view, binding)?.1;
            &historical.binding_document
        };
        verify_view_binding_uuid(reset, public.version.uuid, true)?;
        if reset
            .view
            .as_ref()
            .is_none_or(|facts| facts.reset_operation_id.is_none())
        {
            return contract("MV storage reset does not identify a reset generation");
        }
    }
    let public_view = MvPublicViewObservation {
        identity: public.identity.clone(),
        version: public.version,
        root_binding,
    };
    let publication = record
        .zip(refresh_state)
        .map(|(r, state)| {
            decode_publication_payload_with_state(
                &r.payload,
                versions.definition_revision(),
                versions.interpretation_revision(),
                &versions.binding_document,
                state,
            )
        })
        .transpose()?;
    let publication_revision =
        record.map(|record| snapshot_publication_revision(record, refresh_state));
    let publication_snapshot = record.and(record_snapshot);
    let publication_record = record.cloned();
    let applicable_publication = if let Some(publication) = &publication {
        ApplicablePublication::Bound(publication.publication_id.clone())
    } else if scan_snapshot == view.current_snapshot
        && !matches!(
            publication_unavailable,
            Some(
                MvPublicationUnavailable::MissingSnapshot(_)
                    | MvPublicationUnavailable::Reset { .. }
            )
        )
        && never_published(&view)
    {
        ApplicablePublication::NeverPublished(revision(public_view.root_binding))
    } else {
        ApplicablePublication::Unattributed
    };
    Ok(MvKeyedObservedCurrentDocuments {
        public_view,
        management_target,
        view,
        definition,
        interpretation,
        versions,
        configuration,
        configuration_revision,
        publication,
        publication_revision,
        publication_record,
        scan_snapshot,
        publication_snapshot,
        publication_snapshot_path,
        publication_unavailable,
        applicable_publication,
    })
}
fn verify_view_binding_uuid(
    binding: &BindingDocument,
    view_uuid: [u8; 16],
    require_uuid: bool,
) -> Result<(), MvDocumentError> {
    let binding = binding.view.as_ref().ok_or_else(|| {
        MvDocumentError::Contract("MV storage binding does not identify the public view".into())
    })?;
    match binding.view_uuid {
        Some(uuid) if uuid == view_uuid => Ok(()),
        Some(_) => Err(ConnectorError::table_object_binding(
            ConnectorTableObjectBindingFailure::Replaced,
            "MV storage binding belongs to a different public view UUID",
        )
        .into()),
        None if !require_uuid && binding.reset_operation_id.is_none() => Ok(()),
        None => contract("published or reset MV storage lacks its public view UUID"),
    }
}

/// The cache and management dependencies bind the private frame and standard
/// source watermarks that give the compact frame its meaning.
pub(crate) fn snapshot_publication_revision(
    record: &ConnectorSnapshotRecord,
    state: Option<&ConnectorMvRefreshState>,
) -> DocumentRevision {
    let frame = snapshot_record_frame(record);
    let Some(state) = state else {
        return DocumentRevision::from_canonical_bytes(&frame);
    };
    let mut fact =
        novarocks_scalar_types::CanonicalFactWriter::new("novarocks.mv.publication-pair", 2);
    fact.bytes(&frame);
    fact.bytes(state.view_uuid.as_bytes());
    fact.i32(state.view_version_id);
    fact.u64(state.refresh_start_timestamp_ms);
    let mut sources = state.source_states.iter().collect::<Vec<_>>();
    sources.sort_unstable();
    sources.dedup();
    fact.sequence(sources.len());
    let source_name = |fact: &mut novarocks_scalar_types::CanonicalFactWriter,
                       source: &ConnectorMvSourceName| {
        fact.text(&source.catalog);
        fact.sequence(source.namespace.len());
        for part in &source.namespace {
            fact.text(part);
        }
        fact.text(&source.name);
        fact.bytes(source.uuid.as_bytes());
    };
    for source in sources {
        match source {
            ConnectorMvSourceState::Table {
                source,
                snapshot_id,
                reference,
            } => {
                fact.u32(1);
                source_name(&mut fact, source);
                fact.boolean(snapshot_id.is_some());
                if let Some(snapshot) = snapshot_id {
                    fact.i64(*snapshot);
                }
                fact.boolean(reference.is_some());
                if let Some(reference) = reference {
                    fact.text(reference);
                }
            }
            ConnectorMvSourceState::View { source, version_id } => {
                fact.u32(2);
                source_name(&mut fact, source);
                fact.i32(*version_id);
            }
            ConnectorMvSourceState::Unrecognized { source_type } => {
                fact.u32(3);
                fact.text(source_type);
            }
        }
    }
    DocumentRevision::from_canonical_bytes(&fact.finish())
}

pub fn snapshot_record_frame(record: &ConnectorSnapshotRecord) -> Vec<u8> {
    format!(
        "2.{}.{}",
        record
            .binding
            .map(|id| id.to_hex())
            .unwrap_or_else(|| "-".into()),
        base64url(&record.payload)
    )
    .into_bytes()
}
fn base64url(bytes: &[u8]) -> String {
    const CHARS: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
    let mut out = String::with_capacity((bytes.len() * 4).div_ceil(3));
    for chunk in bytes.chunks(3) {
        let n = (u32::from(chunk[0]) << 16)
            | (u32::from(*chunk.get(1).unwrap_or(&0)) << 8)
            | u32::from(*chunk.get(2).unwrap_or(&0));
        out.push(CHARS[((n >> 18) & 63) as usize] as char);
        out.push(CHARS[((n >> 12) & 63) as usize] as char);
        if chunk.len() > 1 {
            out.push(CHARS[((n >> 6) & 63) as usize] as char);
        }
        if chunk.len() > 2 {
            out.push(CHARS[(n & 63) as usize] as char);
        }
    }
    out
}

/// Last exact Current data eligibility that the Accelerator observed.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum MvCurrentDataEligibility {
    Servable,
    NeverPublished,
    Unattributed,
    RewriteBlocked,
}

impl MvCurrentDataEligibility {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Servable => "SERVABLE",
            Self::NeverPublished => "NEVER_PUBLISHED",
            Self::Unattributed => "UNATTRIBUTED",
            Self::RewriteBlocked => "REWRITE_BLOCKED",
        }
    }
}

/// Immutable statement facts for one public view and its observed storage.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MvKeyedDocumentProjection {
    pub(crate) public_view: MvPublicViewObservation,
    pub(crate) source: super::definition::MvSourceRevision,
    pub(crate) metadata_version: ConnectorCommittedVersion,
    pub(crate) definition: DefinitionDocument,
    pub(crate) interpretation: InterpretationDocument,
    pub(crate) configuration: ConfigurationDocument,
    pub(crate) versions: MvKeyedVersions,
    pub(crate) publication: Option<KeyedPublicationDocument>,
    pub(crate) publication_carrier_snapshot: Option<i64>,
    pub(crate) file_totals: SnapshotFileTotals,
    pub(crate) never_published: bool,
    pub(crate) data_eligibility: MvCurrentDataEligibility,
}
impl MvKeyedDocumentProjection {
    pub fn identity(&self) -> novarocks_sql::compiler::MvIdentity {
        let public = self.public_view();
        novarocks_sql::compiler::MvIdentity::new(
            public.identity.catalog_name.clone(),
            public.version.uuid,
        )
    }

    pub fn try_from_current(observed: MvKeyedObservedCurrentDocuments) -> Result<Self, String> {
        if observed.scan_snapshot != observed.view.current_snapshot {
            return Err("historical MV reads cannot supply current refresh facts".into());
        }
        let source = observed.source_revision();
        let never_published = observed.is_never_published();
        let data_eligibility = if observed.servable_publication().is_some() {
            MvCurrentDataEligibility::Servable
        } else if never_published {
            MvCurrentDataEligibility::NeverPublished
        } else if matches!(
            observed.applicable_publication(),
            ApplicablePublication::Unattributed
        ) {
            MvCurrentDataEligibility::Unattributed
        } else {
            MvCurrentDataEligibility::RewriteBlocked
        };
        Ok(Self {
            public_view: observed.public_view,
            source,
            metadata_version: observed.view.metadata_version,
            definition: observed.definition,
            interpretation: observed.interpretation,
            configuration: observed.configuration,
            versions: observed.versions,
            publication: observed.publication,
            publication_carrier_snapshot: observed.publication_snapshot,
            file_totals: observed.view.current_snapshot_file_totals,
            never_published,
            data_eligibility,
        })
    }
    pub fn public_view(&self) -> &MvPublicViewObservation {
        &self.public_view
    }
    pub fn source_revision(&self) -> &super::definition::MvSourceRevision {
        &self.source
    }
    pub fn metadata_version(&self) -> &ConnectorCommittedVersion {
        &self.metadata_version
    }
    pub fn definition(&self) -> &DefinitionDocument {
        &self.definition
    }
    pub fn binding(&self) -> &BindingDocument {
        &self.versions.binding_document
    }
    pub fn mapping(&self) -> &StorageMappingDocument {
        &self.versions.mapping_document
    }
    pub fn interpretation(&self) -> &InterpretationDocument {
        &self.interpretation
    }
    pub fn configuration(&self) -> &ConfigurationDocument {
        &self.configuration
    }
    pub fn publication(&self) -> Option<&KeyedPublicationDocument> {
        self.publication.as_ref()
    }
    pub fn publication_snapshot(&self) -> Option<i64> {
        self.publication
            .as_ref()
            .and(self.metadata_version.snapshot_id())
    }
    pub const fn publication_carrier_snapshot(&self) -> Option<i64> {
        self.publication_carrier_snapshot
    }
    pub fn versions(&self) -> &MvKeyedVersions {
        &self.versions
    }
    pub fn target(&self) -> crate::product::MvTarget {
        crate::product::MvTarget::from_parts(
            Some(self.source.target.catalog_name.as_str()),
            &self.source.target.namespace,
            &self.source.target.table,
        )
    }
    pub const fn data_eligibility(&self) -> MvCurrentDataEligibility {
        self.data_eligibility
    }

    pub fn never_published(&self) -> bool {
        self.never_published
    }
    /// A refresh rechecks the never-published witness at the current snapshot;
    /// an intervening empty slot-change snapshot is allowed.
    pub fn validate_refresh_fence(
        &self,
        current: &KeyedDocumentView,
    ) -> Result<(), MvDocumentError> {
        if current.table != self.source.target || current.object_id != self.source.target_object_id
        {
            return contract("MV refresh target was replaced");
        }
        match self.never_published {
            true if !never_published(current) => {
                contract("MV first-refresh witness no longer holds")
            }
            false if current.current_snapshot != self.metadata_version.snapshot_id() => {
                contract("MV current carrier changed before refresh")
            }
            _ => Ok(()),
        }
    }
}
#[cfg(any(test, novarocks_dev_controls))]
pub fn keyed_view_fixture(
    snapshot: Option<i64>,
    published: bool,
) -> (CatalogHandle, KeyedDocumentView, ConnectorCurrentView) {
    keyed_view_from_fixture(
        crate::persistence::test_support::MvDocumentFixture::new(),
        snapshot,
        published,
    )
}

#[cfg(any(test, novarocks_dev_controls))]
fn keyed_view_from_fixture(
    mut f: crate::persistence::test_support::MvDocumentFixture,
    snapshot: Option<i64>,
    published: bool,
) -> (CatalogHandle, KeyedDocumentView, ConnectorCurrentView) {
    let mut inputs = Vec::new();
    for occurrence in &f.binding.occurrences {
        let raw = super::exact_revision::restore_persisted_object(&occurrence.object_id).unwrap();
        let source = ConnectorExactSemanticRevision::try_from_table_object_and_snapshot(
            ConnectorName::parse("iceberg").unwrap(),
            &raw,
            Some(17),
        )
        .unwrap();
        let (_, native_data_version) =
            super::exact_revision::persist_exact_connector_revision(&source).unwrap();
        inputs.push(PublicationInput {
            relation_occurrence_id: occurrence.occurrence_id,
            object_id: occurrence.object_id.clone(),
            native_data_version,
        });
    }
    let table = ConnectorTableIdentity {
        catalog_name: CatalogName::parse("ice").unwrap(),
        namespace: "sales".into(),
        table: "mv".into(),
    };
    use super::test_support::{
        fixture_public_view, fixture_refresh_state, prepare_fixture_view_binding,
        published_versions,
    };
    let public = fixture_public_view(&table, &f.definition, &f.binding, &f.interpretation);
    prepare_fixture_view_binding(&mut f.binding, &public).unwrap();
    f.binding.view.as_mut().unwrap().view_uuid = None;
    let mut versions =
        build_view_keyed_versions(&f.interpretation, f.binding, f.mapping, None).unwrap();
    if published {
        versions = published_versions(&public, &f.interpretation, versions, &inputs).unwrap();
    }
    let publication = KeyedPublicationDocument {
        policy_sources: Vec::new(),
        policy_freshness: crate::persistence::codec::keyed::PolicyFreshness::COMPARABLE,
        refresh_state: published.then(|| {
            fixture_refresh_state(
                &versions.binding_document,
                &inputs,
                public.version.version_id,
                42,
            )
        }),
        publication_prepared_at_ms: 42,
        publication_id: super::identity::PublicationIdentity::try_new(vec![0x11; 16]).unwrap(),
        definition_revision: versions.definition_revision(),
        interpretation_revision: versions.interpretation_revision(),
        inputs,
        logical_result_rows: Some(1),
        state_snapshot: None,
    };
    let records = if published {
        keyed_publication_document_set(&versions, &publication)
            .unwrap()
            .records
    } else {
        vec![]
    };
    let catalog = CatalogHandle::new(
        table.catalog_name.clone(),
        CatalogVersion::from_bytes([1; 32]),
    );
    let slots = BTreeMap::from([(
        configuration_slot_name().unwrap(),
        ConnectorObservedSlot {
            value: configuration_slot(&f.configuration).unwrap(),
            writer: snapshot,
        },
    )]);
    let view = KeyedDocumentView {
        owner: LocalConnectorBindingKey {
            catalog_name: table.catalog_name.clone(),
            incarnation: LocalConnectorBindingEpoch::from_bytes([3; 16]),
        },
        table,
        object_id: f.object_id,
        metadata_version: ConnectorCommittedVersion::try_new(
            Bytes::from_static(b"metadata"),
            snapshot,
        )
        .unwrap(),
        current_snapshot: snapshot,
        before_first_data_publication: !published,
        current_snapshot_file_totals: SnapshotFileTotals {
            data_files: Some(u64::from(published)),
            delete_files: Some(0),
        },
        slots,
        versions: versions
            .versions()
            .into_iter()
            .map(|v| (v.identity(), v))
            .collect(),
        roots: BTreeMap::from([(
            MV_DOCUMENT_OWNER.into(),
            KeyedDocumentRoot {
                identity: versions.binding.identity(),
                dangling: false,
            },
        )]),
        current_records: records,
        current_refresh_state: Ok(publication.refresh_state),
    };
    (catalog, view, public)
}

#[cfg(test)]
pub(crate) mod tests;

#[cfg(test)]
mod view_document_tests {
    use super::*;
    use crate::persistence::test_support::MvDocumentFixture;
    use novarocks_connector_types::{
        ConnectorStorageTableIdentifier, ConnectorViewColumn, ConnectorViewDefinition,
        ConnectorViewMetadataValue,
    };
    use std::sync::Arc;

    #[test]
    fn ordinary_source_advances_change_the_publication_inputs_without_rewriting_the_binding() {
        use crate::persistence::exact_revision::restore_persisted_object;
        use crate::persistence::test_support::union_all_keyed_projection_fixture;
        use std::collections::BTreeMap;

        let current = union_all_keyed_projection_fixture(
            crate::product::MvTarget::from_parts(Some("ice"), "sales", "mv"),
            Some(17),
            2,
            2,
            0,
        )
        .build()
        .unwrap();
        let public = current.public_view();
        let versions = current.versions();
        let mut prior_inputs = None;
        for snapshot in [None, Some(17), Some(18)] {
            let revisions: BTreeMap<_, _> = versions
                .binding_document
                .occurrences
                .iter()
                .map(|occurrence| {
                    let object = restore_persisted_object(&occurrence.object_id).unwrap();
                    let revision =
                        ConnectorExactSemanticRevision::try_from_table_object_and_snapshot(
                            ConnectorName::parse("iceberg").unwrap(),
                            &object,
                            snapshot,
                        )
                        .unwrap();
                    (occurrence.occurrence_id, revision)
                })
                .collect();
            let inputs =
                MvPublicationInputs::freeze(&versions.binding_document, &revisions).unwrap();
            assert_ne!(prior_inputs.as_ref(), Some(&inputs));
            let published = versions
                .for_view_publication(current.interpretation(), public, &inputs)
                .unwrap();
            assert_eq!(published.binding, versions.binding);
            prior_inputs = Some(inputs);
        }
    }

    #[test]
    fn view_publications_decode_their_own_bindings_and_keep_version_difference_for_read_policy() {
        let fixture = MvDocumentFixture::new();
        let (catalog, original, public) = keyed_view_fixture(Some(17), true);
        let publication =
            resolve_current_view_documents(original.clone(), catalog.clone(), &public)
                .unwrap()
                .publication
                .unwrap();
        let mut binding = fixture.binding;
        for occurrence in &mut binding.occurrences {
            occurrence.endpoint_visibility = Some(SourceEndpointVisibility::Unproven);
            for path in &mut occurrence.paths {
                path.read_declaration = Some(Bytes::from_static(b"original field reading"));
            }
        }
        let source = &binding.occurrences[0];
        binding.view = Some(ViewBindingFacts {
            unknown_sources: Vec::new(),
            policy_applied: false,
            view_uuid: Some([9; 16]),
            reset_operation_id: None,
            uses: vec![BoundFieldUse {
                location: BoundUseLocation::Output(0),
                query_path: Vec::new(),
                source_node: 0,
            }],
            source_nodes: vec![BoundSourceTreeNode::Field {
                occurrence_id: source.occurrence_id,
                field_id_path: source.paths[0]
                    .nodes
                    .iter()
                    .map(|node| node.field_id.clone())
                    .collect(),
            }],
        });
        let old = build_view_keyed_versions(
            &fixture.interpretation,
            binding.clone(),
            fixture.mapping.clone(),
            None,
        )
        .unwrap();
        let view_binding = binding.view.as_mut().unwrap();
        view_binding.reset_operation_id = Some([11; 16]);
        binding.occurrences[0].paths[0].read_declaration =
            Some(Bytes::from_static(b"changed field reading"));
        let new =
            build_view_keyed_versions(&fixture.interpretation, binding, fixture.mapping, None)
                .unwrap();
        assert!(
            [&old, &new]
                .iter()
                .all(|v| !v.binding.references().contains_key("definition"))
        );

        let identity = ConnectorViewIdentity {
            catalog_name: original.table.catalog_name.clone(),
            namespace: "sales".into(),
            view: "public_mv".into(),
        };
        let version = ConnectorIcebergViewVersion {
            uuid: [9; 16],
            version_id: 8,
        };
        let mut public = ConnectorCurrentView {
            identity: identity.clone(),
            version,
            version_timestamp_ms: Some(42),
            kind: ConnectorObjectKind::MaterializedView {
                storage_table: ConnectorStorageTableIdentifier {
                    namespace: vec![original.table.namespace.clone()].into(),
                    name: original.table.table.clone(),
                    catalog: None,
                },
            },
            creation_operation: None,
            metadata_location: None,
            storage_catalog_present: true,
            metadata: Ok(ConnectorViewMetadataValue {
                execution_mode: novarocks_connector_types::ViewExecutionMode::Invoker,
                identity,
                definition: ConnectorViewDefinition {
                    dialect: ConnectorViewDialect::Trino,
                    raw_sql: fixture.definition.query.effective_sql.into(),
                    default_catalog: Some(Arc::from("ice")),
                    default_namespace: "sales".into(),
                    columns: vec![ConnectorViewColumn {
                        name: "amount".into(),
                        value_type: novarocks_scalar_types::FunctionValueType::new(
                            arrow_schema::DataType::Decimal128(18, 2),
                            true,
                        ),
                    }]
                    .into(),
                },
                version: "observed-in-fixture".into(),
                iceberg_version: Some(version),
                comment: None,
                properties: vec![],
            }),
        };
        let mut lake = original;
        lake.versions = old
            .versions()
            .into_iter()
            .chain(new.versions())
            .map(|version| (version.identity(), version))
            .collect();
        lake.roots.get_mut(MV_DOCUMENT_OWNER).unwrap().identity = new.binding.identity();
        let refresh_state = crate::persistence::test_support::fixture_refresh_state(
            &old.binding_document,
            &publication.inputs,
            public.version.version_id,
            publication.publication_prepared_at_ms,
        );
        lake.current_refresh_state = Ok(Some(refresh_state.clone()));
        lake.current_records = keyed_publication_document_set(
            &old,
            &KeyedPublicationDocument {
                refresh_state: Some(refresh_state),
                definition_revision: old.definition_revision(),
                interpretation_revision: old.interpretation_revision(),
                ..publication
            },
        )
        .unwrap()
        .records;
        let current =
            resolve_current_view_documents(lake.clone(), catalog.clone(), &public).unwrap();
        assert_eq!(current.versions.binding.identity(), old.binding.identity());
        assert_eq!(
            current.root_binding_revision(),
            revision(new.binding.identity())
        );
        assert!(current.servable_publication().is_some());
        let (_, independently_loaded) =
            decode_view_keyed_versions(&lake, new.binding.identity()).unwrap();
        assert_eq!(independently_loaded.binding_document, new.binding_document);

        public.version.version_id += 1;
        public.metadata.as_mut().unwrap().iceberg_version = Some(public.version);
        let stale = resolve_current_view_documents(lake.clone(), catalog.clone(), &public).unwrap();
        let state = stale
            .servable_publication()
            .unwrap()
            .refresh_state
            .as_ref()
            .unwrap();
        assert_ne!(state.view_version_id, public.version.version_id);

        public.version.uuid = [13; 16];
        public.metadata.as_mut().unwrap().iceberg_version = Some(public.version);
        let error = resolve_current_view_documents(lake, catalog, &public).unwrap_err();
        assert!(matches!(error, MvDocumentError::Connector(cause)
            if cause.table_object_binding_failure() == Some(ConnectorTableObjectBindingFailure::Replaced)));
    }
}
