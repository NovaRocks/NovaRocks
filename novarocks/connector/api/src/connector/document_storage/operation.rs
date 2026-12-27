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

use super::document::{exhausted, invalid};
use super::observation::{
    ConnectorDocumentDiscoveryPage, ConnectorDocumentDiscoveryRequest,
    ConnectorDocumentStorageObservation, validate_observation_owner, validate_owner_key,
    validate_table,
};
use crate::connector::{
    CatalogConnectorBinding, CatalogHandle, ConnectorControlRuntimeId, ConnectorError,
    ConnectorMutationOperationId, ConnectorRequestContext, ConnectorTableIdentity,
    ConnectorTableObjectId, ConnectorWriteBaseVersion, LakePublicationId,
    LocalConnectorBindingEpoch, LocalConnectorBindingKey,
};
use bytes::Bytes;
use sha2::{Digest, Sha256};
use std::sync::{Arc, Mutex};
const MAX_DOCUMENT_CONNECTOR_TOKEN_BYTES: usize = 1024 * 1024;
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub enum ConnectorDocumentManagementOperation {
    Create,
    SingleTargetUpdate,
    Publication,
    CarryMvViewVersion,
    Drop,
}

#[derive(Clone)]
pub struct ConnectorDocumentManagementAdmissionRequest {
    owner: LocalConnectorBindingKey,
    catalog_handle: CatalogHandle,
    operation_id: ConnectorMutationOperationId,
    target: ConnectorTableIdentity,
    expected_object_id: Option<ConnectorTableObjectId>,
    operation: ConnectorDocumentManagementOperation,
    context: ConnectorRequestContext,
}

impl ConnectorDocumentManagementAdmissionRequest {
    pub fn try_new(
        owner: LocalConnectorBindingKey,
        catalog_handle: CatalogHandle,
        operation_id: ConnectorMutationOperationId,
        target: ConnectorTableIdentity,
        expected_object_id: Option<ConnectorTableObjectId>,
        operation: ConnectorDocumentManagementOperation,
        context: ConnectorRequestContext,
    ) -> Result<Self, ConnectorError> {
        validate_table(&target)?;
        if target.catalog_name != owner.catalog_name
            || catalog_handle.catalog_name() != &owner.catalog_name
            || (operation == ConnectorDocumentManagementOperation::Create)
                == expected_object_id.is_some()
        {
            return Err(invalid(
                "document admission has an inconsistent owner, target, or object precondition",
            ));
        }
        Ok(Self {
            owner,
            catalog_handle,
            operation_id,
            target,
            expected_object_id,
            operation,
            context,
        })
    }

    fn validate(&self) -> Result<(), ConnectorError> {
        validate_table(&self.target)?;
        if self.target.catalog_name != self.owner.catalog_name
            || self.catalog_handle.catalog_name() != &self.owner.catalog_name
            || (self.operation == ConnectorDocumentManagementOperation::Create)
                == self.expected_object_id.is_some()
        {
            return Err(invalid(
                "document admission has an inconsistent owner, target, or object precondition",
            ));
        }
        Ok(())
    }

    pub const fn owner(&self) -> &LocalConnectorBindingKey {
        &self.owner
    }
    pub const fn catalog_handle(&self) -> &CatalogHandle {
        &self.catalog_handle
    }
    pub const fn operation_id(&self) -> ConnectorMutationOperationId {
        self.operation_id
    }
    pub const fn target(&self) -> &ConnectorTableIdentity {
        &self.target
    }
    pub const fn expected_object_id(&self) -> Option<&ConnectorTableObjectId> {
        self.expected_object_id.as_ref()
    }
    pub const fn operation(&self) -> ConnectorDocumentManagementOperation {
        self.operation
    }
    pub const fn context(&self) -> &ConnectorRequestContext {
        &self.context
    }
}

#[derive(Clone, Eq, PartialEq)]
pub struct ConnectorDocumentManagementAdmission {
    owner: LocalConnectorBindingKey,
    catalog_handle: CatalogHandle,
    operation_id: ConnectorMutationOperationId,
    target: ConnectorTableIdentity,
    expected_object_id: Option<ConnectorTableObjectId>,
    operation: ConnectorDocumentManagementOperation,
    connector_token: Bytes,
    digest: [u8; 32],
}

impl ConnectorDocumentManagementAdmission {
    fn try_new(
        request: &ConnectorDocumentManagementAdmissionRequest,
        connector_token: Bytes,
    ) -> Result<Self, ConnectorError> {
        request.validate()?;
        validate_connector_token(&connector_token)?;
        let digest = admission_digest(request, &connector_token);
        Ok(Self {
            owner: request.owner.clone(),
            catalog_handle: request.catalog_handle.clone(),
            operation_id: request.operation_id,
            target: request.target.clone(),
            expected_object_id: request.expected_object_id.clone(),
            operation: request.operation,
            connector_token,
            digest,
        })
    }

    pub fn validate(&self) -> Result<(), ConnectorError> {
        if self.digest
            != admission_digest_fields(
                &self.owner,
                &self.catalog_handle,
                self.operation_id,
                &self.target,
                self.expected_object_id.as_ref(),
                self.operation,
                &self.connector_token,
            )
        {
            return Err(invalid("document admission digest is invalid"));
        }
        Ok(())
    }

    pub const fn owner(&self) -> &LocalConnectorBindingKey {
        &self.owner
    }
    pub const fn catalog_handle(&self) -> &CatalogHandle {
        &self.catalog_handle
    }
    pub const fn operation_id(&self) -> ConnectorMutationOperationId {
        self.operation_id
    }
    pub const fn target(&self) -> &ConnectorTableIdentity {
        &self.target
    }
    pub const fn expected_object_id(&self) -> Option<&ConnectorTableObjectId> {
        self.expected_object_id.as_ref()
    }
    pub const fn operation(&self) -> ConnectorDocumentManagementOperation {
        self.operation
    }
    pub const fn connector_token(&self) -> &Bytes {
        &self.connector_token
    }
    pub const fn digest(&self) -> [u8; 32] {
        self.digest
    }
}

impl std::fmt::Debug for ConnectorDocumentManagementAdmission {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("ConnectorDocumentManagementAdmission")
            .field("owner", &self.owner)
            .field("catalog_handle", &self.catalog_handle)
            .field("operation_id", &self.operation_id)
            .field("target", &self.target)
            .field("expected_object_id", &self.expected_object_id)
            .field("operation", &self.operation)
            .field("connector_token_bytes", &self.connector_token.len())
            .field("digest", &self.digest)
            .finish()
    }
}

/// Ordered replacement of an existing slot in the same managed publication.
/// The old digest includes the prior slot writer. The connector supplies the
/// new writer from the snapshot selected by the original overwrite attempt.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ConnectorDocumentPublicationSlotUpdate {
    name: super::ConnectorSlotName,
    expected_old: super::DocumentIdentity,
    value: super::ConnectorSlotValue,
}

impl ConnectorDocumentPublicationSlotUpdate {
    pub fn try_new(
        name: super::ConnectorSlotName,
        expected_old: super::DocumentIdentity,
        value: super::ConnectorSlotValue,
    ) -> Result<Self, ConnectorError> {
        name.validate()?;
        value.validate()?;
        Ok(Self {
            name,
            expected_old,
            value,
        })
    }

    pub const fn name(&self) -> &super::ConnectorSlotName {
        &self.name
    }

    pub const fn expected_old(&self) -> super::DocumentIdentity {
        self.expected_old
    }

    pub const fn value(&self) -> &super::ConnectorSlotValue {
        &self.value
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ConnectorDocumentPublicationDeclaration {
    publication_id: LakePublicationId,
    admission: ConnectorDocumentManagementAdmission,
    target_object_id: ConnectorTableObjectId,
    expected_base: ConnectorWriteBaseVersion,
    technique: crate::connector::ConnectorManagedPublicationTechnique,
    empty_input: crate::connector::ConnectorManagedPublicationEmptyInputDisposition,
    partition_spec_replacement: Option<crate::connector::ConnectorManagedPartitionSpecReplacement>,
    expected_committed_partitioning: Option<crate::connector::ConnectorCommittedPartitioning>,
    storage_projection_digest: Option<[u8; 32]>,
    slot_update: Option<ConnectorDocumentPublicationSlotUpdate>,
    expected_root: Option<(String, super::DocumentIdentity)>,
    fixed_result_head: Option<Option<i64>>,
    aggregate_state: Option<(ConnectorTableObjectId, Option<i64>)>,
    aggregate_state_layout: Option<(
        super::ConnectorPreparedAggregateStateLayout,
        super::DocumentIdentity,
    )>,
}

impl ConnectorDocumentPublicationDeclaration {
    pub fn try_new(
        publication_id: LakePublicationId,
        admission: ConnectorDocumentManagementAdmission,
        target_object_id: ConnectorTableObjectId,
        expected_base: ConnectorWriteBaseVersion,
        technique: crate::connector::ConnectorManagedPublicationTechnique,
        empty_input: crate::connector::ConnectorManagedPublicationEmptyInputDisposition,
        partition_spec_replacement: Option<
            crate::connector::ConnectorManagedPartitionSpecReplacement,
        >,
        expected_committed_partitioning: Option<crate::connector::ConnectorCommittedPartitioning>,
    ) -> Result<Self, ConnectorError> {
        Self::try_new_with_storage_projection(
            publication_id,
            admission,
            target_object_id,
            expected_base,
            technique,
            empty_input,
            partition_spec_replacement,
            expected_committed_partitioning,
            None,
        )
    }

    pub fn try_new_with_storage_projection(
        publication_id: LakePublicationId,
        admission: ConnectorDocumentManagementAdmission,
        target_object_id: ConnectorTableObjectId,
        expected_base: ConnectorWriteBaseVersion,
        technique: crate::connector::ConnectorManagedPublicationTechnique,
        empty_input: crate::connector::ConnectorManagedPublicationEmptyInputDisposition,
        partition_spec_replacement: Option<
            crate::connector::ConnectorManagedPartitionSpecReplacement,
        >,
        expected_committed_partitioning: Option<crate::connector::ConnectorCommittedPartitioning>,
        storage_projection_digest: Option<[u8; 32]>,
    ) -> Result<Self, ConnectorError> {
        admission.validate()?;
        expected_base.validate()?;
        if admission.operation() != ConnectorDocumentManagementOperation::Publication
            || admission.operation_id().to_bytes() != publication_id.to_bytes()
            || admission.expected_object_id() != Some(&target_object_id)
        {
            return Err(invalid(
                "document publication declaration does not match its admitted operation",
            ));
        }
        if partition_spec_replacement.is_some() != expected_committed_partitioning.is_some() {
            return Err(invalid(
                "document publication partition replacement is incomplete",
            ));
        }
        let combined = partition_spec_replacement
            .as_ref()
            .is_some_and(|replacement| replacement.storage_properties().is_some());
        if combined != storage_projection_digest.is_some() {
            return Err(invalid(
                "document publication storage changes require their exact connector preview",
            ));
        }
        if let Some(replacement) = &partition_spec_replacement {
            if technique != crate::connector::ConnectorManagedPublicationTechnique::Full
                || empty_input
                    != crate::connector::ConnectorManagedPublicationEmptyInputDisposition::CommitEmptyWrite
            {
                return Err(invalid(
                    "document partition replacement requires a full publication that commits empty input",
                ));
            }
            replacement.validate_for_operation(publication_id.into())?;
        }
        if let Some(partitioning) = &expected_committed_partitioning {
            partitioning.validate()?;
        }
        Ok(Self {
            publication_id,
            admission,
            target_object_id,
            expected_base,
            technique,
            empty_input,
            partition_spec_replacement,
            expected_committed_partitioning,
            storage_projection_digest,
            slot_update: None,
            expected_root: None,
            fixed_result_head: None,
            aggregate_state: None,
            aggregate_state_layout: None,
        })
    }

    pub const fn publication_id(&self) -> LakePublicationId {
        self.publication_id
    }
    pub const fn admission(&self) -> &ConnectorDocumentManagementAdmission {
        &self.admission
    }
    pub const fn target_object_id(&self) -> &ConnectorTableObjectId {
        &self.target_object_id
    }
    pub const fn expected_base(&self) -> &ConnectorWriteBaseVersion {
        &self.expected_base
    }
    pub const fn technique(&self) -> crate::connector::ConnectorManagedPublicationTechnique {
        self.technique
    }
    pub const fn empty_input(
        &self,
    ) -> crate::connector::ConnectorManagedPublicationEmptyInputDisposition {
        self.empty_input
    }
    pub const fn partition_spec_replacement(
        &self,
    ) -> Option<&crate::connector::ConnectorManagedPartitionSpecReplacement> {
        self.partition_spec_replacement.as_ref()
    }
    pub const fn expected_committed_partitioning(
        &self,
    ) -> Option<&crate::connector::ConnectorCommittedPartitioning> {
        self.expected_committed_partitioning.as_ref()
    }

    pub const fn storage_projection_digest(&self) -> Option<[u8; 32]> {
        self.storage_projection_digest
    }

    pub fn with_slot_update(
        mut self,
        update: ConnectorDocumentPublicationSlotUpdate,
    ) -> Result<Self, ConnectorError> {
        if self.partition_spec_replacement.is_none()
            || self.slot_update.is_some()
            || self.aggregate_state.is_some()
        {
            return Err(invalid(
                "document publication slot update requires one exact managed partition replacement",
            ));
        }
        self.slot_update = Some(update);
        Ok(self)
    }

    /// A fixed result publication must still name the head it read, including
    /// the empty main before a first snapshot. Ordinary full overwrites may rebase.
    pub fn with_fixed_result_head(mut self, head: Option<i64>) -> Result<Self, ConnectorError> {
        if self.aggregate_state.is_some()
            || self.fixed_result_head.is_some()
            || head.is_some_and(|snapshot| snapshot <= 0)
        {
            return Err(invalid("invalid or repeated fixed result head"));
        }
        self.fixed_result_head = Some(head);
        Ok(self)
    }

    pub const fn fixed_result_head(&self) -> Option<Option<i64>> {
        self.fixed_result_head
    }

    /// Guard the original application binding across all Connector commit rounds.
    pub fn with_expected_root(
        mut self,
        owner: String,
        binding: super::DocumentIdentity,
    ) -> Result<Self, ConnectorError> {
        super::validate_document_token(&owner)?;
        if self.expected_root.is_some() {
            return Err(invalid("document publication already has an admitted root"));
        }
        self.expected_root = Some((owner, binding));
        Ok(self)
    }

    pub fn expected_root(&self) -> Option<(&str, super::DocumentIdentity)> {
        self.expected_root
            .as_ref()
            .map(|(owner, binding)| (owner.as_str(), *binding))
    }

    /// Preserve the aggregate state's private ownership and its fixed parent
    /// through every commit round, including a complete replacement.
    pub fn for_aggregate_state(
        mut self,
        storage: ConnectorTableObjectId,
        expected_head: Option<i64>,
    ) -> Result<Self, ConnectorError> {
        use crate::connector::{
            ConnectorManagedPublicationEmptyInputDisposition as EmptyInput,
            ConnectorManagedPublicationTechnique as Technique,
        };
        if self.aggregate_state.is_some()
            || self.fixed_result_head.is_some()
            || storage == self.target_object_id
            || expected_head.is_some_and(|snapshot| snapshot <= 0)
            || (self.technique == Technique::Incremental && expected_head.is_none())
            || !super::is_aggregate_state_table_name(&self.admission.target().table)
            || self.technique == Technique::MetadataOnly
            || (self.technique == Technique::Full
                && self.empty_input != EmptyInput::CommitEmptyWrite)
            || self.slot_update.is_some()
            || self
                .partition_spec_replacement
                .as_ref()
                .is_some_and(|replacement| replacement.storage_properties().is_some())
        {
            return Err(invalid("invalid aggregate state publication declaration"));
        }
        self.aggregate_state = Some((storage, expected_head));
        Ok(self)
    }

    pub const fn aggregate_state_storage(&self) -> Option<&ConnectorTableObjectId> {
        match &self.aggregate_state {
            Some((storage, _)) => Some(storage),
            None => None,
        }
    }

    /// The caller's exact compute base, even when main advanced before writer
    /// admission. Every effect still asserts this snapshot as main.
    pub fn aggregate_state_head(&self) -> Option<Option<i64>> {
        self.aggregate_state.as_ref().map(|(_, snapshot)| *snapshot)
    }

    pub(super) fn validate_aggregate_state_layout_preparation(&self) -> Result<(), ConnectorError> {
        let original = matches!(
            (self.aggregate_state_head(), self.expected_root()),
            (
                Some(Some(_)),
                Some((super::AGGREGATE_STATE_DOCUMENT_OWNER, _))
            ) | (Some(None), None)
        );
        if !original
            || self.technique != crate::connector::ConnectorManagedPublicationTechnique::Full
            || self.partition_spec_replacement.is_some()
            || self.aggregate_state_layout.is_some()
        {
            return Err(invalid(
                "aggregate state layout preparation requires the original complete publication and exact prior layout",
            ));
        }
        Ok(())
    }

    pub fn with_aggregate_state_layout(
        mut self,
        preview: super::ConnectorPreparedAggregateStateLayout,
        next_layout: super::DocumentIdentity,
    ) -> Result<Self, ConnectorError> {
        self.validate_aggregate_state_layout_preparation()?;
        preview.validate_for(&self)?;
        if self.expected_root().map(|(_, identity)| identity) == Some(next_layout) {
            return Err(invalid(
                "aggregate state layout transition requires a new layout identity",
            ));
        }
        self.aggregate_state_layout = Some((preview, next_layout));
        Ok(self)
    }

    pub fn aggregate_state_layout(
        &self,
    ) -> Option<(
        &super::ConnectorPreparedAggregateStateLayout,
        super::DocumentIdentity,
    )> {
        self.aggregate_state_layout
            .as_ref()
            .map(|(preview, identity)| (preview, *identity))
    }

    pub const fn slot_update(&self) -> Option<&ConnectorDocumentPublicationSlotUpdate> {
        self.slot_update.as_ref()
    }

    pub(crate) fn validate_for_write(
        &self,
        base: Option<&ConnectorWriteBaseVersion>,
    ) -> Result<(), ConnectorError> {
        if base != Some(&self.expected_base) {
            return Err(invalid(
                "document publication declaration does not match its exact write base",
            ));
        }
        Ok(())
    }
}

/// Connector-owned admission. Final effects remain on the existing create,
/// catalog-mutation and write-session owners.
pub trait ConnectorDocumentStorageManagement: Send + Sync {
    fn descriptor(&self) -> &CatalogConnectorBinding;
    fn incarnation(&self) -> LocalConnectorBindingEpoch;
    fn admit_management(
        &self,
        request: ConnectorDocumentManagementAdmissionRequest,
    ) -> Result<Bytes, ConnectorError>;
}
/// Independently optional FE document facets for one exact generation.
#[derive(Clone)]
pub struct ConnectorDocumentStorageBinding {
    descriptor: CatalogConnectorBinding,
    incarnation: LocalConnectorBindingEpoch,
    observation: Option<Arc<dyn ConnectorDocumentStorageObservation>>,
    management: Option<Arc<dyn ConnectorDocumentStorageManagement>>,
}

impl ConnectorDocumentStorageBinding {
    pub fn try_new(
        descriptor: CatalogConnectorBinding,
        incarnation: LocalConnectorBindingEpoch,
        observation: Option<Arc<dyn ConnectorDocumentStorageObservation>>,
        management: Option<Arc<dyn ConnectorDocumentStorageManagement>>,
    ) -> Result<Self, ConnectorError> {
        if observation.is_none() && management.is_none() {
            return Err(invalid(
                "document storage binding must contain at least one real capability",
            ));
        }
        if let Some(capability) = &observation {
            validate_observation_owner(&descriptor, incarnation, capability.as_ref())?;
        }
        if let Some(capability) = &management
            && (capability.descriptor() != &descriptor || capability.incarnation() != incarnation)
        {
            return Err(invalid(
                "document management capability does not match its control generation",
            ));
        }
        Ok(Self {
            descriptor,
            incarnation,
            observation,
            management,
        })
    }

    pub const fn descriptor(&self) -> &CatalogConnectorBinding {
        &self.descriptor
    }
    pub const fn incarnation(&self) -> LocalConnectorBindingEpoch {
        self.incarnation
    }
    pub(crate) fn observation(&self) -> Option<Arc<dyn ConnectorDocumentStorageObservation>> {
        self.observation.as_ref().map(Arc::clone)
    }
    pub(crate) fn management(&self) -> Option<Arc<dyn ConnectorDocumentStorageManagement>> {
        self.management.as_ref().map(Arc::clone)
    }

    pub(crate) const fn supports_management(&self) -> bool {
        self.management.is_some()
    }

    pub(crate) const fn supports_observation(&self) -> bool {
        self.observation.is_some()
    }
}

#[derive(Clone)]
pub struct ConnectorDocumentStorage {
    control_runtime_id: ConnectorControlRuntimeId,
    owner: LocalConnectorBindingKey,
    catalog_handle: CatalogHandle,
    binding: ConnectorDocumentStorageBinding,
    _release: Arc<DocumentStorageReleaseGuard>,
}

struct DocumentStorageReleaseGuard {
    release: Mutex<Option<Box<dyn FnOnce() + Send + Sync>>>,
}

impl ConnectorDocumentStorage {
    pub(crate) fn new(
        descriptor: CatalogConnectorBinding,
        control_runtime_id: ConnectorControlRuntimeId,
        incarnation: LocalConnectorBindingEpoch,
        catalog_handle: CatalogHandle,
        binding: ConnectorDocumentStorageBinding,
        release: impl FnOnce() + Send + Sync + 'static,
    ) -> Result<Self, ConnectorError> {
        if binding.descriptor() != &descriptor
            || binding.incarnation() != incarnation
            || catalog_handle.catalog_name() != &descriptor.catalog_name
        {
            return Err(invalid(
                "document storage binding does not match its retained control generation",
            ));
        }
        Ok(Self {
            control_runtime_id,
            owner: LocalConnectorBindingKey {
                catalog_name: descriptor.catalog_name,
                incarnation,
            },
            catalog_handle,
            binding,
            _release: Arc::new(DocumentStorageReleaseGuard {
                release: Mutex::new(Some(Box::new(release))),
            }),
        })
    }

    pub const fn control_runtime_id(&self) -> ConnectorControlRuntimeId {
        self.control_runtime_id
    }
    pub const fn owner(&self) -> &LocalConnectorBindingKey {
        &self.owner
    }
    pub const fn catalog_handle(&self) -> &CatalogHandle {
        &self.catalog_handle
    }

    fn observation(&self) -> Result<Arc<dyn ConnectorDocumentStorageObservation>, ConnectorError> {
        self.binding.observation().ok_or_else(|| {
            ConnectorError::new(
                crate::connector::ConnectorErrorKind::Unsupported,
                "connector control generation has no document observation capability",
            )
        })
    }

    pub fn observe_keyed_documents(
        &self,
        request: super::KeyedDocumentObservationRequest,
    ) -> Result<super::KeyedDocumentView, super::KeyedDocumentReadError> {
        self.validate_keyed_request(&request)?;
        let view = self
            .observation()?
            .observe_keyed_documents(request.clone())?;
        view.validate_for(&request)?;
        Ok(view)
    }

    pub async fn observe_keyed_documents_async(
        &self,
        request: super::KeyedDocumentObservationRequest,
    ) -> Result<super::KeyedDocumentView, super::KeyedDocumentReadError> {
        self.validate_keyed_request(&request)?;
        let view = self
            .observation()?
            .observe_keyed_documents_async(request.clone())
            .await?;
        view.validate_for(&request)?;
        Ok(view)
    }

    pub async fn observe_mv_publication_async(
        &self,
        request: super::KeyedDocumentObservationRequest,
    ) -> Result<super::KeyedMvPublicationObservation, super::KeyedDocumentReadError> {
        self.validate_keyed_request(&request)?;
        let observed = self
            .observation()?
            .observe_mv_publication_async(request.clone())
            .await?;
        observed.view.validate_for(&request)?;
        if observed
            .snapshot_path
            .first()
            .is_some_and(|snapshot| Some(snapshot.snapshot_id) != observed.view.current_snapshot)
        {
            return Err(invalid("MV publication path starts at another snapshot").into());
        }
        Ok(observed)
    }

    /// Observe the private state object and its ancestry on one fresh load.
    pub async fn observe_aggregate_state(
        &self,
        request: super::KeyedDocumentObservationRequest,
        storage: &ConnectorTableObjectId,
        published: Option<i64>,
    ) -> Result<super::ConnectorAggregateStateObservation, super::KeyedDocumentReadError> {
        self.validate_aggregate_request(&request, storage, published)?;
        let observed = self
            .observation()?
            .observe_aggregate_state(&request, storage, published)
            .await?;
        Self::validate_aggregate_observation(&request, storage, observed)
    }

    pub fn project_aggregate_state(
        &self,
        request: super::KeyedDocumentObservationRequest,
        table: &crate::connector::ConnectorTableMetadata,
        storage: &ConnectorTableObjectId,
        published: Option<i64>,
    ) -> Result<super::ConnectorAggregateStateObservation, super::KeyedDocumentReadError> {
        self.validate_aggregate_request(&request, storage, published)?;
        if request.target != table.identity || table.table.owner() != &request.owner.catalog_name {
            return Err(
                invalid("aggregate state projection has a different observed table").into(),
            );
        }
        let observed = self
            .observation()?
            .project_aggregate_state(&request, table, storage, published)?;
        Self::validate_aggregate_observation(&request, storage, observed)
    }

    fn validate_aggregate_request(
        &self,
        request: &super::KeyedDocumentObservationRequest,
        storage: &ConnectorTableObjectId,
        published: Option<i64>,
    ) -> Result<(), ConnectorError> {
        self.validate_keyed_request(request)?;
        if &request.object_id == storage
            || !super::is_aggregate_state_table_name(&request.target.table)
            || published.is_some_and(|snapshot| snapshot < 0)
        {
            return Err(invalid("aggregate state observation has an invalid target"));
        }
        Ok(())
    }

    fn validate_aggregate_observation(
        request: &super::KeyedDocumentObservationRequest,
        storage: &ConnectorTableObjectId,
        observed: super::ConnectorAggregateStateObservation,
    ) -> Result<super::ConnectorAggregateStateObservation, super::KeyedDocumentReadError> {
        observed.current.validate_for(request)?;
        if super::aggregate_state_storage_owner(&observed.current.slots)?.as_ref() != Some(storage)
        {
            return Err(
                invalid("aggregate state observation has a different storage owner").into(),
            );
        }
        Ok(observed)
    }

    /// Freeze a new physical state layout from the original observation. The
    /// returned column and partition identities are used in its keyed document.
    pub fn prepare_aggregate_state_layout(
        &self,
        declaration: &ConnectorDocumentPublicationDeclaration,
        table: &crate::connector::ConnectorTableMetadata,
        fields: &[super::ConnectorAggregateStateFieldReplacement],
        partitioning: Option<&crate::connector::ConnectorManagedPartitionSpecReplacement>,
        context: &ConnectorRequestContext,
    ) -> Result<super::ConnectorPreparedAggregateStateLayout, ConnectorError> {
        declaration.validate_aggregate_state_layout_preparation()?;
        self.validate_preparation_target(declaration.admission(), table)?;
        if let Some(partitioning) = partitioning {
            partitioning.validate_for_operation(declaration.publication_id().into())?;
            if partitioning.storage_properties().is_some() {
                return Err(invalid(
                    "aggregate state layout preparation cannot alter storage properties",
                ));
            }
        }
        let preview = self.observation()?.prepare_aggregate_state_layout(
            declaration,
            table,
            fields,
            partitioning,
            context,
        )?;
        preview.validate_for(declaration)?;
        Ok(preview)
    }

    pub fn prepare_aggregate_state_replacement_layout(
        &self,
        declaration: &ConnectorDocumentPublicationDeclaration,
        table: &crate::connector::ConnectorTableMetadata,
        definition: &super::ConnectorAggregateStateLayoutDefinition,
        context: &ConnectorRequestContext,
    ) -> Result<super::ConnectorPreparedAggregateStateLayout, ConnectorError> {
        declaration.validate_aggregate_state_layout_preparation()?;
        self.validate_preparation_target(declaration.admission(), table)?;
        let preview = self
            .observation()?
            .prepare_aggregate_state_replacement_layout(declaration, table, definition, context)?;
        preview.validate_for(declaration)?;
        Ok(preview)
    }

    pub fn prepare_mv_storage_reset(
        &self,
        base: &super::ConnectorMvStorageResetBase,
        table: &crate::connector::ConnectorTableMetadata,
        definition: &super::ConnectorMvStorageResetDefinition,
        context: &ConnectorRequestContext,
    ) -> Result<super::ConnectorPreparedMvStorageReset, ConnectorError> {
        base.validate()?;
        self.validate_preparation_target(&base.admission, table)?;
        let preview = self
            .observation()?
            .prepare_mv_storage_reset(base, table, definition, context)?;
        if preview.base() != base {
            return Err(invalid(
                "MV storage reset preview changed its original base",
            ));
        }
        Ok(preview)
    }

    fn validate_preparation_target(
        &self,
        admission: &ConnectorDocumentManagementAdmission,
        table: &crate::connector::ConnectorTableMetadata,
    ) -> Result<(), ConnectorError> {
        if admission.owner() != self.owner()
            || admission.catalog_handle() != self.catalog_handle()
            || admission.target() != &table.identity
            || table.table.owner() != &self.owner().catalog_name
        {
            return Err(invalid(
                "document layout preparation differs from its admitted table or generation",
            ));
        }
        Ok(())
    }
    pub fn prepare_mv_table_purge(
        &self,
        table: ConnectorTableIdentity,
        expected_object_id: ConnectorTableObjectId,
        condition: super::ConnectorMvTablePurgeCondition,
    ) -> Result<crate::connector::ConnectorCatalogMutationOperation, ConnectorError> {
        if table.catalog_name != self.owner().catalog_name {
            return Err(invalid(
                "MV storage purge target belongs to another catalog generation",
            ));
        }
        let property = self.observation()?.mv_purge_ownership_property(condition)?;
        Ok(
            crate::connector::ConnectorCatalogMutationOperation::PurgeTable {
                table,
                expected_object_id,
                expected_properties: vec![property],
            },
        )
    }

    pub async fn prepare_mv_partition_removal(
        &self,
        table: &crate::connector::ConnectorTableMetadata,
        selection: &crate::connector::read_stack::ConnectorMvTargetPartitionSelection,
        context: ConnectorRequestContext,
    ) -> Result<super::ConnectorMvPartitionRemoval, ConnectorError> {
        if table.identity.catalog_name != self.owner().catalog_name {
            return Err(invalid("MV partition removal targets another connector"));
        }
        let evidence = self
            .observation()?
            .prepare_mv_partition_removal(table, selection, context)
            .await?;
        if evidence.selection() != selection {
            return Err(invalid(
                "MV partition removal returned a different selection",
            ));
        }
        evidence.payload().validate_owner(self.owner())?;
        Ok(evidence)
    }

    /// Read a single summary from this lease's original table metadata.
    pub fn project_keyed_snapshot(
        &self,
        table: &crate::connector::ConnectorTableMetadata,
        snapshot_id: i64,
        include_private_records: bool,
        context: ConnectorRequestContext,
    ) -> Result<Option<super::KeyedSnapshotObservation>, super::KeyedDocumentReadError> {
        if table.identity.catalog_name != self.owner().catalog_name {
            return Err(invalid("snapshot observation targets another connector").into());
        }
        let observed = self.observation()?.project_keyed_snapshot(
            table,
            snapshot_id,
            include_private_records,
            &context,
        )?;
        if observed
            .as_ref()
            .is_some_and(|snapshot| snapshot.snapshot_id != snapshot_id)
        {
            return Err(invalid("snapshot projection returned a different snapshot").into());
        }
        Ok(observed)
    }

    pub fn project_keyed_documents_from_observed(
        &self,
        table: &crate::connector::ConnectorTableMetadata,
        context: ConnectorRequestContext,
    ) -> Result<super::KeyedDocumentView, super::KeyedDocumentReadError> {
        let request = super::KeyedDocumentDefinitionRequest {
            owner: self.owner().clone(),
            catalog_handle: self.catalog_handle().clone(),
            target: table.identity.clone(),
            context,
        };
        request.validate()?;
        let connector = self.observation()?;
        let view = connector.project_keyed_documents_from_observed(&request, table)?;
        view.validate_for(&super::KeyedDocumentObservationRequest {
            owner: request.owner,
            catalog_handle: request.catalog_handle,
            target: request.target,
            object_id: view.object_id.clone(),
            context: request.context,
        })?;
        Ok(view)
    }

    pub async fn observe_keyed_document_definition(
        &self,
        target: ConnectorTableIdentity,
        context: ConnectorRequestContext,
    ) -> Result<super::KeyedDocumentDefinition, super::KeyedDocumentReadError> {
        let request = super::KeyedDocumentDefinitionRequest {
            owner: self.owner().clone(),
            catalog_handle: self.catalog_handle().clone(),
            target,
            context,
        };
        request.validate()?;
        let definition = self
            .observation()?
            .observe_keyed_document_definition(&request)
            .await?;
        definition
            .view
            .validate_for(&super::KeyedDocumentObservationRequest {
                owner: request.owner,
                catalog_handle: request.catalog_handle,
                target: request.target,
                object_id: definition.view.object_id.clone(),
                context: request.context,
            })?;
        Ok(definition)
    }
    pub fn observe_full_keyed_documents(
        &self,
        request: super::KeyedDocumentObservationRequest,
    ) -> Result<super::FullKeyedDocumentView, super::KeyedDocumentReadError> {
        self.validate_keyed_request(&request)?;
        let mut view = self
            .observation()?
            .observe_full_keyed_documents(request.clone())?;
        view.current.validate_for(&request)?;
        if view.token.owner() != &request.owner
            || view.token.table() != &request.target
            || view.token.object_id() != &request.object_id
            || view.token.metadata_version() != &view.current.metadata_version
        {
            return Err(
                invalid("full keyed observation token does not match its exact load").into(),
            );
        }
        view.token.seal();
        Ok(view)
    }

    pub async fn observe_full_keyed_documents_async(
        &self,
        request: super::KeyedDocumentObservationRequest,
    ) -> Result<super::FullKeyedDocumentView, super::KeyedDocumentReadError> {
        self.validate_keyed_request(&request)?;
        let mut view = self
            .observation()?
            .observe_full_keyed_documents_async(request.clone())
            .await?;
        view.current.validate_for(&request)?;
        if view.token.owner() != &request.owner
            || view.token.table() != &request.target
            || view.token.object_id() != &request.object_id
            || view.token.metadata_version() != &view.current.metadata_version
        {
            return Err(
                invalid("full keyed observation token does not match its exact load").into(),
            );
        }
        view.token.seal();
        Ok(view)
    }
    pub fn decode_keyed_slot_change_evidence(
        &self,
        request: super::KeyedDocumentObservationRequest,
        evidence: crate::connector::ExternalMutationEvidence,
    ) -> Result<super::UnknownCommitEvidence, ConnectorError> {
        self.validate_keyed_request(&request)?;
        if evidence.descriptor() != self.binding.descriptor()
            || evidence.incarnation() != self.owner.incarnation
        {
            return Err(invalid(
                "slot-change evidence does not match its retained control generation",
            ));
        }
        self.observation()?
            .decode_keyed_slot_change_evidence(request, evidence)
    }
    pub fn decode_mv_storage_reset_evidence(
        &self,
        request: super::KeyedDocumentObservationRequest,
        evidence: crate::connector::ExternalMutationEvidence,
    ) -> Result<super::UnknownCommitEvidence, ConnectorError> {
        self.validate_keyed_request(&request)?;
        if evidence.descriptor() != self.binding.descriptor()
            || evidence.incarnation() != self.owner.incarnation
        {
            return Err(invalid(
                "MV storage reset evidence does not match its retained control generation",
            ));
        }
        self.observation()?
            .decode_mv_storage_reset_evidence(request, evidence)
    }

    pub fn resolve_keyed_commit(
        &self,
        request: super::KeyedDocumentObservationRequest,
        evidence: super::UnknownCommitEvidence,
    ) -> Result<super::CommitConclusion, ConnectorError> {
        self.validate_keyed_request(&request)?;
        self.observation()?.resolve_keyed_commit(request, evidence)
    }

    pub async fn resolve_keyed_commit_async(
        &self,
        request: super::KeyedDocumentObservationRequest,
        evidence: super::UnknownCommitEvidence,
    ) -> Result<super::CommitConclusion, ConnectorError> {
        self.validate_keyed_request(&request)?;
        self.observation()?
            .resolve_keyed_commit_async(request, evidence)
            .await
    }
    fn validate_keyed_request(
        &self,
        request: &super::KeyedDocumentObservationRequest,
    ) -> Result<(), ConnectorError> {
        request.validate()?;
        validate_owner_key(&self.owner, &request.owner)?;
        validate_catalog_handle(&self.catalog_handle, &request.catalog_handle)
    }

    pub fn discover_documents(
        &self,
        request: ConnectorDocumentDiscoveryRequest,
    ) -> Result<ConnectorDocumentDiscoveryPage, ConnectorError> {
        validate_owner_key(&self.owner, request.owner())?;
        validate_catalog_handle(&self.catalog_handle, request.catalog_handle())?;
        let retained_request = request.clone();
        let mut page = self.observation()?.discover_documents(request)?;
        page.validate_for(&retained_request)?;
        retained_request.reserve_page(page.items().len())?;
        page.seal_for(&retained_request);
        Ok(page)
    }

    fn management(&self) -> Result<Arc<dyn ConnectorDocumentStorageManagement>, ConnectorError> {
        self.binding.management().ok_or_else(|| {
            ConnectorError::new(
                crate::connector::ConnectorErrorKind::Unsupported,
                "connector control generation has no document management capability",
            )
        })
    }

    pub fn admit_management(
        &self,
        request: ConnectorDocumentManagementAdmissionRequest,
    ) -> Result<ConnectorDocumentManagementAdmission, ConnectorError> {
        request.validate()?;
        validate_owner_key(&self.owner, request.owner())?;
        validate_catalog_handle(&self.catalog_handle, request.catalog_handle())?;
        let retained_request = request.clone();
        let connector_token = self.management()?.admit_management(request)?;
        ConnectorDocumentManagementAdmission::try_new(&retained_request, connector_token)
    }
}

impl Drop for DocumentStorageReleaseGuard {
    fn drop(&mut self) {
        if let Some(release) = self
            .release
            .lock()
            .expect("document storage lease release lock")
            .take()
        {
            release();
        }
    }
}

fn validate_connector_token(token: &Bytes) -> Result<(), ConnectorError> {
    if token.is_empty() || token.len() > MAX_DOCUMENT_CONNECTOR_TOKEN_BYTES {
        return Err(exhausted(
            "document connector token is empty or exceeds its byte limit",
        ));
    }
    Ok(())
}

fn admission_digest(
    request: &ConnectorDocumentManagementAdmissionRequest,
    token: &Bytes,
) -> [u8; 32] {
    admission_digest_fields(
        &request.owner,
        &request.catalog_handle,
        request.operation_id,
        &request.target,
        request.expected_object_id.as_ref(),
        request.operation,
        token,
    )
}

fn admission_digest_fields(
    owner: &LocalConnectorBindingKey,
    catalog_handle: &CatalogHandle,
    operation_id: ConnectorMutationOperationId,
    target: &ConnectorTableIdentity,
    expected_object_id: Option<&ConnectorTableObjectId>,
    operation: ConnectorDocumentManagementOperation,
    token: &Bytes,
) -> [u8; 32] {
    let mut hasher = Sha256::new();
    hasher.update(b"novarocks.connector-document-admission.v1\0");
    digest_bytes(&mut hasher, owner.catalog_name.as_str().as_bytes());
    hasher.update(owner.incarnation.to_bytes());
    hasher.update(catalog_handle.version().as_bytes());
    hasher.update(operation_id.to_bytes());
    digest_bytes(&mut hasher, target.namespace.as_bytes());
    digest_bytes(&mut hasher, target.table.as_bytes());
    hasher.update([operation as u8]);
    match expected_object_id {
        Some(object_id) => {
            hasher.update([1]);
            digest_bytes(&mut hasher, object_id.as_bytes());
        }
        None => hasher.update([0]),
    }
    digest_bytes(&mut hasher, token);
    hasher.finalize().into()
}

fn digest_bytes(hasher: &mut Sha256, value: &[u8]) {
    hasher.update((value.len() as u64).to_be_bytes());
    hasher.update(value);
}

fn validate_catalog_handle(
    expected: &CatalogHandle,
    actual: &CatalogHandle,
) -> Result<(), ConnectorError> {
    if expected != actual {
        return Err(invalid(
            "document storage request does not match the retained catalog handle",
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    include!("operation_tests.rs");

    // Both CREATE and the no-I/O projection validate against the same
    // original request and S ownership slot.
    #[test]
    fn aggregate_projection_binds_the_original_object_owner_and_published_snapshot() {
        let storage = ConnectorTableObjectId::try_new(Bytes::from_static(b"storage")).unwrap();
        let mut input = request();
        input.target.table =
            aggregate_state_table_name(ConnectorMutationOperationId::from_bytes([3; 16])).into();
        let observer = observation(Default::default(), false, false);
        let lease = lease_with(Some(observer.clone()), None, Default::default());
        assert!(
            lease
                .validate_aggregate_request(&input, &storage, Some(7))
                .is_ok()
        );
        assert!(
            lease
                .validate_aggregate_request(&input, &storage, Some(-1))
                .is_err()
        );
        assert!(
            lease
                .validate_aggregate_request(&input, &input.object_id, None)
                .is_err()
        );
        let mut current = observer.observe_keyed_documents(input.clone()).unwrap();
        for (name, value) in aggregate_state_create_documents(&storage).unwrap().slots {
            current.slots.insert(
                name,
                ConnectorObservedSlot {
                    value,
                    writer: None,
                },
            );
        }
        let observed = ConnectorAggregateStateObservation {
            current,
            head: ConnectorAggregateStateHead::Unproven,
            history: ConnectorAggregateStateHistory::Unchanged,
        };
        assert!(
            ConnectorDocumentStorage::validate_aggregate_observation(
                &input,
                &storage,
                observed.clone()
            )
            .is_ok()
        );
        assert!(
            ConnectorDocumentStorage::validate_aggregate_observation(
                &input,
                &input.object_id,
                observed.clone()
            )
            .is_err()
        );
        input.object_id =
            ConnectorTableObjectId::try_new(Bytes::from_static(b"replacement")).unwrap();
        assert!(
            ConnectorDocumentStorage::validate_aggregate_observation(&input, &storage, observed)
                .is_err()
        );
    }
}
