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

pub mod binding;
mod cancellation;
mod catalog_runtime;
mod cleanup_maintenance;
mod codec;
mod context;
mod control;
mod credential_lease;
mod data_mutation;
mod dev_memory_catalog;
mod distributed_rewrite;
pub mod document_storage;
mod execution;
mod io_admission;
mod io_bytes;
mod listing;
mod metadata;
mod metadata_discovery;
mod metadata_maintenance;
mod mutation;
mod mv_storage_mapping;
mod mv_storage_observation;
mod original_result_scope;
mod payload_retention;
mod process_local;
pub mod provider;
mod read;
mod read_session;
mod resources;
mod row_mutation;
mod scoped_begin;
mod staged_create;
mod statistics;
mod view_metadata;
mod write;

pub mod conformance;
pub mod read_stack;
pub mod write_stack;

pub use binding::{
    ConnectorControlReadBinding, ConnectorControlRoleBinding, ConnectorControlWriteBinding,
    ConnectorExecutionReadBinding, ConnectorExecutionRoleBinding, ConnectorExecutionWriteBinding,
    ConnectorMaterializationError, ConnectorMaterializationErrorClass,
    ConnectorMaterializationRetryDisposition, ConnectorPartitionKeyEvaluator,
    ConnectorReadAttemptAccess, ConnectorReadAttemptCapabilities,
    ConnectorReadAttemptCapabilitiesFuture, ConnectorWriteLayoutExecution, MaterializationContext,
    NormalizedCatalogProperties,
};
pub use cancellation::{ConnectorStopOwner, ConnectorStopView};
pub use catalog_runtime::{CatalogRuntime, CatalogRuntimeMaterializer};
pub use cleanup_maintenance::{
    ConnectorCleanupAsyncExecution, ConnectorCleanupAsyncObservation, ConnectorCleanupAsyncOutput,
    ConnectorCleanupAsyncSource, ConnectorCleanupAsyncStart, ConnectorCleanupMaintenance,
    ConnectorCleanupMaintenanceResolver, ConnectorCleanupMaintenanceSession,
    ConnectorOrphanCleanupMetrics,
};
pub use codec::{
    ConnectorDecodeContext, ConnectorPrivateDecoder, ConnectorPrivateEncoder,
    ConnectorReadWireDecoder, ConnectorReadWireEncoder, ConnectorWriteFragmentWireDecoder,
    ConnectorWriteFragmentWireEncoder, ConnectorWriteHandleWireDecoder,
    ConnectorWriteHandleWireEncoder,
};
pub use context::{
    ConnectorAttemptContext, ConnectorDeadline, ConnectorOperationControl,
    ConnectorOperationControlView, ConnectorPlanningContext, ConnectorRequestContext,
    ConnectorRequestInitiation, ConnectorRequestScope, ConnectorScanBinding,
    ConnectorStorageResolver, ResolvedVendedS3Access, StorageAccessRequest, VendedS3SeedMaterial,
};
pub use control::{
    ConnectorControlBinding, ConnectorControlCreation, ConnectorControlFactory,
    ConnectorControlFactoryRequest, ConnectorControlFactoryResolver, ConnectorControlPlanningPin,
    ConnectorControlRegistry, ConnectorControlResolver, ConnectorExecutionDistribution,
    ConnectorScanPlanning, ConnectorSessionDefault, ConnectorSessionDefaultValue,
    ConnectorSessionDefaults,
};
pub use credential_lease::{
    ConnectorVendedCredentialLeaseCollectionPort, ConnectorVendedCredentialLeaseSink,
    ConnectorVendedS3CredentialLeaseRefresher, CredentialLeaseDescriptor, CredentialLeaseId,
    CredentialLeaseProvider, CredentialLeaseSecretEnvelope, CredentialRenewalPath,
    CredentialRoutingContext, CredentialRoutingHeader, CredentialTableIdentity,
    MAX_CREDENTIAL_IDENTIFIER_BYTES, MAX_CREDENTIAL_LEASE_ID_BYTES, MAX_CREDENTIAL_LEASE_PREFIXES,
    MAX_CREDENTIAL_LEASE_SECRET_ENVELOPE_BYTES, MAX_CREDENTIAL_LEASE_SECRET_SCALAR_BYTES,
    MAX_CREDENTIAL_LEASES_PER_QUERY, MAX_CREDENTIAL_NAMESPACE_LEVELS,
    MAX_CREDENTIAL_ROUTING_HEADER_BYTES, MAX_CREDENTIAL_ROUTING_HEADERS,
    MAX_CREDENTIALS_ENDPOINT_BYTES, VendedS3CredentialLeaseContribution,
    VendedS3CredentialLeaseEntry, VendedS3CredentialLeaseRefresh,
    VendedS3CredentialRefreshCallPolicy, VendedS3CredentialRefreshDispatch,
    VendedS3CredentialRefreshDispatchGuard, VendedS3InProcessAcquisition,
    VendedS3InProcessAcquisitionIdentity,
};
pub use data_mutation::{
    CONNECTOR_DATA_MUTATION_CONTRACT_VERSION, CONNECTOR_DATA_MUTATION_DURABLE_WIRE_VERSION,
    ConnectorAddFilesFormat, ConnectorAddFilesRecursion, ConnectorDataMutation,
    ConnectorDataMutationExecuteRequest, ConnectorDataMutationOperation, ConnectorDataMutationPlan,
    ConnectorDataMutationPlanSummary, ConnectorDataMutationPlanningRequest,
    ConnectorDataMutationReceipt, ConnectorDataMutationReconcileRequest,
    ConnectorDataMutationResolver, ConnectorDataMutationSession, ConnectorDeleteCondition,
    DELETE_KIND, MAX_CONNECTOR_DATA_MUTATION_PROVIDER_PAYLOAD_BYTES,
    MAX_CONNECTOR_DATA_MUTATION_TARGET_REF_BYTES, REGISTER_EXISTING_FILES_KIND, TRUNCATE_KIND,
};
pub use dev_memory_catalog::{
    DevMemoryCatalogDefinition, DevMemoryCatalogDefinitionError,
    canonical_dev_memory_catalog_properties,
};
pub use distributed_rewrite::{
    CONNECTOR_DISTRIBUTED_REWRITE_CONTRACT_VERSION, ConnectorDistributedRewrite,
    ConnectorDistributedRewriteCohortPlan, ConnectorDistributedRewriteOperation,
    ConnectorDistributedRewritePlan, ConnectorDistributedRewritePlanSummary,
    ConnectorDistributedRewritePlanningRequest, ConnectorDistributedRewriteReceipt,
    ConnectorDistributedRewriteReceiptSummary, ConnectorDistributedRewriteResolver,
    ConnectorDistributedRewriteShape, ConnectorRewriteCohortRead, ConnectorRewritePlanSource,
    ConnectorRewritePrepared, ConnectorRewriteSelection, ConnectorRewriteSourceRequest,
    ConnectorRewriteWriteBeginSource, MAX_CONNECTOR_DISTRIBUTED_REWRITE_PROVIDER_PAYLOAD_BYTES,
    REWRITE_DATA_FILES_KIND, RewriteCpuInput, RewriteCpuPort, RewritePlanCpuSource,
    SharedConnectorDistributedRewrite,
};
pub use document_storage::*;
pub use execution::{ConnectorPrepareSplitRequest, MAX_CONNECTOR_PREPARED_SCAN_UNITS_PER_SPLIT};
pub use io_admission::{
    ConnectorIoAdmissionPort, ConnectorIoCleanupFuture, ConnectorIoPermit,
    ConnectorIoProgressSource, ConnectorIoRequest, ConnectorIoRequestSource,
    ConnectorIoStreamCustody, ConnectorIoWeakPhase, ConnectorMetadataBacking,
    ConnectorOwnedMetadata, ConnectorOwnedMetadataInventory, HdfsServiceOrigin,
    NetworkServiceOrigin, SelectedThriftServiceOrigin, SharedDependency, ThriftServiceOrigin,
};
pub use io_bytes::{ConnectorIoBytes, ConnectorIoBytesRecorder};
pub use listing::{ConnectorListingCollector, ConnectorListingPageSize};
pub use metadata::{
    ConnectorDerivedView, ConnectorListNamespacesRequest, ConnectorListTablesRequest,
    ConnectorMetadata, ConnectorMvSourceWindow, ConnectorNamespaceRequest,
    ConnectorReadNamedReference, ConnectorReadReferenceFacts, ConnectorReadReferenceFactsRequest,
    ConnectorReadReferenceKind, ConnectorReadSnapshotLogEntry, ConnectorTableJobAdmissionRequest,
    ConnectorTableJobKind, ConnectorTableMetadata, ConnectorTableMetadataHeader,
    ConnectorTableObjectBinding, ConnectorTableObjectCaptureRequest,
    ConnectorTableObjectRebindRequest, ConnectorTableObjectSnapshotFuture,
    ConnectorTablePreparation, ConnectorTablePreparationFuture, ConnectorTableRequest,
    ConnectorTableResolution,
};
pub use metadata_discovery::{
    DiscoveredColumn, DiscoveredRelation, DiscoveryAllocation, DiscoveryColumnProjection,
    DiscoveryProjection, DiscoveryRelationKind, DiscoveryViewDomainUnavailable,
};
pub use metadata_maintenance::{
    CONNECTOR_METADATA_MAINTENANCE_CONTRACT_VERSION, ConnectorExpireSnapshotsExecute,
    ConnectorManifestRewriteMetrics, ConnectorMaxCompactableDataFiles,
    ConnectorMaxCompactableDataFilesExecution, ConnectorMaxCompactableDataFilesRequest,
    ConnectorMaxCompactableDataFilesSource, ConnectorMetadataCleanupResponsibility,
    ConnectorMetadataMaintenance, ConnectorMetadataMaintenanceExecuteRequest,
    ConnectorMetadataMaintenanceExecution, ConnectorMetadataMaintenanceExecutionSource,
    ConnectorMetadataMaintenanceFuture, ConnectorMetadataMaintenanceIoGeometry,
    ConnectorMetadataMaintenanceIoProfile, ConnectorMetadataMaintenanceOperation,
    ConnectorMetadataMaintenanceOutcome, ConnectorMetadataMaintenancePlan,
    ConnectorMetadataMaintenancePlanSummary, ConnectorMetadataMaintenancePlanningRequest,
    ConnectorMetadataMaintenanceReceipt, ConnectorMetadataMaintenanceReceiptSummary,
    ConnectorMetadataMaintenanceResolver, ConnectorMetadataMaintenanceSession,
    EXPIRE_TABLE_VERSIONS_KIND, MAX_CONNECTOR_METADATA_MAINTENANCE_MARKER_BYTES,
    MAX_CONNECTOR_METADATA_MAINTENANCE_PROVIDER_PAYLOAD_BYTES, REWRITE_METADATA_LAYOUT_KIND,
};
pub use mutation::{
    ConnectorCatalogMutation, ConnectorCatalogMutationNeededCommitted,
    ConnectorCatalogMutationObservation, ConnectorCatalogMutationOperation,
    ConnectorCatalogMutationReceipt, ConnectorCatalogMutationReceiving,
    ConnectorCatalogMutationReconcileRequest, ConnectorCatalogMutationRequest,
    ConnectorCatalogMutationResolver, ConnectorCatalogMutationSession,
    ConnectorDropTableDataDisposition, ConnectorManagedDropFence,
    ConnectorMaterializedViewMutation, ConnectorMutationFailure, ConnectorMutationFailureKind,
    ConnectorRefAction, ConnectorRefreshPublicationGuard, ExternalMutationEffect,
    ExternalMutationEvidence, ExternalMutationFinalization, ExternalMutationOutcome,
};
pub use mv_storage_mapping::*;
pub use mv_storage_observation::{
    MAX_MV_OBSERVATION_FIELDS, MAX_MV_OBSERVATION_PARTITION_FIELDS, MAX_MV_OBSERVATION_REFS,
    MAX_MV_OBSERVATION_SNAPSHOTS, MvCreatedTargetObservation, MvExactPartitionField,
    MvExactPartitionTransform, MvMaintenanceMetadataObservation, MvObservedField,
    MvObservedMaintenancePolicy, MvObservedPartitionField, MvObservedPartitionSpec,
    MvObservedPartitionTransform, MvObservedRefreshMarker, MvObservedSnapshot,
    MvObservedSourceField, MvRefreshBaseObservation, MvRefreshTargetObservation,
    MvSchemaValidationObservation, MvSourceBindingFact, MvSourceBindingObservation,
    MvSourceEndpointVisibility, MvSourceFieldBinding, MvSourceFieldCoordinate, MvSourceFieldKind,
    MvSourceFieldPath, MvSourceFormatVersion, MvSourceObjectKind, MvSourcePathBinding,
    MvSourceSchemaObservation, MvStorageObservationPort, UnavailableMvStorageObservationPort,
};
pub use original_result_scope::{
    ConnectorOriginalResultScope, ConnectorOriginalResultScopeCheck, OriginalResultCheckClass,
    OriginalResultCheckError,
};
pub use payload_retention::{
    ConnectorPayloadByteBudget, ConnectorPayloadRetentionGuard, ConnectorRetainedPayload,
};
pub use provider::{
    CatalogActivityEvents, CatalogActivityPhase, CatalogActivityReader, CatalogActivitySnapshot,
    CatalogActivitySource, CatalogGenerationActivity, CatalogPhaseActivity, CatalogScopeIdentity,
    ProviderCatalogControlFactory, ProviderControlRoleFactory, ProviderExecutionRoleFactory,
};
pub use provider::{
    ProviderControlRoleFactory as ConnectorControlRoleBindingFactory,
    ProviderExecutionRoleFactory as ConnectorExecutionRoleBindingFactory,
};
pub use read::{
    ConnectorBatchBudget, ConnectorBeginScanRequest, ConnectorChangePartition,
    ConnectorChangePartitionField, ConnectorChangePartitionTransform,
    ConnectorChangePartitionValue, ConnectorChangeWindowExactPartitionImpact,
    ConnectorChangeWindowFacts, ConnectorChangeWindowNegativeWeight,
    ConnectorChangeWindowNetZeroBasis, ConnectorChangeWindowNotIncrementalReason,
    ConnectorChangeWindowPartitionImpact, ConnectorChangeWindowPartitionImpactBuilder,
    ConnectorChangeWindowVolume, ConnectorReadPurpose, ConnectorScan,
    ConnectorSplitPlanningMetrics, ConnectorSplitPlanningRequest, ConnectorSplitPlanningResult,
};
pub use read_session::{
    ConnectorReadSession, ConnectorReadSessionFinalizationContext, ConnectorReadSessionOutcome,
    SharedConnectorReadSession,
};
pub use read_stack::{ENGINE_OUTPUT_POLICY, ScanOutputPolicy};
pub use resources::{
    ConnectorExecutionResources, ConnectorOutputMemoryToken, ConnectorReservationBackend,
    ConnectorResourceCheckpoint, ConnectorResourceClass, ConnectorResourceLedger,
    ConnectorResourceReservation, SharedSourceHold,
};
pub use row_mutation::{
    CONNECTOR_ROW_MUTATION_CONTRACT_VERSION, ConnectorMutationEffectField,
    ConnectorMutationMatchContract, ConnectorMutationRouteInput, ConnectorMutationSourceField,
    ConnectorMutationTargetField, ConnectorRowMutationCurrent, ConnectorRowMutationEffect,
    ConnectorRowMutationIntent, ConnectorRowMutationPreparation,
    ConnectorRowMutationPreparationIdentity, ConnectorRowMutationPreparationOutcome,
    ConnectorRowMutationPreparationRequest, ConnectorRowMutationStrategy, ConnectorWriteRouteId,
};
pub use scoped_begin::ConnectorScopedBeginCause;
pub use staged_create::{
    CONNECTOR_STAGED_CREATE_CONTRACT_VERSION, ConnectorPreparedCreateDocumentTarget,
    ConnectorPreparedCreateFieldBinding, ConnectorStagedCreate, ConnectorStagedCreateAbortOutcome,
    ConnectorStagedCreateAbortRequest, ConnectorStagedCreateMode,
    ConnectorStagedCreateNeededCommitted, ConnectorStagedCreateOperationId,
    ConnectorStagedCreatePrepareOutcome, ConnectorStagedCreatePrepareRequest,
    ConnectorStagedCreatePublication, ConnectorStagedCreatePublicationAdjudicationOutcome,
    ConnectorStagedCreatePublicationAdjudicationRequest,
    ConnectorStagedCreatePublicationObservation, ConnectorStagedCreatePublicationPayload,
    ConnectorStagedCreatePublicationReceiving, ConnectorStagedCreatePublicationRecorder,
    ConnectorStagedCreatePublicationSource, ConnectorStagedCreatePublishOutcome,
    ConnectorStagedCreatePublishRequest, ConnectorStagedCreateReceipt,
    ConnectorStagedCreateReceiptPhase, ConnectorStagedCreateSession, ConnectorStagedCtasProperties,
    ConnectorStagedMvStorageProperties, ConnectorStagedTableHandle,
    ConnectorStagedWritePlanningBinding, ConnectorStagedWritePlanningRequest,
    ConnectorStagedWriteProof,
};
pub use statistics::{
    AsyncStatisticsCollectionSession, AsyncStatisticsCollectionStart, ConnectorStatistics,
    ConnectorStatisticsResolver, ConnectorStatisticsSession, StatisticsArtifactDraft,
    StatisticsArtifactIdentity, StatisticsArtifactParts, StatisticsArtifactsCpuSource,
    StatisticsBindingCpuSource, StatisticsCollection, StatisticsCollectionSession,
    StatisticsCollectionStart, StatisticsCollectionStartRequest, StatisticsCpuInput,
    StatisticsCpuPort, StatisticsEvidenceCpuSource, StatisticsPublicationClose,
    StatisticsPublicationReady, StatisticsReadCpuSource, StatisticsReadRequest, StatisticsReader,
    StatisticsRequiredAggregation, StatisticsSchemaCpuSource, StatisticsSessionFuture,
    StatisticsSummaryReadOriginal, StatisticsSummaryReadResult,
};
pub use view_metadata::{
    ConnectorListViewsRequest, ConnectorMvInventoryTablePageRequest,
    ConnectorMvStorageReferenceRequest, ConnectorMvViewVersionChange, ConnectorViewMetadata,
    ConnectorViewPageRequest, ConnectorViewPreparation, ConnectorViewPreparationFuture,
    ConnectorViewRequest,
};
pub use write::{
    ConnectorCommittedPartitionField, ConnectorCommittedPartitioning,
    ConnectorManagedPartitionField, ConnectorManagedPartitionSpecObservation,
    ConnectorManagedPartitionSpecPreview, ConnectorManagedPartitionSpecPreviewRequest,
    ConnectorManagedPartitionSpecReplacement, ConnectorManagedPartitionSpecReplacementId,
    ConnectorManagedPartitionSpecReplacementTarget, ConnectorManagedPartitionTransform,
    ConnectorManagedPublicationEmptyInputDisposition, ConnectorManagedPublicationTechnique,
    ConnectorPreReadyWritePlanningProof, ConnectorPreReadyWritePlanningRequest, ConnectorWrite,
    ConnectorWriteAbortOutcome, ConnectorWriteActivationIntent, ConnectorWriteActivationRequest,
    ConnectorWriteActivationSource, ConnectorWriteAdmissionPurpose, ConnectorWriteBaseVersion,
    ConnectorWriteCohortId, ConnectorWriteControl, ConnectorWriteInputRequest,
    ConnectorWriteIntent, ConnectorWritePreparation, ConnectorWritePreparationOutcome,
    ConnectorWritePreparationRequest, ConnectorWriteReceipt, ConnectorWriteTargetRef,
    MAX_CONNECTOR_MANAGED_PARTITION_FIELD_TEXT_BYTES, MAX_CONNECTOR_MANAGED_PARTITION_SPEC_FIELDS,
    MAX_CONNECTOR_WRITE_RECEIPT_BYTES,
};

pub use process_local::ConnectorProcessLocalPayload;

mod provider_metadata_cpu;
pub use provider_metadata_cpu::*;

#[cfg(test)]
use novarocks_connector_types::{
    CatalogCredentialBinding, CatalogCredentialMode, CatalogCredentialPurpose, CatalogVersion,
    ConnectorTableDefinitionFacts, ConnectorTableObjectSelector, ConnectorTablePlanningFacts,
    CredentialConsumerRole, DdlPropertyType, IcebergSourcePrimitive, IcebergSourceType,
    IcebergSourceTypeNode,
};
use novarocks_connector_types::{
    CatalogHandle, CatalogProperties, ConnectorCleanupOperationId, ConnectorCodecError,
    ConnectorControlRuntimeId, ConnectorError, ConnectorErrorKind, ConnectorExactSemanticRevision,
    ConnectorInstanceDescriptor, ConnectorInstanceId, ConnectorMaintenanceDuration,
    ConnectorMaintenanceRetention, ConnectorMutationOperationId, ConnectorNamespaceIdentity,
    ConnectorPinnedFileSet, ConnectorPredicateDisposition, ConnectorProviderBinding,
    ConnectorProviderBindingKey, ConnectorProviderId, ConnectorReadSelector, ConnectorScanHandle,
    ConnectorSplit, ConnectorStaticPredicate, ConnectorTableHandle, ConnectorTableIdentity,
    ConnectorTableObjectBindingFailure, ConnectorTableObjectId, ConnectorWriteFieldBinding,
    ConnectorWriteFieldRequest, ConnectorWriteFieldToken, ConnectorWriteInputShape,
    ConnectorWriteOperationId, DdlPropertyChange, DdlPropertyDeclaration, DdlPropertyValue,
    LakePublicationDisposition, LakePublicationFamily, LakePublicationId,
    MAX_CONNECTOR_HANDLE_PAYLOAD_BYTES, MAX_CONNECTOR_TOTAL_PAYLOAD_BYTES,
    MAX_STORAGE_CREDENTIAL_SCOPE_PREFIX_BYTES, ProviderBindingEpoch, ProviderSourceType,
    StorageAccessDomainId, StorageCredentialScopePrefix, VendedS3SeedGrantId,
};
use novarocks_connector_types::{
    ConnectorColumnDefinition, ConnectorCommittedVersion, ConnectorCurrentView,
    ConnectorObjectKind, ConnectorPartitionTransform, ConnectorStorageTableIdentifier,
    ConnectorViewColumn, ConnectorViewDefinition, ConnectorViewIdentity, CreatePolicy,
    MAX_EXTERNAL_MUTATION_EVIDENCE_BYTES, StatisticsDataVersion,
};
#[cfg(test)]
use novarocks_connector_types::{ConnectorViewDialect, StatisticsScanColumn};
