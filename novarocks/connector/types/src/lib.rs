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

//! Neutral, immutable connector vocabulary embedded in physical plans.
//!
//! This crate owns pure read values, predicates, identities, errors, and
//! bounded recipes. Provider services and Arrow runtime values remain outside
//! this boundary.

mod catalog;
mod codec;
mod error;
mod failure_projection;
mod identity;
mod metadata_materialization_copy;
mod mutation;
mod owned_copy;
mod predicate;
mod pure_compile;
mod read;
mod read_facts;
mod read_program;
mod read_public;
mod recipe;
mod scan;
mod schema;
mod source_schema_facts;
mod type_projection;
mod value;
mod write;
mod write_input;
mod write_layout;
mod write_recipe;
mod write_schema;

pub use catalog::{CATALOG_VERSION_BYTES, CatalogHandle, CatalogManagementMode, CatalogVersion};
pub use codec::{
    ConnectorCodecCategory, ConnectorCodecContractError, ConnectorEncodedPayload,
    ConnectorEnvelopeHeader, ConnectorReadRelationPayload,
};
pub use error::{
    ConnectorError, ConnectorErrorKind, ConnectorTableFormatVersionUnsupported,
    ConnectorTableObjectBindingFailure,
};
pub use identity::{
    ConnectorIdentityError, ConnectorInstanceDescriptor, ConnectorInstanceId, ConnectorProviderId,
};
pub use mutation::{
    ConnectorMutationContributionGroupId, ConnectorRowMutationEffect, ConnectorWriteRouteId,
    PositionShardWindow,
};
pub use owned_copy::{WriterOwnedCreationFailure, WriterOwnedResourceFacts};
pub use predicate::{
    Bound, ConnectorExpression, ConnectorFunctionName, Constraint, Domain,
    MAX_CONNECTOR_EXPRESSION_DEPTH, MAX_CONNECTOR_EXPRESSION_NODES, MAX_CONNECTOR_VALUE_BYTES,
    MAX_TUPLE_DOMAIN_COLUMNS, MAX_VALUE_SET_DISCRETE_VALUES, MAX_VALUE_SET_RANGES, Range,
    TupleDomain, ValueSet,
};
pub use read::{ConnectorReadBinding, ConnectorReadRelationKind};
pub use read_facts::{
    ConnectorReadArtifactCoverage, ConnectorReadBucketLayout, ConnectorReadDistribution,
    ConnectorReadInputVersion, ConnectorReadMetadataKind, ConnectorReadMetadataRequest,
    ConnectorReadMetadataVersion, ConnectorReadNullOrdering, ConnectorReadOrderingKey,
    ConnectorReadPartitionCountDomain, ConnectorReadPartitionHash, ConnectorReadProperties,
    ConnectorReadSortDirection, ConnectorReadStaticFacts, MAX_READ_COVERAGE_EVIDENCE_BYTES,
    MAX_READ_INPUT_VERSION_BYTES, MAX_READ_PROPERTY_KEYS,
};
pub use read_program::FrozenConnectorRead;
pub use read_public::{ConnectorReadPublicFacts, TypedReadCreationFailure};
pub use recipe::{
    ConnectorReadRecipeSplitDraft, ConnectorReadRecipeSplitFacts, ConnectorReadRecipeSplitKind,
    ConnectorReadRelationRecipeDraft, ConnectorReadRelationRecipeError, ConnectorRecipeHostAddress,
    MAX_CONNECTOR_RECIPE_ADDRESSES, MAX_CONNECTOR_RECIPE_AFFINITY_BYTES,
    MAX_CONNECTOR_RECIPE_BYTES, MAX_CONNECTOR_RECIPE_PAYLOAD_BYTES,
    MAX_CONNECTOR_RECIPE_SPLIT_WEIGHT, ReadRecipeOwnedError,
};
pub use source_schema_facts::{
    ConnectorReadExecutionSchema, ConnectorSourceFieldFacts, ConnectorSourceInitialDefault,
    ConnectorSourceSchemaFacts, ConnectorSourceSchemaShape, MAX_CONNECTOR_SOURCE_FIELD_PATH_DEPTH,
};
pub use type_projection::{
    connector_type_accepts_arrow, connector_type_accepts_value_type, connector_type_for_arrow,
    connector_type_for_value_type,
};
pub use value::{ConnectorValue, ConnectorValueType, MAX_CONNECTOR_DECIMAL_PRECISION};
pub use write::{ConnectorWriteFieldToken, MAX_CONNECTOR_WRITE_TARGETS, WriteTargetOrdinal};
pub use write_input::{
    ConnectorWriteBinding, ConnectorWriteFieldBinding, ConnectorWriteFieldRef, ConnectorWriteInput,
    ConnectorWriteInputRef, ConnectorWriteInputShape, validate_write_input_projection_observed,
    write_field_matches_execution_type_observed, write_input_projection_identity_observed,
};
pub use write_layout::ConnectorWriteLayoutRecipeDraft;
pub use write_recipe::{ConnectorWriteRecipeDraft, MAX_CONNECTOR_WRITER_HANDLE_BYTES};
pub use write_schema::*;

pub use scan::{
    ConnectorScan, FrozenConnectorScan, MAX_STATIC_SCAN_RETAINED_BYTES, ReadScanOwnedError,
    ScanColumnId, ScanConstructionInput, StaticConnectorScanError, StaticScanAssignment,
    StaticScanDynamicFilter,
};

pub use pure_compile::PureProviderCompileError;

mod catalog_properties;
pub use catalog_properties::*;

mod credential;
pub use credential::*;

mod distribution;
pub use distribution::*;

mod legacy_handle;
pub use legacy_handle::*;

mod static_predicate;
pub use static_predicate::*;

mod static_scalar;
pub use static_scalar::*;

mod provider_binding;
pub use provider_binding::*;

mod semantic_revision;
pub use semantic_revision::*;

mod property;
pub use property::*;

mod publication;
pub use publication::*;

mod source_type;
pub use source_type::*;

mod maintenance_duration;
pub use maintenance_duration::*;

mod maintenance_data_size;
pub use maintenance_data_size::{ConnectorDataSize, DataSizeParseFailure, parse_airlift_data_size};

mod metadata_facts;
pub use metadata_facts::*;

mod write_field_request;
pub use write_field_request::ConnectorWriteFieldRequest;

mod operation_identity;
pub use operation_identity::*;

mod range_scope;
pub use range_scope::ConnectorRangeScope;

mod read_selection;
pub use read_selection::*;

mod source_preparation;
pub use source_preparation::{
    ConnectorChangePartitionTransform, ConnectorChangePartitionValue,
    ConnectorExactPartitionSliceOutcome, ConnectorExactPartitionSliceVolume,
    ConnectorExactSourcePartitionField, ConnectorExactSourcePartitionSlice,
    ConnectorReadChangeWindow, ConnectorReadSourceProjection, ConnectorReadSourceSelection,
};

mod decode;
pub use decode::*;

#[cfg(test)]
mod instance_name_tests;

#[cfg(any(test, novarocks_dev_controls))]
pub mod testkit;

mod catalog_mutation_facts;
pub use catalog_mutation_facts::*;

mod view_metadata_facts;
pub use view_metadata_facts::*;

mod statistics_facts;
pub use statistics_facts::*;

mod data_mutation;
pub use data_mutation::*;

mod cleanup_maintenance;
pub use cleanup_maintenance::ConnectorOrphanCleanupMetrics;

mod document_format;
pub use document_format::ConnectorDocumentFormat;

mod mv_storage_mapping;
pub use mv_storage_mapping::{
    MvCurrentStorageMapping, MvObservedStorageMapping, MvStorageColumnDeclaration,
    MvStorageColumnRequest, MvStoragePushdownClass,
};

mod read_reference_facts;
pub use read_reference_facts::{
    ConnectorReadNamedReference, ConnectorReadReferenceFacts, ConnectorReadReferenceKind,
    ConnectorReadSnapshotLogEntry,
};
