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

//! Generation-local Iceberg implementation of the connector data-mutation contract.
//!
//! Planning, commit send, and reconciliation use only the exact connector
//! runtime supplied by the control factory. No catalog-name registry or
//! process-global async runtime participates in this path.

use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex};

use crate::iceberg::{NamespaceIdent, TableIdent};
use bytes::Bytes;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

#[cfg(test)]
use novarocks_connector_api::connector::ExternalMutationEffect;
use novarocks_connector_api::connector::{
    ConnectorDataMutation, ConnectorDataMutationExecuteRequest, ConnectorDataMutationPlan,
    ConnectorDataMutationPlanningRequest, ConnectorDataMutationReconcileRequest,
    ConnectorMutationFailure, ConnectorMutationFailureKind, ConnectorOperationControl,
    ConnectorProcessLocalPayload, ConnectorRequestContext, ExternalMutationEvidence,
    ExternalMutationFinalization, ExternalMutationOutcome,
};
use novarocks_connector_types::{
    CONNECTOR_DATA_MUTATION_CONTRACT_VERSION, ConnectorAddFilesFormat, ConnectorAddFilesRecursion,
    ConnectorDataMutationOperation, ConnectorDataMutationPlanFacts,
    ConnectorDataMutationPlanSummary, ConnectorDataMutationReceipt, ConnectorDeleteCondition,
    DELETE_KIND,
};
use novarocks_connector_types::{
    CatalogConnectorBinding, ConnectorError, ConnectorErrorKind, LocalConnectorBindingKey,
};

use super::add_files::procedure_error;
use crate::catalog::CatalogTableName;
use crate::catalog::admission::{CatalogAdmissionRequest, CatalogOperation, connector_unsupported};
use crate::commit::attempt::RetryPolicy;
use crate::commit::attempt::observation::PublicationJournal;
use crate::commit::commit_failure::{CommitFailureKind, original_commit_failure};
use crate::commit::delete_condition::IcebergDeleteConditionFact;
use crate::commit::model::{CommitOperation, OperationToken, StartSnapshot};
use crate::iceberg::spec::TableMetadata;
use crate::metadata::{IcebergMetadata, IcebergTablePayload};
use crate::metadata_context::IcebergMetadataContext;
use novarocks_failure_types::{FailureClass, FailureProjection, connector_reason};

mod publication;

const PLAN_PAYLOAD_VERSION: u16 = 2;
const DELETE_PLAN_PAYLOAD_VERSION: u16 = 1;
const MARKER_VALUE_VERSION: u16 = 1;
const PLAN_DIGEST_DOMAIN: &[u8] = b"novarocks.connector-data-mutation.plan.v1\0";
const MARKER_PROPERTY: &str = "novarocks.connector.data-mutation.v1";
const IDENTITY_DIGEST_DOMAIN: &[u8] = b"novarocks.iceberg.data-mutation.identity.v1\0";
const TRUNCATE_STATE_DIGEST_DOMAIN: &[u8] = b"novarocks.iceberg.data-mutation.truncate-state.v1\0";
const DELETE_STATE_DIGEST_DOMAIN: &[u8] = b"novarocks.iceberg.data-mutation.delete-state.v1\0";
const METADATA_VERSION_DIGEST_DOMAIN: &[u8] =
    b"novarocks.iceberg.data-mutation.metadata-version.v1\0";

#[derive(Clone, Debug, Serialize)]
struct IcebergDataMutationPlanPayloadV2 {
    version: u16,
    namespace: String,
    table: String,
    table_uuid: String,
    target_ref: String,
    base_snapshot_id: Option<i64>,
    base_sequence_number: Option<i64>,
    schema_id: i32,
    default_spec_id: i32,
    metadata_version_digest_hex: String,
}

#[derive(Clone, Debug, Serialize)]
struct IcebergDeletePlanPayloadV1 {
    version: u16,
    namespace: String,
    table: String,
    table_uuid: String,
    base_snapshot_id: Option<i64>,
    base_sequence_number: Option<i64>,
    metadata_identity: String,
    condition: FrozenDeleteCondition,
}

#[derive(Clone, Debug, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum FrozenDeleteCondition {
    AllRows,
    SealedPredicate {
        digest: [u8; 32],
        partition_proof_digest: [u8; 32],
    },
}

impl IcebergDeletePlanPayloadV1 {
    fn validate_fact(&self, fact: &IcebergDeleteConditionFact) -> Result<(), ConnectorError> {
        if self.table_uuid != fact.table_uuid.to_string()
            || self.base_snapshot_id != Some(fact.snapshot_id)
            || self.metadata_identity != fact.metadata_identity
        {
            return Err(invalid(
                "Iceberg DELETE proof differs from the original target observation",
            ));
        }
        Ok(())
    }
}

fn delete_fact<'a>(
    payload: &'a ConnectorProcessLocalPayload,
    key: &LocalConnectorBindingKey,
) -> Result<&'a Arc<IcebergDeleteConditionFact>, ConnectorError> {
    payload.validate_owner(key)?;
    payload.value::<IcebergDeleteConditionFact>(key.catalog_name.as_str())
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct IcebergDataMutationMarkerV1 {
    version: u16,
    identity_digest_hex: String,
    incarnation_hex: String,
    operation_id_hex: String,
    operation_kind: String,
    request_digest_hex: String,
    plan_digest_hex: String,
    state_digest_hex: String,
    target_ref: String,
    base_snapshot_id: Option<i64>,
    file_count: u32,
    row_count: u64,
    total_bytes: u64,
}

#[derive(Clone, Debug, Serialize)]
struct RegistrationPlanPayload {
    version: u16,
    namespace: String,
    table: String,
    table_uuid: String,
    format: &'static str,
    recursive_directory: &'static str,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum TruncateMode {
    Main,
    WholeBranch,
}

enum PlannedIcebergMutation {
    RegisterExistingFiles {
        payload: RegistrationPlanPayload,
        location: Arc<str>,
        recursion: ConnectorAddFilesRecursion,
    },
    Truncate {
        mode: TruncateMode,
        payload: IcebergDataMutationPlanPayloadV2,
        source_metadata: Arc<TableMetadata>,
    },
    Delete {
        payload: Box<IcebergDeletePlanPayloadV1>,
        condition: Option<Arc<IcebergDeleteConditionFact>>,
        table_location: String,
        policy: RetryPolicy,
    },
}

impl PlannedIcebergMutation {
    fn plan_digest(
        &self,
        request: [u8; 32],
        state: [u8; 32],
        summary: ConnectorDataMutationPlanSummary,
    ) -> Result<[u8; 32], ConnectorError> {
        // Keep the established canonical field order in the snapshot marker's identity.
        let input = match self {
            Self::RegisterExistingFiles { payload, .. } => {
                canonical_json(payload, "Iceberg registration plan")
            }
            Self::Truncate { payload, .. } => canonical_json(payload, "Iceberg truncate plan"),
            Self::Delete { payload, .. } => canonical_json(payload, "Iceberg DELETE plan"),
        }?;
        let mut hasher = Sha256::new();
        hasher.update(PLAN_DIGEST_DOMAIN);
        hasher.update(CONNECTOR_DATA_MUTATION_CONTRACT_VERSION.to_be_bytes());
        hasher.update(request);
        hasher.update(state);
        hasher.update(summary.file_count().to_be_bytes());
        hasher.update(summary.row_count().to_be_bytes());
        hasher.update(summary.total_bytes().to_be_bytes());
        digest_bytes(&mut hasher, &input);
        Ok(hasher.finalize().into())
    }

    fn is_main_truncate(&self) -> bool {
        matches!(
            self,
            Self::Truncate {
                mode: TruncateMode::Main,
                ..
            }
        )
    }

    fn truncate_parts(&self) -> Option<(&IcebergDataMutationPlanPayloadV2, &TableMetadata)> {
        match self {
            Self::Truncate {
                payload,
                source_metadata,
                ..
            } => Some((payload, source_metadata)),
            Self::RegisterExistingFiles { .. } | Self::Delete { .. } => None,
        }
    }

    fn recovery_source(&self) -> Option<MutationRecoverySource> {
        match self {
            Self::Truncate { payload, .. } => Some(payload.into()),
            Self::Delete { payload, .. } => Some(MutationRecoverySource {
                target: DataFinalizationFacts {
                    namespace: payload.namespace.clone(),
                    table: payload.table.clone(),
                    table_uuid: payload.table_uuid.clone(),
                },
                target_ref: "main".into(),
                base_snapshot_id: payload.base_snapshot_id,
            }),
            Self::RegisterExistingFiles { .. } => None,
        }
    }

    fn main_update_operation(&self) -> Option<CommitOperation> {
        match self {
            Self::Delete { .. } => Some(CommitOperation::Delete),
            Self::Truncate {
                mode: TruncateMode::Main,
                ..
            } => Some(CommitOperation::Truncate),
            _ => None,
        }
    }
}

fn missing_registration_argument(name: &str) -> ConnectorError {
    procedure_error(
        ConnectorErrorKind::InvalidRequest,
        FailureClass::Data,
        connector_reason::PROCEDURE_ARGUMENT_INVALID,
        format!("Required procedure argument '{name}' is missing"),
    )
}

fn validate_registration_target(
    namespace: &str,
    table: &str,
    version: crate::iceberg::spec::FormatVersion,
    format: ConnectorAddFilesFormat,
) -> Result<(), ConnectorError> {
    if version > crate::iceberg::spec::FormatVersion::V2 {
        let namespace = namespace.replace('"', "\"\"");
        let table = table.replace('"', "\"\"");
        return Err(ConnectorError::new(
            ConnectorErrorKind::Unsupported,
            format!(
                "ADD_FILES is not supported for Iceberg table format version > 2. Table \"{namespace}\".\"{table}\" format version is {}.",
                version as u8,
            ),
        ).with_public_failure_detail());
    }
    if format != ConnectorAddFilesFormat::Parquet {
        return Err(ConnectorError::new(
            ConnectorErrorKind::Unsupported,
            "NovaRocks ADD FILES only reads Parquet data files",
        )
        .with_public_failure_detail());
    }
    Ok(())
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct DataFinalizationFacts {
    namespace: String,
    table: String,
    table_uuid: String,
}
#[derive(Clone, Debug, Eq, PartialEq)]
struct DataPublication {
    receipt: ConnectorDataMutationReceipt,
    finalization: DataFinalizationFacts,
}

#[derive(Clone)]
struct MutationRecoverySource {
    target: DataFinalizationFacts,
    target_ref: String,
    base_snapshot_id: Option<i64>,
}

impl From<&IcebergDataMutationPlanPayloadV2> for MutationRecoverySource {
    fn from(plan: &IcebergDataMutationPlanPayloadV2) -> Self {
        Self {
            target: DataFinalizationFacts {
                namespace: plan.namespace.clone(),
                table: plan.table.clone(),
                table_uuid: plan.table_uuid.clone(),
            },
            target_ref: plan.target_ref.clone(),
            base_snapshot_id: plan.base_snapshot_id,
        }
    }
}

impl MutationRecoverySource {
    fn registration(plan: &RegistrationPlanPayload, start: Option<StartSnapshot>) -> Self {
        Self {
            target: DataFinalizationFacts {
                namespace: plan.namespace.clone(),
                table: plan.table.clone(),
                table_uuid: plan.table_uuid.clone(),
            },
            target_ref: "main".into(),
            base_snapshot_id: start.map(|s| s.snapshot_id),
        }
    }
}

#[derive(Clone)]
struct MutationRecoveryTemplate {
    descriptor: CatalogConnectorBinding,
    key: LocalConnectorBindingKey,
    plan: ConnectorDataMutationPlanFacts,
    source: MutationRecoverySource,
    summary: ConnectorDataMutationPlanSummary,
}

impl MutationRecoveryTemplate {
    fn new(
        descriptor: CatalogConnectorBinding,
        key: LocalConnectorBindingKey,
        plan: ConnectorDataMutationPlanFacts,
        source: MutationRecoverySource,
    ) -> Self {
        let summary = plan.summary();
        Self {
            descriptor,
            key,
            plan,
            source,
            summary,
        }
    }

    fn marker(&self) -> IcebergDataMutationMarkerV1 {
        IcebergDataMutationMarkerV1 {
            version: MARKER_VALUE_VERSION,
            identity_digest_hex: hex_encode(identity_digest(
                &self.descriptor,
                &self.key,
                &self.plan,
            )),
            incarnation_hex: hex_encode(self.key.incarnation.to_bytes()),
            operation_id_hex: hex_encode(self.plan.operation_id().to_bytes()),
            operation_kind: self.plan.operation_kind().to_string(),
            request_digest_hex: hex_encode(self.plan.request_digest()),
            plan_digest_hex: hex_encode(self.plan.plan_digest()),
            state_digest_hex: hex_encode(self.plan.state_digest()),
            target_ref: self.source.target_ref.clone(),
            base_snapshot_id: self.source.base_snapshot_id,
            file_count: self.summary.file_count(),
            row_count: self.summary.row_count(),
            total_bytes: self.summary.total_bytes(),
        }
    }

    fn finalization(&self) -> DataFinalizationFacts {
        self.source.target.clone()
    }

    fn receipt(&self) -> Result<ConnectorDataMutationReceipt, ConnectorError> {
        ConnectorDataMutationReceipt::try_new(
            self.descriptor.clone(),
            self.key.incarnation,
            self.plan.operation_id(),
            self.plan.operation_kind(),
            self.plan.request_digest(),
            self.plan.plan_digest(),
            self.plan.state_digest(),
            self.summary,
        )
    }

    fn publication_receipt(&self) -> Result<DataPublication, ConnectorError> {
        Ok(DataPublication {
            receipt: self.receipt()?,
            finalization: self.finalization(),
        })
    }

    fn evidence(&self) -> Result<ExternalMutationEvidence, ConnectorError> {
        ExternalMutationEvidence::try_new(
            CONNECTOR_DATA_MUTATION_CONTRACT_VERSION,
            self.descriptor.clone(),
            self.key.incarnation,
            self.plan.operation_id(),
            self.plan.operation_kind(),
            Bytes::new(),
        )
    }
}

struct RegisteredIcebergDataMutationBackend {
    connector: Arc<IcebergMetadata>,
    runtime: Arc<IcebergMetadataContext>,
}

impl RegisteredIcebergDataMutationBackend {
    fn new(connector: Arc<IcebergMetadata>) -> Self {
        Self {
            runtime: Arc::clone(connector.runtime()),
            connector,
        }
    }

    fn reload_table(
        &self,
        namespace: &str,
        table: &str,
        request_context: &ConnectorRequestContext,
    ) -> Result<crate::iceberg::table::Table, ConnectorError> {
        self.runtime
            .control_state()
            .invalidate_table_cache(namespace, table);
        self.runtime
            .load_table_classified_for_request(namespace, table, request_context)
            .map(|loaded| loaded.into_table())
            .map_err(|(kind, message)| ConnectorError::new(kind, message))
    }

    fn admit(&self, request: &ConnectorDataMutationPlanningRequest) -> Result<(), ConnectorError> {
        let target = self.connector.table_payload(request.operation().table())?;
        if target.metadata_table_type.is_some() {
            return Err(invalid(
                "Iceberg data mutation requires a base table handle",
            ));
        }
        let operation = match request.operation() {
            ConnectorDataMutationOperation::DeleteByCondition { .. } => CatalogOperation::Delete,
            ConnectorDataMutationOperation::TruncateMain { .. }
            | ConnectorDataMutationOperation::Truncate { .. } => CatalogOperation::Truncate,
            ConnectorDataMutationOperation::RegisterExistingFiles { .. } => {
                CatalogOperation::RegisterFiles
            }
        };
        self.runtime
            .novarocks_catalog()
            .admit(&CatalogAdmissionRequest::new(
                operation,
                CatalogTableName::new(target.namespace, target.table),
            ))
            .map_err(connector_unsupported)?;
        if let ConnectorDataMutationOperation::RegisterExistingFiles {
            location, format, ..
        } = request.operation()
        {
            if !self
                .runtime
                .control_state()
                .configuration()
                .add_files_enabled
            {
                return Err(procedure_error(
                    ConnectorErrorKind::PermissionDenied,
                    FailureClass::Data,
                    connector_reason::ADD_FILES_DISABLED,
                    "add_files procedure is disabled",
                ));
            }
            if location.is_none() {
                return Err(missing_registration_argument("location"));
            }
            if format.is_none() {
                return Err(missing_registration_argument("format"));
            }
        }
        Ok(())
    }

    fn plan(
        &self,
        request: &ConnectorDataMutationPlanningRequest,
    ) -> Result<
        (
            PlannedIcebergMutation,
            [u8; 32],
            ConnectorDataMutationPlanSummary,
        ),
        ConnectorError,
    > {
        let table_payload = self.connector.table_payload(request.operation().table())?;
        if table_payload.metadata_table_type.is_some() {
            return Err(invalid(
                "Iceberg data mutation requires a base table handle",
            ));
        }
        if let ConnectorDataMutationOperation::DeleteByCondition { condition, .. } =
            request.operation()
        {
            return plan_delete(table_payload, *condition, request);
        }
        let namespace = table_payload.namespace;
        let table_name = table_payload.table;
        let table = self.reload_table(&namespace, &table_name, &request.context)?;
        let metadata = table.metadata();
        let table_uuid = metadata.uuid().to_string();
        let schema_id = metadata.current_schema_id();
        let default_spec_id = metadata.default_partition_spec_id();
        let metadata_version_digest = metadata_version_digest(table.metadata_location());

        match request.operation() {
            ConnectorDataMutationOperation::RegisterExistingFiles {
                location,
                format,
                recursion,
                ..
            } => {
                let location = location
                    .as_ref()
                    .ok_or_else(|| missing_registration_argument("location"))?;
                let format = format.ok_or_else(|| missing_registration_argument("format"))?;
                validate_registration_target(
                    &namespace,
                    &table_name,
                    metadata.format_version(),
                    format,
                )?;
                let payload = RegistrationPlanPayload {
                    version: 1,
                    namespace,
                    table: table_name,
                    table_uuid,
                    format: "PARQUET",
                    recursive_directory: match recursion {
                        ConnectorAddFilesRecursion::Include => "TRUE",
                        ConnectorAddFilesRecursion::Skip => "FALSE",
                        ConnectorAddFilesRecursion::Fail => "FAIL",
                    },
                };
                let mut state = Sha256::new();
                state.update(b"novarocks.iceberg.data-mutation.registration-state.v1\0");
                digest_bytes(&mut state, metadata.uuid().as_bytes());
                Ok((
                    PlannedIcebergMutation::RegisterExistingFiles {
                        payload,
                        location: Arc::clone(location),
                        recursion: *recursion,
                    },
                    state.finalize().into(),
                    ConnectorDataMutationPlanSummary::default(),
                ))
            }
            mutation => {
                let (mode, target_ref) = match mutation {
                    ConnectorDataMutationOperation::TruncateMain { .. } => {
                        (TruncateMode::Main, "main")
                    }
                    ConnectorDataMutationOperation::Truncate { target_ref, .. } => {
                        (TruncateMode::WholeBranch, target_ref.as_ref())
                    }
                    ConnectorDataMutationOperation::RegisterExistingFiles { .. }
                    | ConnectorDataMutationOperation::DeleteByCondition { .. } => unreachable!(),
                };
                if mode == TruncateMode::Main {
                    crate::commit::model::validate_target_branch(metadata, target_ref)
                        .map_err(invalid)?;
                } else if target_ref != "main"
                    && metadata.format_version() != crate::iceberg::spec::FormatVersion::V3
                {
                    return Err(invalid(
                        "Iceberg branch TRUNCATE requires a format-v3 table",
                    ));
                }
                let base_snapshot_id = target_snapshot_id(metadata, target_ref)?;
                let payload = IcebergDataMutationPlanPayloadV2 {
                    version: PLAN_PAYLOAD_VERSION,
                    namespace,
                    table: table_name,
                    table_uuid,
                    target_ref: target_ref.to_string(),
                    base_snapshot_id,
                    base_sequence_number: source_snapshot(metadata, target_ref)?
                        .map(|s| s.sequence_number),
                    schema_id,
                    default_spec_id,
                    metadata_version_digest_hex: hex_encode(metadata_version_digest),
                };
                let state_digest = truncate_state_digest(&payload);
                Ok((
                    PlannedIcebergMutation::Truncate {
                        mode,
                        payload,
                        source_metadata: table.metadata_ref(),
                    },
                    state_digest,
                    ConnectorDataMutationPlanSummary::default(),
                ))
            }
        }
    }
}

fn plan_delete(
    table: IcebergTablePayload,
    condition: ConnectorDeleteCondition,
    request: &ConnectorDataMutationPlanningRequest,
) -> Result<
    (
        PlannedIcebergMutation,
        [u8; 32],
        ConnectorDataMutationPlanSummary,
    ),
    ConnectorError,
> {
    request.context.check_active()?;
    if table.metadata_table_type.is_some()
        || table.explicit_files.is_some()
        || !table.prepared_files.is_empty()
        || table.metadata_location.is_none()
    {
        return Err(invalid(
            "Iceberg DELETE requires the original current base-table handle",
        ));
    }
    let info = table
        .table_info
        .as_ref()
        .ok_or_else(|| invalid("Iceberg DELETE target has no table descriptor"))?;
    let serialized = info
        .serialized_metadata
        .as_deref()
        .ok_or_else(|| invalid("Iceberg DELETE target has no original metadata"))?;
    let source: TableMetadata = crate::metadata_json::from_metadata_str(serialized)
        .map_err(|error| corrupt(format!("Decode original Iceberg DELETE metadata: {error}")))?;
    let table_uuid = source.uuid().to_string();
    if info.table_uuid.as_deref() != Some(table_uuid.as_str())
        || info.current_snapshot_id != source.current_snapshot_id()
        || info.schema_id != source.current_schema_id()
        || info.location != source.location()
        || info.namespace != table.namespace
        || info.table != table.table
        || info.catalog != request.owner().catalog_name.as_str()
    {
        return Err(invalid(
            "Iceberg DELETE target differs from its original metadata",
        ));
    }
    crate::commit::model::validate_target_branch(&source, "main").map_err(invalid)?;
    let start = source_snapshot(&source, "main")?;
    let metadata_identity = crate::read_snapshot::metadata_identity(&source).map_err(corrupt)?;
    let mut payload = IcebergDeletePlanPayloadV1 {
        version: DELETE_PLAN_PAYLOAD_VERSION,
        namespace: table.namespace,
        table: table.table,
        table_uuid,
        base_snapshot_id: start.map(|snapshot| snapshot.snapshot_id),
        base_sequence_number: start.map(|snapshot| snapshot.sequence_number),
        metadata_identity,
        condition: FrozenDeleteCondition::AllRows,
    };
    let condition = if let ConnectorDeleteCondition::SealedPredicate { digest } = condition {
        let fact = delete_fact(
            request
                .process_local()
                .ok_or_else(|| invalid("Iceberg DELETE requires its original sealed predicate"))?,
            request.owner(),
        )?;
        payload.validate_fact(fact)?;
        if fact.digest != digest
            || fact
                .condition
                .digest()
                .map_err(|error| corrupt(error.to_string()))?
                != digest
        {
            return Err(invalid(
                "Iceberg DELETE predicate differs from its sealed digest",
            ));
        }
        payload.condition = FrozenDeleteCondition::SealedPredicate {
            digest,
            partition_proof_digest: fact.partition_proof_digest,
        };
        Some(Arc::clone(fact))
    } else {
        None
    };
    let policy = RetryPolicy::from_properties(source.properties())
        .map_err(|error| invalid(error.to_string()))?;
    let state = canonical_json(&payload, "Iceberg DELETE plan state")?;
    let mut digest = Sha256::new();
    digest.update(DELETE_STATE_DIGEST_DOMAIN);
    digest_bytes(&mut digest, state.as_ref());
    request.context.check_active()?;
    Ok((
        PlannedIcebergMutation::Delete {
            payload: Box::new(payload),
            condition,
            table_location: source.location().into(),
            policy,
        },
        digest.finalize().into(),
        ConnectorDataMutationPlanSummary::default(),
    ))
}

pub struct IcebergDataMutationAdapter {
    key: LocalConnectorBindingKey,
    descriptor: CatalogConnectorBinding,
    backend: RegisteredIcebergDataMutationBackend,
}

impl IcebergDataMutationAdapter {
    pub(crate) fn try_new(connector: Arc<IcebergMetadata>) -> Result<Self, ConnectorError> {
        let key = LocalConnectorBindingKey {
            catalog_name: connector.descriptor().catalog_name.clone(),
            incarnation: connector.incarnation(),
        };
        let descriptor = CatalogConnectorBinding {
            connector_name: novarocks_connector_types::ConnectorName::parse("iceberg")?,
            catalog_name: key.catalog_name.clone(),
        };
        Ok(Self {
            key,
            descriptor,
            backend: RegisteredIcebergDataMutationBackend::new(connector),
        })
    }

    fn ensure_owner(&self, owner: &LocalConnectorBindingKey) -> Result<(), ConnectorError> {
        if owner != &self.key {
            return Err(invalid(
                "Iceberg data mutation does not match the exact connector generation",
            ));
        }
        Ok(())
    }
}

impl ConnectorDataMutation for IcebergDataMutationAdapter {
    fn descriptor(&self) -> &CatalogConnectorBinding {
        &self.descriptor
    }

    fn binding_key(&self) -> &LocalConnectorBindingKey {
        &self.key
    }

    fn plan_mutation(
        &self,
        request: ConnectorDataMutationPlanningRequest,
    ) -> Result<ConnectorDataMutationPlan, ConnectorError> {
        self.ensure_owner(request.owner())?;
        self.backend.admit(&request)?;
        let (private, state, summary) = self.backend.plan(&request)?;
        request.context.check_active()?;
        let digest = private.plan_digest(request.request_digest(), state, summary)?;
        request.freeze_plan(
            state,
            summary,
            digest,
            ConnectorProcessLocalPayload::new(self.key.clone(), Arc::new(private)),
        )
    }

    fn execute(
        &self,
        request: ConnectorDataMutationExecuteRequest,
    ) -> Result<ExternalMutationOutcome<ConnectorDataMutationReceipt>, ConnectorError> {
        let facts = request.plan.facts();
        self.ensure_owner(facts.owner())?;
        let planned = request.plan.frozen::<PlannedIcebergMutation>()?;
        let outcome = if let Some(source) = planned.recovery_source() {
            let template = MutationRecoveryTemplate::new(
                self.descriptor.clone(),
                self.key.clone(),
                facts.clone(),
                source,
            );
            self.backend.execute_publication(
                planned,
                &template.marker(),
                &template,
                &request.context,
            )?
        } else {
            self.backend
                .publish_registration(planned, &request, &self.descriptor, &self.key)?
        };
        Ok(project_update_outcome(planned, outcome))
    }

    fn reconcile(
        &self,
        request: ConnectorDataMutationReconcileRequest,
    ) -> Result<ExternalMutationOutcome<ConnectorDataMutationReceipt>, ConnectorError> {
        let facts = &request.facts;
        self.ensure_owner(facts.owner())?;
        if request.evidence.descriptor() != &self.descriptor
            || request.evidence.incarnation() != self.key.incarnation
            || request.evidence.operation_id() != facts.operation_id()
            || request.evidence.operation_kind() != facts.operation_kind()
        {
            return Err(invalid(
                "Iceberg data mutation evidence does not match its reconcile request",
            ));
        }
        let Some((journal, entry)) =
            PublicationJournal::<DataPublication>::from_evidence(&request.evidence)?
        else {
            return Ok(ExternalMutationOutcome::CommitUnknown {
                failure: failure(
                    ConnectorMutationFailureKind::Unavailable,
                    "Read-only data mutation reconciliation has no original in-process journal owner",
                ),
                evidence: request.evidence,
            });
        };
        let outcome = || {
            publication::project_for_operation(
                journal.catalog_entry_outcome(entry),
                facts.operation_kind(),
            )
        };
        let original = outcome();
        if matches!(original, ExternalMutationOutcome::KnownCommitted { .. })
            || request.context.check_active().is_err()
        {
            return Ok(original);
        }
        let frozen = journal
            .entry_applied_facts(entry)
            .ok_or_else(|| corrupt("Data mutation journal entry is unavailable"))?;
        let receipt = frozen.receipt;
        if receipt.request_digest() != facts.request_digest()
            || receipt.state_digest() != facts.state_digest()
            || receipt.plan_digest() != facts.plan_digest()
        {
            return Err(invalid(
                "Iceberg data mutation plan differs from its original publication",
            ));
        }
        let target = frozen.finalization;
        let descriptor = journal
            .entry_descriptor(entry)
            .ok_or_else(|| corrupt("Data mutation journal entry is unavailable"))?;
        let Ok(table) =
            self.backend
                .reload_table(&target.namespace, &target.table, &request.context)
        else {
            return Ok(outcome());
        };
        let Some(observation) = descriptor
            .attribution
            .observe_at_pointer(table.metadata(), table.metadata_location())
        else {
            return Ok(outcome());
        };
        if !descriptor.attribution.matches_observation(&observation) {
            return Ok(outcome());
        }
        let catalog = self.backend.runtime.novarocks_catalog();
        if journal
            .append_positive_proof_with_finalization(
                descriptor.key,
                observation,
                catalog.positive_attribution_finalization(),
            )
            .is_err()
        {
            // A concurrent positive conclusion wins without repeating its finalization.
            return Ok(outcome());
        }
        let finalized = journal
            .finalization_context(entry, catalog.evidence_policy())
            .and_then(|grant| grant.for_io(&request.context))
            .and_then(|context| {
                let _finalizing = journal.finalization_activity(entry);
                if let crate::commit::publication_descriptor::AttributionPlan::Glue(facts) =
                    descriptor.attribution
                    && !facts.expired.is_empty()
                {
                    let resources = self.backend.runtime.resources();
                    let binding = resources.planning_binding().for_request(context.clone());
                    if resources
                        .catalog_runtime()
                        .block_on(async move {
                            crate::catalog::glue::update::retire(&facts.expired, &binding).await
                        })
                        .is_err()
                    {
                        tracing::warn!("Glue metadata history cleanup could not start");
                    }
                }
                self.backend.finalize_publication_facts(&target, &context)
            });
        if let Err(error) = finalized {
            journal.record_entry_finalization(
                entry,
                ExternalMutationFinalization::Failed(failure(
                    ConnectorMutationFailureKind::Internal,
                    error.message(),
                )),
            );
        }
        Ok(outcome())
    }
}

fn project_update_outcome(
    planned: &PlannedIcebergMutation,
    outcome: ExternalMutationOutcome<ConnectorDataMutationReceipt>,
) -> ExternalMutationOutcome<ConnectorDataMutationReceipt> {
    let Some(operation) = planned.main_update_operation() else {
        return outcome;
    };
    match outcome {
        ExternalMutationOutcome::CommitUnknown { failure, evidence } => {
            ExternalMutationOutcome::CommitUnknown {
                failure: original_commit_failure(operation, CommitFailureKind::Unknown, failure),
                evidence,
            }
        }
        ExternalMutationOutcome::KnownUncommitted { failure, cleanup }
            if operation == CommitOperation::Delete
                && failure.kind() == ConnectorMutationFailureKind::Unavailable
                && failure.failure_fact().reason() != connector_reason::ICEBERG_COMMIT_ERROR =>
        {
            ExternalMutationOutcome::KnownUncommitted {
                failure: original_commit_failure(operation, CommitFailureKind::Rejected, failure),
                cleanup,
            }
        }
        other => other,
    }
}

/// Fail closed unless the table is still the exact base state this plan froze.
fn validate_frozen_table(
    table: &crate::iceberg::table::Table,
    payload: &IcebergDataMutationPlanPayloadV2,
) -> Result<(), ConnectorError> {
    let metadata = table.metadata();
    if metadata.uuid().to_string() != payload.table_uuid
        || metadata.current_schema_id() != payload.schema_id
        || metadata.default_partition_spec_id() != payload.default_spec_id
        || target_snapshot_id(metadata, &payload.target_ref)? != payload.base_snapshot_id
    {
        return Err(conflict(
            "Iceberg data mutation table state advanced after planning",
        ));
    }
    if hex_encode(metadata_version_digest(table.metadata_location()))
        != payload.metadata_version_digest_hex
    {
        return Err(conflict(
            "Iceberg data mutation table state advanced after planning",
        ));
    }
    Ok(())
}

fn anchor_committed_write(
    runtime: &IcebergMetadataContext,
    table: &crate::iceberg::table::Table,
) -> Result<(), ConnectorError> {
    let metadata_location = table
        .metadata_location()
        .ok_or_else(|| corrupt("Iceberg table has no metadata location"))?
        .to_string();
    let ident = table.identifier();
    let name = crate::catalog::CatalogTableName::new(
        ident.namespace().to_url_string(),
        ident.name().to_string(),
    );
    let catalog = Arc::clone(runtime.novarocks_catalog());
    let outcome = runtime
        .resources()
        .catalog_runtime()
        .block_on(async move {
            catalog
                .anchor_written_metadata(name, Arc::from(metadata_location))
                .await
        })
        .map_err(|error| internal(format!("Iceberg catalog runtime bridge: {error}")))?;
    match outcome {
        crate::catalog::error::CatalogOutcome::KnownCommitted { .. } => Ok(()),
        crate::catalog::error::CatalogOutcome::Unsupported(reason) => Err(ConnectorError::new(
            ConnectorErrorKind::Unsupported,
            reason.message().to_string(),
        )),
        crate::catalog::error::CatalogOutcome::KnownUncommitted { failure } => {
            Err(map_connector_error(failure.to_string()))
        }
        crate::catalog::error::CatalogOutcome::CommitUnknown { failure, .. } => Err(
            ConnectorError::new(ConnectorErrorKind::Unavailable, failure.to_string()),
        ),
    }
}

fn target_snapshot_id(
    metadata: &crate::iceberg::spec::TableMetadata,
    target_ref: &str,
) -> Result<Option<i64>, ConnectorError> {
    if target_ref == "main" {
        return Ok(metadata
            .refs()
            .get("main")
            .map(|reference| reference.snapshot_id)
            .or_else(|| metadata.current_snapshot_id()));
    }
    metadata
        .refs()
        .get(target_ref)
        .map(|reference| Some(reference.snapshot_id))
        .ok_or_else(|| ConnectorError::new(ConnectorErrorKind::NotFound, "Iceberg ref not found"))
}

fn identity_digest(
    descriptor: &CatalogConnectorBinding,
    key: &LocalConnectorBindingKey,
    plan: &ConnectorDataMutationPlanFacts,
) -> [u8; 32] {
    let mut hasher = Sha256::new();
    hasher.update(IDENTITY_DIGEST_DOMAIN);
    digest_bytes(&mut hasher, descriptor.connector_name.as_str().as_bytes());
    digest_bytes(&mut hasher, descriptor.catalog_name.as_str().as_bytes());
    digest_bytes(&mut hasher, &key.incarnation.to_bytes());
    digest_bytes(&mut hasher, &plan.operation_id().to_bytes());
    digest_bytes(&mut hasher, plan.operation_kind().as_bytes());
    digest_bytes(&mut hasher, &plan.request_digest());
    digest_bytes(&mut hasher, &plan.plan_digest());
    digest_bytes(&mut hasher, &plan.state_digest());
    hasher.finalize().into()
}

fn source_snapshot(
    metadata: &TableMetadata,
    target_ref: &str,
) -> Result<Option<StartSnapshot>, ConnectorError> {
    target_snapshot_id(metadata, target_ref)?
        .map(|id| {
            let snapshot = metadata
                .snapshot_by_id(id)
                .ok_or_else(|| corrupt("Data mutation source ref snapshot is absent"))?;
            Ok(StartSnapshot {
                snapshot_id: id,
                sequence_number: snapshot.sequence_number(),
            })
        })
        .transpose()
}

fn truncate_state_digest(payload: &IcebergDataMutationPlanPayloadV2) -> [u8; 32] {
    let mut hasher = Sha256::new();
    hasher.update(TRUNCATE_STATE_DIGEST_DOMAIN);
    digest_bytes(&mut hasher, payload.table_uuid.as_bytes());
    digest_bytes(&mut hasher, payload.target_ref.as_bytes());
    digest_bytes(
        &mut hasher,
        &payload.base_snapshot_id.unwrap_or_default().to_be_bytes(),
    );
    digest_bytes(&mut hasher, &payload.schema_id.to_be_bytes());
    digest_bytes(&mut hasher, &payload.default_spec_id.to_be_bytes());
    digest_bytes(&mut hasher, payload.metadata_version_digest_hex.as_bytes());
    hasher.finalize().into()
}

fn metadata_version_digest(metadata_location: Option<&str>) -> [u8; 32] {
    let mut hasher = Sha256::new();
    hasher.update(METADATA_VERSION_DIGEST_DOMAIN);
    digest_bytes(
        &mut hasher,
        metadata_location.unwrap_or_default().as_bytes(),
    );
    hasher.finalize().into()
}

fn digest_bytes(hasher: &mut Sha256, bytes: &[u8]) {
    hasher.update(u64::try_from(bytes.len()).unwrap_or(u64::MAX).to_be_bytes());
    hasher.update(bytes);
}

fn hex_encode(bytes: impl AsRef<[u8]>) -> String {
    const ALPHABET: &[u8; 16] = b"0123456789abcdef";
    let bytes = bytes.as_ref();
    let mut encoded = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        encoded.push(ALPHABET[(byte >> 4) as usize] as char);
        encoded.push(ALPHABET[(byte & 0x0f) as usize] as char);
    }
    encoded
}

fn canonical_json<T: Serialize>(value: &T, label: &str) -> Result<Bytes, ConnectorError> {
    serde_json::to_vec(value)
        .map(Bytes::from)
        .map_err(|error| internal(format!("encode {label}: {error}")))
}

#[cfg(test)]
fn decode_canonical_json<T>(payload: &[u8], label: &str) -> Result<T, ConnectorError>
where
    T: Serialize + for<'de> Deserialize<'de>,
{
    let decoded: T = serde_json::from_slice(payload)
        .map_err(|error| invalid(format!("decode {label}: {error}")))?;
    if canonical_json(&decoded, label)?.as_ref() != payload {
        return Err(invalid(format!("{label} is not canonical JSON v1")));
    }
    Ok(decoded)
}

fn failure(
    kind: ConnectorMutationFailureKind,
    message: impl Into<Arc<str>>,
) -> ConnectorMutationFailure {
    ConnectorMutationFailure::new(kind, message)
}

pub(super) fn map_connector_error(message: impl ToString) -> ConnectorError {
    let message = message.to_string();
    let lower = message.to_ascii_lowercase();
    let kind = if lower.contains("not found") || lower.contains("unknown table") {
        ConnectorErrorKind::NotFound
    } else if lower.contains("exceed") || lower.contains("too many") {
        ConnectorErrorKind::ResourceExhausted
    } else if lower.contains("unsupported") || lower.contains("supports only") {
        ConnectorErrorKind::Unsupported
    } else if lower.contains("changed") || lower.contains("conflict") {
        ConnectorErrorKind::InvalidRequest
    } else {
        ConnectorErrorKind::Internal
    };
    ConnectorError::new(kind, message)
}

fn invalid(message: impl Into<String>) -> ConnectorError {
    ConnectorError::new(ConnectorErrorKind::InvalidRequest, message)
}

fn conflict(message: impl Into<String>) -> ConnectorError {
    ConnectorError::new(ConnectorErrorKind::InvalidRequest, message)
}

fn corrupt(message: impl Into<String>) -> ConnectorError {
    ConnectorError::new(ConnectorErrorKind::CorruptData, message)
}

fn internal(message: impl Into<String>) -> ConnectorError {
    ConnectorError::new(ConnectorErrorKind::Internal, message)
}

#[cfg(test)]
mod tests;
