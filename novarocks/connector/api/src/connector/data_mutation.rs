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

//! FE-only connector-neutral data mutation contract.
// Design: ADR-0024 (docs/adr/ADR-0024-connector-data-mutation-contract.md)

use std::fmt;
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use novarocks_connector_types::{
    ConnectorDataMutationOperation, ConnectorDataMutationPlan, ConnectorDataMutationPlanSummary,
    ConnectorDataMutationReceipt, ConnectorDeleteCondition, DELETE_KIND,
    REGISTER_EXISTING_FILES_KIND, data_mutation_request_digest,
    validate_data_mutation_operation_kind,
};

use super::{
    CatalogConnectorBinding, CatalogName, ConnectorControlRuntimeId, ConnectorError,
    ConnectorErrorKind, ConnectorMetadata, ConnectorMutationOperationId,
    ConnectorPayloadRetentionGuard, ConnectorProcessLocalPayload, ConnectorRequestContext,
    ExternalMutationEvidence, ExternalMutationOutcome, LocalConnectorBindingEpoch,
    LocalConnectorBindingKey,
};

#[derive(Clone)]
pub struct ConnectorDataMutationPlanningRequest {
    operation_id: ConnectorMutationOperationId,
    owner: LocalConnectorBindingKey,
    operation: ConnectorDataMutationOperation,
    process_local: Option<ConnectorProcessLocalPayload>,
    request_digest: [u8; 32],
    pub context: ConnectorRequestContext,
}

impl ConnectorDataMutationPlanningRequest {
    pub fn try_new(
        operation_id: ConnectorMutationOperationId,
        owner: LocalConnectorBindingKey,
        operation: ConnectorDataMutationOperation,
        context: ConnectorRequestContext,
    ) -> Result<Self, ConnectorError> {
        Self::try_new_with_process_local(operation_id, owner, operation, None, context)
    }

    pub fn try_new_with_process_local(
        operation_id: ConnectorMutationOperationId,
        owner: LocalConnectorBindingKey,
        operation: ConnectorDataMutationOperation,
        process_local: Option<ConnectorProcessLocalPayload>,
        context: ConnectorRequestContext,
    ) -> Result<Self, ConnectorError> {
        validate_planning_inputs(&owner, &operation, process_local.as_ref())?;
        let request_digest = data_mutation_request_digest(operation_id, &owner, &operation);
        Ok(Self {
            operation_id,
            owner,
            operation,
            process_local,
            request_digest,
            context,
        })
    }

    pub const fn operation_id(&self) -> ConnectorMutationOperationId {
        self.operation_id
    }

    pub fn owner(&self) -> &LocalConnectorBindingKey {
        &self.owner
    }

    pub fn operation(&self) -> &ConnectorDataMutationOperation {
        &self.operation
    }

    pub fn process_local(&self) -> Option<&ConnectorProcessLocalPayload> {
        self.process_local.as_ref()
    }

    pub const fn request_digest(&self) -> [u8; 32] {
        self.request_digest
    }

    pub fn freeze_plan(
        &self,
        state_digest: [u8; 32],
        summary: ConnectorDataMutationPlanSummary,
        connector_payload: Bytes,
    ) -> Result<ConnectorDataMutationPlan, ConnectorError> {
        self.validate()?;
        ConnectorDataMutationPlan::try_new(
            self.operation_id,
            &self.owner,
            &self.operation,
            self.request_digest,
            state_digest,
            summary,
            connector_payload,
        )
    }

    pub fn validate(&self) -> Result<(), ConnectorError> {
        validate_planning_inputs(&self.owner, &self.operation, self.process_local.as_ref())?;
        if data_mutation_request_digest(self.operation_id, &self.owner, &self.operation)
            != self.request_digest
        {
            return Err(ConnectorError::new(
                ConnectorErrorKind::InvalidRequest,
                "connector data mutation planning request digest or owner is invalid",
            ));
        }
        Ok(())
    }
}

fn validate_planning_inputs(
    owner: &LocalConnectorBindingKey,
    operation: &ConnectorDataMutationOperation,
    process_local: Option<&ConnectorProcessLocalPayload>,
) -> Result<(), ConnectorError> {
    operation.validate_for_owner(owner)?;
    let requires_payload = matches!(
        operation,
        ConnectorDataMutationOperation::DeleteByCondition {
            condition: ConnectorDeleteCondition::SealedPredicate { .. },
            ..
        }
    );
    match (requires_payload, process_local) {
        (true, Some(payload)) => payload.validate_owner(owner),
        (false, None) => Ok(()),
        _ => Err(ConnectorError::new(
            ConnectorErrorKind::InvalidRequest,
            "connector data mutation predicate payload does not match the operation",
        )),
    }
}

impl fmt::Debug for ConnectorDataMutationPlanningRequest {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ConnectorDataMutationPlanningRequest")
            .field("operation_id", &self.operation_id)
            .field("owner", &self.owner)
            .field("operation_kind", &self.operation.kind())
            .field("table_payload_len", &self.operation.table().payload().len())
            .field("request_digest", &self.request_digest)
            .finish_non_exhaustive()
    }
}

#[derive(Clone)]
pub struct ConnectorDataMutationExecuteRequest {
    pub plan: ConnectorDataMutationPlan,
    pub context: ConnectorRequestContext,
    payload_byte_author: Option<ConnectorPayloadRetentionGuard>,
    delete_condition: Option<ConnectorProcessLocalPayload>,
}

impl ConnectorDataMutationExecuteRequest {
    pub fn try_new(
        plan: ConnectorDataMutationPlan,
        context: ConnectorRequestContext,
    ) -> Result<Self, ConnectorError> {
        plan.validate()?;
        Ok(Self {
            plan,
            context,
            payload_byte_author: None,
            delete_condition: None,
        })
    }

    /// Hold the same process-local predicate presented for planning until execution exits.
    pub fn with_delete_condition(
        mut self,
        payload: ConnectorProcessLocalPayload,
    ) -> Result<Self, ConnectorError> {
        if self.plan.operation_kind() != DELETE_KIND {
            return Err(ConnectorError::new(
                ConnectorErrorKind::InvalidRequest,
                "delete predicate requires a delete operation",
            ));
        }
        payload.validate_owner(self.plan.owner())?;
        if self.delete_condition.is_some() {
            return Err(ConnectorError::new(
                ConnectorErrorKind::InvalidRequest,
                "delete predicate is already installed",
            ));
        }
        self.delete_condition = Some(payload);
        Ok(self)
    }

    pub fn delete_condition(&self) -> Option<&ConnectorProcessLocalPayload> {
        self.delete_condition.as_ref()
    }

    /// Bind the original statement's byte author to registration execution.
    pub fn with_registration_byte_author(
        mut self,
        byte_author: ConnectorPayloadRetentionGuard,
    ) -> Result<Self, ConnectorError> {
        if self.plan.operation_kind() != REGISTER_EXISTING_FILES_KIND
            || !byte_author.is_byte_budget()
        {
            return Err(ConnectorError::new(
                ConnectorErrorKind::InvalidRequest,
                "registration requires the original statement's payload byte author",
            ));
        }
        self.payload_byte_author = Some(byte_author);
        Ok(self)
    }

    pub fn registration_byte_author(
        &self,
    ) -> Result<&ConnectorPayloadRetentionGuard, ConnectorError> {
        self.payload_byte_author.as_ref().ok_or_else(|| {
            ConnectorError::new(
                ConnectorErrorKind::InvalidRequest,
                "registration is missing its payload byte author",
            )
        })
    }
}

#[derive(Clone)]
pub struct ConnectorDataMutationReconcileRequest {
    pub owner: LocalConnectorBindingKey,
    pub operation_id: ConnectorMutationOperationId,
    pub operation_kind: Arc<str>,
    pub request_digest: [u8; 32],
    pub plan_digest: [u8; 32],
    pub state_digest: [u8; 32],
    pub evidence: ExternalMutationEvidence,
    pub context: ConnectorRequestContext,
}

impl ConnectorDataMutationReconcileRequest {
    pub fn try_new(
        plan: &ConnectorDataMutationPlan,
        evidence: ExternalMutationEvidence,
        context: ConnectorRequestContext,
    ) -> Result<Self, ConnectorError> {
        plan.validate()?;
        if evidence.operation_id() != plan.operation_id()
            || evidence.operation_kind() != plan.operation_kind()
        {
            return Err(ConnectorError::new(
                ConnectorErrorKind::InvalidRequest,
                "connector data mutation evidence does not match its plan",
            ));
        }
        Ok(Self {
            owner: plan.owner().clone(),
            operation_id: plan.operation_id(),
            operation_kind: Arc::from(plan.operation_kind()),
            request_digest: plan.request_digest(),
            plan_digest: plan.plan_digest(),
            state_digest: plan.state_digest(),
            evidence,
            context,
        })
    }
}

/// FE-only external data mutation capability. It is never installed in a BE
/// execution binding and intentionally has no public abort method.
pub trait ConnectorDataMutation: Send + Sync {
    fn descriptor(&self) -> &CatalogConnectorBinding;
    fn binding_key(&self) -> &LocalConnectorBindingKey;

    fn plan_mutation(
        &self,
        request: ConnectorDataMutationPlanningRequest,
    ) -> Result<ConnectorDataMutationPlan, ConnectorError>;

    fn execute(
        &self,
        request: ConnectorDataMutationExecuteRequest,
    ) -> Result<ExternalMutationOutcome<ConnectorDataMutationReceipt>, ConnectorError>;

    fn reconcile(
        &self,
        request: ConnectorDataMutationReconcileRequest,
    ) -> Result<ExternalMutationOutcome<ConnectorDataMutationReceipt>, ConnectorError>;
}

pub trait ConnectorDataMutationResolver: Send + Sync {
    fn acquire_current_data_mutation(
        &self,
        catalog_name: &CatalogName,
    ) -> Result<ConnectorDataMutationSession, ConnectorError>;

    fn acquire_exact_data_mutation(
        &self,
        control_runtime_id: ConnectorControlRuntimeId,
    ) -> Result<ConnectorDataMutationSession, ConnectorError>;
}

#[derive(Clone)]
pub struct ConnectorDataMutationSession {
    descriptor: CatalogConnectorBinding,
    control_runtime_id: ConnectorControlRuntimeId,
    local_connector_binding_key: LocalConnectorBindingKey,
    metadata: Arc<dyn ConnectorMetadata>,
    mutation: Arc<dyn ConnectorDataMutation>,
    _release: Arc<DataMutationReleaseGuard>,
}

impl ConnectorDataMutationSession {}

struct DataMutationReleaseGuard {
    release: Mutex<Option<Box<dyn FnOnce() + Send + Sync>>>,
}

impl ConnectorDataMutationSession {
    pub fn new(
        descriptor: CatalogConnectorBinding,
        control_runtime_id: ConnectorControlRuntimeId,
        connector_incarnation: LocalConnectorBindingEpoch,
        metadata: Arc<dyn ConnectorMetadata>,
        mutation: Arc<dyn ConnectorDataMutation>,
        release: impl FnOnce() + Send + Sync + 'static,
    ) -> Result<Self, ConnectorError> {
        let local_connector_binding_key = LocalConnectorBindingKey {
            catalog_name: descriptor.catalog_name.clone(),
            incarnation: connector_incarnation,
        };
        if metadata.catalog_name() != &descriptor.catalog_name
            || mutation.descriptor() != &descriptor
            || mutation.binding_key() != &local_connector_binding_key
        {
            return Err(ConnectorError::new(
                ConnectorErrorKind::InvalidRequest,
                "connector data mutation capabilities do not match their lease generation",
            ));
        }
        Ok(Self {
            descriptor,
            control_runtime_id,
            local_connector_binding_key,
            metadata,
            mutation,
            _release: Arc::new(DataMutationReleaseGuard {
                release: Mutex::new(Some(Box::new(release))),
            }),
        })
    }

    pub fn descriptor(&self) -> &CatalogConnectorBinding {
        &self.descriptor
    }

    pub const fn control_runtime_id(&self) -> ConnectorControlRuntimeId {
        self.control_runtime_id
    }

    pub fn metadata(&self) -> &Arc<dyn ConnectorMetadata> {
        &self.metadata
    }

    /// Builds and validates a connector request behind the FE-owned runtime
    /// lease. The connector's legacy generation fence remains private to this
    /// capability boundary; callers retain only the control-runtime owner.
    pub fn plan_operation(
        &self,
        operation_id: ConnectorMutationOperationId,
        operation: ConnectorDataMutationOperation,
        context: ConnectorRequestContext,
    ) -> Result<ConnectorDataMutationPlan, ConnectorError> {
        self.plan_operation_with_process_local(operation_id, operation, None, context)
    }

    pub fn plan_operation_with_process_local(
        &self,
        operation_id: ConnectorMutationOperationId,
        operation: ConnectorDataMutationOperation,
        process_local: Option<ConnectorProcessLocalPayload>,
        context: ConnectorRequestContext,
    ) -> Result<ConnectorDataMutationPlan, ConnectorError> {
        let request = ConnectorDataMutationPlanningRequest::try_new_with_process_local(
            operation_id,
            self.local_connector_binding_key.clone(),
            operation,
            process_local,
            context,
        )?;
        self.plan_mutation(request)
    }

    pub fn plan_mutation(
        &self,
        request: ConnectorDataMutationPlanningRequest,
    ) -> Result<ConnectorDataMutationPlan, ConnectorError> {
        self.validate_planning_request(&request)?;
        let plan = self.mutation.plan_mutation(request.clone())?;
        plan.validate()?;
        if plan.owner() != &self.local_connector_binding_key
            || plan.operation_id() != request.operation_id
            || plan.operation_kind() != request.operation.kind()
            || plan.request_digest() != request.request_digest
        {
            return Err(ConnectorError::new(
                ConnectorErrorKind::InvalidRequest,
                "connector data mutation plan does not match its request or lease generation",
            ));
        }
        Ok(plan)
    }

    pub fn execute(
        &self,
        request: ConnectorDataMutationExecuteRequest,
    ) -> Result<ExternalMutationOutcome<ConnectorDataMutationReceipt>, ConnectorError> {
        self.validate_plan(&request.plan)?;
        let plan = request.plan.clone();
        let outcome = self.mutation.execute(request)?;
        self.validate_outcome(&plan, &outcome)?;
        Ok(outcome)
    }

    pub fn reconcile(
        &self,
        request: ConnectorDataMutationReconcileRequest,
    ) -> Result<ExternalMutationOutcome<ConnectorDataMutationReceipt>, ConnectorError> {
        self.validate_reconcile_request(&request)?;
        let outcome = self.mutation.reconcile(request.clone())?;
        self.validate_reconcile_outcome(&request, &outcome)?;
        Ok(outcome)
    }

    fn validate_planning_request(
        &self,
        request: &ConnectorDataMutationPlanningRequest,
    ) -> Result<(), ConnectorError> {
        request.validate()?;
        if request.owner != self.local_connector_binding_key {
            return Err(ConnectorError::new(
                ConnectorErrorKind::InvalidRequest,
                "connector data mutation request does not match its lease generation",
            ));
        }
        Ok(())
    }

    fn validate_plan(&self, plan: &ConnectorDataMutationPlan) -> Result<(), ConnectorError> {
        plan.validate()?;
        if plan.owner() != &self.local_connector_binding_key {
            return Err(ConnectorError::new(
                ConnectorErrorKind::InvalidRequest,
                "connector data mutation plan does not match its lease generation",
            ));
        }
        Ok(())
    }

    fn validate_reconcile_request(
        &self,
        request: &ConnectorDataMutationReconcileRequest,
    ) -> Result<(), ConnectorError> {
        validate_data_mutation_operation_kind(&request.operation_kind)?;
        if request.owner != self.local_connector_binding_key
            || request.evidence.descriptor() != &self.descriptor
            || request.evidence.incarnation() != self.local_connector_binding_key.incarnation
            || request.evidence.operation_id() != request.operation_id
            || request.evidence.operation_kind() != request.operation_kind.as_ref()
        {
            return Err(ConnectorError::new(
                ConnectorErrorKind::InvalidRequest,
                "connector data mutation reconcile evidence does not match its lease generation",
            ));
        }
        Ok(())
    }

    fn validate_outcome(
        &self,
        plan: &ConnectorDataMutationPlan,
        outcome: &ExternalMutationOutcome<ConnectorDataMutationReceipt>,
    ) -> Result<(), ConnectorError> {
        match outcome {
            ExternalMutationOutcome::KnownCommitted { receipt, .. } => {
                self.validate_receipt(
                    plan.operation_id(),
                    plan.operation_kind(),
                    plan.request_digest(),
                    plan.plan_digest(),
                    plan.state_digest(),
                    receipt,
                )?;
            }
            ExternalMutationOutcome::CommitUnknown { evidence, .. } => {
                self.validate_evidence(plan.operation_id(), plan.operation_kind(), evidence)?;
            }
            ExternalMutationOutcome::KnownUncommitted { .. } => {}
        }
        Ok(())
    }

    fn validate_reconcile_outcome(
        &self,
        request: &ConnectorDataMutationReconcileRequest,
        outcome: &ExternalMutationOutcome<ConnectorDataMutationReceipt>,
    ) -> Result<(), ConnectorError> {
        match outcome {
            ExternalMutationOutcome::KnownCommitted { receipt, .. } => self.validate_receipt(
                request.operation_id,
                &request.operation_kind,
                request.request_digest,
                request.plan_digest,
                request.state_digest,
                receipt,
            ),
            ExternalMutationOutcome::CommitUnknown { evidence, .. } => {
                self.validate_evidence(request.operation_id, &request.operation_kind, evidence)
            }
            ExternalMutationOutcome::KnownUncommitted { .. } => Ok(()),
        }
    }

    fn validate_receipt(
        &self,
        operation_id: ConnectorMutationOperationId,
        operation_kind: &str,
        request_digest: [u8; 32],
        plan_digest: [u8; 32],
        state_digest: [u8; 32],
        receipt: &ConnectorDataMutationReceipt,
    ) -> Result<(), ConnectorError> {
        if receipt.descriptor() != &self.descriptor
            || receipt.incarnation() != self.local_connector_binding_key.incarnation
            || receipt.operation_id() != operation_id
            || receipt.operation_kind() != operation_kind
            || receipt.request_digest() != request_digest
            || receipt.plan_digest() != plan_digest
            || receipt.state_digest() != state_digest
        {
            return Err(ConnectorError::new(
                ConnectorErrorKind::InvalidRequest,
                "connector data mutation receipt does not match its request",
            ));
        }
        Ok(())
    }

    fn validate_evidence(
        &self,
        operation_id: ConnectorMutationOperationId,
        operation_kind: &str,
        evidence: &ExternalMutationEvidence,
    ) -> Result<(), ConnectorError> {
        if evidence.descriptor() != &self.descriptor
            || evidence.incarnation() != self.local_connector_binding_key.incarnation
            || evidence.operation_id() != operation_id
            || evidence.operation_kind() != operation_kind
        {
            return Err(ConnectorError::new(
                ConnectorErrorKind::InvalidRequest,
                "connector data mutation evidence does not match its request",
            ));
        }
        Ok(())
    }
}

impl Drop for DataMutationReleaseGuard {
    fn drop(&mut self) {
        let Ok(mut release) = self.release.lock() else {
            return;
        };
        if let Some(release) = release.take() {
            release();
        }
    }
}

pub(crate) fn validate_data_mutation_owner(
    descriptor: &CatalogConnectorBinding,
    incarnation: LocalConnectorBindingEpoch,
    mutation: &dyn ConnectorDataMutation,
) -> Result<(), ConnectorError> {
    if mutation.descriptor() != descriptor
        || mutation.binding_key().catalog_name != descriptor.catalog_name
        || mutation.binding_key().incarnation != incarnation
    {
        return Err(ConnectorError::new(
            ConnectorErrorKind::InvalidRequest,
            "connector data mutation capability owner does not match its control binding generation",
        ));
    }
    Ok(())
}
