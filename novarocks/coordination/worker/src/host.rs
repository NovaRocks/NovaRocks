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

//! Transport-neutral execution ports driven by the Worker lifecycle owner.

use std::fmt;
use std::sync::Arc;

use novarocks_execution_types::task_execution::domain::CodecOwnedContent;
use novarocks_execution_types::task_execution::identity::NodeExecutionRef;
use novarocks_execution_types::task_execution::operation::CredentialUpdate;
use novarocks_execution_types::task_execution::status::{SafeDetail, TaskFailureCategory};

use novarocks_execution_types::failure::FailureProjection;

use crate::RuntimeFilterSealObservation;

/// An opaque, Task-specific source issuer. It carries signed placement facts,
/// never general work-derivation authority or a capacity grant.
#[derive(Clone)]
pub struct TaskScanSourceIssuer {
    execution: novarocks_execution_types::QueryExecutionId,
    task_key: novarocks_cluster_types::UniqueId,
}
impl TaskScanSourceIssuer {
    pub(crate) fn new(
        execution: novarocks_execution_types::QueryExecutionId,
        task_key: novarocks_cluster_types::UniqueId,
    ) -> Self {
        Self {
            execution,
            task_key,
        }
    }
    pub fn owns(
        &self,
        execution: novarocks_execution_types::QueryExecutionId,
        task_key: novarocks_cluster_types::UniqueId,
    ) -> bool {
        self.execution == execution && self.task_key == task_key
    }

    pub fn execution(&self) -> novarocks_execution_types::QueryExecutionId {
        self.execution
    }

    pub fn issue(
        &self,
        node_id: i32,
    ) -> Result<
        novarocks_connector_types::ConnectorRangeScope,
        novarocks_connector_types::ConnectorError,
    > {
        novarocks_connector_types::ConnectorRangeScope::admitted(
            self.execution.query_id().high(),
            self.execution.query_id().low(),
            self.execution.attempt_id().get(),
            self.task_key.high(),
            self.task_key.low(),
            node_id,
        )
    }
    #[cfg(any(test, novarocks_dev_controls))]
    pub fn for_test(
        execution: novarocks_execution_types::QueryExecutionId,
        task_key: novarocks_cluster_types::UniqueId,
    ) -> Self {
        Self {
            execution,
            task_key,
        }
    }
}

/// The shared facts one establish installs, handed over as a single unit.
///
/// They are passed together because they become observable together: the
/// node execution reaches `Active` only once all shared facts are materialized, so a host
/// never publishes a catalog binding a query's credential cannot yet read.
pub struct SharedFactsRequest<'a> {
    node_execution: NodeExecutionRef,
    catalog_binding: &'a Arc<dyn CodecOwnedContent>,
    initial_runtime_filter: &'a Arc<dyn CodecOwnedContent>,
    query_options: &'a Arc<dyn CodecOwnedContent>,
    initial_credential: &'a CredentialUpdate,
    identity: &'a novarocks_connector_types::OperationIdentity,
    query_deadline: Option<std::time::Instant>,
}

impl<'a> SharedFactsRequest<'a> {
    pub const fn new(
        node_execution: NodeExecutionRef,
        catalog_binding: &'a Arc<dyn CodecOwnedContent>,
        initial_runtime_filter: &'a Arc<dyn CodecOwnedContent>,
        query_options: &'a Arc<dyn CodecOwnedContent>,
        initial_credential: &'a CredentialUpdate,
        identity: &'a novarocks_connector_types::OperationIdentity,
    ) -> Self {
        Self {
            node_execution,
            catalog_binding,
            initial_runtime_filter,
            query_options,
            initial_credential,
            identity,
            query_deadline: None,
        }
    }

    pub const fn identity(&self) -> &'a novarocks_connector_types::OperationIdentity {
        self.identity
    }

    pub const fn node_execution(&self) -> NodeExecutionRef {
        self.node_execution
    }

    pub const fn catalog_binding(&self) -> &'a Arc<dyn CodecOwnedContent> {
        self.catalog_binding
    }

    pub const fn initial_runtime_filter(&self) -> &'a Arc<dyn CodecOwnedContent> {
        self.initial_runtime_filter
    }

    pub const fn query_options(&self) -> &'a Arc<dyn CodecOwnedContent> {
        self.query_options
    }

    pub const fn initial_credential(&self) -> &'a CredentialUpdate {
        self.initial_credential
    }

    pub const fn with_query_deadline(mut self, deadline: Option<std::time::Instant>) -> Self {
        self.query_deadline = deadline;
        self
    }

    pub const fn query_deadline(&self) -> Option<std::time::Instant> {
        self.query_deadline
    }
}

/// A node operation has no Task receipt. The original cause stays at the
/// execution site and only the frozen operation result crosses this port.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NodeRejection {
    category: TaskFailureCategory,
    failure: novarocks_execution_types::operation::OperationDomainFailure,
}
impl NodeRejection {
    pub fn new(
        category: TaskFailureCategory,
        failure: novarocks_execution_types::operation::OperationDomainFailure,
    ) -> Self {
        Self { category, failure }
    }
    pub fn category(&self) -> TaskFailureCategory {
        self.category
    }
    pub fn detail(&self) -> &SafeDetail {
        self.failure.detail()
    }
    pub fn operation_failure(
        &self,
    ) -> novarocks_execution_types::operation::OperationDomainFailure {
        self.failure.clone()
    }
}
impl fmt::Display for NodeRejection {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}: {}", self.category, self.detail())
    }
}
impl std::error::Error for NodeRejection {}
impl FailureProjection for NodeRejection {
    fn failure_fact(&self) -> novarocks_execution_types::failure::FailureFact {
        self.failure.fact()
    }
}

/// Immutable codec facts with no host object or foreign destructor.
/// The producing adapter owns the exact domain tag, canonical fingerprint and
/// encoding. Retaining or dropping this value invokes no codec or host callback.
#[derive(Clone)]
pub struct FrozenCodecContent {
    domain_tag: &'static [u8],
    fingerprint: novarocks_execution_types::ContentFingerprint,
    bytes: Arc<[u8]>,
}
impl FrozenCodecContent {
    pub fn new(
        domain_tag: &'static [u8],
        fingerprint: novarocks_execution_types::ContentFingerprint,
        bytes: Arc<[u8]>,
    ) -> Self {
        Self {
            domain_tag,
            fingerprint,
            bytes,
        }
    }
    pub const fn domain_tag(&self) -> &'static [u8] {
        self.domain_tag
    }
    pub const fn fingerprint(&self) -> novarocks_execution_types::ContentFingerprint {
        self.fingerprint
    }
    pub fn bytes(&self) -> &[u8] {
        &self.bytes
    }
    pub fn encoded_len(&self) -> usize {
        self.bytes.len()
    }
}
impl fmt::Debug for FrozenCodecContent {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("FrozenCodecContent")
            .field("fingerprint", &self.fingerprint)
            .field("encoded_len", &self.bytes.len())
            .finish()
    }
}

/// An immutable diagnostic snapshot of this node execution's runtime filters.
///
/// Worker retains only plain immutable codec facts after the host has exited.
/// The producing role-local adapter validates the exact domain and decodes the
/// original bytes for a matching final node execution read.
#[derive(Clone)]
pub struct FinalNodeExecutionEvidence {
    runtime_filter: Option<FrozenCodecContent>,
    runtime_filter_observation: RuntimeFilterSealObservation,
}

impl Default for FinalNodeExecutionEvidence {
    fn default() -> Self {
        Self::none()
    }
}

impl fmt::Debug for FinalNodeExecutionEvidence {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("FinalNodeExecutionEvidence")
            .field(
                "runtime_filter_fingerprint",
                &self
                    .runtime_filter
                    .as_ref()
                    .map(|content| content.fingerprint()),
            )
            .field(
                "runtime_filter_encoded_len",
                &self
                    .runtime_filter
                    .as_ref()
                    .map(|content| content.encoded_len()),
            )
            .field(
                "runtime_filter_observation",
                &self.runtime_filter_observation,
            )
            .finish()
    }
}

impl FinalNodeExecutionEvidence {
    /// Evidence from a tear-down that found no participant to seal.
    pub const fn none() -> Self {
        Self {
            runtime_filter: None,
            runtime_filter_observation: RuntimeFilterSealObservation::Absent,
        }
    }

    /// Sealed runtime-filter evidence and its Worker-owned classification.
    ///
    /// A caller may not attach an `Absent` classification to present content:
    /// that would make the retained value and the lifecycle marker contradict
    /// one another.
    pub fn with_runtime_filter(
        runtime_filter: FrozenCodecContent,
        runtime_filter_observation: RuntimeFilterSealObservation,
    ) -> Self {
        assert!(
            !matches!(
                runtime_filter_observation,
                RuntimeFilterSealObservation::Absent
            ),
            "present runtime-filter evidence must not be classified absent"
        );
        Self {
            runtime_filter: Some(runtime_filter),
            runtime_filter_observation,
        }
    }

    pub fn runtime_filter(&self) -> Option<&FrozenCodecContent> {
        self.runtime_filter.as_ref()
    }

    pub const fn runtime_filter_observation(&self) -> RuntimeFilterSealObservation {
        self.runtime_filter_observation
    }
}
/// Read-only stop observation borrowed from the original admitted NodeExecution Scope.
/// It grants no release, completion, or resource-retirement authority.
pub trait NodeExecutionMaterializationControl: Sync {
    fn is_stopped(&self) -> bool;
}

/// The host resources of one NodeExecution incarnation. No operation resolves a
/// NodeExecution key again: a delayed job retains its original instance, never a
/// later occupant of the directory. The owning scope must retain this
/// capability until all admitted calls and their reports have actually exited.
pub trait NodeExecutionHostInstance: Send + Sync {
    fn node_execution(&self) -> NodeExecutionRef;

    /// Observe the same Scope's committed stop while installing shared facts.
    /// Already started calls retain their original custody until actual exit.
    fn materialize(
        &self,
        request: SharedFactsRequest<'_>,
        control: &dyn NodeExecutionMaterializationControl,
    ) -> Result<(), NodeRejection>;

    /// Run on a host worker after the last possible RF producer stops.
    /// Hosts without an RF participant publish an explicit absence.
    fn seal_runtime_filter_evidence(&self) -> FinalNodeExecutionEvidence {
        FinalNodeExecutionEvidence::none()
    }

    fn release(&self) -> FinalNodeExecutionEvidence;

    fn advance_shared_domain(
        &self,
        domain: &novarocks_execution_types::task_execution::operation::NodeExecutionDomainUpdate,
    ) -> Result<(), NodeRejection>;
}
pub use novarocks_worker_decisions::node_execution::TaskIngressRetirement;
