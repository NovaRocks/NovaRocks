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

//! Backend-owned sealed runtime-filter installation.
//!
//! This is the participant's decoded deployment authority.  It deliberately
//! separates Execution contracts from Backend-local physical
//! materialization, expected-instance, and routing facts.  In particular it
//! does not retain a Core installation view or a protocol DTO after strict
//! decoding completes.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

use novarocks_cluster_types::UniqueId;
use novarocks_execution::runtime_filter::feedback_domain::MAX_FEEDBACK_DOMAIN_BYTES;
use novarocks_execution::runtime_filter::{
    RuntimeFilterBindingId, RuntimeFilterChannelId, RuntimeFilterConsumerContract,
    RuntimeFilterExecutionContract, RuntimeFilterNullSemantics, RuntimeFilterProducerContract,
};

use crate::runtime_filter::artifact::{ConsumerArtifactProfile, ConsumerProfileId};

use super::{BackendParticipantIdentity, BackendRouteEdgeId, BackendRoutingShard};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum BackendMaterializationOwner {
    DirectSource,
    Aggregator,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum WorkerCoordinatorFeedbackMode {
    Optional,
    EmptyContentDemand,
    RequiredScopePresence,
}

/// Sealed authority for one terminal Coordinator feedback publication.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct WorkerCoordinatorFeedbackPublication {
    task_key: UniqueId,
    publisher_owner: BackendMaterializationOwner,
    contract_digest: [u8; 32],
    max_encoded_domain_bytes: usize,
    mode: WorkerCoordinatorFeedbackMode,
}

impl WorkerCoordinatorFeedbackPublication {
    pub fn new(
        task_key: UniqueId,
        publisher_owner: BackendMaterializationOwner,
        contract_digest: [u8; 32],
        max_encoded_domain_bytes: usize,
    ) -> Result<Self, BackendParticipantInstallError> {
        if max_encoded_domain_bytes == 0 || max_encoded_domain_bytes > MAX_FEEDBACK_DOMAIN_BYTES {
            return Err(BackendParticipantInstallError::InvalidFeedbackPublication);
        }
        Ok(Self {
            task_key,
            publisher_owner,
            contract_digest,
            max_encoded_domain_bytes,
            mode: WorkerCoordinatorFeedbackMode::Optional,
        })
    }

    pub const fn task_key(&self) -> UniqueId {
        self.task_key
    }

    pub const fn publisher_owner(&self) -> BackendMaterializationOwner {
        self.publisher_owner
    }

    pub const fn contract_digest(&self) -> [u8; 32] {
        self.contract_digest
    }

    pub const fn max_encoded_domain_bytes(&self) -> usize {
        self.max_encoded_domain_bytes
    }

    pub fn with_empty_content_demand(mut self, enabled: bool) -> Self {
        self.mode = if enabled {
            WorkerCoordinatorFeedbackMode::EmptyContentDemand
        } else {
            WorkerCoordinatorFeedbackMode::Optional
        };
        self
    }

    pub fn with_required_scope_presence(mut self) -> Result<Self, BackendParticipantInstallError> {
        if self.mode != WorkerCoordinatorFeedbackMode::Optional
            || self.publisher_owner != BackendMaterializationOwner::DirectSource
        {
            return Err(BackendParticipantInstallError::InvalidFeedbackPublication);
        }
        self.mode = WorkerCoordinatorFeedbackMode::RequiredScopePresence;
        Ok(self)
    }

    pub const fn publishes_empty_content_demand(&self) -> bool {
        matches!(self.mode, WorkerCoordinatorFeedbackMode::EmptyContentDemand)
    }

    pub const fn publishes_required_scope_presence(&self) -> bool {
        matches!(
            self.mode,
            WorkerCoordinatorFeedbackMode::RequiredScopePresence
        )
    }

    pub const fn publishes_exact_empty_membership(&self) -> bool {
        !matches!(self.mode, WorkerCoordinatorFeedbackMode::Optional)
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum BackendParticipantInstallError {
    ZeroBudget,
    DuplicateChannel,
    DuplicateBinding,
    DuplicateConsumerRoute,
    EmptyExpectedInstances,
    EmptyConsumerRoutes,
    InvalidFeedbackPublication,
    InvalidMembershipCollection,
}

impl fmt::Display for BackendParticipantInstallError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "invalid Backend runtime-filter participant install: {self:?}"
        )
    }
}

impl std::error::Error for BackendParticipantInstallError {}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct BackendOutboundMaterializationGroup {
    owner: BackendMaterializationOwner,
    profile: ConsumerArtifactProfile,
    route_edge_ids: BTreeSet<BackendRouteEdgeId>,
}

impl BackendOutboundMaterializationGroup {
    pub fn new(
        owner: BackendMaterializationOwner,
        profile: ConsumerArtifactProfile,
        route_edge_ids: impl IntoIterator<Item = BackendRouteEdgeId>,
    ) -> Result<Self, BackendParticipantInstallError> {
        let route_edge_ids: BTreeSet<BackendRouteEdgeId> = route_edge_ids.into_iter().collect();
        if route_edge_ids.is_empty() {
            return Err(BackendParticipantInstallError::EmptyConsumerRoutes);
        }
        Ok(Self {
            owner,
            profile,
            route_edge_ids,
        })
    }

    #[allow(
        dead_code,
        reason = "Retained for staged backend runtime-filter domain and materialization integration."
    )]
    pub const fn owner(&self) -> BackendMaterializationOwner {
        self.owner
    }
    pub const fn profile(&self) -> &ConsumerArtifactProfile {
        &self.profile
    }
    pub const fn route_edge_ids(&self) -> &BTreeSet<BackendRouteEdgeId> {
        &self.route_edge_ids
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct BackendProducerInstall {
    contract: RuntimeFilterProducerContract,
    expected_tasks: BTreeSet<UniqueId>,
    max_contribution_bytes: usize,
}

impl BackendProducerInstall {
    pub fn new(
        contract: RuntimeFilterProducerContract,
        expected_tasks: impl IntoIterator<Item = UniqueId>,
        max_contribution_bytes: usize,
    ) -> Result<Self, BackendParticipantInstallError> {
        let expected_tasks: BTreeSet<UniqueId> = expected_tasks.into_iter().collect();
        if expected_tasks.is_empty() {
            return Err(BackendParticipantInstallError::EmptyExpectedInstances);
        }
        if max_contribution_bytes == 0 {
            return Err(BackendParticipantInstallError::ZeroBudget);
        }
        Ok(Self {
            contract,
            expected_tasks,
            max_contribution_bytes,
        })
    }

    pub const fn contract(&self) -> &RuntimeFilterProducerContract {
        &self.contract
    }
    pub const fn expected_tasks(&self) -> &BTreeSet<UniqueId> {
        &self.expected_tasks
    }
    pub const fn max_contribution_bytes(&self) -> usize {
        self.max_contribution_bytes
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct BackendConsumerInstall {
    contract: RuntimeFilterConsumerContract,
    profile: ConsumerArtifactProfile,
    route_edge_ids: BTreeSet<BackendRouteEdgeId>,
    expected_tasks: BTreeSet<UniqueId>,
}

impl BackendConsumerInstall {
    pub fn new(
        contract: RuntimeFilterConsumerContract,
        profile: ConsumerArtifactProfile,
        route_edge_ids: impl IntoIterator<Item = BackendRouteEdgeId>,
        expected_tasks: impl IntoIterator<Item = UniqueId>,
    ) -> Result<Self, BackendParticipantInstallError> {
        let route_edge_ids: BTreeSet<BackendRouteEdgeId> = route_edge_ids.into_iter().collect();
        let expected_tasks: BTreeSet<UniqueId> = expected_tasks.into_iter().collect();
        if route_edge_ids.is_empty() {
            return Err(BackendParticipantInstallError::EmptyConsumerRoutes);
        }
        if expected_tasks.is_empty() {
            return Err(BackendParticipantInstallError::EmptyExpectedInstances);
        }
        Ok(Self {
            contract,
            profile,
            route_edge_ids,
            expected_tasks,
        })
    }

    pub const fn contract(&self) -> &RuntimeFilterConsumerContract {
        &self.contract
    }
    pub const fn profile(&self) -> &ConsumerArtifactProfile {
        &self.profile
    }
    pub const fn route_edge_ids(&self) -> &BTreeSet<BackendRouteEdgeId> {
        &self.route_edge_ids
    }
    pub const fn expected_tasks(&self) -> &BTreeSet<UniqueId> {
        &self.expected_tasks
    }
}

/// Final uses of an ordinary join's task result. Only the separately
/// installed publication gives this participant authority to report it.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct BackendMembershipCollection {
    pub broadcast: bool,
    pub remote_aggregator: bool,
    pub max_feedback_bytes: usize,
    pub feedback_bounds: bool,
    pub max_artifact_bytes: usize,
    pub max_result_bytes: usize,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct BackendChannelInstall {
    channel_id: RuntimeFilterChannelId,
    execution_contract: RuntimeFilterExecutionContract,
    max_artifact_bytes: usize,
    /// Absent on a participant that only consumes the filter.
    producer: Option<BackendProducerInstall>,
    consumers: BTreeMap<RuntimeFilterBindingId, BackendConsumerInstall>,
    outbound_materialization_groups:
        BTreeMap<ConsumerProfileId, BackendOutboundMaterializationGroup>,
    coordinator_feedback_publication: Option<WorkerCoordinatorFeedbackPublication>,
    membership_collection: Option<BackendMembershipCollection>,
}

impl BackendChannelInstall {
    pub fn new(
        channel_id: RuntimeFilterChannelId,
        execution_contract: RuntimeFilterExecutionContract,
        max_artifact_bytes: usize,
        producer: Option<BackendProducerInstall>,
        consumers: impl IntoIterator<Item = BackendConsumerInstall>,
        outbound_materialization_groups: impl IntoIterator<Item = BackendOutboundMaterializationGroup>,
    ) -> Result<Self, BackendParticipantInstallError> {
        if max_artifact_bytes == 0 {
            return Err(BackendParticipantInstallError::ZeroBudget);
        }
        let producer_binding = producer
            .as_ref()
            .map(|producer| producer.contract().binding_id());
        let mut consumer_map = BTreeMap::new();
        let mut routes = BTreeSet::new();
        for consumer in consumers {
            let binding_id = consumer.contract().binding_id();
            if producer_binding == Some(binding_id)
                || consumer_map.insert(binding_id, consumer.clone()).is_some()
            {
                return Err(BackendParticipantInstallError::DuplicateBinding);
            }
            if consumer
                .route_edge_ids()
                .iter()
                .any(|route| !routes.insert(*route))
            {
                return Err(BackendParticipantInstallError::DuplicateConsumerRoute);
            }
        }
        let mut groups = BTreeMap::new();
        for group in outbound_materialization_groups {
            if groups.insert(group.profile().id(), group).is_some() {
                return Err(BackendParticipantInstallError::DuplicateConsumerRoute);
            }
        }
        Ok(Self {
            channel_id,
            execution_contract,
            max_artifact_bytes,
            producer,
            consumers: consumer_map,
            outbound_materialization_groups: groups,
            coordinator_feedback_publication: None,
            membership_collection: None,
        })
    }

    /// Called after installing any publisher on this participant.
    pub fn with_membership_collection(
        mut self,
        broadcast: bool,
        remote_aggregator: bool,
        max_feedback_bytes: usize,
        feedback_bounds: bool,
    ) -> Result<Self, BackendParticipantInstallError> {
        let invalid = BackendParticipantInstallError::InvalidMembershipCollection;
        let producer = self.producer.as_ref().ok_or(invalid)?;
        if !matches!(
            self.execution_contract,
            RuntimeFilterExecutionContract::Membership(_)
        ) || max_feedback_bytes > MAX_FEEDBACK_DOMAIN_BYTES
            || (feedback_bounds && max_feedback_bytes == 0)
        {
            return Err(invalid);
        }
        let publication = self.coordinator_feedback_publication.as_ref();
        if remote_aggregator {
            if broadcast
                || publication.is_some()
                || !self.outbound_materialization_groups.is_empty()
            {
                return Err(invalid);
            }
        } else if publication.map_or(
            0,
            WorkerCoordinatorFeedbackPublication::max_encoded_domain_bytes,
        ) != max_feedback_bytes
            || publication
                .is_some_and(WorkerCoordinatorFeedbackPublication::publishes_exact_empty_membership)
            || (broadcast
                && self
                    .outbound_materialization_groups
                    .values()
                    .any(|group| group.owner() != BackendMaterializationOwner::DirectSource))
        {
            return Err(invalid);
        }
        self.membership_collection = Some(BackendMembershipCollection {
            broadcast,
            remote_aggregator,
            max_feedback_bytes,
            feedback_bounds,
            max_artifact_bytes: self.max_artifact_bytes,
            max_result_bytes: producer.max_contribution_bytes(),
        });
        Ok(self)
    }

    pub const fn membership_collection(&self) -> Option<BackendMembershipCollection> {
        self.membership_collection
    }

    pub fn with_coordinator_feedback_publication(
        mut self,
        publication: WorkerCoordinatorFeedbackPublication,
    ) -> Result<Self, BackendParticipantInstallError> {
        let RuntimeFilterExecutionContract::Membership(schema) = &self.execution_contract else {
            return Err(BackendParticipantInstallError::InvalidFeedbackPublication);
        };
        let invalid = BackendParticipantInstallError::InvalidFeedbackPublication;
        let producer = self.producer.as_ref().ok_or(invalid)?;
        if !producer.expected_tasks().contains(&publication.task_key())
            || schema.digest() != publication.contract_digest()
        {
            return Err(invalid);
        }
        if publication.publishes_exact_empty_membership()
            && schema.null_semantics() != RuntimeFilterNullSemantics::NullSafeEqual
        {
            return Err(invalid);
        }
        if publication.publishes_required_scope_presence() {
            if schema.key_data_type() != &arrow::datatypes::DataType::Boolean
                || schema.value_type().is_none_or(|ty| ty.nullable())
                || producer.expected_tasks().len() != 1
                || !self.consumers.is_empty()
                || !self.outbound_materialization_groups.is_empty()
            {
                return Err(invalid);
            }
        } else if !self
            .outbound_materialization_groups
            .values()
            .any(|group| group.owner() == publication.publisher_owner())
        {
            return Err(invalid);
        }
        self.coordinator_feedback_publication = Some(publication);
        Ok(self)
    }

    pub const fn channel_id(&self) -> RuntimeFilterChannelId {
        self.channel_id
    }
    pub const fn execution_contract(&self) -> &RuntimeFilterExecutionContract {
        &self.execution_contract
    }
    pub const fn max_artifact_bytes(&self) -> usize {
        self.max_artifact_bytes
    }
    pub const fn producer(&self) -> Option<&BackendProducerInstall> {
        self.producer.as_ref()
    }
    /// The producer binding, if any, followed by the consumer bindings.
    pub fn binding_ids(&self) -> impl Iterator<Item = RuntimeFilterBindingId> + '_ {
        self.producer
            .iter()
            .map(|producer| producer.contract().binding_id())
            .chain(self.consumers.keys().copied())
    }
    pub const fn consumers(&self) -> &BTreeMap<RuntimeFilterBindingId, BackendConsumerInstall> {
        &self.consumers
    }
    pub const fn outbound_materialization_groups(
        &self,
    ) -> &BTreeMap<ConsumerProfileId, BackendOutboundMaterializationGroup> {
        &self.outbound_materialization_groups
    }
    pub const fn coordinator_feedback_publication(
        &self,
    ) -> Option<&WorkerCoordinatorFeedbackPublication> {
        self.coordinator_feedback_publication.as_ref()
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct BackendParticipantInstall {
    participant: BackendParticipantIdentity,
    local_participant_id: u32,
    channels: BTreeMap<RuntimeFilterChannelId, BackendChannelInstall>,
    routing: BackendRoutingShard,
}

impl BackendParticipantInstall {
    pub fn new(
        participant: BackendParticipantIdentity,
        local_participant_id: u32,
        channels: impl IntoIterator<Item = BackendChannelInstall>,
        routing: BackendRoutingShard,
    ) -> Result<Self, BackendParticipantInstallError> {
        let mut by_id = BTreeMap::new();

        let invalid = BackendParticipantInstallError::InvalidFeedbackPublication;
        for channel in channels {
            if let Some(publication) = channel.coordinator_feedback_publication() {
                let producer = channel.producer().ok_or(invalid)?;
                if routing.participant() != participant
                    || routing.local_participant_id() != local_participant_id
                    || !routing.permits_feedback(
                        channel.channel_id(),
                        producer.contract().binding_id(),
                        publication.task_key(),
                        publication.publishes_required_scope_presence(),
                    )
                {
                    return Err(invalid);
                }
            }
            if by_id.insert(channel.channel_id(), channel).is_some() {
                return Err(BackendParticipantInstallError::DuplicateChannel);
            }
        }
        Ok(Self {
            participant,
            local_participant_id,
            channels: by_id,
            routing,
        })
    }

    pub const fn participant(&self) -> BackendParticipantIdentity {
        self.participant
    }

    pub const fn local_participant_id(&self) -> u32 {
        self.local_participant_id
    }
    pub const fn channels(&self) -> &BTreeMap<RuntimeFilterChannelId, BackendChannelInstall> {
        &self.channels
    }
    pub const fn routing(&self) -> &BackendRoutingShard {
        &self.routing
    }
}
