// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

//! Check the private installation, sealing and resource custody of one actual instance.

use super::{QueryExecutionResourceSnapshot, WorkerNodeExecutionHost};

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Barrier, Mutex};

use novarocks_connector_api::connector::{
    ConnectorExecutionRoleBinding, ConnectorExecutionRoleBindingFactory,
    ConnectorMaterializationError, ConnectorMaterializationErrorClass,
    ConnectorMaterializationRetryDisposition, NormalizedCatalogProperties,
};
use novarocks_connector_api::connector::{
    CredentialLeaseDescriptor, CredentialLeaseProvider, StorageAccessRequest,
};
use novarocks_connector_types::{
    CatalogHandle, CatalogName, CatalogProperties, CatalogVersion, ConnectorName,
    StorageAccessDomainId, StorageCredentialScope,
};
use novarocks_execution_types::ConfidentialContent;
use novarocks_execution_types::task_execution::domain::{
    CodecOwnedContent, CredentialDomainId, CredentialEpoch, DomainVersion,
};
use novarocks_execution_types::task_execution::identity::NodeExecutionRef;
use novarocks_execution_types::task_execution::operation::{
    CredentialUpdate, NodeExecutionDomainUpdate,
};
use novarocks_execution_types::task_execution::status::TaskFailureCategory;
use novarocks_execution_types::{AttemptId, QueryExecutionId, QueryId};
use novarocks_proto::{filter, novarocks as proto};
use novarocks_rpc_codec::FieldPath;
use novarocks_rpc_codec::catalog::CatalogSet;
use novarocks_rpc_codec::domain::{WireContent, WireCredential};
use novarocks_rpc_codec::lifecycle::encode_credential_lease_descriptor;

use super::super::execution_host::TaskNodeExecutionFacts;
use crate::execution_test_support::test_worker_runtime;
use crate::runtime_filter_install::DecodedRuntimeFilterContribution;
use crate::runtime_filter_participant::{
    RuntimeFilterParticipant, WorkerRuntimeFilterParticipantFactory,
};
use crate::task_shared_facts::final_runtime_filter_telemetry;
use crate::worker_task_execution::tests::node_fixture::{
    NodeExecutionContents, RpcNodePreparation,
};
use crate::{RuntimeFilterContractError, RuntimeFilterContractErrorCode};
use novarocks_execution_types::task_execution::identity::TaskIdentity;
use novarocks_worker::SharedFactsRequest;
use novarocks_worker::{CatalogManager, ConnectorExecutionRoleBindingFactorySet};
use novarocks_worker::{
    NodeExecutionHostInstance, NodeExecutionMaterializationControl, NodeRejection,
    SharedHostFactory,
};

const ANNOUNCED_SCOPE: &str = "s3://bucket/a";
const ROTATED_SCOPE: &str = "s3://bucket/b";

// ---------------------------------------------------------------- identity

fn execution_id(attempt: u64) -> QueryExecutionId {
    QueryExecutionId::new(
        QueryId::new(0x5245_4553, 11),
        AttemptId::new(attempt).expect("nonzero attempt"),
    )
    .expect("legal execution id")
}

fn node_execution(attempt: u64) -> NodeExecutionRef {
    NodeExecutionRef::new(
        execution_id(attempt),
        novarocks_cluster_types::testkit::coordinator_process_id(),
        novarocks_cluster_types::testkit::worker_process_id(),
    )
}

// ---------------------------------------------------------------- catalogs

fn catalog_owner() -> CatalogHandle {
    CatalogHandle::new(
        CatalogName::try_from_canonical("catalog.analytics").expect("catalog id"),
        CatalogVersion::from_bytes([7; 32]),
    )
}

fn catalog_properties() -> CatalogProperties {
    CatalogProperties::new(
        catalog_owner(),
        ConnectorName::parse("iceberg").expect("static connector name"),
        1,
        vec![],
        vec![],
    )
    .expect("legal catalog properties")
}

fn catalog_payload(catalogs: Vec<CatalogProperties>) -> Arc<dyn CodecOwnedContent> {
    let set = CatalogSet::new(catalogs).expect("legal catalog set");
    Arc::new(WireContent::new(b"catalog", set.as_proto().clone()))
}

fn query_options_payload() -> Arc<dyn CodecOwnedContent> {
    Arc::new(WireContent::new(
        b"query-options",
        proto::QueryOptions::default(),
    ))
}

/// A binding factory whose behaviour the test drives.
struct ScriptedFactory {
    fail: AtomicBool,
    /// Released once the factory is inside a bind, so a test can act while
    /// an install is genuinely in flight.
    entered: Mutex<Option<Arc<Barrier>>>,
    proceed: Mutex<Option<Arc<Barrier>>>,
    binds: AtomicUsize,
}

impl ScriptedFactory {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            fail: AtomicBool::new(false),
            entered: Mutex::new(None),
            proceed: Mutex::new(None),
            binds: AtomicUsize::new(0),
        })
    }
}

impl ConnectorExecutionRoleBindingFactory for ScriptedFactory {
    fn connector_name(&self) -> ConnectorName {
        ConnectorName::parse("iceberg").expect("static connector name")
    }

    fn bind(
        &self,
        properties: &NormalizedCatalogProperties,
    ) -> Result<ConnectorExecutionRoleBinding, ConnectorMaterializationError> {
        self.binds.fetch_add(1, Ordering::SeqCst);
        let entered = self.entered.lock().expect("entered gate").clone();
        if let Some(entered) = entered {
            entered.wait();
        }
        let proceed = self.proceed.lock().expect("proceed gate").clone();
        if let Some(proceed) = proceed {
            proceed.wait();
        }
        if self.fail.load(Ordering::SeqCst) {
            return Err(ConnectorMaterializationError::new(
                ConnectorMaterializationErrorClass::Unavailable,
                ConnectorMaterializationRetryDisposition::Transient,
                "scripted catalog materialization failure",
            ));
        }
        ConnectorExecutionRoleBinding::try_new(properties.clone(), None, None).map_err(Into::into)
    }
}

// --------------------------------------------------------- runtime filters

fn lifecycle_options() -> filter::RuntimeFilterQueryLifecycleOptions {
    filter::RuntimeFilterQueryLifecycleOptions {
        transport_retry_interval_ms: 1,
        transport_max_attempts: 1,
        transport_deadline_ms: 1,
    }
}

/// The producer binding `participant_contribution` installs.
const FILTER_BINDING: u32 = 3;
const FILTER_CHANNEL: u32 = 11;

/// The two tasks of the installed roster, and one it does not name.
fn filter_task(number: i64) -> novarocks_cluster_types::UniqueId {
    novarocks_cluster_types::UniqueId::new(4, number)
}

/// A participant that produces one BIGINT membership from tasks 5 and 6.
fn participant_contribution(attempt: u64) -> proto::RuntimeFilterContribution {
    let contract = crate::runtime_filter_install::typed_domain_creation_tests::domain(
        &novarocks_functions::FunctionValueType::new(arrow::datatypes::DataType::Int64, false),
    );
    let channel = filter::RuntimeFilterChannelDeployment {
        channel_id: FILTER_CHANNEL,
        logical_domain: Some(filter::RuntimeFilterLogicalDomain {
            value_type: contract
                .logical_domain
                .as_ref()
                .and_then(|domain| domain.value_type),
            contract: Some(contract),
            execution_types: None,
        }),
        policy: Some(filter::RuntimeFilterPolicyRequirement {
            max_contribution_bytes: 1024,
            max_artifact_bytes: 4096,
            collection: filter::RuntimeFilterCollection::Contributions as i32,
            max_feedback_bytes: 0,
            feedback_bounds: false,
        }),
        producer: Some(filter::RuntimeFilterProducerDeployment {
            binding_id: FILTER_BINDING,
            expected_tasks: [filter_task(5), filter_task(6)]
                .map(|task| novarocks_proto::common::UniqueId {
                    hi: task.high(),
                    lo: task.low(),
                })
                .to_vec(),
        }),
        ..Default::default()
    };
    proto::RuntimeFilterContribution {
        participant_id: u32::try_from(attempt).expect("small attempt"),
        lifecycle: Some(lifecycle_options()),
        install: Some(filter::RuntimeFilterParticipantInstall {
            core_channels: vec![channel],
            routing_channels: Vec::new(),
        }),
    }
}

/// The installed filter opens for the tasks of its roster and for no other.
fn assert_filter_opens_only_for_its_roster(fixture: &Fixture, execution: QueryExecutionId) {
    use novarocks_execution::runtime_filter::{
        RuntimeFilterBindOutcome, RuntimeFilterBindingId, RuntimeFilterChannelId,
        RuntimeFilterExecutionContract, RuntimeFilterMembershipSchema, RuntimeFilterNullSemantics,
        RuntimeFilterProducerContract, RuntimeFilterProducerOpenRequest,
    };
    let bindings = std::collections::BTreeSet::from([FILTER_BINDING]);
    let session = |task| {
        fixture
            .host
            .runtime_filter_session_for_bindings(execution, task, &bindings)
    };
    let contract = RuntimeFilterProducerContract::membership(
        RuntimeFilterBindingId::new(FILTER_BINDING),
        RuntimeFilterChannelId::new(FILTER_CHANNEL),
        RuntimeFilterExecutionContract::Membership(
            RuntimeFilterMembershipSchema::new_value_typed_observed::<Box<dyn std::error::Error>>(
                novarocks_functions::FunctionValueType::new(
                    arrow::datatypes::DataType::Int64,
                    false,
                ),
                RuntimeFilterNullSemantics::NeverMatches,
                |_| Ok(()),
                |_| Ok(()),
            )
            .unwrap(),
        ),
    )
    .unwrap();
    let opened = session(filter_task(5))
        .expect("a task of the roster is answered")
        .expect("its program binds one filter")
        .open_producer(RuntimeFilterProducerOpenRequest::new(contract, 1))
        .expect("a task of the roster opens its producer");
    assert!(matches!(opened, RuntimeFilterBindOutcome::Bound(_)));
    let refusal = session(filter_task(7))
        .err()
        .expect("a task outside the roster is refused");
    assert_eq!(
        refusal.code(),
        RuntimeFilterContractErrorCode::InvalidContract
    );
}

/// The one representation of "this backend installs no participant".
fn no_contribution() -> proto::RuntimeFilterContribution {
    proto::RuntimeFilterContribution::default()
}

fn filter_payload(contribution: proto::RuntimeFilterContribution) -> Arc<dyn CodecOwnedContent> {
    Arc::new(WireContent::new(b"contribution", contribution))
}

/// What a test observes about participant installs and closes.
///
/// It is shared rather than owned by the factory because the close hook
/// outlives the call that built it: the participant carries the hook, and
/// the host may close it long after `install` returned.
#[derive(Default)]
struct FilterLedger {
    installs: AtomicUsize,
    closes: AtomicUsize,
    fail_close: AtomicBool,
}

/// Wraps the real factory so a test can count installs and fail a close.
struct RecordingFilterFactory {
    ledger: Arc<FilterLedger>,
    #[cfg(novarocks_dev_controls)]
    inbound: Mutex<Option<crate::runtime_filter::domain::BackendParticipantInstall>>,
}

impl RecordingFilterFactory {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            ledger: Arc::new(FilterLedger::default()),
            #[cfg(novarocks_dev_controls)]
            inbound: Mutex::new(None),
        })
    }
}

impl RecordingFilterFactory {
    fn install(
        &self,
        execution_id: QueryExecutionId,
        contribution: DecodedRuntimeFilterContribution,
        work: crate::runtime_filter_sender::RuntimeFilterLaunch,
    ) -> Result<Arc<RuntimeFilterParticipant>, RuntimeFilterContractError> {
        self.ledger.installs.fetch_add(1, Ordering::SeqCst);
        #[cfg(novarocks_dev_controls)]
        let contribution = match self.inbound.lock().unwrap().take() {
            Some(install) => DecodedRuntimeFilterContribution {
                install,
                ..contribution
            },
            None => contribution,
        };
        let participant = WorkerRuntimeFilterParticipantFactory::new(
            crate::runtime_filter_test_support::local_sender(),
        )
        .install(execution_id, contribution, work)?;
        let ledger = Arc::clone(&self.ledger);
        Ok(
            participant.with_close_hook_for_test(Arc::new(move |_participant, _reason| {
                ledger.closes.fetch_add(1, Ordering::SeqCst);
                if ledger.fail_close.load(Ordering::SeqCst) {
                    return Err(RuntimeFilterContractError::new(
                        RuntimeFilterContractErrorCode::ParticipantClosed,
                        "scripted runtime filter close failure",
                    ));
                }
                Ok(())
            })),
        )
    }
}

// ------------------------------------------------------------- credentials

fn lease_id(seed: u8) -> novarocks_connector_api::connector::CredentialLeaseId {
    novarocks_connector_api::connector::CredentialLeaseId::try_from_bytes([seed; 16])
        .expect("legal lease id")
}

fn prefix(value: &str) -> StorageCredentialScope {
    StorageCredentialScope::try_from_prefix(value).expect("legal prefix")
}

fn live_until() -> u64 {
    u64::try_from(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("clock after epoch")
            .as_millis(),
    )
    .expect("representable")
        + 600_000
}

fn credential(epoch: u64, scope: &str, not_after: u64) -> CredentialUpdate {
    let descriptor = encode_credential_lease_descriptor(
        &CredentialLeaseDescriptor::try_new(
            lease_id(1),
            epoch,
            catalog_owner(),
            CredentialLeaseProvider::S3,
            novarocks_connector_api::connector::CredentialSetBinding {
                set_id: novarocks_connector_api::connector::CredentialSetId::from_bytes([6; 16]),
                ordinal: 0,
                refresh_enabled: true,
                source: novarocks_connector_api::connector::CredentialSource::RoleLocal,
            },
            vec![prefix(scope)],
            Some(i64::try_from(not_after).unwrap()),
            None,
            StorageAccessDomainId::from_bytes([8; 32]),
        )
        .expect("legal descriptor"),
    );
    let material = Arc::new(
        WireCredential::decode(&[descriptor], FieldPath::root("credential"))
            .expect("legal rotation"),
    );
    CredentialUpdate::new(
        CredentialDomainId::new(1),
        CredentialEpoch::new(epoch).expect("nonzero epoch"),
        material as Arc<dyn ConfidentialContent>,
    )
}

fn empty_credential() -> CredentialUpdate {
    let material = Arc::new(
        WireCredential::decode(&[], FieldPath::root("credential"))
            .expect("an empty rotation is legal"),
    );
    CredentialUpdate::new(
        CredentialDomainId::new(1),
        CredentialEpoch::FIRST,
        material as Arc<dyn ConfidentialContent>,
    )
}

fn storage_request(location: &str) -> StorageAccessRequest {
    StorageAccessRequest::try_new(
        catalog_owner(),
        novarocks_connector_api::connector::CredentialSetId::from_bytes([6; 16]),
        location,
    )
    .expect("legal storage request")
}

// ------------------------------------------------------------------- fixture

struct Fixture {
    host: Arc<WorkerNodeExecutionHost>,
    catalog_manager: Arc<CatalogManager<ConnectorExecutionRoleBinding>>,
    catalog_factory: Arc<ScriptedFactory>,
    filter_factory: Arc<RecordingFilterFactory>,
    owners: Mutex<BTreeMap<NodeExecutionRef, novarocks_worker::FilterSenders>>,
    instances: Mutex<BTreeMap<NodeExecutionRef, Arc<dyn NodeExecutionHostInstance>>>,
}

impl Fixture {
    fn new() -> Self {
        Self::with_catalog_config(novarocks_worker::CatalogManagerConfig::default())
    }
    fn with_catalog_config(config: novarocks_worker::CatalogManagerConfig) -> Self {
        Self::with_policies(config, None)
    }

    fn with_policies(
        config: novarocks_worker::CatalogManagerConfig,
        node_limit: Option<std::num::NonZeroU64>,
    ) -> Self {
        let catalog_factory = ScriptedFactory::new();
        let filter_factory = RecordingFilterFactory::new();
        let catalog_manager = Arc::new(
            CatalogManager::<ConnectorExecutionRoleBinding>::try_new(config)
                .expect("the fixture declares a valid catalog policy"),
        );
        let factories = Arc::new(
            ConnectorExecutionRoleBindingFactorySet::try_new([
                Arc::clone(&catalog_factory) as Arc<dyn ConnectorExecutionRoleBindingFactory>
            ])
            .expect("legal factory set"),
        );
        let filter_installer = Arc::clone(&filter_factory);
        let queries = match node_limit {
            Some(limit) => crate::query_resources::QueryResources::new(Arc::new(
                novarocks_memory::LocalMemoryManager::for_worker(128 << 20, 32 << 20, limit.get())
                    .unwrap(),
            )),
            None => crate::query_resources::QueryResources::new(
                crate::execution_test_support::test_local_memory(),
            ),
        };
        let host = Arc::new(WorkerNodeExecutionHost::new(
            queries,
            Arc::clone(&catalog_manager),
            factories,
            Arc::new(move |execution_id, contribution, work| {
                filter_installer.install(execution_id, contribution, work)
            }),
            test_worker_runtime(),
            std::sync::Weak::new(),
        ));
        assert!(
            host.lookup
                .set(super::Lookup::Fixture(IsolatedNodes::default()))
                .is_ok()
        );
        Self {
            host,
            catalog_manager,
            catalog_factory,
            filter_factory,
            owners: Mutex::new(BTreeMap::new()),
            instances: Mutex::new(BTreeMap::new()),
        }
    }

    fn create_instance(
        &self,
        node_execution: NodeExecutionRef,
    ) -> Result<Arc<dyn NodeExecutionHostInstance>, NodeRejection> {
        let senders = novarocks_worker::FilterSenders::for_test();
        let instance = self.host.clone().create(node_execution, senders.clone())?;
        if let Some(previous) = self.owners.lock().unwrap().insert(node_execution, senders) {
            test_worker_runtime().block_on(previous.join());
        }
        Ok(instance)
    }

    fn release(
        &self,
        node_execution: NodeExecutionRef,
    ) -> novarocks_worker::FinalNodeExecutionEvidence {
        let instance = self.instances.lock().unwrap().get(&node_execution).cloned();
        match instance {
            Some(instance) => instance.release(),
            None => panic!("missing instance"),
        }
    }

    fn advance_shared_domain(
        &self,
        node_execution: NodeExecutionRef,
        domain: &NodeExecutionDomainUpdate,
    ) -> Result<(), NodeRejection> {
        let instance = self.instances.lock().unwrap().get(&node_execution).cloned();
        instance
            .expect("the writer advances an established instance")
            .advance_shared_domain(domain)
    }

    fn establish(
        &self,
        node_execution: NodeExecutionRef,
        catalogs: Vec<CatalogProperties>,
        contribution: proto::RuntimeFilterContribution,
        credential: &CredentialUpdate,
    ) -> Result<(), NodeRejection> {
        self.establish_with_options(
            node_execution,
            catalogs,
            contribution,
            proto::QueryOptions::default(),
            credential,
        )
    }

    fn establish_with_options(
        &self,
        node_execution: NodeExecutionRef,
        catalogs: Vec<CatalogProperties>,
        contribution: proto::RuntimeFilterContribution,
        query_options: proto::QueryOptions,
        credential: &CredentialUpdate,
    ) -> Result<(), NodeRejection> {
        let catalog = catalog_payload(catalogs);
        let filter = filter_payload(contribution);
        let options: Arc<dyn CodecOwnedContent> =
            Arc::new(WireContent::new(b"query-options", query_options));
        let instance = {
            let mut instances = self.instances.lock().unwrap();
            if let Some(instance) = instances.get(&node_execution) {
                instance.clone()
            } else {
                let instance = self.create_instance(node_execution)?;
                instances.insert(node_execution, instance.clone());
                instance
            }
        };
        struct Active;
        impl NodeExecutionMaterializationControl for Active {
            fn is_stopped(&self) -> bool {
                false
            }
        }
        instance.materialize(
            SharedFactsRequest::new(
                node_execution,
                &catalog,
                &filter,
                &options,
                credential,
                &crate::connector_scan_test_support::test_support::operation_identity(),
            ),
            &Active,
        )
    }

    fn query_leases(&self) -> usize {
        self.catalog_manager.pin_snapshot().query_pins
    }

    fn handle_leases(&self) -> usize {
        self.catalog_manager.pin_snapshot().handle_pins
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let instances = std::mem::take(self.instances.get_mut().unwrap());
        for instance in instances.values() {
            drop(instance.release());
        }
        drop(instances);
        let owners = std::mem::take(self.owners.get_mut().unwrap());
        let runtime = test_worker_runtime();
        for owner in owners.into_values() {
            runtime.block_on(owner.join());
        }
    }
}

// ----------------------------------------------------------------- tests

fn materialize_instance(
    instance: &Arc<dyn NodeExecutionHostInstance>,
    node_execution: NodeExecutionRef,
    catalogs: Vec<CatalogProperties>,
    credential: &CredentialUpdate,
) -> Result<(), NodeRejection> {
    materialize_instance_with_catalogs(
        instance,
        node_execution,
        &catalog_payload(catalogs),
        credential,
    )
}

struct Active;
impl NodeExecutionMaterializationControl for Active {
    fn is_stopped(&self) -> bool {
        false
    }
}

fn materialize_instance_with_catalogs(
    instance: &Arc<dyn NodeExecutionHostInstance>,
    node_execution: NodeExecutionRef,
    catalog: &Arc<dyn CodecOwnedContent>,
    credential: &CredentialUpdate,
) -> Result<(), NodeRejection> {
    let filter = filter_payload(no_contribution());
    let options = query_options_payload();
    instance.materialize(
        SharedFactsRequest::new(
            node_execution,
            catalog,
            &filter,
            &options,
            credential,
            &crate::connector_scan_test_support::test_support::operation_identity(),
        ),
        &Active,
    )
}

#[test]
fn node_execution_refuses_unavailable_static_catalogs_before_connector_setup() {
    use novarocks_execution_types::CatalogManagementMode;
    use novarocks_execution_types::descriptor::CATALOG_NOT_AVAILABLE_REASON;
    use novarocks_execution_types::failure::{FailureClass, FailureFact, FailureProjection};
    use novarocks_rpc_codec::catalog::NodeExecutionCatalogAssignment;
    use novarocks_rpc_codec::domain::MANAGED_CATALOG_DOMAIN_TAG;
    use novarocks_worker::{StaticCatalogDefinitionError, StaticCatalogDefinitions};

    let mut fixture = Fixture::new();
    let local = catalog_owner();
    let properties = NormalizedCatalogProperties::try_new(catalog_properties()).unwrap();
    let binding = ConnectorExecutionRoleBinding::try_new(properties, None, None).unwrap();
    let definitions =
        StaticCatalogDefinitions::try_new([(local.clone(), Arc::new(binding))]).unwrap();
    fixture.catalog_manager = Arc::new(
        CatalogManager::try_new(novarocks_worker::CatalogManagerConfig::default())
            .unwrap()
            .with_static_catalogs(definitions),
    );
    let host = Arc::get_mut(&mut fixture.host).unwrap();
    host.catalog_manager = Arc::clone(&fixture.catalog_manager);
    host.catalog_management_mode = Some(CatalogManagementMode::Static);

    let missing = CatalogHandle::new(
        CatalogName::try_from_canonical("catalog.missing").unwrap(),
        local.version(),
    );
    let wrong_version = CatalogHandle::new(
        local.catalog_name().clone(),
        CatalogVersion::from_bytes([8; 32]),
    );
    // A valid local definition does not grant a different catalog generation
    // any right to install overrides, even with otherwise empty S3 material.
    let identity = node_execution(3);
    let instance = fixture
        .host
        .clone()
        .create_instance(identity, novarocks_worker::FilterSenders::for_test())
        .unwrap();
    let assigned: Arc<dyn CodecOwnedContent> = Arc::new(WireContent::new(
        MANAGED_CATALOG_DOMAIN_TAG,
        NodeExecutionCatalogAssignment::Static(vec![local.clone()]).into_proto(),
    ));
    let login = novarocks_connector_types::LoginOverride {
        user: Some("reader".into()),
        password: None,
    };
    let material = WireCredential::decode(&[], FieldPath::root("credential"))
        .unwrap()
        .with_query_credentials(novarocks_connector_types::QueryCredentials::new(
            [(wrong_version.clone(), login)].into(),
        ));
    let update = CredentialUpdate::new(
        CredentialDomainId::new(1),
        CredentialEpoch::FIRST,
        Arc::new(material),
    );
    let rejected = instance
        .install_facts(
            SharedFactsRequest::new(
                identity,
                &assigned,
                &filter_payload(no_contribution()),
                &query_options_payload(),
                &update,
                &crate::connector_scan_test_support::test_support::operation_identity(),
            ),
            &Active,
        )
        .unwrap_err();
    assert!(matches!(
        crate::execution_test_support::find_source::<super::CatalogAuthorityFailure>(&rejected),
        Some(super::CatalogAuthorityFailure::CredentialOwner)
    ));
    drop(instance.release());

    let cases = [
        (
            1,
            missing.clone(),
            StaticCatalogDefinitionError::Missing(missing),
        ),
        (
            2,
            wrong_version.clone(),
            StaticCatalogDefinitionError::VersionMismatch {
                required: wrong_version,
                local_version: local.version(),
            },
        ),
    ];
    for (attempt, required, expected) in cases {
        let identity = node_execution(attempt);
        let instance = fixture
            .host
            .clone()
            .create_instance(identity, novarocks_worker::FilterSenders::for_test())
            .unwrap();
        let catalog: Arc<dyn CodecOwnedContent> = Arc::new(WireContent::new(
            MANAGED_CATALOG_DOMAIN_TAG,
            NodeExecutionCatalogAssignment::Static(vec![required]).into_proto(),
        ));
        // Only the execution host can inspect the original catalog failure.
        let original = instance
            .install_facts(
                SharedFactsRequest::new(
                    identity,
                    &catalog,
                    &filter_payload(no_contribution()),
                    &query_options_payload(),
                    &empty_credential(),
                    &crate::connector_scan_test_support::test_support::operation_identity(),
                ),
                &Active,
            )
            .unwrap_err();
        assert!(matches!(
            crate::execution_test_support::find_source::<super::CatalogAuthorityFailure>(&original),
            Some(super::CatalogAuthorityFailure::Static(error)) if error == &expected
        ));
        let detail = original.detail().clone();
        let refusal = NodeRejection::from(original);
        assert_eq!(refusal.category(), TaskFailureCategory::Execution);
        assert_eq!(
            refusal.failure_fact(),
            FailureFact::new(FailureClass::Dependency, CATALOG_NOT_AVAILABLE_REASON),
        );
        assert_eq!(refusal.detail(), &detail);
        assert!(std::error::Error::source(&refusal).is_none());
        assert_eq!(fixture.query_leases(), 0);
        assert_eq!(fixture.catalog_factory.binds.load(Ordering::SeqCst), 0);
        assert!(
            fixture
                .host
                .node_execution_resources(identity.query_execution_id())
                .is_err()
        );
        drop(instance.release());
    }
}

#[test]
fn original_scope_stop_prevents_a_cold_bind_before_physical_release() {
    struct Stopped;
    impl NodeExecutionMaterializationControl for Stopped {
        fn is_stopped(&self) -> bool {
            true
        }
    }
    let fixture = Fixture::new();
    let identity = node_execution(91_003);
    let instance = fixture.create_instance(identity).unwrap();
    assert!(!fixture.host.lookup(identity).unwrap().is_released());
    let catalogs = catalog_payload(vec![catalog_properties()]);
    let filter = filter_payload(no_contribution());
    let options = query_options_payload();
    let credential = credential(1, ANNOUNCED_SCOPE, live_until());
    let result = instance.materialize(
        SharedFactsRequest::new(
            identity,
            &catalogs,
            &filter,
            &options,
            &credential,
            &crate::connector_scan_test_support::test_support::operation_identity(),
        ),
        &Stopped,
    );
    assert!(result.is_err());
    assert_eq!(fixture.catalog_factory.binds.load(Ordering::SeqCst), 0);
    assert_eq!(fixture.query_leases(), 0);
    // The original capability still owns the actual release and disposal.
    let _evidence = instance.release();
    drop(instance);
    assert!(fixture.host.lookup(identity).is_none());
}

#[test]
fn an_instance_is_registered_once_and_release_before_materialization_cannot_reopen_it() {
    let fixture = Fixture::new();
    let identity = node_execution(91_001);
    let instance = fixture.create_instance(identity).unwrap();
    assert_eq!(instance.node_execution(), identity);
    assert!(fixture.create_instance(identity).is_err());
    let other_reference = NodeExecutionRef::new(
        identity.query_execution_id(),
        novarocks_cluster_types::testkit::coordinator_process_id(),
        identity.worker_process_id(),
    );
    assert!(fixture.create_instance(other_reference).is_err());
    let wrong = materialize_instance(
        &instance,
        node_execution(91_002),
        vec![],
        &empty_credential(),
    );
    assert!(wrong.is_err());
    assert_eq!(fixture.query_leases(), 0);
    drop(instance.release());
    let late = materialize_instance(&instance, identity, vec![], &empty_credential());
    assert!(late.is_err());
    assert!(
        instance
            .advance_shared_domain(&NodeExecutionDomainUpdate::Credential(credential(
                2,
                ANNOUNCED_SCOPE,
                live_until()
            ),))
            .is_err()
    );
    assert!(fixture.create_instance(identity).is_err());
    assert!(fixture.host.lookup(identity).is_some());
    drop(instance.release());
    drop(instance);
    assert!(fixture.host.lookup(identity).is_none());
    assert_eq!(
        fixture
            .host
            .node_execution_for_execution(identity.query_execution_id()),
        None
    );
    let successor = fixture.create_instance(identity).unwrap();
    drop(successor.release());
    drop(successor);
}

#[test]
fn the_actual_instance_rotates_and_closes_its_original_slot_without_key_fallback() {
    let fixture = Fixture::new();
    let identity = node_execution(91_003);
    let instance = fixture.create_instance(identity).unwrap();
    materialize_instance(
        &instance,
        identity,
        vec![catalog_properties()],
        &credential(1, ANNOUNCED_SCOPE, live_until()),
    )
    .unwrap();
    let original = fixture.host.active_node_execution(identity).unwrap();
    let resolver = fixture
        .host
        .storage_resolver_for_node_execution(identity)
        .unwrap();
    assert!(
        resolver
            .resolve_vended_s3(&storage_request("s3://bucket/a/file.parquet"))
            .is_ok()
    );
    instance
        .advance_shared_domain(&NodeExecutionDomainUpdate::Credential(credential(
            2,
            "s3://bucket/b",
            live_until(),
        )))
        .unwrap();
    assert_eq!(original.credentials.installed_epoch(lease_id(1)), Some(2));
    assert!(
        resolver
            .resolve_vended_s3(&storage_request("s3://bucket/a/file.parquet"))
            .is_err()
    );
    assert!(
        resolver
            .resolve_vended_s3(&storage_request("s3://bucket/b/file.parquet"))
            .is_ok()
    );
    assert_eq!(original.credentials.installed_epoch(lease_id(1)), Some(2));
    drop(instance.release());
    assert_eq!(fixture.query_leases(), 0);
    assert_eq!(original.credentials.installed_lease_count(), 0);
    assert!(
        resolver
            .resolve_vended_s3(&storage_request("s3://bucket/b/file.parquet"))
            .is_err()
    );
    assert!(
        instance
            .advance_shared_domain(&NodeExecutionDomainUpdate::Credential(credential(
                3,
                ANNOUNCED_SCOPE,
                live_until()
            ),))
            .is_err()
    );
    assert!(fixture.create_instance(identity).is_err());
    drop(instance.release());
    drop(instance);
    let original_work = fixture.owners.lock().unwrap().remove(&identity).unwrap();
    test_worker_runtime().block_on(original_work.join());
    let successor = fixture.create_instance(identity).unwrap();
    materialize_instance(
        &successor,
        identity,
        vec![catalog_properties()],
        &credential(1, ANNOUNCED_SCOPE, live_until()),
    )
    .unwrap();
    let installed = fixture.host.active_node_execution(identity).unwrap();
    assert!(!Arc::ptr_eq(&original, &installed));
    assert_eq!(installed.credentials.installed_epoch(lease_id(1)), Some(1));
    assert!(
        resolver
            .resolve_vended_s3(&storage_request("s3://bucket/b/file.parquet"))
            .is_err()
    );
    drop(successor.release());
    drop(successor);
    assert_eq!(fixture.query_leases(), 0);
}

#[test]
fn an_inflight_materialization_keeps_its_released_instance_until_the_actual_call_clone_exits() {
    // This case observes original M/instance/lease custody, independently
    // of the catalog owner's separately tested transient backoff policy.
    let fixture = Fixture::with_catalog_config(novarocks_worker::CatalogManagerConfig {
        transient_retry_cooldown: std::time::Duration::ZERO,
        ..novarocks_worker::CatalogManagerConfig::default()
    });
    let identity = node_execution(91_004);
    let instance = fixture.create_instance(identity).unwrap();
    let entered = Arc::new(Barrier::new(2));
    let proceed = Arc::new(Barrier::new(2));
    *fixture.catalog_factory.entered.lock().unwrap() = Some(entered.clone());
    *fixture.catalog_factory.proceed.lock().unwrap() = Some(proceed.clone());
    let running_instance = instance.clone();
    let materialization = std::thread::spawn(move || {
        materialize_instance(
            &running_instance,
            identity,
            vec![catalog_properties()],
            &credential(1, ANNOUNCED_SCOPE, live_until()),
        )
    });
    entered.wait();
    let original = fixture.host.active_node_execution(identity).unwrap();
    drop(instance.release());
    drop(instance);
    // The actual M call owns the remaining capability. A released row is
    // not a released identity while its external rollback may still run.
    let retained = fixture
        .host
        .lookup(identity)
        .is_some_and(|current| Arc::ptr_eq(&current, &original));
    let replacement_refused = fixture.create_instance(identity).is_err();
    let closed = original.credentials.installed_lease_count() == 0;
    proceed.wait();
    let materialized = materialization.join().unwrap();
    let old_leases_released = fixture.query_leases() == 0;
    *fixture.catalog_factory.entered.lock().unwrap() = None;
    *fixture.catalog_factory.proceed.lock().unwrap() = None;
    let original_work = fixture.owners.lock().unwrap().remove(&identity).unwrap();
    test_worker_runtime().block_on(original_work.join());
    let successor = fixture.create_instance(identity).unwrap();
    materialize_instance(
        &successor,
        identity,
        vec![catalog_properties()],
        &empty_credential(),
    )
    .unwrap();
    let successor_leases = fixture.query_leases();
    drop(successor.release());
    drop(successor);
    assert!(retained);
    assert!(replacement_refused);
    assert!(closed);
    assert!(materialized.is_err());
    assert!(old_leases_released);
    assert_eq!(successor_leases, 1);
    assert_eq!(fixture.query_leases(), 0);
}

#[test]
fn an_admitted_node_execution_has_its_original_resources_before_its_first_task() {
    let fixture = Fixture::new();
    let node_execution = node_execution(81_001);
    assert!(
        fixture
            .host
            .node_execution_resources(node_execution.query_execution_id())
            .is_err()
    );
    fixture
        .establish_with_options(
            node_execution,
            Vec::new(),
            no_contribution(),
            proto::QueryOptions::default(),
            &credential(1, ANNOUNCED_SCOPE, live_until()),
        )
        .expect("admitted node execution initializes its real execution resources");
    let context = fixture
        .host
        .node_execution_resources(node_execution.query_execution_id())
        .unwrap();
    let memory = context.memory_binding().memory_context();
    fixture
        .host
        .queries
        .validate_type_construction(&context, None)
        .expect("the first task uses the established limit");
    let installed = fixture.host.active_node_execution(node_execution).unwrap();
    let control = super::NodeExecutionTypeConstructionControl(&installed, &|| false);
    let creator = crate::type_construction::TypeConstruction::try_with_control(&control).unwrap();
    let backing = memory
        .run(|| {
            creator
                .request_layout(std::alloc::Layout::new::<[u8; 1024]>())
                .unwrap();
            Box::new([0_u8; 1024])
        })
        .unwrap();
    let held = memory.accounted_bytes();
    assert!(held >= 1024);
    fixture.release(node_execution);
    assert!(matches!(
        creator.request_layout(std::alloc::Layout::new::<u64>()),
        Err(crate::type_construction::TypeConstructionError::Control(
            novarocks_scalar_types::CompileControlError::Cancelled,
        ))
    ));
    assert_eq!(
        memory.accounted_bytes(),
        held,
        "release does not manufacture construction exit"
    );
    drop(creator);
    drop(backing);
    assert_eq!(memory.accounted_bytes(), 0);
    assert!(
        fixture
            .host
            .node_execution_resources(node_execution.query_execution_id())
            .is_err()
    );
}

#[test]
fn later_tasks_borrow_the_same_instance_resources_and_metrics_follow_actual_guards() {
    let fixture = Fixture::with_policies(
        novarocks_worker::CatalogManagerConfig::default(),
        std::num::NonZeroU64::new(16 << 20),
    );
    let node_execution = node_execution(81_011);
    let execution = node_execution.query_execution_id();
    assert_eq!(
        fixture.host.query_resource_snapshot(),
        QueryExecutionResourceSnapshot::default()
    );
    let query_options = |bytes| proto::QueryOptions {
        query_memory_limit_per_node_bytes: Some(bytes),
        ..Default::default()
    };
    let original = crate::query_options::decode_query_options(&query_options(4096));
    fixture
        .establish_with_options(
            node_execution,
            Vec::new(),
            no_contribution(),
            query_options(4096),
            &empty_credential(),
        )
        .unwrap();
    let context = fixture.host.node_execution_resources(execution).unwrap();
    let weak = Arc::downgrade(&context);
    let query = context.memory_binding().memory_context().query();
    let first = fixture
        .host
        .queries
        .prepare_query_memory_typed(&context, &original)
        .unwrap();
    assert_eq!(
        fixture.host.query_resource_snapshot(),
        QueryExecutionResourceSnapshot {
            active_contexts: 1,
            active_fragments: 1,
        }
    );
    drop(first);
    assert_eq!(fixture.host.query_resource_snapshot().active_fragments, 0);
    let later = fixture.host.node_execution_resources(execution).unwrap();
    assert!(Arc::ptr_eq(&context, &later));
    let later_task = fixture
        .host
        .queries
        .prepare_query_memory_typed(&later, &original)
        .unwrap();
    let later_query = later_task.binding().memory_context().query();
    assert!(later_query.same_query(query));
    assert_eq!(later_query.limit_bytes(), 4096);
    assert!(
        fixture
            .host
            .queries
            .prepare_query_memory_typed(
                &later,
                &crate::query_options::decode_query_options(&query_options(8192)),
            )
            .is_err()
    );
    assert_eq!(
        fixture.host.query_resource_snapshot().active_fragments,
        1,
        "a rejected limit cannot create another actual Task reference"
    );
    assert_eq!(query.limit_bytes(), 4096);
    drop(later_task);
    drop(later);
    fixture.release(node_execution);
    assert_eq!(
        fixture.host.query_resource_snapshot(),
        QueryExecutionResourceSnapshot::default()
    );
    assert!(fixture.host.node_execution_resources(execution).is_err());
    assert!(
        fixture
            .instances
            .lock()
            .unwrap()
            .contains_key(&node_execution),
        "cold instance metadata is not an active NodeExecutionResources"
    );
    drop(context);
    assert!(
        weak.upgrade().is_none(),
        "Release relinquished the instance's original resource reference"
    );
}

/// One establish installs all three shared facts, or it is not an establish.
#[test]
fn an_establish_installs_catalogs_the_runtime_filter_and_the_credential_slot() {
    let fixture = Fixture::new();
    let node_execution = node_execution(1);
    fixture
        .establish(
            node_execution,
            vec![catalog_properties()],
            participant_contribution(1),
            &credential(1, ANNOUNCED_SCOPE, live_until()),
        )
        .expect("a complete establish");

    assert_eq!(fixture.handle_leases(), 1, "the catalog must be leased");
    assert_eq!(
        fixture
            .filter_factory
            .ledger
            .installs
            .load(Ordering::SeqCst),
        1
    );
    assert_filter_opens_only_for_its_roster(&fixture, node_execution.query_execution_id());
    assert!(
        fixture
            .host
            .storage_resolver_for_node_execution(node_execution)
            .expect("an active node execution resolves storage")
            .resolve_vended_s3(&storage_request("s3://bucket/a/file.parquet"))
            .is_ok(),
        "the installed credential must serve its own scope"
    );
}

#[test]
fn runtime_filter_contribution_uses_the_original_smaller_query_memory_limit_per_node() {
    let node_limit = std::num::NonZeroU64::new(8 << 20).unwrap();
    let query_limit = 1 << 20;
    let fixture = Fixture::with_policies(
        novarocks_worker::CatalogManagerConfig::default(),
        Some(node_limit),
    );
    let node_execution = node_execution(1);
    fixture
        .establish_with_options(
            node_execution,
            Vec::new(),
            participant_contribution(1),
            proto::QueryOptions {
                query_memory_limit_per_node_bytes: Some(query_limit),
                ..Default::default()
            },
            &empty_credential(),
        )
        .expect("filter type construction uses the already-established query resources");
    let context = fixture
        .host
        .node_execution_resources(node_execution.query_execution_id())
        .expect("the original query context is installed");
    assert_eq!(
        context
            .memory_binding()
            .memory_context()
            .query()
            .limit_bytes(),
        query_limit as u64,
    );
    assert_eq!(
        fixture
            .filter_factory
            .ledger
            .installs
            .load(Ordering::SeqCst),
        1,
    );
    fixture.release(node_execution);
}

#[test]
fn an_establish_installs_the_query_options_for_every_task() {
    let fixture = Fixture::with_policies(
        novarocks_worker::CatalogManagerConfig::default(),
        std::num::NonZeroU64::new(16 << 20),
    );
    let node_execution = node_execution(1);
    let wire = proto::QueryOptions {
        query_memory_limit_per_node_bytes: Some(8192),
        task_concurrency: Some(4),
        runtime_filter_wait_timeout_ms: Some(0),
        ..proto::QueryOptions::default()
    };
    fixture
        .establish_with_options(
            node_execution,
            vec![catalog_properties()],
            no_contribution(),
            wire,
            &credential(1, ANNOUNCED_SCOPE, live_until()),
        )
        .expect("a complete establish");

    let options = fixture
        .host
        .query_options(node_execution.query_execution_id())
        .expect("the active node execution owns its query options");
    assert_eq!(
        options.runtime().query_memory_limit_per_node_bytes,
        Some(8192)
    );
    assert_eq!(options.runtime().task_concurrency(), Some(4));
    assert_eq!(
        options.identity(),
        &crate::connector_scan_test_support::test_support::operation_identity()
    );
    assert_eq!(
        options.fingerprint(),
        WireContent::new(b"query-options", wire).fingerprint(),
        "the established node execution retains the exact original wire witness"
    );

    fixture.release(node_execution);
    assert!(
        fixture
            .host
            .query_options(node_execution.query_execution_id())
            .is_err(),
        "released node executions cannot supply query options"
    );
}

#[test]
fn an_establish_decodes_runtime_filters_with_the_original_narrow_query_memory_limit_per_node() {
    let fixture = Fixture::with_policies(
        novarocks_worker::CatalogManagerConfig::default(),
        std::num::NonZeroU64::new(64 << 20),
    );
    let node_execution = node_execution(1);
    let session_limit = 4 << 20;
    fixture
        .establish_with_options(
            node_execution,
            Vec::new(),
            participant_contribution(1),
            proto::QueryOptions {
                query_memory_limit_per_node_bytes: Some(session_limit),
                ..Default::default()
            },
            &credential(1, ANNOUNCED_SCOPE, live_until()),
        )
        .expect("Runtime Filter decoding uses the established per-node query memory limit");
    let context = fixture
        .host
        .node_execution_resources(node_execution.query_execution_id())
        .unwrap();
    assert_eq!(
        context
            .memory_binding()
            .memory_context()
            .query()
            .limit_bytes(),
        session_limit as u64,
    );
    assert_eq!(
        fixture
            .filter_factory
            .ledger
            .installs
            .load(Ordering::SeqCst),
        1
    );
    fixture.release(node_execution);
    assert_eq!(
        fixture.filter_factory.ledger.closes.load(Ordering::SeqCst),
        1
    );
}

/// Release takes all three back, and a second release changes nothing.
#[test]
fn a_release_undoes_every_shared_fact_and_stays_idempotent() {
    let fixture = Fixture::new();
    let node_execution = node_execution(1);
    fixture
        .establish(
            node_execution,
            vec![catalog_properties()],
            participant_contribution(1),
            &credential(1, ANNOUNCED_SCOPE, live_until()),
        )
        .expect("a complete establish");

    fixture.release(node_execution);
    assert_eq!(fixture.query_leases(), 0, "catalog leases must be dropped");
    assert_eq!(
        fixture.filter_factory.ledger.closes.load(Ordering::SeqCst),
        1
    );
    assert!(
        fixture
            .host
            .storage_resolver_for_node_execution(node_execution)
            .is_none(),
        "a released node execution has no credential authority"
    );

    fixture.release(node_execution);
    assert_eq!(
        fixture.filter_factory.ledger.closes.load(Ordering::SeqCst),
        1,
        "a second release must not close the participant again"
    );
    assert_eq!(fixture.query_leases(), 0);
}

mod rf_sealing;

/// A failure in the last install step must not strand the earlier ones.
#[test]
fn a_failed_catalog_install_leaves_no_credential_and_no_participant_behind() {
    let fixture = Fixture::new();
    fixture.catalog_factory.fail.store(true, Ordering::SeqCst);
    let node_execution = node_execution(1);

    let rejection = fixture
        .establish(
            node_execution,
            vec![catalog_properties()],
            participant_contribution(1),
            &credential(1, ANNOUNCED_SCOPE, live_until()),
        )
        .expect_err("an unbindable catalog fails the establish");
    assert_eq!(rejection.category(), TaskFailureCategory::Execution);

    let senders = fixture
        .owners
        .lock()
        .unwrap()
        .remove(&node_execution)
        .unwrap();
    test_worker_runtime().block_on(senders.join());
    assert_eq!(
        fixture.filter_factory.ledger.closes.load(Ordering::SeqCst),
        0
    );
    fixture.release(node_execution);
    assert_eq!(fixture.query_leases(), 0);
    assert_eq!(
        fixture.filter_factory.ledger.closes.load(Ordering::SeqCst),
        1,
        "the participant installed before the failing step must be closed"
    );
    assert!(
        fixture
            .host
            .storage_resolver_for_node_execution(node_execution)
            .is_none(),
        "a refused establish must not leave credential material resident"
    );
}

/// A release that lands while `materialize` is inside a connector bind is
/// the race the trait exists to describe: the establish must unwind and
/// leave no lease, no participant, and no resident secret.
#[test]
fn a_release_racing_materialize_cancels_the_install_and_retains_nothing() {
    let fixture = Arc::new(Fixture::new());
    let entered = Arc::new(Barrier::new(2));
    let proceed = Arc::new(Barrier::new(2));
    *fixture
        .catalog_factory
        .entered
        .lock()
        .expect("entered gate") = Some(Arc::clone(&entered));
    *fixture
        .catalog_factory
        .proceed
        .lock()
        .expect("proceed gate") = Some(Arc::clone(&proceed));

    let node_execution = node_execution(1);
    let establishing = {
        let fixture = Arc::clone(&fixture);
        std::thread::spawn(move || {
            fixture.establish(
                node_execution,
                vec![catalog_properties()],
                participant_contribution(1),
                &credential(1, ANNOUNCED_SCOPE, live_until()),
            )
        })
    };

    // The install is now inside the connector bind.
    entered.wait();
    fixture.release(node_execution);
    proceed.wait();

    let rejection = establishing
        .join()
        .expect("the establishing thread must not panic")
        .expect_err("a released node execution cannot finish establishing");
    use novarocks_execution_types::failure::{FailureClass, FailureEvidence, FailureProjection};
    assert_eq!(rejection.failure_fact().class(), FailureClass::Control);
    assert_eq!(
        rejection.failure_fact().evidence(),
        FailureEvidence::StopObservation
    );
    assert_eq!(rejection.category(), TaskFailureCategory::Execution);
    assert!(
        rejection.detail().as_str().contains("released"),
        "{rejection}"
    );

    assert_eq!(
        fixture.query_leases(),
        0,
        "a cancelled install must not leave a catalog leased"
    );
    assert_eq!(
        fixture.filter_factory.ledger.closes.load(Ordering::SeqCst),
        1,
        "the participant installed before the cancellation must be closed exactly once"
    );
    assert!(
        fixture
            .host
            .storage_resolver_for_node_execution(node_execution)
            .is_none()
    );
}

/// A release that arrives before its establish is called exactly once by
/// the owner, so the establish that follows must refuse rather than install
/// facts nothing will take back.
#[test]
fn a_task_that_binds_a_filter_is_refused_when_its_node_execution_installed_none() {
    use super::super::execution_host::TaskNodeExecutionFacts;

    // Answering `None` here would let the scan run unfiltered and call the
    // result correct. A query that installs no filter on this backend is
    // the ordinary case and must still be answered `None`, so the two are
    // distinguished by what the task's own plan binds.
    let fixture = Fixture::new();
    let node_execution = node_execution(1);
    fixture
        .establish(
            node_execution,
            vec![catalog_properties()],
            no_contribution(),
            &credential(1, ANNOUNCED_SCOPE, live_until()),
        )
        .expect("an establish with no filter participant is legal");

    let execution = node_execution.query_execution_id();
    let task_key = novarocks_cluster_types::UniqueId::new(4, 5);
    assert!(
        fixture
            .host
            .runtime_filter_session(execution, task_key, false)
            .expect("a task that binds none is answered")
            .is_none()
    );
    match fixture
        .host
        .runtime_filter_session(execution, task_key, true)
    {
        Err(refusal) => assert_eq!(
            refusal.code(),
            crate::RuntimeFilterContractErrorCode::InvalidContract
        ),
        Ok(_) => panic!("a task that binds a filter has nothing to bind to"),
    }
}

/// A compiled task names the exact bindings its program binds, and it is
/// answered only when they are the ones installed for its instance.
#[test]
fn a_compiled_task_binds_exactly_the_filters_its_node_execution_installed_for_it() {
    use std::collections::BTreeSet;

    let none = BTreeSet::new();
    let installed = BTreeSet::from([FILTER_BINDING]);
    let other = BTreeSet::from([FILTER_BINDING + 1]);
    let both = BTreeSet::from([FILTER_BINDING, FILTER_BINDING + 1]);
    let absent = [
        (filter_task(5), &none, Some(false)),
        (filter_task(5), &installed, None),
    ];
    let present = [
        (filter_task(5), &installed, Some(true)),
        (filter_task(6), &installed, Some(true)),
        // The task's own filter would wait for an endpoint that never opens.
        (filter_task(5), &none, None),
        (filter_task(5), &other, None),
        (filter_task(5), &both, None),
        (filter_task(7), &none, Some(false)),
        (filter_task(7), &installed, None),
    ];
    for (contribution, rows) in [
        (no_contribution(), &absent[..]),
        (participant_contribution(1), &present[..]),
    ] {
        let fixture = Fixture::new();
        let node_execution = node_execution(1);
        fixture
            .establish(
                node_execution,
                vec![catalog_properties()],
                contribution,
                &credential(1, ANNOUNCED_SCOPE, live_until()),
            )
            .expect("the establish is legal");
        for (task, bindings, expected) in rows {
            let answer = fixture.host.runtime_filter_session_for_bindings(
                node_execution.query_execution_id(),
                *task,
                bindings,
            );
            match (answer, expected) {
                (Ok(session), Some(bound)) => {
                    assert_eq!(session.is_some(), *bound, "{task} binds {bindings:?}")
                }
                (Err(refusal), None) => {
                    assert_eq!(
                        refusal.code(),
                        RuntimeFilterContractErrorCode::InvalidContract
                    );
                    assert!(
                        refusal
                            .detail()
                            .contains(&format!("runtime filters {bindings:?}")),
                        "the refusal names the program's bindings: {refusal}"
                    );
                }
                (Ok(_), None) => panic!("{task} must not bind {bindings:?}"),
                (Err(refusal), Some(_)) => panic!("{task} binds {bindings:?}: {refusal}"),
            }
        }
    }
}

#[test]
fn storage_credentials_are_refused_rather_than_defaulted() {
    use super::super::execution_host::TaskNodeExecutionFacts;

    // There is no process-level credential a scan could legitimately fall
    // back to, so an unestablished or released node execution must fail the
    // task's preparation instead of deferring the failure to read time,
    // where it would surface as an object-store error with no context.
    let fixture = Fixture::new();
    let node_execution = node_execution(1);
    let execution = node_execution.query_execution_id();

    let assert_refusal = |refusal: crate::HostRejection| {
        use novarocks_execution_types::failure::{
            FailureClass, FailureFact, FailureProjection, FailureReason, domain,
        };
        let expected = FailureFact::new(
            FailureClass::Dependency,
            FailureReason::new(domain::RPC, std::num::NonZeroU16::new(9012).unwrap()),
        );
        assert_eq!(refusal.category(), TaskFailureCategory::Execution);
        assert_eq!(refusal.failure_fact(), expected);
        let author =
            crate::execution_test_support::find_source::<super::NodeExecutionFactsFailure>(
                &refusal,
            )
            .expect("the storage lookup's original domain cause remains local");
        assert!(
            matches!(author, super::NodeExecutionFactsFailure::StorageNodeExecutionUnavailable(actual)
            if *actual == execution)
        );
        assert_eq!(author.failure_fact(), expected);
        let detail =
            format!("no established node execution holds storage credentials for {execution:?}");
        assert_eq!(author.to_string(), detail);
        assert_eq!(refusal.detail().as_str(), detail);
        assert!(!refusal.detail().as_str().contains("access-key"));
        let carrier = crate::execution_test_support::find_source::<
            novarocks_execution::runtime::task::ExecutionFailure,
        >(&refusal)
        .expect("the host retains its exact typed execution carrier");
        assert_eq!(carrier.failure_fact(), expected);
        assert_eq!(carrier.detail(), detail);
        assert_eq!(
            carrier.safe_detail().as_str(),
            "Dependency failure (reason 13:9012)"
        );
    };
    match TaskNodeExecutionFacts::storage_resolver(fixture.host.as_ref(), execution) {
        Err(refusal) => assert_refusal(refusal),
        Ok(_) => panic!("an unestablished node execution holds no credentials"),
    }

    fixture
        .establish(
            node_execution,
            vec![catalog_properties()],
            no_contribution(),
            &credential(1, ANNOUNCED_SCOPE, live_until()),
        )
        .expect("establish");
    assert!(TaskNodeExecutionFacts::storage_resolver(fixture.host.as_ref(), execution).is_ok());

    fixture.release(node_execution);
    match TaskNodeExecutionFacts::storage_resolver(fixture.host.as_ref(), execution) {
        Err(refusal) => assert_refusal(refusal),
        Ok(_) => panic!("a released node execution holds no credentials either"),
    }
}

/// The empty contribution is how a query with no runtime filter establishes.
#[test]
fn a_contribution_that_names_no_participant_installs_none() {
    let fixture = Fixture::new();
    let node_execution = node_execution(1);
    fixture
        .establish(
            node_execution,
            vec![],
            no_contribution(),
            &empty_credential(),
        )
        .expect("a query with no runtime filter still establishes");
    assert_eq!(
        fixture
            .filter_factory
            .ledger
            .installs
            .load(Ordering::SeqCst),
        0
    );

    fixture.release(node_execution);
    assert_eq!(
        fixture.filter_factory.ledger.closes.load(Ordering::SeqCst),
        0,
        "nothing was installed, so nothing may be closed"
    );
}

/// The contradiction between the two must not be resolved by dropping the
/// install.
#[test]
fn a_contribution_with_an_install_but_no_participant_id_is_refused() {
    let fixture = Fixture::new();
    let contribution = proto::RuntimeFilterContribution {
        participant_id: 0,
        lifecycle: Some(lifecycle_options()),
        install: Some(filter::RuntimeFilterParticipantInstall::default()),
    };
    let rejection = fixture
        .establish(node_execution(1), vec![], contribution, &empty_credential())
        .expect_err("a participant-less install is a contradiction");
    assert_eq!(rejection.category(), TaskFailureCategory::Protocol);
    assert!(
        rejection.detail().as_str().contains("names no participant"),
        "{rejection}"
    );
}

/// A payload this process cannot read back must fail before any install.
#[test]
fn a_payload_of_the_wrong_domain_fails_before_anything_is_installed() {
    let fixture = Fixture::new();
    let node_execution = node_execution(1);
    // A catalog set where the runtime filter belongs.
    let catalog = catalog_payload(vec![catalog_properties()]);
    let filter = catalog_payload(vec![]);
    let options = query_options_payload();
    let credential = credential(1, ANNOUNCED_SCOPE, live_until());
    let instance = fixture.create_instance(node_execution).unwrap();
    struct Active;
    impl NodeExecutionMaterializationControl for Active {
        fn is_stopped(&self) -> bool {
            false
        }
    }
    let rejection = instance
        .materialize(
            SharedFactsRequest::new(
                node_execution,
                &catalog,
                &filter,
                &options,
                &credential,
                &crate::connector_scan_test_support::test_support::operation_identity(),
            ),
            &Active,
        )
        .expect_err("a catalog set is not a participant contribution");
    drop(instance.release());
    assert_eq!(rejection.category(), TaskFailureCategory::Internal);

    assert_eq!(
        fixture.catalog_factory.binds.load(Ordering::SeqCst),
        0,
        "no connector may be bound for a request that cannot be projected"
    );
    assert_eq!(fixture.query_leases(), 0);
    assert!(
        fixture
            .host
            .storage_resolver_for_node_execution(node_execution)
            .is_none()
    );
}

/// A second establish must not silently replace the first node execution's facts.
#[test]
fn a_second_materialize_for_a_live_node_execution_is_an_invariant_violation() {
    let fixture = Fixture::new();
    let node_execution = node_execution(1);
    fixture
        .establish(
            node_execution,
            vec![catalog_properties()],
            participant_contribution(1),
            &credential(1, ANNOUNCED_SCOPE, live_until()),
        )
        .expect("the first establish");

    let rejection = fixture
        .establish(
            node_execution,
            vec![catalog_properties()],
            participant_contribution(1),
            &credential(1, ANNOUNCED_SCOPE, live_until()),
        )
        .expect_err("a live node execution cannot be materialized twice");
    assert_eq!(rejection.category(), TaskFailureCategory::Internal);
    assert_eq!(
        fixture
            .filter_factory
            .ledger
            .installs
            .load(Ordering::SeqCst),
        1,
        "the refused establish must not have built a second participant"
    );
    // The first node execution is untouched.
    assert!(
        fixture
            .host
            .storage_resolver_for_node_execution(node_execution)
            .is_some()
    );
}

/// A rotation replaces only the credential slot.
#[test]
fn a_credential_rotation_replaces_the_slot_and_touches_nothing_else() {
    let fixture = Fixture::new();
    let node_execution = node_execution(1);
    let expiry = live_until();
    fixture
        .establish(
            node_execution,
            vec![catalog_properties()],
            participant_contribution(1),
            &credential(1, ANNOUNCED_SCOPE, expiry),
        )
        .expect("establish");
    let binds_before = fixture.catalog_factory.binds.load(Ordering::SeqCst);

    fixture
        .advance_shared_domain(
            node_execution,
            &NodeExecutionDomainUpdate::Credential(credential(2, ANNOUNCED_SCOPE, expiry)),
        )
        .expect("an exact-next-epoch rotation installs");

    assert_eq!(
        fixture.catalog_factory.binds.load(Ordering::SeqCst),
        binds_before,
        "a rotation must not call the catalog manager"
    );
    assert_eq!(
        fixture
            .filter_factory
            .ledger
            .installs
            .load(Ordering::SeqCst),
        1,
        "a rotation must not reinstall the runtime filter"
    );
    assert!(
        fixture
            .host
            .storage_resolver_for_node_execution(node_execution)
            .expect("still active")
            .resolve_vended_s3(&storage_request("s3://bucket/a/file.parquet"))
            .is_ok()
    );
}

/// A refused rotation must leave the announcement that was already serving.
#[test]
fn a_refused_rotation_leaves_the_installed_announcement_serving() {
    struct ForeignHandle;

    impl ConfidentialContent for ForeignHandle {
        fn encoded_len(&self) -> usize {
            0
        }

        fn matches(&self, _other: &dyn ConfidentialContent) -> bool {
            false
        }
    }

    let fixture = Fixture::new();
    let node_execution = node_execution(1);
    fixture
        .establish(
            node_execution,
            vec![],
            no_contribution(),
            &credential(1, ANNOUNCED_SCOPE, live_until()),
        )
        .expect("establish");

    // A handle this codec did not produce cannot be projected, so the
    // rotation is refused before it can touch the slot.
    let rejection = fixture
        .advance_shared_domain(
            node_execution,
            &NodeExecutionDomainUpdate::Credential(CredentialUpdate::new(
                CredentialDomainId::new(1),
                CredentialEpoch::new(2).expect("nonzero epoch"),
                Arc::new(ForeignHandle) as Arc<dyn ConfidentialContent>,
            )),
        )
        .expect_err("a foreign credential handle is refused");
    assert_eq!(rejection.category(), TaskFailureCategory::Internal);

    assert!(
        fixture
            .host
            .storage_resolver_for_node_execution(node_execution)
            .expect("still active")
            .resolve_vended_s3(&storage_request("s3://bucket/a/file.parquet"))
            .is_ok(),
        "a refused rotation must not empty the slot"
    );
}

/// A catalog binding advance replaces a set this backend can only release
/// as a whole, so applying it as an addition would keep a removed catalog
/// resolvable.
#[test]
fn a_catalog_binding_advance_is_refused_rather_than_applied_as_an_addition() {
    let fixture = Fixture::new();
    let node_execution = node_execution(1);
    fixture
        .establish(
            node_execution,
            vec![],
            no_contribution(),
            &empty_credential(),
        )
        .expect("establish");

    let rejection = fixture
        .advance_shared_domain(
            node_execution,
            &NodeExecutionDomainUpdate::CatalogBinding {
                version: DomainVersion::new(2).expect("nonzero"),
                payload: catalog_payload(vec![catalog_properties()]),
            },
        )
        .expect_err("a catalog replacement has no representation here");
    assert_eq!(rejection.category(), TaskFailureCategory::Protocol);
    assert_eq!(
        fixture.query_leases(),
        0,
        "the refused advance must not have leased the new catalog"
    );
}

/// The shared filter domain installs the participant an establish did not,
/// and never replaces one that is already sealed for the attempt.
#[test]
fn a_shared_filter_advance_installs_once_and_refuses_to_replace_a_sealed_participant() {
    let fixture = Fixture::new();
    let node_execution = node_execution(1);
    fixture
        .establish(
            node_execution,
            vec![],
            no_contribution(),
            &empty_credential(),
        )
        .expect("establish with no participant");

    fixture
        .advance_shared_domain(
            node_execution,
            &NodeExecutionDomainUpdate::SharedDynamicFilter {
                version: DomainVersion::new(2).expect("nonzero"),
                payload: filter_payload(participant_contribution(1)),
            },
        )
        .expect("the first shared filter advance installs the participant");
    assert_eq!(
        fixture
            .filter_factory
            .ledger
            .installs
            .load(Ordering::SeqCst),
        1
    );

    assert_filter_opens_only_for_its_roster(&fixture, node_execution.query_execution_id());

    let rejection = fixture
        .advance_shared_domain(
            node_execution,
            &NodeExecutionDomainUpdate::SharedDynamicFilter {
                version: DomainVersion::new(3).expect("nonzero"),
                payload: filter_payload(participant_contribution(1)),
            },
        )
        .expect_err("a sealed participant cannot be replaced");
    assert_eq!(rejection.category(), TaskFailureCategory::Protocol);
    assert_eq!(
        fixture
            .filter_factory
            .ledger
            .installs
            .load(Ordering::SeqCst),
        1,
        "the refusal must be decided before a second participant is built"
    );

    fixture.release(node_execution);
    assert_eq!(
        fixture.filter_factory.ledger.closes.load(Ordering::SeqCst),
        1,
        "the participant an advance installed must be released like any other"
    );
}

/// A running task can name only its query execution, so the execution index
/// has to resolve exactly the live node execution — and nothing that has no facts.
#[test]
fn the_execution_index_resolves_only_a_live_node_execution() {
    let fixture = Fixture::new();
    let live = node_execution(1);
    assert_eq!(
        fixture.host.node_execution_for_execution(execution_id(1)),
        None
    );

    fixture
        .establish(live, vec![], no_contribution(), &empty_credential())
        .expect("establish");
    assert_eq!(
        fixture.host.node_execution_for_execution(execution_id(1)),
        Some(live)
    );

    fixture.release(live);
    assert_eq!(
        fixture.host.node_execution_for_execution(execution_id(1)),
        None,
        "a released node execution must not stay resolvable by a task"
    );
}

#[test]
fn an_advance_cannot_install_credentials_after_the_instance_was_released() {
    let fixture = Fixture::new();
    let released = node_execution(2);
    fixture
        .establish(released, vec![], no_contribution(), &empty_credential())
        .expect("establish");
    fixture.release(released);
    assert!(
        fixture
            .advance_shared_domain(
                released,
                &NodeExecutionDomainUpdate::Credential(credential(
                    1,
                    ANNOUNCED_SCOPE,
                    live_until()
                )),
            )
            .is_err(),
        "a released node execution must not accept a rotation"
    );
    assert!(
        fixture
            .host
            .storage_resolver_for_node_execution(released)
            .is_none()
    );
}

/// A close that does not complete must still leave the node execution releasable.
#[test]
fn a_participant_whose_close_fails_is_still_dropped_and_release_stays_idempotent() {
    let fixture = Fixture::new();
    let node_execution = node_execution(1);
    fixture
        .filter_factory
        .ledger
        .fail_close
        .store(true, Ordering::SeqCst);
    fixture
        .establish(
            node_execution,
            vec![catalog_properties()],
            participant_contribution(1),
            &credential(1, ANNOUNCED_SCOPE, live_until()),
        )
        .expect("establish");

    fixture.release(node_execution);
    assert_eq!(
        fixture.filter_factory.ledger.closes.load(Ordering::SeqCst),
        1
    );
    assert_eq!(
        fixture.query_leases(),
        0,
        "a failed close must not hold the catalog leases open"
    );
    assert!(
        fixture
            .host
            .storage_resolver_for_node_execution(node_execution)
            .is_none()
    );

    fixture.release(node_execution);
    assert_eq!(
        fixture.filter_factory.ledger.closes.load(Ordering::SeqCst),
        1,
        "a failed close must not be retried blindly"
    );
}

fn feedback_contribution() -> proto::RuntimeFilterContribution {
    use novarocks_execution::runtime_filter::{
        RuntimeFilterMembershipSchema, RuntimeFilterNullSemantics,
    };
    use novarocks_proto::plan;
    let ty = arrow::datatypes::DataType::Boolean;
    let digest = RuntimeFilterMembershipSchema::new(&ty, RuntimeFilterNullSemantics::NullSafeEqual)
        .unwrap()
        .digest();
    let mut contribution = participant_contribution(1);
    let install = contribution.install.as_mut().unwrap();
    let template = install.core_channels.pop().unwrap();
    for number in [5u32, 6] {
        let mut channel = template.clone();
        let mut contract = crate::runtime_filter_install::typed_domain_creation_tests::domain(
            &novarocks_functions::FunctionValueType::new(ty.clone(), false),
        );
        contract.kind = Some(plan::runtime_filter_contract::Kind::Membership(
            plan::RuntimeFilterMembershipContract {
                null_semantics: plan::RuntimeFilterMembershipNullSemantics::NullSafeEqual as i32,
            },
        ));
        channel.logical_domain.as_mut().unwrap().contract = Some(contract);
        channel.channel_id = number;
        let producer = channel.producer.as_mut().unwrap();
        let task = novarocks_proto::common::UniqueId {
            hi: 4,
            lo: number.into(),
        };
        producer.binding_id = number;
        producer.expected_tasks = vec![task];
        channel.coordinator_feedback_publication =
            Some(filter::RuntimeFilterCoordinatorFeedbackPublication {
                publisher_owner: filter::RuntimeFilterOutboundMaterializationOwner::DirectSource
                    as i32,
                contract_digest: digest.to_vec(),
                max_encoded_domain_bytes: 1024,
                task_key: Some(task),
                required_scope_presence: true,
                publish_empty_content_demand: false,
            });
        install.core_channels.push(channel);
        install
            .routing_channels
            .push(filter::RuntimeFilterChannelRoutingView {
                channel_id: number,
                local_roles: vec![filter::RuntimeFilterRouteRole {
                    role: Some(filter::runtime_filter_route_role::Role::ProducerBindingId(
                        number,
                    )),
                }],
                producer_instances: vec![filter::RuntimeFilterProducerInstanceRoute {
                    binding_id: number,
                    task_key: Some(task),
                    participant_id: 1,
                }],
                ..Default::default()
            });
    }
    contribution
}

#[test]
fn only_the_installed_task_carries_each_channels_feedback_in_either_order() {
    for numbers in [[5u32, 6], [6, 5]] {
        let fixture = Fixture::new();
        let node = node_execution(1);
        let execution = node.query_execution_id();
        let tasks = numbers.map(|number| task_identity(node, number));
        let original = RpcNodePreparation::with_node_execution_each(
            node,
            fixture.host.clone(),
            NodeExecutionContents {
                catalog: catalog_payload(vec![]),
                filters: filter_payload(feedback_contribution()),
                options: query_options_payload(),
                credential: credential(1, ANNOUNCED_SCOPE, live_until()),
            },
            &tasks,
            |ordinal, original| {
                let key = filter_task(numbers[ordinal].into());
                assert_eq!(fixture.host.feedback_carrier(execution, key), None);
                let bind = |key| {
                    fixture.host.bind_runtime_filter_feedback(
                        execution,
                        key,
                        tasks[ordinal],
                        original.dynamic_filter_writer(),
                    )
                };
                assert!(!bind(filter_task(7)));
                assert!(bind(key));
                assert!(!bind(key));
                for n in 0..=ordinal {
                    assert_eq!(
                        fixture
                            .host
                            .feedback_carrier(execution, filter_task(numbers[n].into())),
                        Some(tasks[n])
                    );
                }
            },
        );
        RpcNodePreparation::release_node_execution(&original);
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        for i in 0..2 {
            while let Some(owner) = fixture
                .host
                .feedback_carrier(execution, filter_task(numbers[i].into()))
            {
                assert_eq!(owner, tasks[i]);
                assert!(std::time::Instant::now() < deadline);
                std::thread::yield_now();
            }
        }
    }
}

/// A query with no participant on this backend has nothing to carry.
#[test]
fn a_node_execution_without_a_participant_declines_the_carrier_role() {
    let fixture = Fixture::new();
    let node_execution = node_execution(1);
    let task = task_identity(node_execution, 1);
    let original = RpcNodePreparation::with_node_execution(
        node_execution,
        fixture.host.clone(),
        NodeExecutionContents {
            catalog: catalog_payload(vec![]),
            filters: filter_payload(no_contribution()),
            options: query_options_payload(),
            credential: credential(1, ANNOUNCED_SCOPE, live_until()),
        },
        &[task],
    );
    let execution = node_execution.query_execution_id();

    assert!(
        !fixture.host.bind_runtime_filter_feedback(
            execution,
            novarocks_cluster_types::UniqueId::new(0, 1),
            task,
            original[0].dynamic_filter_writer()
        ),
        "there is no channel that could ever reduce, so there is nothing to carry"
    );
    assert_eq!(
        fixture.host.feedback_carrier(execution, filter_task(5)),
        None
    );
    RpcNodePreparation::release_node_execution(&original);
}

/// One task of a node execution, on the exact backend process that node execution names.
fn task_identity(node_execution: NodeExecutionRef, task: u32) -> TaskIdentity {
    TaskIdentity::new(
        node_execution.query_execution_id(),
        novarocks_execution_types::StageId::new(1).expect("nonzero stage"),
        novarocks_execution_types::TaskId::new(task).expect("nonzero task"),
        node_execution.worker_process_id(),
    )
}

/// No credential material exists to render, and none may be invented.
///
/// This used to prove that secret material never reached a rendering or a
/// rejection. Material no longer crosses this boundary at all (CAD-1 D1),
/// so what it proves now is the stronger fact: an established node execution holds
/// an announcement and nothing that looks like a credential.
#[test]
fn a_credential_domain_carries_no_material_to_render() {
    let fixture = Fixture::new();
    let node_execution = node_execution(1);
    fixture
        .establish(
            node_execution,
            vec![],
            no_contribution(),
            &credential(1, ANNOUNCED_SCOPE, live_until()),
        )
        .expect("establish");

    for rendered in [
        format!("{:?}", fixture.host),
        format!("{:?}", credential(3, ROTATED_SCOPE, live_until())),
    ] {
        for token in ["access-key", "session-token", "secret-access"] {
            assert!(
                !rendered.contains(token),
                "a credential-shaped token appeared in a rendering: {rendered}"
            );
        }
    }
}

#[cfg(novarocks_dev_controls)]
#[test]
fn stopped_materialization_retains_installed_facts_until_sender_join_and_release() {
    struct StopAfterInstall(Arc<FilterLedger>);
    impl NodeExecutionMaterializationControl for StopAfterInstall {
        fn is_stopped(&self) -> bool {
            self.0.installs.load(Ordering::SeqCst) != 0
        }
    }

    let fixture = Fixture::new();
    let attempt = 91_010;
    let node = node_execution(attempt);
    let senders = novarocks_worker::FilterSenders::for_test();
    let instance =
        novarocks_worker::SharedHostFactory::create(fixture.host.clone(), node, senders.clone())
            .unwrap();
    let ledger = &fixture.filter_factory.ledger;
    let result = instance.materialize(
        SharedFactsRequest::new(
            node,
            &catalog_payload(Vec::new()),
            &filter_payload(participant_contribution(attempt)),
            &query_options_payload(),
            &credential(1, ANNOUNCED_SCOPE, live_until()),
            &crate::connector_scan_test_support::test_support::operation_identity(),
        ),
        &StopAfterInstall(ledger.clone()),
    );
    assert!(result.is_err());
    assert_eq!(ledger.installs.load(Ordering::SeqCst), 1);
    assert_eq!(ledger.closes.load(Ordering::SeqCst), 0);
    assert!(
        fixture
            .host
            .participant_for_execution(node.query_execution_id())
            .is_some()
    );

    let sealed = instance.seal_runtime_filter_evidence();
    let fingerprint = sealed.runtime_filter().unwrap().fingerprint();
    test_worker_runtime().block_on(senders.join());
    assert_eq!(ledger.closes.load(Ordering::SeqCst), 0);
    let released = instance.release();
    assert_eq!(
        released.runtime_filter().unwrap().fingerprint(),
        fingerprint
    );
    assert_eq!(ledger.closes.load(Ordering::SeqCst), 1);
    assert!(
        fixture
            .host
            .participant_for_execution(node.query_execution_id())
            .is_none()
    );
    assert!(instance.release().runtime_filter().is_none());
    assert_eq!(ledger.closes.load(Ordering::SeqCst), 1);
}

#[cfg(novarocks_dev_controls)]
#[test]
fn scoped_shared_updates_rotate_the_original_credential_lease_in_order() {
    let fixture = Fixture::new();
    let node = node_execution(91_011);
    let senders = novarocks_worker::FilterSenders::for_test();
    let instance =
        novarocks_worker::SharedHostFactory::create(fixture.host.clone(), node, senders.clone())
            .unwrap();
    materialize_instance(
        &instance,
        node,
        vec![catalog_properties()],
        &credential(1, ANNOUNCED_SCOPE, live_until()),
    )
    .unwrap();
    let original = fixture.host.active_node_execution(node).unwrap();
    let resolver = fixture
        .host
        .storage_resolver_for_node_execution(node)
        .unwrap();
    for (epoch, scope) in [(2, ROTATED_SCOPE), (3, ANNOUNCED_SCOPE)] {
        instance
            .advance_shared_domain(&NodeExecutionDomainUpdate::Credential(credential(
                epoch,
                scope,
                live_until(),
            )))
            .unwrap();
        assert_eq!(
            original.credentials.installed_epoch(lease_id(1)),
            Some(epoch)
        );
        for requested in [ANNOUNCED_SCOPE, ROTATED_SCOPE] {
            let storage = storage_request(&format!("{requested}/file.parquet"));
            assert_eq!(
                resolver.resolve_vended_s3(&storage).is_ok(),
                requested == scope
            );
        }
    }
    assert!(
        instance
            .seal_runtime_filter_evidence()
            .runtime_filter()
            .is_none()
    );
    test_worker_runtime().block_on(senders.join());
    assert_eq!(fixture.query_leases(), 1);
    drop(instance.release());
    assert_eq!(fixture.query_leases(), 0);
    assert_eq!(original.credentials.installed_lease_count(), 0);
}

// Host-only tests have no running Worker. Hold only weak references to the
// isolated instances under test, including a call still unwinding on release.
#[derive(Default)]
pub(super) struct IsolatedNodes(Mutex<Vec<std::sync::Weak<crate::NodeData>>>);
impl IsolatedNodes {
    pub(super) fn all(&self) -> Vec<Arc<crate::NodeData>> {
        self.0
            .lock()
            .unwrap()
            .iter()
            .filter_map(std::sync::Weak::upgrade)
            .collect()
    }
}
impl WorkerNodeExecutionHost {
    fn create_instance(
        self: Arc<Self>,
        node: NodeExecutionRef,
        senders: novarocks_worker::FilterSenders,
    ) -> Result<Arc<super::RpcNodeExecutionInstance>, super::HostRejection> {
        let super::Lookup::Fixture(nodes) = self.directory() else {
            panic!("expected isolated node host")
        };
        let data = crate::NodeData::new(node);
        {
            let mut active = nodes.0.lock().unwrap();
            active.retain(|weak| weak.strong_count() > 0);
            if active
                .iter()
                .filter_map(std::sync::Weak::upgrade)
                .any(|live| live.node.query_execution_id() == node.query_execution_id())
            {
                return Err(super::node_execution_facts_rejection(
                    super::NodeExecutionFactsFailure::AlreadyMaterialized,
                ));
            }
            active.push(Arc::downgrade(&data));
        }
        self.install_instance(data, node, senders)
    }
}
impl SharedHostFactory for WorkerNodeExecutionHost {
    fn create(
        self: Arc<Self>,
        node: NodeExecutionRef,
        senders: novarocks_worker::FilterSenders,
    ) -> Result<Arc<dyn NodeExecutionHostInstance>, NodeRejection> {
        Ok(self.create_instance(node, senders)?)
    }
}

// Isolated host fixtures can inspect successive installations by identity.
impl super::TaskDeployment for WorkerNodeExecutionHost {
    fn host(&self) -> &WorkerNodeExecutionHost {
        self
    }

    fn installed(&self, execution: QueryExecutionId) -> Option<Arc<super::InstalledNodeExecution>> {
        self.directory().execution(execution)?.slot.get()
    }
}
