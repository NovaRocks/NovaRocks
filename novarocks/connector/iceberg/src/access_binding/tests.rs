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

mod vended_region;

use std::num::NonZeroUsize;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use super::*;
use novarocks_connector_api::connector::{
    ConnectorStorageResolver, ResolvedVendedS3Access, StorageAccessRequest,
};
use novarocks_connector_types::{
    CatalogCredentialBinding, CatalogCredentialMode, CatalogCredentialPurpose, CatalogHandle,
    CatalogName, CatalogProperties, CatalogProperty, CatalogVersion, ConnectorName,
    ConnectorRangeScope, CredentialConsumerRole,
};
use novarocks_fs::{FileCancellation, TokioFileIoRuntime, TokioFileIoSpawner};

#[test]
fn be_range_service_requires_and_preserves_exact_scan_scope() {
    let runtime = tokio::runtime::Runtime::new().expect("scan runtime");
    let spawner: Arc<dyn novarocks_fs::FileIoSpawner> =
        Arc::new(TokioFileIoSpawner::new(runtime.handle().clone()));
    let range_service = novarocks_fs::FileRangeService::new(
        NonZeroUsize::new(2).unwrap(),
        NonZeroUsize::new(1).unwrap(),
        NonZeroUsize::new(4).unwrap(),
        Arc::clone(&spawner),
    );
    let binding = IcebergReadBinding::new(
        None,
        FsAccessResolver::new(),
        Arc::new(TokioFileIoRuntime::new(runtime.handle().clone())),
        novarocks_fs::TokioRefreshExecutor::shared(runtime.handle().clone()),
        spawner,
    )
    .with_range_service(Arc::clone(&range_service));
    let deadline = Instant::now() + Duration::from_secs(1);
    let request = ConnectorRequestContext::try_new(
        deadline,
        novarocks_resource_api::stop::StopSource::new().view(),
        novarocks_connector_types::testkit::statement_operation_identity(),
    )
    .expect("connector request");
    let missing = binding
        .for_request(request.clone())
        .file_read_context(FileCancellation::from_connector_request(&request), deadline);
    assert!(
        missing.is_err(),
        "BE scan cannot invent a scheduling source"
    );
    let scope = ConnectorRangeScope::for_test(1, 2, 3, 4, 5, 6).expect("scope");
    let request = request.with_execution_source(
        novarocks_connector_api::connector::ConnectorScanBinding::for_test(scope),
    );
    let context = binding
        .for_request(request.clone())
        .file_read_context(FileCancellation::from_connector_request(&request), deadline)
        .expect("scoped file context");
    let range = context
        .range
        .expect("BE scan reads through the range service");
    assert!(Arc::ptr_eq(range.service(), &range_service));
    assert_eq!(
        range.scope(),
        novarocks_fs::FileRangeScope::for_test(1, 2, 3, 4, 5, 6).unwrap()
    );
}

struct RejectingVendedResolver {
    calls: AtomicUsize,
}

impl ConnectorStorageResolver for RejectingVendedResolver {
    fn resolve_vended_s3(
        &self,
        request: &StorageAccessRequest,
    ) -> Result<ResolvedVendedS3Access, ConnectorError> {
        assert_eq!(request.owner().catalog_name().as_str(), "vended-test");
        assert_eq!(request.location(), "s3://warehouse/table/data.parquet");
        self.calls.fetch_add(1, Ordering::SeqCst);
        Err(ConnectorError::new(
            ConnectorErrorKind::InvalidRequest,
            "test vended resolver denial",
        ))
    }
}

pub(super) const MULTI_VENDED_LOCATIONS: [&str; 2] = [
    "s3://warehouse/table/a/data.parquet",
    "s3://warehouse/table/b/data.parquet",
];

#[derive(Clone, Copy, Debug)]
pub(super) enum SelectionDifference {
    Lease,
    Epoch,
    Domain,
    Prefix,
    RenewalPath,
    MissingRenewalPath,
    PrivateGrant,
    ClientDelegation,
}

/// Both values come through the real request resolver. Only the second
/// location varies one actual selection dimension; no comparison is mocked.
pub(super) struct TwoLocationVendedResolver {
    pub(super) difference: Option<SelectionDifference>,
    pub(super) calls: AtomicUsize,
}
impl ConnectorStorageResolver for TwoLocationVendedResolver {
    fn resolve_vended_s3(
        &self,
        request: &StorageAccessRequest,
    ) -> Result<ResolvedVendedS3Access, ConnectorError> {
        assert_eq!(request.owner(), vended_catalog_properties().handle());
        assert!(MULTI_VENDED_LOCATIONS.contains(&request.location()));
        self.calls.fetch_add(1, Ordering::SeqCst);
        let difference = (request.location() == MULTI_VENDED_LOCATIONS[1])
            .then_some(self.difference)
            .flatten();
        use novarocks_connector_api::connector::CredentialSource;
        let mut source = CredentialSource::RoleLocal;
        let mut lease = [0x21; 16];
        let mut epoch = 1;
        let mut domain = [0x31; 32];
        let mut prefix = "s3://warehouse/table";
        let mut path = Some(endpoint_path());
        match difference {
            Some(SelectionDifference::Lease) => lease = [0x22; 16],
            Some(SelectionDifference::Epoch) => epoch = 2,
            Some(SelectionDifference::Domain) => domain = [0x32; 32],
            Some(SelectionDifference::Prefix) => prefix = "s3://warehouse/table/b",
            Some(SelectionDifference::RenewalPath) => {
                path = Some(CredentialRenewalPath::CredentialsEndpoint {
                    routing: routing("https://rest/v2/credentials"),
                    table: credential_table(),
                })
            }
            Some(SelectionDifference::MissingRenewalPath) => path = None,
            Some(SelectionDifference::PrivateGrant) => source = CredentialSource::Prefix,
            Some(SelectionDifference::ClientDelegation) => {
                source = CredentialSource::CoordinatorOnly;
                path = Some(CredentialRenewalPath::LoadTableDelegation {
                    routing: routing("https://rest/v1/namespaces/sales/tables/orders"),
                    table: credential_table(),
                });
            }
            None => {}
        }
        Ok(ResolvedVendedS3Access::new(
            StorageAccessDomainId::from_bytes(domain),
            novarocks_connector_api::connector::CredentialLeaseId::try_from_bytes(lease).unwrap(),
            epoch,
            novarocks_connector_api::connector::CredentialSetBinding {
                set_id: request.set_id(),
                ordinal: 0,
                refresh_enabled: true,
                source,
            },
            novarocks_connector_types::StorageCredentialScope::try_from_prefix(prefix).unwrap(),
            path,
            None,
            None,
        ))
    }
}

struct SeedResolver {
    expiry: u64,
    grant: novarocks_connector_types::VendedS3SeedGrantId,
}

impl ConnectorStorageResolver for SeedResolver {
    fn resolve_vended_s3(
        &self,
        request: &StorageAccessRequest,
    ) -> Result<ResolvedVendedS3Access, ConnectorError> {
        let original = TwoLocationVendedResolver {
            difference: None,
            calls: AtomicUsize::new(0),
        }
        .resolve_vended_s3(request)?;
        Ok(ResolvedVendedS3Access::new(
            original.storage_access_domain_id(),
            original.lease_id(),
            original.epoch(),
            original.binding(),
            original.matched_prefix().clone(),
            original.renewal_path().cloned(),
            Some(self.grant),
            Some(
                novarocks_connector_api::connector::VendedS3SeedMaterial::new(
                    Some(i64::try_from(self.expiry).unwrap()),
                    novarocks_fs::SecretValue::new("expired-access"),
                    novarocks_fs::SecretValue::new("expired-secret"),
                    novarocks_fs::SecretValue::new("expired-token"),
                ),
            ),
        ))
    }
}

#[test]
fn expired_seed_resolution_keeps_the_actual_renewing_authority_unseeded() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let binding = vending_binding(
        &runtime,
        Some(IcebergRestAuthMaterial::Bearer {
            token: novarocks_fs::SecretValue::new("node-token"),
        }),
        true,
    )
    .for_request(
        ConnectorRequestContext::try_new(
            Instant::now() + Duration::from_secs(1),
            novarocks_resource_api::stop::StopSource::new().view(),
            novarocks_connector_types::testkit::statement_operation_identity(),
        )
        .unwrap()
        .with_credential_set_id(novarocks_connector_types::CredentialSetId::from_bytes(
            [6; 16],
        ))
        .with_storage_resolver(Arc::new(SeedResolver {
            expiry: 1,
            grant: novarocks_connector_types::testkit::vended_s3_seed_grant_id(),
        })),
    );
    binding
        .resolve_access_for_locations(MULTI_VENDED_LOCATIONS)
        .unwrap();
    let selected = TwoLocationVendedResolver {
        difference: None,
        calls: AtomicUsize::new(0),
    }
    .resolve_vended_s3(
        &StorageAccessRequest::try_new(
            vended_catalog_properties().handle().clone(),
            novarocks_connector_types::CredentialSetId::from_bytes([6; 16]),
            MULTI_VENDED_LOCATIONS[0],
        )
        .unwrap(),
    )
    .unwrap();
    let id = StorageAuthorityId::new(
        vended_catalog_properties().handle().clone(),
        novarocks_connector_types::StorageCredentialScopePrefix::try_from_normalized(
            "s3://warehouse/table",
        )
        .unwrap(),
        binding
            .vended_renewal_identity(
                Some(&StaticCredentialReference::try_new("executor", "v1").unwrap()),
                Some(&endpoint_path()),
            )
            .unwrap()
            .unwrap()
            .capability_path(),
    )
    .with_selection(&selected);
    let registry = binding.resources.storage_authority_registry();
    assert!(
        registry.is_resident(&id),
        "the original renewal path was retained"
    );
    let authority = registry.authority(&id, Instant::now(), || {
        panic!("the actual resolution already installed this exact authority")
    });
    assert!(authority.id().capability().can_renew());
    assert_eq!(authority.metrics().refreshes_applied, 0);
    assert_eq!(registry.metrics().misses, 1);
    // No signing or acquisition is requested here. The FS component test
    // drives a real queued renewal and verifies the subsequent resident hit.
}

#[test]
fn worker_admission_checks_only_the_selected_grant_without_starting_io() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    for (difference, reason) in [
        (SelectionDifference::PrivateGrant, "coordinator-only"),
        (SelectionDifference::ClientDelegation, "client-supplied"),
    ] {
        let resolver = Arc::new(TwoLocationVendedResolver {
            difference: Some(difference),
            calls: AtomicUsize::new(0),
        });
        let binding = vending_binding(&runtime, None, false).for_request(
            ConnectorRequestContext::try_new(
                Instant::now() + Duration::from_secs(1),
                novarocks_resource_api::stop::StopSource::new().view(),
                novarocks_connector_types::testkit::statement_operation_identity(),
            )
            .unwrap()
            .with_credential_set_id(novarocks_connector_types::CredentialSetId::from_bytes(
                [6; 16],
            ))
            .with_storage_resolver(resolver.clone()),
        );
        binding
            .admit_worker_location(MULTI_VENDED_LOCATIONS[0])
            .unwrap();
        let error = binding
            .admit_worker_location(MULTI_VENDED_LOCATIONS[1])
            .unwrap_err();
        assert_eq!(error.kind(), ConnectorErrorKind::Unsupported);
        assert!(error.to_string().contains(reason));
        assert_eq!(resolver.calls.load(Ordering::SeqCst), 2);
        assert_eq!(
            binding
                .resources
                .storage_authority_registry()
                .metrics()
                .misses,
            0
        );
    }
}

#[test]
fn vended_multi_location_refuses_each_different_original_selection() {
    let runtime = tokio::runtime::Runtime::new().expect("binding runtime");
    for difference in [
        SelectionDifference::Lease,
        SelectionDifference::Epoch,
        SelectionDifference::Domain,
        SelectionDifference::Prefix,
        SelectionDifference::RenewalPath,
        SelectionDifference::MissingRenewalPath,
        SelectionDifference::PrivateGrant,
    ] {
        let resolver = Arc::new(TwoLocationVendedResolver {
            difference: Some(difference),
            calls: AtomicUsize::new(0),
        });
        // Reuse the real catalog binding whose role has no independent
        // vending identity. A selection refusal must precede authority or
        // operator admission, rather than fail later for missing material.
        let binding = vending_binding(&runtime, None, false).for_request(
            ConnectorRequestContext::try_new(
                Instant::now() + Duration::from_secs(1),
                novarocks_resource_api::stop::StopSource::new().view(),
                novarocks_connector_types::testkit::statement_operation_identity(),
            )
            .unwrap()
            .with_credential_set_id(novarocks_connector_types::CredentialSetId::from_bytes(
                [6; 16],
            ))
            .with_storage_resolver(resolver.clone()),
        );
        let registry = Arc::clone(binding.resources.storage_authority_registry());
        let error = binding
            .resolve_access_for_locations(MULTI_VENDED_LOCATIONS)
            .expect_err("different selections cannot share the first location's operator");
        assert_eq!(
            error.kind(),
            ConnectorErrorKind::InvalidRequest,
            "{difference:?}"
        );
        assert_eq!(
            error.message(),
            "Iceberg vended filesystem locations require different credential selections",
            "{difference:?}: refusal must be the actual multi-location selection gate"
        );
        assert_eq!(resolver.calls.load(Ordering::SeqCst), 2, "{difference:?}");
        assert_eq!(registry.metrics().resident, 0, "{difference:?}");
        assert_eq!(registry.metrics().misses, 0, "{difference:?}");
    }
}

#[test]
fn vended_multi_location_same_selection_resolves_both_paths_without_io() {
    let runtime = tokio::runtime::Runtime::new().expect("binding runtime");
    let resolver = Arc::new(TwoLocationVendedResolver {
        difference: None,
        calls: AtomicUsize::new(0),
    });
    let binding = vending_binding(&runtime, None, false).for_request(
        ConnectorRequestContext::try_new(
            Instant::now() + Duration::from_secs(1),
            novarocks_resource_api::stop::StopSource::new().view(),
            novarocks_connector_types::testkit::statement_operation_identity(),
        )
        .unwrap()
        .with_credential_set_id(novarocks_connector_types::CredentialSetId::from_bytes(
            [6; 16],
        ))
        .with_storage_resolver(resolver.clone()),
    );
    // Resolution builds the ordinary operator. No read, stat, signing, or
    // acquisition is requested; no secret or network fixture is needed.
    let access = binding
        .resolve_access_for_locations(MULTI_VENDED_LOCATIONS)
        .expect("the original same-selection path remains accepted");
    assert_eq!(
        access.access_domain(),
        StorageAccessDomainId::from_bytes([0x31; 32])
    );
    assert_eq!(access.scheme(), FsScheme::ObjectStore);
    assert_eq!(access.authority(), Some("warehouse"));
    assert_eq!(access.paths().len(), 2);
    for (actual, expected) in access.paths().iter().zip(MULTI_VENDED_LOCATIONS) {
        assert_eq!(actual.location().original(), expected);
    }
    assert_eq!(resolver.calls.load(Ordering::SeqCst), 2);
    assert_eq!(
        binding
            .resources
            .storage_authority_registry()
            .metrics()
            .resident,
        1
    );
    assert_eq!(
        binding
            .resources
            .storage_authority_registry()
            .metrics()
            .misses,
        1
    );
}

fn vended_catalog_properties() -> CatalogProperties {
    CatalogProperties::new(
        CatalogHandle::new(
            CatalogName::parse("vended-test").expect("catalog"),
            CatalogVersion::from_bytes([0x61; 32]),
        ),
        ConnectorName::parse("iceberg").expect("static connector name"),
        1,
        vec![
            CatalogProperty::new("aws.s3.endpoint", "http://minio:9000")
                .expect("endpoint property"),
            CatalogProperty::new("aws.s3.region", "us-east-1").expect("region property"),
        ],
        vec![
            CatalogCredentialBinding::try_new(
                CatalogCredentialPurpose::ObjectStoreData,
                CredentialConsumerRole::Worker,
                CatalogCredentialMode::Vended,
            )
            .expect("vended binding"),
        ],
    )
    .expect("catalog properties")
}

/// Catalog properties that also declare this node's own catalog identity.
fn vending_catalog_properties() -> CatalogProperties {
    CatalogProperties::new(
        CatalogHandle::new(
            CatalogName::parse("vended-test").expect("catalog"),
            CatalogVersion::from_bytes([0x61; 32]),
        ),
        ConnectorName::parse("iceberg").expect("static connector name"),
        1,
        vec![
            CatalogProperty::new("aws.s3.endpoint", "http://minio:9000")
                .expect("endpoint property"),
            CatalogProperty::new("aws.s3.region", "us-east-1").expect("region property"),
            CatalogProperty::new("iceberg.catalog.type", "rest").expect("type property"),
            CatalogProperty::new("uri", "http://rest:8181/catalog").expect("uri property"),
        ],
        vec![
            CatalogCredentialBinding::try_new(
                CatalogCredentialPurpose::ObjectStoreData,
                CredentialConsumerRole::Worker,
                CatalogCredentialMode::Vended,
            )
            .expect("vended binding"),
            CatalogCredentialBinding::try_new(
                CatalogCredentialPurpose::DataCredentialVending,
                CredentialConsumerRole::Worker,
                CatalogCredentialMode::Static(
                    StaticCredentialReference::try_new("executor", "v1")
                        .expect("vending reference"),
                ),
            )
            .expect("vending binding"),
        ],
    )
    .expect("catalog properties")
}

fn credential_table() -> novarocks_connector_api::connector::CredentialTableIdentity {
    novarocks_connector_api::connector::CredentialTableIdentity::try_new(
        vec![std::sync::Arc::from("sales")],
        std::sync::Arc::from("orders"),
        std::sync::Arc::from("8f1d0c6e-0000-4000-8000-000000000001"),
    )
    .expect("table identity")
}

fn routing(url: &str) -> novarocks_connector_api::connector::CredentialRoutingContext {
    novarocks_connector_api::connector::CredentialRoutingContext::try_new(
        url,
        [(Arc::from("x-tenant"), Arc::from("t1"))],
    )
    .expect("routing context")
}

fn endpoint_path() -> CredentialRenewalPath {
    CredentialRenewalPath::CredentialsEndpoint {
        routing: routing("https://rest/v1/credentials"),
        table: credential_table(),
    }
}

/// A resolver that answers the vending question the way one exact role
/// would: either it holds such an identity, or it structurally has none.
struct VendingResolver {
    material: Option<IcebergRestAuthMaterial>,
}

impl IcebergCredentialResolver for VendingResolver {
    fn resolve_object_store_static(
        &self,
        _reference: &StaticCredentialReference,
    ) -> Result<ObjectStoreSecretMaterial, ConnectorError> {
        Err(invalid("this test resolver vends no object-store material"))
    }

    fn resolve_data_credential_vending(
        &self,
        reference: &StaticCredentialReference,
    ) -> Result<IcebergRestAuthMaterial, ConnectorError> {
        assert_eq!(reference.name(), "executor");
        match &self.material {
            Some(IcebergRestAuthMaterial::Bearer { token }) => {
                Ok(IcebergRestAuthMaterial::Bearer {
                    token: token.clone(),
                })
            }
            Some(_) => unreachable!("test resolver only models the bearer shape"),
            None => Err(ConnectorError::new(
                ConnectorErrorKind::Unsupported,
                "role-local resolver provides no data-credential-vending identity",
            )),
        }
    }
}

pub(super) fn vending_binding(
    runtime: &tokio::runtime::Runtime,
    material: Option<IcebergRestAuthMaterial>,
    with_catalog_runtime: bool,
) -> IcebergReadBinding {
    let resources = FsAccessResources::new(
        Arc::new(
            novarocks_fs::ObjectStoreProviderPool::new(
                novarocks_fs::ObjectStoreProviderPoolOptions::default(),
            )
            .expect("provider pool"),
        ),
        FsAccessResolver::new(),
        Arc::new(TokioFileIoRuntime::new(runtime.handle().clone())),
        novarocks_fs::TokioRefreshExecutor::shared(runtime.handle().clone()),
        Arc::new(TokioFileIoSpawner::new(runtime.handle().clone())),
    );
    let binding = IcebergReadBinding::from_catalog_properties(
        resources,
        Arc::new(VendingResolver { material }),
        &vending_catalog_properties(),
    )
    .expect("vending binding");
    if with_catalog_runtime {
        binding.with_catalog_runtime(crate::resources::IcebergCatalogRuntime::new(
            runtime.handle().clone(),
        ))
    } else {
        binding
    }
}

#[test]
fn a_role_that_holds_no_vending_identity_is_seeded_rather_than_broken() {
    // CAD-1 D11. A coordinator answers `Unsupported` here on every read, so
    // treating that as a failure would break every coordinator-side vended
    // read rather than describing the role honestly.
    let runtime = tokio::runtime::Runtime::new().expect("runtime");
    let binding = vending_binding(&runtime, None, false);

    let renewal = binding
        .vended_renewal_identity(
            Some(&StaticCredentialReference::try_new("executor", "v1").expect("reference")),
            Some(&endpoint_path()),
        )
        .expect("an absent identity is an answer");
    assert!(renewal.is_none());
}

#[test]
fn an_acquisition_needs_both_a_declared_identity_and_an_advertised_address() {
    let runtime = tokio::runtime::Runtime::new().expect("runtime");
    let binding = vending_binding(
        &runtime,
        Some(IcebergRestAuthMaterial::Bearer {
            token: novarocks_fs::SecretValue::new("node-token"),
        }),
        true,
    );
    let reference = StaticCredentialReference::try_new("executor", "v1").expect("reference");

    // Neither half alone can acquire, and neither is an error.
    assert!(
        binding
            .vended_renewal_identity(Some(&reference), None)
            .expect("no address is an answer")
            .is_none()
    );
    assert!(
        binding
            .vended_renewal_identity(None, Some(&endpoint_path()))
            .expect("no declared identity is an answer")
            .is_none()
    );

    let renewal = binding
        .vended_renewal_identity(Some(&reference), Some(&endpoint_path()))
        .expect("resolved identity")
        .expect("both halves present");
    assert!(matches!(
        &renewal.authorization,
        VendedRenewalAuthorization::Legacy { reference: selected, .. } if selected == &reference
    ));
    assert!(matches!(
        renewal.capability_path(),
        AuthorityCapabilityPath::CredentialsEndpoint { routing: route, .. }
            if route == routing("https://rest/v1/credentials")
    ));
}

#[test]
fn a_vending_identity_without_a_catalog_bridge_is_a_composition_error() {
    // D12's deployment consequence caught at its own boundary: a role that
    // was given an identity but no way to use it must say so, not silently
    // fall back to the seeded shape and expire mid-scan.
    let runtime = tokio::runtime::Runtime::new().expect("runtime");
    let binding = vending_binding(
        &runtime,
        Some(IcebergRestAuthMaterial::Bearer {
            token: novarocks_fs::SecretValue::new("node-token"),
        }),
        false,
    );

    let error = binding
        .vended_renewal_identity(
            Some(&StaticCredentialReference::try_new("executor", "v1").expect("reference")),
            Some(&endpoint_path()),
        )
        .expect_err("a usable identity with no bridge cannot be silently downgraded");
    assert!(error.message().contains("catalog runtime"));
}

#[test]
fn a_catalog_that_vends_only_through_load_table_is_a_renewal_path_too() {
    // CAD-1 acceptance 9. Unity Catalog OSS does not implement the
    // credentials endpoint at all, so a design that only knew that path
    // would leave such a deployment unable to renew anything.
    let runtime = tokio::runtime::Runtime::new().expect("runtime");
    let binding = vending_binding(
        &runtime,
        Some(IcebergRestAuthMaterial::Bearer {
            token: novarocks_fs::SecretValue::new("node-token"),
        }),
        true,
    );
    let reference = StaticCredentialReference::try_new("executor", "v1").expect("reference");
    let announced = CredentialRenewalPath::LoadTableDelegation {
        routing: routing("https://rest/v1/namespaces/sales%1Feu/tables/orders"),
        table: novarocks_connector_api::connector::CredentialTableIdentity::try_new(
            vec![Arc::from("sales"), Arc::from("eu")],
            Arc::from("orders"),
            Arc::from("8f1d0c6e-0000-4000-8000-000000000001"),
        )
        .expect("delegation"),
    };

    let renewal = binding
        .vended_renewal_identity(Some(&reference), Some(&announced))
        .expect("resolved identity")
        .expect("a load-table catalog can still renew");
    match renewal.capability_path() {
        AuthorityCapabilityPath::LoadTableDelegation {
            principal,
            routing: route,
            namespace,
            table,
            table_uuid,
        } => {
            assert_eq!(principal, reference);
            assert_eq!(
                route,
                routing("https://rest/v1/namespaces/sales%1Feu/tables/orders")
            );
            // The canonical Iceberg multi-level separator, not a dot: a
            // level may contain a dot, and a key that joined on one would
            // make two different namespaces the same authority.
            assert_eq!(namespace.as_ref(), "sales\u{1f}eu");
            assert_eq!(table.as_ref(), "orders");
            assert_eq!(table_uuid.as_ref(), "8f1d0c6e-0000-4000-8000-000000000001");
        }
        other => panic!("expected a load-table capability, got {other:?}"),
    }
}

#[test]
fn an_unparseable_announcement_is_refused_rather_than_degraded() {
    // The identity check is the only thing standing between a response and
    // material installed for the wrong table, so an announcement this node
    // cannot parse must stop the acquisition rather than weaken it.
    let runtime = tokio::runtime::Runtime::new().expect("runtime");
    let binding = vending_binding(
        &runtime,
        Some(IcebergRestAuthMaterial::Bearer {
            token: novarocks_fs::SecretValue::new("node-token"),
        }),
        true,
    );
    let announced = CredentialRenewalPath::LoadTableDelegation {
        routing: routing("https://rest/v1/namespaces/sales/tables/orders"),
        table: novarocks_connector_api::connector::CredentialTableIdentity::try_new(
            vec![Arc::from("sales")],
            Arc::from("orders"),
            Arc::from("not-a-uuid"),
        )
        .expect("delegation"),
    };

    let error = binding
        .vended_renewal_identity(
            Some(&StaticCredentialReference::try_new("executor", "v1").expect("reference")),
            Some(&announced),
        )
        .expect_err("an unparseable table identity cannot be acquired against");
    assert_eq!(error.kind(), ConnectorErrorKind::InvalidRequest);
    assert_eq!(
        error.message(),
        "announced credential table identity must contain a UUID"
    );
}

#[test]
fn the_two_capability_paths_are_different_authority_identities() {
    // CAD-1 D0: material is part of the storage client's identity, so a
    // seeded authority and an acquiring one must not share a pool entry --
    // otherwise a renewing node would sign with material it cannot replace.
    let owner = CatalogHandle::new(
        CatalogName::parse("vended-test").expect("catalog"),
        CatalogVersion::from_bytes([0x61; 32]),
    );
    let scope = novarocks_connector_types::StorageCredentialScopePrefix::try_from_normalized(
        "s3://warehouse/table",
    )
    .expect("prefix");
    let seeded = StorageAuthorityId::new(
        owner.clone(),
        scope.clone(),
        AuthorityCapabilityPath::SeededWithoutRenewal { grant: None },
    );
    let acquiring = StorageAuthorityId::new(
        owner,
        scope,
        AuthorityCapabilityPath::CredentialsEndpoint {
            table: credential_table(),
            principal: StaticCredentialReference::try_new("executor", "v1").expect("reference"),
            routing: routing("https://rest/v1/credentials"),
        },
    );
    assert_ne!(seeded, acquiring);
}

#[test]
fn requires_a_composition_owned_runtime() {
    let runtime = tokio::runtime::Runtime::new().expect("build explicit Tokio runtime");
    let file_runtime: Arc<dyn FileIoRuntime> =
        Arc::new(TokioFileIoRuntime::new(runtime.handle().clone()));
    let io_spawner: Arc<dyn FileIoSpawner> =
        Arc::new(TokioFileIoSpawner::new(runtime.handle().clone()));
    let binding = IcebergReadBinding::new(
        None,
        FsAccessResolver::new(),
        Arc::clone(&file_runtime),
        novarocks_fs::TokioRefreshExecutor::shared(runtime.handle().clone()),
        Arc::clone(&io_spawner),
    );

    let context = binding
        .file_read_context(
            FileCancellation::new(),
            Instant::now() + Duration::from_secs(1),
        )
        .expect("build file read context");

    assert!(Arc::ptr_eq(&context.runtime, &file_runtime));
    assert!(Arc::ptr_eq(&context.io_spawner, &io_spawner));
}

#[test]
fn object_store_writer_binding_never_discovers_credentials() {
    let runtime = tokio::runtime::Runtime::new().expect("build Tokio runtime");
    let config = novarocks_fs::ObjectStoreConfig {
        endpoint: "http://minio:9000".to_string(),
        access_key_id: novarocks_fs::SecretValue::new("test"),
        access_key_secret: novarocks_fs::SecretValue::new("test"),
        session_token: None,
        enable_path_style_access: Some(true),
        region: None,
        retry_max_times: None,
        retry_min_delay_ms: None,
        retry_max_delay_ms: None,
        timeout_ms: None,
        io_timeout_ms: None,
    };
    let binding = IcebergReadBinding::new(
        Some(config),
        FsAccessResolver::new(),
        Arc::new(TokioFileIoRuntime::new(runtime.handle().clone())),
        novarocks_fs::TokioRefreshExecutor::shared(runtime.handle().clone()),
        Arc::new(TokioFileIoSpawner::new(runtime.handle().clone())),
    );

    let selected = binding
        .object_store_binding_for_location("s3://warehouse/staging/data.parquet")
        .expect("select object store")
        .expect("object store binding");
    assert_eq!(selected.bucket(), "warehouse");
    assert_eq!(selected.endpoint_config().endpoint, "http://minio:9000");
    assert!(
        binding
            .object_store_binding_for_location("file:///tmp/data.parquet")
            .expect("local location")
            .is_none()
    );
}

#[test]
fn vended_object_store_refuses_to_use_the_static_resolver_without_request_context() {
    let runtime = tokio::runtime::Runtime::new().expect("build Tokio runtime");
    let resources = FsAccessResources::new(
        Arc::new(
            novarocks_fs::ObjectStoreProviderPool::new(
                novarocks_fs::ObjectStoreProviderPoolOptions::default(),
            )
            .expect("provider pool"),
        ),
        FsAccessResolver::new(),
        Arc::new(TokioFileIoRuntime::new(runtime.handle().clone())),
        novarocks_fs::TokioRefreshExecutor::shared(runtime.handle().clone()),
        Arc::new(TokioFileIoSpawner::new(runtime.handle().clone())),
    );
    let binding = IcebergReadBinding::from_catalog_properties(
        resources,
        Arc::new(TestCredentialResolver {
            object_store_config: None,
        }),
        &vended_catalog_properties(),
    )
    .expect("vended binding");
    assert!(binding.requires_request_storage_resolver());

    let error = binding
        .resolve_access("s3://warehouse/table/data.parquet")
        .expect_err("vended access without request resolver must fail closed");
    assert_eq!(error.kind(), ConnectorErrorKind::InvalidRequest);
    assert!(error.message().contains("query storage resolver"));
}

#[test]
fn vended_object_store_uses_the_request_resolver_instead_of_static_credentials() {
    let runtime = tokio::runtime::Runtime::new().expect("build Tokio runtime");
    let resources = FsAccessResources::new(
        Arc::new(
            novarocks_fs::ObjectStoreProviderPool::new(
                novarocks_fs::ObjectStoreProviderPoolOptions::default(),
            )
            .expect("provider pool"),
        ),
        FsAccessResolver::new(),
        Arc::new(TokioFileIoRuntime::new(runtime.handle().clone())),
        novarocks_fs::TokioRefreshExecutor::shared(runtime.handle().clone()),
        Arc::new(TokioFileIoSpawner::new(runtime.handle().clone())),
    );
    let binding = IcebergReadBinding::from_catalog_properties(
        resources,
        Arc::new(TestCredentialResolver {
            object_store_config: None,
        }),
        &vended_catalog_properties(),
    )
    .expect("vended binding");
    let resolver = Arc::new(RejectingVendedResolver {
        calls: AtomicUsize::new(0),
    });
    let request = ConnectorRequestContext::try_new(
        Instant::now() + Duration::from_secs(1),
        novarocks_resource_api::stop::StopSource::new().view(),
        novarocks_connector_types::testkit::statement_operation_identity(),
    )
    .expect("request context")
    .with_credential_set_id(novarocks_connector_types::CredentialSetId::from_bytes(
        [6; 16],
    ))
    .with_storage_resolver(resolver.clone());

    let binding = binding.for_request(request);
    let error = binding
        .resolve_access("s3://warehouse/table/data.parquet")
        .expect_err("resolver denial must not fall back to static credentials");
    assert_eq!(error.kind(), ConnectorErrorKind::InvalidRequest);
    assert_eq!(resolver.calls.load(Ordering::SeqCst), 1);
    let cancel = FileCancellation::new();
    let context = binding
        .file_read_context(cancel.clone(), Instant::now() + Duration::from_secs(5))
        .unwrap();
    let check =
        || binding.resolve_reader_access(["s3://warehouse/table/data.parquet"], &context, true);
    let denied = runtime
        .block_on(check())
        .expect_err("cache access also requires authorization");
    assert_eq!(denied.kind(), ConnectorErrorKind::InvalidRequest);
    assert_eq!(resolver.calls.load(Ordering::SeqCst), 2);
    cancel.cancel();
    assert!(runtime.block_on(check()).is_err());
    assert_eq!(resolver.calls.load(Ordering::SeqCst), 2);
    // Even a request that would not need to sign a GET must be admitted
    // before a lookup. A refusal must not be recorded as a cache miss.
    let mut metadata = binding.clone();
    let store = Arc::new(MemoryStore::new(4096, 128, Duration::from_secs(30)));
    metadata.resources = metadata.resources.with_memory_store(store.clone());
    metadata.metadata_scope = Some(MemoryScope::new(
        vended_catalog_properties().handle().clone(),
    ));
    let io = crate::fs_io::metadata_file_io("", metadata);
    let input = io.new_input("s3://warehouse/table/data.parquet").unwrap();
    assert!(runtime.block_on(input.metadata()).is_err());
    assert!(runtime.block_on(input.read()).is_err());
    assert_eq!(resolver.calls.load(Ordering::SeqCst), 4);
    assert!(store.snapshot().catalogs.is_empty());
}

#[tokio::test]
async fn immutable_input_pins_authorized_bytes_between_length_reservation_and_delivery() {
    let runtime = tokio::runtime::Handle::current();
    let mut binding = IcebergReadBinding::new(
        None,
        FsAccessResolver::new(),
        Arc::new(TokioFileIoRuntime::new(runtime.clone())),
        novarocks_fs::TokioRefreshExecutor::shared(runtime.clone()),
        Arc::new(TokioFileIoSpawner::new(runtime)),
    );
    let store = Arc::new(MemoryStore::new(4096, 8, Duration::from_secs(3600)));
    binding.resources = binding.resources.with_memory_store(store.clone());
    binding.metadata_scope = Some(MemoryScope::new(CatalogHandle::new(
        CatalogName::parse("lake").unwrap(),
        CatalogVersion::from_bytes([2; 32]),
    )));
    let directory = tempfile::tempdir().unwrap();
    let file = directory.path().join("manifest.avro");
    let path = format!("file://{}", file.display());
    std::fs::write(&file, b"manifest").unwrap();
    let io = crate::fs_io::metadata_file_io(&path, binding.clone());
    let second = directory.path().join("another.avro");
    std::fs::write(&second, b"distinct").unwrap();
    let other = format!("file://{}", second.display());
    for (uri, expected) in [(&path, b"manifest"), (&other, b"distinct")] {
        let verification = io.new_output(uri).unwrap().to_input_file();
        assert_eq!(&verification.read().await.unwrap()[..], expected);
    }
    assert!(store.snapshot().catalogs.is_empty());
    let cold = io.new_input(&path).unwrap();
    assert_eq!(cold.metadata().await.unwrap().size, 8);
    assert_eq!(store.snapshot().retained_bytes, 0);
    assert_eq!(
        &cold.reader().await.unwrap().read(1..3).await.unwrap()[..],
        b"an"
    );
    let cold_stats = &store.snapshot().catalogs["lake"];
    assert_eq!(cold_stats.bytes_read_externally, 8);
    assert_eq!(cold_stats.bytes_read_from_cache, 2);
    assert_eq!(cold_stats.hits, 0);
    std::fs::remove_file(&file).unwrap();
    let hot = io.new_input(&path).unwrap();
    assert!(!hot.exists().await.unwrap());
    assert_eq!(hot.metadata().await.unwrap().size, 8);
    let stop = novarocks_resource_api::stop::StopSource::new();
    let context = ConnectorRequestContext::try_new(
        Instant::now() + Duration::from_secs(30),
        stop.view(),
        novarocks_connector_types::testkit::statement_operation_identity(),
    )
    .unwrap();
    let cancelled = crate::fs_io::metadata_file_io(&path, binding.for_request(context))
        .new_input(&path)
        .unwrap();
    stop.request_stop();
    assert!(cancelled.metadata().await.is_err());
    assert!(cancelled.read().await.is_err());
    let direct = crate::fs_io::metadata_file_io(&path, binding.with_metadata_cache_enabled(false));
    assert!(direct.new_input(&path).unwrap().metadata().await.is_err());
    store.invalidate(&path);
    assert_eq!(store.snapshot().retained_bytes, 0);
    assert_eq!(&hot.read().await.unwrap()[..], b"manifest");
    let reader = hot.reader().await.unwrap();
    assert!(reader.read(7..9).await.is_err());
    assert_eq!(&reader.read(3..8).await.unwrap()[..], b"ifest");
    assert!(io.new_input(&path).unwrap().read().await.is_err());
    let stats = &store.snapshot().catalogs["lake"];
    assert_eq!(stats.fills, 1);
    assert_eq!(stats.hits, 1);
    assert_eq!(stats.bytes_read_from_cache, 15);
    assert_eq!(stats.bytes_read_externally, 8);
    std::fs::write(&file, b"original").unwrap();
    let incomplete = io.new_input(&path).unwrap();
    assert_eq!(incomplete.metadata().await.unwrap().size, 8);
    std::fs::write(&file, b"short").unwrap();
    assert!(incomplete.read().await.is_err());
    let failed = &store.snapshot().catalogs["lake"];
    assert_eq!(failed.failed_read_bytes, 5);
    assert_eq!(failed.bytes_read_externally, 8);
    assert_eq!(store.snapshot().retained_bytes, 0);
}

#[test]
fn warm_metadata_remains_subject_to_the_current_seed_authority() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let mut binding = vending_binding(&runtime, None, false);
    let store = Arc::new(MemoryStore::new(4096, 128, Duration::from_secs(30)));
    let scope = MemoryScope::new(vended_catalog_properties().handle().clone());
    let path = MULTI_VENDED_LOCATIONS[0];
    let key = scope.key(StorageAccessDomainId::from_bytes([0x31; 32]), path);
    assert!(store.publish(key.clone(), bytes::Bytes::from_static(b"manifest")));
    binding.resources = binding.resources.with_memory_store(store.clone());
    binding.metadata_scope = Some(scope);
    let input = |expiry| {
        let context = ConnectorRequestContext::try_new(
            Instant::now() + Duration::from_secs(10),
            novarocks_resource_api::stop::StopSource::new().view(),
            novarocks_connector_types::testkit::statement_operation_identity(),
        )
        .unwrap()
        .with_credential_set_id(novarocks_connector_types::CredentialSetId::from_bytes(
            [6; 16],
        ))
        .with_storage_resolver(Arc::new(SeedResolver {
            expiry,
            grant: novarocks_connector_types::testkit::vended_s3_seed_grant_id(),
        }));
        crate::fs_io::metadata_file_io(path, binding.for_request(context))
            .new_input(path)
            .unwrap()
    };
    use std::time::{SystemTime, UNIX_EPOCH};
    let expiry = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64
        + 3_600_000;
    let granted = input(expiry);
    assert_eq!(runtime.block_on(granted.metadata()).unwrap().size, 8);
    assert_eq!(&runtime.block_on(granted.read()).unwrap()[..], b"manifest");
    let expired = input(1);
    assert!(runtime.block_on(expired.metadata()).is_err());
    assert!(runtime.block_on(expired.read()).is_err());
    let snapshot = store.snapshot();
    let observations = &snapshot.catalogs[key.catalog()];
    assert_eq!(observations.hits, 1);
    assert_eq!(observations.bytes_read_externally, 0);
    assert_eq!(observations.bytes_read_from_cache, 8);
}

fn disk_manager(dir: &tempfile::TempDir) -> Arc<novarocks_fs::file_system_cache::disk::DiskStore> {
    use novarocks_fs::file_system_cache::disk::{DiskConfig, DiskDirectory, DiskStore};
    let store = DiskStore::open_observed(
        DiskConfig {
            directories: vec![DiskDirectory {
                path: dir.path().join("pages"),
                capacity: 1024 * 1024,
            }],
            page_size: 65536,
            ttl: Duration::from_secs(3600),
        },
        Default::default(),
        |work| work(),
    )
    .unwrap();
    store.recover().unwrap();
    store
}

#[tokio::test]
async fn disk_inputs_pin_metadata_and_reuse_only_the_current_source() {
    let runtime = tokio::runtime::Handle::current();
    let mut binding = IcebergReadBinding::new(
        None,
        FsAccessResolver::new(),
        Arc::new(TokioFileIoRuntime::new(runtime.clone())),
        novarocks_fs::TokioRefreshExecutor::shared(runtime.clone()),
        Arc::new(TokioFileIoSpawner::new(runtime)),
    );
    let dir = tempfile::tempdir().unwrap();
    let store = disk_manager(&dir);
    binding.resources = binding.resources.with_disk_store(store.clone());
    let owner = CatalogHandle::new(
        CatalogName::parse("lake").unwrap(),
        CatalogVersion::from_bytes([7; 32]),
    );
    let binding =
        binding.with_cache_policy(crate::catalog_config::IcebergCachePolicy::Disk, &owner);
    let file = dir.path().join("manifest.avro");
    let path = format!("file://{}", file.display());
    std::fs::write(&file, b"original").unwrap();
    let io = crate::fs_io::metadata_file_io(&path, binding);
    for _ in 0..2 {
        let input = io.new_input(&path).unwrap();
        assert_eq!(input.metadata().await.unwrap().size, 8);
        assert_eq!(&input.read().await.unwrap()[..], b"original");
    }
    let stats = &store.catalog_stats()["lake"];
    assert_eq!(stats.bytes_read_externally, 8);
    assert_eq!(stats.bytes_read_from_cache, 8);
    let next = dir.path().join("next");
    std::fs::write(&next, b"replaced").unwrap();
    std::fs::rename(next, file).unwrap();
    assert_eq!(
        &io.new_input(&path).unwrap().read().await.unwrap()[..],
        b"replaced"
    );
    assert_eq!(store.catalog_stats()["lake"].bytes_read_externally, 16);
}

impl IcebergReadBinding {
    pub(crate) fn for_disk_test(mut self, dir: &tempfile::TempDir) -> Self {
        self.resources = self.resources.with_disk_store(disk_manager(dir));
        self.with_cache_policy(
            crate::catalog_config::IcebergCachePolicy::Disk,
            &CatalogHandle::new(
                CatalogName::parse("lake").unwrap(),
                CatalogVersion::from_bytes([3; 32]),
            ),
        )
    }
}

#[test]
fn cached_metadata_requires_original_admission_before_acquiring_credentials() {
    use novarocks_connector_api::connector::{
        ConnectorIoAdmissionPort, ConnectorIoRequest, ConnectorPayloadRetentionGuard,
    };
    use novarocks_resource_api::SharedDependency;

    struct Refused(SharedDependency);
    impl ConnectorIoAdmissionPort for Refused {
        fn request(
            &self,
            selected: SharedDependency,
        ) -> Result<ConnectorIoRequest, ConnectorError> {
            assert_eq!(selected, self.0);
            Err(ConnectorError::new(
                ConnectorErrorKind::ResourceExhausted,
                "original read admission refused",
            ))
        }

        fn request_owned(
            &self,
            _: std::num::NonZeroU64,
        ) -> Result<ConnectorIoRequest, ConnectorError> {
            panic!("no owned allocation")
        }

        fn publication_obligation_started(&self) {
            panic!("no publication")
        }

        fn retain_payload(&self) -> Result<ConnectorPayloadRetentionGuard, ConnectorError> {
            panic!("no payload")
        }
    }

    let runtime = tokio::runtime::Runtime::new().unwrap();
    let binding = vending_binding(
        &runtime,
        Some(IcebergRestAuthMaterial::Bearer {
            token: novarocks_fs::SecretValue::new("node-token"),
        }),
        true,
    );
    let path = MULTI_VENDED_LOCATIONS[0];
    let port = Arc::new(Refused(binding.selected_io_dependency(path).unwrap()));
    let stop = novarocks_resource_api::stop::StopSource::new();
    let request = ConnectorRequestContext::try_new(
        Instant::now() + Duration::from_secs(10),
        stop.view(),
        novarocks_connector_types::testkit::statement_operation_identity(),
    )
    .unwrap()
    .with_io_admission(port.clone())
    .with_credential_set_id(novarocks_connector_types::CredentialSetId::new())
    .with_storage_resolver(Arc::new(TwoLocationVendedResolver {
        difference: None,
        calls: AtomicUsize::new(0),
    }));
    let result = runtime.block_on(
        binding
            .for_request(request)
            .authorized_metadata_access(path),
    );
    assert_eq!(
        result.expect_err("admission must fail").kind(),
        ConnectorErrorKind::ResourceExhausted
    );
}
