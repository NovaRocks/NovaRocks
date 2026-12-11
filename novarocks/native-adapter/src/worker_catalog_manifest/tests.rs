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

use super::*;
use std::num::NonZeroUsize;

use novarocks_connector_contract::{CatalogHandle, CatalogVersion, ConnectorInstanceId};
use novarocks_execution_types::{
    CatalogManagementMode, CatalogManifestCommitment, RuntimeEndpoint,
};
use novarocks_rpc_trust::{
    DeploymentId, RpcCallerSubject, RpcTransportMode, RpcTrust, ValidatedSharedSecret,
};
use novarocks_secret::SecretValue;
use prost::Message;
use tonic::Code;

fn fixture_request(
    process: WorkerProcessId,
    manifest: &CatalogManifest,
) -> proto::FetchCatalogManifestPageRequest {
    CatalogManifestPageRequest::new(
        process,
        manifest.root(),
        0,
        NonZeroUsize::new(1024).unwrap(),
    )
    .to_proto()
}

fn fixture_manifest(name: &str) -> Arc<CatalogManifest> {
    Arc::new(
        CatalogManifest::try_from_handles([CatalogHandle::new(
            ConnectorInstanceId::try_from_canonical(name).unwrap(),
            CatalogVersion::from_bytes([1; 32]),
        )])
        .unwrap(),
    )
}

fn descriptor(process_id: WorkerProcessId) -> WorkerProcessDescriptor {
    WorkerProcessDescriptor::try_new(
        process_id,
        RuntimeEndpoint::new("be.test", 9100).unwrap(),
        RuntimeEndpoint::new("be-control.test", 9101).unwrap(),
        "manifest-fixture",
        "fixture-build",
        novarocks_cluster_types::NodeVersion::try_new("novarocks-test").unwrap(),
        4096,
        Some(novarocks_cluster_types::InstallationNodeId::try_new("worker-test").unwrap()),
    )
    .unwrap()
}

fn authenticated_request(
    identity: Option<RpcProcessIdentity>,
) -> Request<proto::FetchCatalogManifestPageRequest> {
    let trust = RpcTrust::new(
        DeploymentId::parse("manifest-fixture").unwrap(),
        ValidatedSharedSecret::new(SecretValue::new("0123456789abcdef0123456789abcdef")).unwrap(),
        RpcCallerSubject::parse("catalog-manifest-fixture").unwrap(),
        RpcTransportMode::Disabled,
    );
    if let Some(identity) = identity {
        trust.bind_process_identity(identity).unwrap();
    }
    let mut request = Request::new(proto::FetchCatalogManifestPageRequest::default());
    trust
        .apply_client_authorization(request.metadata_mut())
        .unwrap();
    let authenticated = trust.verify_metadata(request.metadata()).unwrap();
    request.extensions_mut().insert(authenticated);
    request
}

#[test]
fn manifest_reads_require_the_process_role_from_signed_deployment_auth() {
    let missing = Request::new(proto::FetchCatalogManifestPageRequest::default());
    assert_eq!(
        authenticate_manifest_coordinator(&missing)
            .unwrap_err()
            .code(),
        Code::Unauthenticated
    );
    let unbound = authenticated_request(None);
    assert_eq!(
        authenticate_manifest_coordinator(&unbound)
            .unwrap_err()
            .code(),
        Code::Unauthenticated
    );
    let backend = authenticated_request(Some(RpcProcessIdentity::Worker(
        novarocks_cluster_types::testkit::worker_process_id(),
    )));
    assert_eq!(
        authenticate_manifest_coordinator(&backend)
            .unwrap_err()
            .code(),
        Code::PermissionDenied
    );
    let coordinator = authenticated_request(Some(RpcProcessIdentity::Coordinator(
        novarocks_cluster_types::testkit::coordinator_process_id(),
    )));
    assert!(authenticate_manifest_coordinator(&coordinator).is_ok());
}

#[test]
fn uninstalled_authority_is_a_lifecycle_failure_and_installed_root_is_exact() {
    let process = novarocks_cluster_types::testkit::worker_process_id();
    let manifest = fixture_manifest("lake");
    let raw = fixture_request(process, &manifest);
    let unavailable = WorkerCatalogManifestAuthority::respond(None, raw, 512).unwrap_err();
    assert_eq!(unavailable.code(), Code::Unavailable);
    assert_eq!(
        unavailable.message(),
        "backend process has not installed its catalog manifest authority"
    );

    let base = descriptor(process);
    assert!(WorkerCatalogManifestAuthority::try_new(&base, manifest.clone()).is_err());
    let committed = base
        .with_catalog_manifest(CatalogManifestCommitment::new(
            CatalogManagementMode::Static,
            manifest.root(),
        ))
        .unwrap();
    assert!(
        WorkerCatalogManifestAuthority::try_new(&committed, fixture_manifest("elsewhere")).is_err()
    );
    assert!(WorkerCatalogManifestAuthority::try_new(&committed, manifest).is_ok());
}

#[test]
fn only_exact_process_pages_within_the_control_listener_limit_are_emitted() {
    let process = novarocks_cluster_types::testkit::worker_process_id();
    let manifest = fixture_manifest("lake");
    let committed = descriptor(process)
        .with_catalog_manifest(CatalogManifestCommitment::new(
            CatalogManagementMode::Static,
            manifest.root(),
        ))
        .unwrap();
    let authority = WorkerCatalogManifestAuthority::try_new(&committed, manifest.clone()).unwrap();
    let raw = fixture_request(process, &manifest);
    let complete =
        WorkerCatalogManifestAuthority::respond(Some(&authority), raw.clone(), 1024).unwrap();
    assert!(complete.last);
    let local_response_maximum = complete.encoded_len() - 1;
    let page = WorkerCatalogManifestAuthority::respond(
        Some(&authority),
        raw.clone(),
        local_response_maximum,
    )
    .unwrap();
    assert!(!page.last);
    assert!(page.encode_to_vec().len() <= local_response_maximum);
    assert_eq!(
        WorkerCatalogManifestAuthority::respond(Some(&authority), raw, 1)
            .unwrap_err()
            .code(),
        Code::ResourceExhausted,
    );

    let stale = fixture_request(
        novarocks_cluster_types::testkit::worker_process_id(),
        &manifest,
    );
    assert_eq!(
        WorkerCatalogManifestAuthority::respond(Some(&authority), stale, 1024)
            .unwrap_err()
            .code(),
        Code::FailedPrecondition,
    );
    let unexpected_root = fixture_request(process, &fixture_manifest("changed"));
    assert_eq!(
        WorkerCatalogManifestAuthority::respond(Some(&authority), unexpected_root, 1024)
            .unwrap_err()
            .code(),
        Code::FailedPrecondition,
    );
    assert_eq!(
        WorkerCatalogManifestAuthority::respond(
            Some(&authority),
            proto::FetchCatalogManifestPageRequest::default(),
            1024,
        )
        .unwrap_err()
        .code(),
        Code::InvalidArgument,
    );
}
