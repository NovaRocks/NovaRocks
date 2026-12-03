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
use novarocks_execution_contract::{
    CatalogManagementMode, CatalogManifestCommitment, RuntimeEndpoint,
};
use novarocks_native_trust::{
    DeploymentId, NativeCallerSubject, NativeTransportMode, NativeTrust, ValidatedSharedSecret,
};
use novarocks_secret::SecretValue;
use novarocks_types::FrontendProcessId;
use prost::Message;
use tonic::Code;

fn fixture_request(
    process: BackendProcessId,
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

fn descriptor(process_id: BackendProcessId) -> BackendProcessDescriptor {
    BackendProcessDescriptor::try_new(
        process_id,
        RuntimeEndpoint::new("be.test", 9100).unwrap(),
        RuntimeEndpoint::new("be-control.test", 9101).unwrap(),
        "manifest-fixture",
        "fixture-build",
        novarocks_execution_contract::membership::NodeVersion::try_new("novarocks-test").unwrap(),
        4096,
    )
    .unwrap()
}

fn authenticated_request(
    identity: Option<NativeProcessIdentity>,
) -> Request<proto::FetchCatalogManifestPageRequest> {
    let trust = NativeTrust::new(
        DeploymentId::parse("manifest-fixture").unwrap(),
        ValidatedSharedSecret::new(SecretValue::new("0123456789abcdef0123456789abcdef")).unwrap(),
        NativeCallerSubject::parse("catalog-manifest-fixture").unwrap(),
        NativeTransportMode::Disabled,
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
        authenticate_manifest_frontend(&missing).unwrap_err().code(),
        Code::Unauthenticated
    );
    let unbound = authenticated_request(None);
    assert_eq!(
        authenticate_manifest_frontend(&unbound).unwrap_err().code(),
        Code::Unauthenticated
    );
    let backend = authenticated_request(Some(NativeProcessIdentity::Backend(
        BackendProcessId::new_v7(),
    )));
    assert_eq!(
        authenticate_manifest_frontend(&backend).unwrap_err().code(),
        Code::PermissionDenied
    );
    let frontend = authenticated_request(Some(NativeProcessIdentity::Frontend(
        FrontendProcessId::new_v7(),
    )));
    assert!(authenticate_manifest_frontend(&frontend).is_ok());
}

#[test]
fn uninstalled_authority_is_a_lifecycle_failure_and_installed_root_is_exact() {
    let process = BackendProcessId::new_v7();
    let manifest = fixture_manifest("lake");
    let raw = fixture_request(process, &manifest);
    let unavailable = BackendCatalogManifestAuthority::respond(None, raw, 512).unwrap_err();
    assert_eq!(unavailable.code(), Code::Unavailable);
    assert_eq!(
        unavailable.message(),
        "backend process has not installed its catalog manifest authority"
    );

    let base = descriptor(process);
    assert!(BackendCatalogManifestAuthority::try_new(&base, manifest.clone()).is_err());
    let committed = base
        .with_catalog_manifest(CatalogManifestCommitment::new(
            CatalogManagementMode::Static,
            manifest.root(),
        ))
        .unwrap();
    assert!(
        BackendCatalogManifestAuthority::try_new(&committed, fixture_manifest("elsewhere"))
            .is_err()
    );
    assert!(BackendCatalogManifestAuthority::try_new(&committed, manifest).is_ok());
}

#[test]
fn only_exact_process_pages_within_the_control_listener_limit_are_emitted() {
    let process = BackendProcessId::new_v7();
    let manifest = fixture_manifest("lake");
    let committed = descriptor(process)
        .with_catalog_manifest(CatalogManifestCommitment::new(
            CatalogManagementMode::Static,
            manifest.root(),
        ))
        .unwrap();
    let authority = BackendCatalogManifestAuthority::try_new(&committed, manifest.clone()).unwrap();
    let raw = fixture_request(process, &manifest);
    let complete =
        BackendCatalogManifestAuthority::respond(Some(&authority), raw.clone(), 1024).unwrap();
    assert!(complete.last);
    let local_response_maximum = complete.encoded_len() - 1;
    let page = BackendCatalogManifestAuthority::respond(
        Some(&authority),
        raw.clone(),
        local_response_maximum,
    )
    .unwrap();
    assert!(!page.last);
    assert!(page.encode_to_vec().len() <= local_response_maximum);
    assert_eq!(
        BackendCatalogManifestAuthority::respond(Some(&authority), raw, 1)
            .unwrap_err()
            .code(),
        Code::ResourceExhausted,
    );

    let stale = fixture_request(BackendProcessId::new_v7(), &manifest);
    assert_eq!(
        BackendCatalogManifestAuthority::respond(Some(&authority), stale, 1024)
            .unwrap_err()
            .code(),
        Code::FailedPrecondition,
    );
    let unexpected_root = fixture_request(process, &fixture_manifest("changed"));
    assert_eq!(
        BackendCatalogManifestAuthority::respond(Some(&authority), unexpected_root, 1024)
            .unwrap_err()
            .code(),
        Code::FailedPrecondition,
    );
    assert_eq!(
        BackendCatalogManifestAuthority::respond(
            Some(&authority),
            proto::FetchCatalogManifestPageRequest::default(),
            1024,
        )
        .unwrap_err()
        .code(),
        Code::InvalidArgument,
    );
}
