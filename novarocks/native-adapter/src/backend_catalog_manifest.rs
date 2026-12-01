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

//! Backend control projection of one frozen process catalog manifest.

use std::sync::Arc;

use novarocks_execution_contract::{BackendProcessDescriptor, CatalogManifest};
use novarocks_native_trust::{AuthenticatedNativeCaller, NativeProcessIdentity};
use novarocks_proto_codec::{ProtocolErrorKind, catalog_manifest::CatalogManifestPageRequest};
use novarocks_proto_models::novarocks as proto;
use novarocks_types::BackendProcessId;
use tonic::{Request, Status};

#[derive(Clone)]
pub(super) struct BackendCatalogManifestAuthority {
    process_id: BackendProcessId,
    manifest: Arc<CatalogManifest>,
}

impl BackendCatalogManifestAuthority {
    pub(super) fn try_new(
        descriptor: &BackendProcessDescriptor,
        manifest: Arc<CatalogManifest>,
    ) -> Result<Self, &'static str> {
        let commitment = descriptor
            .catalog_manifest()
            .ok_or("backend process has no catalog manifest commitment")?;
        if commitment.root() != manifest.root() {
            return Err("frozen catalog manifest root differs from the backend process commitment");
        }
        Ok(Self {
            process_id: descriptor.process_id(),
            manifest,
        })
    }

    pub(super) fn respond(
        authority: Option<&Self>,
        request: proto::FetchCatalogManifestPageRequest,
        local_response_maximum: usize,
    ) -> Result<proto::FetchCatalogManifestPageResponse, Status> {
        let authority = authority.ok_or_else(|| {
            Status::unavailable("backend process has not installed its catalog manifest authority")
        })?;
        let page = CatalogManifestPageRequest::parse(request)
            .and_then(|request| {
                request.respond(
                    authority.process_id,
                    &authority.manifest,
                    local_response_maximum,
                )
            })
            .map_err(|error| {
                let detail = error.to_string();
                match error.kind() {
                    ProtocolErrorKind::Capacity => Status::resource_exhausted(detail),
                    ProtocolErrorKind::Conflict => Status::failed_precondition(detail),
                    _ => Status::invalid_argument(detail),
                }
            })?;
        Ok(page.into_proto())
    }
}

pub(super) fn authenticate_manifest_frontend(
    request: &Request<proto::FetchCatalogManifestPageRequest>,
) -> Result<(), Status> {
    // This fact comes from the Native listener's verified deployment auth
    // layer. A request body or diagnostic subject never grants the FE role.
    match request
        .extensions()
        .get::<AuthenticatedNativeCaller>()
        .and_then(AuthenticatedNativeCaller::process_identity)
    {
        Some(NativeProcessIdentity::Frontend(_)) => Ok(()),
        Some(NativeProcessIdentity::Backend(_)) => Err(Status::permission_denied(
            "only an authenticated frontend process may read a backend catalog manifest",
        )),
        None => Err(Status::unauthenticated(
            "catalog manifest paging requires an authenticated frontend process identity",
        )),
    }
}

#[cfg(test)]
mod tests;
