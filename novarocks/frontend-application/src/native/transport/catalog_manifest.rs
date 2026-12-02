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

//! One authenticated request to the expected Backend control process.

use std::time::Instant;

use novarocks_execution_contract::RuntimeEndpoint;
use novarocks_proto_codec::catalog_manifest::{
    CatalogManifestPageRequest, CatalogManifestPageResponse,
};
use novarocks_proto_codec::native_rpc::{NativeEndpointDomain, NativeRpcMethod};
use novarocks_proto_models::novarocks as proto;
use prost::Message;
use tonic::Request;

use super::{Client, FrontendDataRuntime, NativeChannelAttempt};

/// The topology collector owns the page's response grant until this call and
/// its result have exited. This adapter enforces the grant on the actual wire
/// response as well as the decoded protobuf object.
pub(crate) async fn fetch_catalog_manifest_page(
    data_runtime: &FrontendDataRuntime,
    endpoint: &RuntimeEndpoint,
    request: CatalogManifestPageRequest,
    deadline: Instant,
) -> Result<CatalogManifestPageResponse, String> {
    let method = NativeRpcMethod::FetchCatalogManifestPage;
    let client = Client::for_endpoint(
        endpoint.native_endpoint().clone(),
        NativeEndpointDomain::BackendControl,
        request.process_id(),
        data_runtime.clone(),
    );
    let (request_ceiling, response_ceiling) = client.method_message_limits(method);
    let wire_request = prepare_request(request, request_ceiling, response_ceiling)?;
    tokio::time::timeout_at(deadline.into(), async {
        check_deadline(deadline)?;
        let (grpc, acquired) = client
            .grpc_with_channel_identity(method)
            .await
            .map_err(|error| error.to_string())?;
        let mut attempt = NativeChannelAttempt::new(&client, method, acquired);
        let mut grpc = grpc.max_decoding_message_size(request.maximum_response_bytes());
        let mut wire = Request::new(wire_request);
        wire.set_timeout(check_deadline(deadline)?);
        let response = grpc
            .fetch_catalog_manifest_page(wire)
            .await
            .map_err(|status| format!("fetch catalog manifest page RPC failed: {status}"))?;
        attempt.rpc_completed();
        CatalogManifestPageResponse::parse_for_request(response.into_inner(), request)
            .map_err(|error| error.to_string())
    })
    .await
    .map_err(|_| "catalog manifest page reached its original deadline".to_string())?
}

fn prepare_request(
    request: CatalogManifestPageRequest,
    request_ceiling: usize,
    response_ceiling: usize,
) -> Result<proto::FetchCatalogManifestPageRequest, String> {
    if request.maximum_response_bytes() > response_ceiling {
        return Err(
            "catalog manifest page grant exceeds the frontend control response limit".into(),
        );
    }
    let wire = request.to_proto();
    if wire.encoded_len() > request_ceiling {
        return Err("catalog manifest page exceeds the frontend control request limit".into());
    }
    Ok(wire)
}

fn check_deadline(deadline: Instant) -> Result<std::time::Duration, String> {
    let remaining = deadline.saturating_duration_since(Instant::now());
    if remaining.is_zero() {
        return Err("catalog manifest page reached its original deadline".into());
    }
    Ok(remaining)
}

#[cfg(test)]
mod tests {
    use super::*;
    use novarocks_execution_contract::CatalogManifestRoot;
    use novarocks_types::BackendProcessId;
    use std::num::NonZeroUsize;

    #[test]
    fn admitted_control_limits_apply_to_the_actual_request_and_response_grant() {
        let process = BackendProcessId::new_v7();
        let root = CatalogManifestRoot::from_bytes([5; 32]);
        let request =
            CatalogManifestPageRequest::new(process, root, 128, NonZeroUsize::new(1024).unwrap());
        let bytes = request.to_proto().encode_to_vec().len();
        let wire = prepare_request(request, bytes, 1024).unwrap();
        assert_eq!(wire.encoded_len(), bytes);
        assert_eq!(wire.maximum_response_bytes, 1024);
        assert!(prepare_request(request, bytes - 1, 1024).is_err());
        assert!(prepare_request(request, bytes, 1023).is_err());
    }
}
