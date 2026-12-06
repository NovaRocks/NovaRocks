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

//! Native OSS V4 request adaptation. Authorization and credential lifetime
//! remain with the original object-store signing transport.

use http::{HeaderValue, Method, Request, header};
use opendal::Buffer;
use reqsign_aliyun_oss::{Credential, RequestSigner, SigningVersion};
use reqsign_core::{Context, SignRequest};

use super::ObjectStoreSecretMaterial;
use super::object_store_signing::{invalid, scope_denied};

pub(super) struct OssV4Signer(RequestSigner);

impl OssV4Signer {
    pub(super) fn new(bucket: &str, region: &str) -> Self {
        Self(
            RequestSigner::new(bucket)
                .with_region(region)
                .with_signing_version(SigningVersion::V4),
        )
    }

    pub(super) async fn sign(
        &self,
        request: &mut Request<Buffer>,
        material: &ObjectStoreSecretMaterial,
    ) -> opendal::Result<()> {
        // The OSS signer emits AdditionalHeaders even when it is empty.
        // Sign the authorized HTTP authority so OSS receives a valid field.
        let host = request
            .uri()
            .authority()
            .ok_or_else(|| invalid("OSS signing requires an HTTP authority"))?;
        let host = HeaderValue::from_str(host.as_str())
            .map_err(|error| invalid("invalid OSS Host header").set_source(error))?;
        request.headers_mut().insert(header::HOST, host);

        let credential = Credential {
            access_key_id: material.access_key_id.expose_secret().to_owned(),
            access_key_secret: material.access_key_secret.expose_secret().to_owned(),
            security_token: material
                .session_token
                .as_ref()
                .map(|token| token.expose_secret().to_owned()),
            // StorageAuthority has already checked the signed operation's lifetime.
            expires_in: None,
        };
        let (mut parts, body) = std::mem::take(request).into_parts();
        let result = self
            .0
            .sign_request(&Context::new(), &mut parts, Some(&credential), None)
            .await;
        *request = Request::from_parts(parts, body);
        result.map_err(|error| invalid("sign actual OSS request").set_source(error))
    }
}

pub(super) fn authorize_request_shape(
    method: &Method,
    object_path: &str,
    query: Option<&str>,
) -> opendal::Result<()> {
    let query =
        url::form_urlencoded::parse(query.unwrap_or_default().as_bytes()).collect::<Vec<_>>();
    if matches!(object_path, "" | "/") {
        let permitted = match *method {
            Method::GET => {
                let list = query.iter().any(|(name, value)| {
                    name == "list-type" && value == "2" || name == "versions" && value.is_empty()
                });
                list && query.iter().all(|(name, _)| {
                    matches!(
                        name.as_ref(),
                        "list-type"
                            | "versions"
                            | "prefix"
                            | "delimiter"
                            | "max-keys"
                            | "encoding-type"
                            | "continuation-token"
                            | "start-after"
                            | "key-marker"
                            | "version-id-marker"
                    )
                })
            }
            Method::POST => {
                matches!(query.as_slice(), [(name, value)] if name == "delete" && value.is_empty())
            }
            _ => false,
        };
        return if permitted {
            Ok(())
        } else {
            Err(scope_denied())
        };
    }

    let mut initiate = false;
    let mut upload = None;
    let mut part = None;
    for (name, value) in &query {
        match name.as_ref() {
            "uploads" if !initiate && value.is_empty() => initiate = true,
            "uploadId" if upload.is_none() && !value.is_empty() => upload = Some(value),
            "partNumber" if part.is_none() => {
                part = Some(
                    value
                        .parse::<std::num::NonZeroU32>()
                        .map_err(|_| scope_denied())?,
                );
            }
            "uploads" | "uploadId" | "partNumber" => return Err(scope_denied()),
            _ => {}
        }
    }
    match (method, initiate, upload.is_some(), part.is_some()) {
        (&Method::POST, true, false, false)
        | (&Method::POST | &Method::DELETE, false, true, false)
        | (&Method::PUT, false, true, true)
        | (&Method::GET | &Method::HEAD | &Method::PUT | &Method::DELETE, false, false, false) => {
            Ok(())
        }
        _ => Err(scope_denied()),
    }
}
