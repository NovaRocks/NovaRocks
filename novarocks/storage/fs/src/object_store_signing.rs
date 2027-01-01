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

//! Provider authorization and signing over actual OpenDAL object-store requests.
//!
//! This is not joint admission. The selected route is a pure fact; the original
//! governed caller must bind all dependencies and physical resources before
//! credential acquisition or HTTP dispatch. Cross-origin redirect admission
//! remains deliberately unimplemented here.

use std::borrow::Cow;
use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use http::{Method, Request, Response, StatusCode, Uri, header};
use opendal::raw::{
    Layer, OpCopy, OpCreateDir, OpList, OpPresign, OpRead, OpRename, OpStat, OpWrite,
    PresignedRequest, RpCreateDir, RpPresign, RpRename, RpStat, Service, ServiceInfo, Servicer,
    oio,
};
use opendal::{Buffer, Error, ErrorKind, HttpBody, HttpTransport, OperationContext};
use url::Url;

use super::{
    AuthoritySigningSource, CredentialDenialLatch, ObjectStoreCredentialSource,
    ObjectStoreEndpointIdentity, ObjectStoreProtocol, ObjectStoreSecretMaterial,
};
use crate::{FileError, FileResult};

// Preserve reqwest 0.12's default finite redirect depth, with explicit signing.
const MAX_REDIRECTS: usize = 10;

/// Pure facts from the actual request, not a grant or a reconstructed endpoint.
/// A future joint owner may pass service_base() to NetworkServiceOrigin.
pub(super) struct SelectedObjectStoreRequest {
    actual: Url,
    service_base: Url,
}
impl SelectedObjectStoreRequest {
    pub(super) fn actual(&self) -> &Url {
        &self.actual
    }
    pub(super) fn service_base(&self) -> &Url {
        &self.service_base
    }
}

#[derive(Clone)]
enum SigningMaterial {
    Static(ObjectStoreSecretMaterial),
    Authority(AuthoritySigningSource),
    Aws(Arc<dyn super::AwsSigningProvider>),
    Anonymous,
}

enum ProtocolSigner {
    S3(reqsign::AwsV4Signer),
    Oss {
        endpoint: Url,
        signer: super::oss_signing::OssV4Signer,
    },
}

pub(super) struct ObjectStoreRequestSigner {
    bucket: String,
    use_path_style: bool,
    protocol: ProtocolSigner,
    material: SigningMaterial,
    aws_endpoint: Option<Url>,
    denial: Arc<CredentialDenialLatch>,
}
impl fmt::Debug for ObjectStoreRequestSigner {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ObjectStoreRequestSigner")
            .finish_non_exhaustive()
    }
}
impl ObjectStoreRequestSigner {
    pub(super) fn new(
        endpoint: &ObjectStoreEndpointIdentity,
        source: &ObjectStoreCredentialSource,
        denial: Arc<CredentialDenialLatch>,
    ) -> FileResult<Self> {
        let material = match source {
            ObjectStoreCredentialSource::Static {
                material: value, ..
            }
            | ObjectStoreCredentialSource::DeploymentStatic {
                material: value, ..
            } => {
                if value.access_key_id.expose_secret().is_empty()
                    || value.access_key_secret.expose_secret().is_empty()
                {
                    return Err(FileError::invalid(
                        "static object-store signing requires both keys",
                    ));
                }
                SigningMaterial::Static(value.clone())
            }
            ObjectStoreCredentialSource::Aws(_, provider) => {
                SigningMaterial::Aws(provider.0.clone())
            }
            ObjectStoreCredentialSource::Anonymous(_) => SigningMaterial::Anonymous,
            ObjectStoreCredentialSource::Authority(authority) => {
                SigningMaterial::Authority(AuthoritySigningSource {
                    authority: Arc::clone(authority),
                    denial: Arc::clone(&denial),
                    budget: Duration::from_millis(endpoint.timeout_ms),
                })
            }
        };
        Ok(Self {
            aws_endpoint: if matches!(
                material,
                SigningMaterial::Aws(_) | SigningMaterial::Anonymous
            ) {
                if endpoint.protocol != ObjectStoreProtocol::S3 {
                    return Err(FileError::invalid("AWS authentication requires S3"));
                }
                Some(
                    Url::parse(&endpoint.endpoint)
                        .map_err(|_| FileError::invalid("invalid S3 endpoint"))?,
                )
            } else {
                None
            },
            bucket: endpoint.bucket.clone(),
            use_path_style: endpoint.use_path_style,
            protocol: match endpoint.protocol {
                ObjectStoreProtocol::S3 => {
                    ProtocolSigner::S3(reqsign::AwsV4Signer::new("s3", &endpoint.region))
                }
                ObjectStoreProtocol::Oss => ProtocolSigner::Oss {
                    endpoint: Url::parse(&endpoint.endpoint)
                        .map_err(|_| FileError::invalid("invalid OSS endpoint"))?,
                    signer: super::oss_signing::OssV4Signer::new(
                        &endpoint.bucket,
                        &endpoint.region,
                    ),
                },
            },
            material,
            denial,
        })
    }

    pub(super) fn selected_request(
        &self,
        uri: &Uri,
    ) -> opendal::Result<SelectedObjectStoreRequest> {
        let actual = Url::parse(&uri.to_string())
            .map_err(|error| invalid("invalid actual S3 request URI").set_source(error))?;
        if !matches!(actual.scheme(), "http" | "https")
            || actual.host_str().is_none()
            || !actual.username().is_empty()
            || actual.password().is_some()
        {
            return Err(invalid(
                "S3 request requires an HTTP origin without user information",
            ));
        }
        let reserved_prefix = match self.protocol {
            ProtocolSigner::S3(_) => "x-amz-",
            ProtocolSigner::Oss { .. } => "x-oss-",
        };
        if actual.query_pairs().any(|(name, _)| {
            let name = name.to_ascii_lowercase();
            name.strip_prefix(reserved_prefix).is_some_and(|suffix| {
                matches!(
                    suffix,
                    "algorithm"
                        | "credential"
                        | "signature"
                        | "date"
                        | "expires"
                        | "signedheaders"
                        | "additional-headers"
                        | "security-token"
                )
            }) || matches!(self.protocol, ProtocolSigner::Oss { .. })
                && matches!(
                    name.as_str(),
                    "ossaccesskeyid" | "signature" | "expires" | "security-token"
                )
        }) {
            return Err(invalid(
                "an SDK object-store request must not contain query authentication",
            ));
        }
        let mut service_base = actual.clone();
        if !self.use_path_style {
            // Inspect the original URI host, preserving the exact configured
            // bucket prefix added by this SDK's virtual-host renderer.
            let host = uri
                .host()
                .ok_or_else(|| invalid("S3 request has no host"))?;
            let prefix = format!("{}.", self.bucket);
            let base = host
                .strip_prefix(&prefix)
                .filter(|base| !base.is_empty())
                .ok_or_else(|| {
                    invalid("actual virtual S3 host does not match its frozen bucket")
                })?;
            service_base
                .set_host(Some(base))
                .map_err(|error| invalid("invalid actual S3 service host").set_source(error))?;
        }
        service_base.set_path("/");
        service_base.set_query(None);
        service_base.set_fragment(None);
        if let ProtocolSigner::Oss { endpoint, .. } = &self.protocol
            && service_base.origin() != endpoint.origin()
        {
            return Err(scope_denied());
        }
        if let Some(endpoint) = &self.aws_endpoint {
            if service_base.origin() != endpoint.origin() {
                return Err(scope_denied());
            }
            self.object_path(uri)?;
        }
        Ok(SelectedObjectStoreRequest {
            actual,
            service_base,
        })
    }

    /// ECS roles can have wider IAM rights than this deployment binding. Check
    /// the actual SDK target on every signing path, before acquiring material.
    fn authorize_node_local_target(
        &self,
        uri: &Uri,
        headers: &http::HeaderMap,
        body: Option<&Buffer>,
    ) -> opendal::Result<()> {
        let SigningMaterial::Authority(source) = &self.material else {
            return Ok(());
        };
        let id = source.authority.id();
        if !matches!(
            id.capability(),
            crate::storage_authority::AuthorityCapabilityPath::NodeLocalProvider { .. }
                | crate::storage_authority::AuthorityCapabilityPath::DeploymentEcs { .. }
        ) {
            return Ok(());
        }
        let scope = Url::parse(id.scope().prefix().ok_or_else(scope_denied)?)
            .map_err(|_| invalid("invalid bound ECS scope"))?;
        if scope.host_str() != Some(self.bucket.as_str()) {
            return Err(scope_denied());
        }
        // FsLocation preserves literal key bytes; the SDK encodes them once.
        // Decode only the emitted request, never the configured logical key.
        let prefix = scope.path().as_bytes();
        let check = |path: &[u8]| -> opendal::Result<()> {
            if path.contains(&b'\\')
                || path
                    .split(|byte| *byte == b'/')
                    .any(|part| matches!(part, b"." | b".."))
            {
                return Err(scope_denied());
            }
            if path.starts_with(prefix) {
                Ok(())
            } else {
                Err(scope_denied())
            }
        };
        let raw_path = self.object_path(uri)?;
        let path = percent_encoding::percent_decode_str(raw_path).collect::<Vec<_>>();
        let query = url::form_urlencoded::parse(uri.query().unwrap_or_default().as_bytes())
            .collect::<Vec<_>>();
        if path.is_empty() || path == b"/" {
            if query.iter().any(|(key, _)| key == "delete") {
                #[derive(serde::Deserialize)]
                #[serde(rename = "Delete", deny_unknown_fields)]
                struct Delete {
                    #[serde(rename = "Quiet", default)]
                    _quiet: Option<bool>,
                    #[serde(rename = "Object", default)]
                    objects: Vec<DeleteObject>,
                }
                #[derive(serde::Deserialize)]
                #[serde(deny_unknown_fields)]
                struct DeleteObject {
                    #[serde(rename = "Key")]
                    key: String,
                    #[serde(rename = "VersionId", default)]
                    _version: Option<String>,
                }
                let body = body.ok_or_else(scope_denied)?.to_bytes();
                let text = std::str::from_utf8(&body).map_err(|_| scope_denied())?;
                let delete: Delete = quick_xml::de::from_str(text).map_err(|_| scope_denied())?;
                if delete.objects.is_empty() {
                    return Err(scope_denied());
                }
                for object in delete.objects {
                    check(format!("/{}", object.key).as_bytes())?;
                }
            } else {
                let prefixes = query
                    .iter()
                    .filter(|(key, _)| key == "prefix")
                    .collect::<Vec<_>>();
                if prefixes.len() > 1 {
                    return Err(scope_denied());
                }
                let key_prefix = prefixes
                    .first()
                    .map(|(_, value)| value.as_ref())
                    .unwrap_or("");
                check(format!("/{key_prefix}").as_bytes())?;
            }
        } else {
            check(&path)?;
        }
        let copy_header = match self.protocol {
            ProtocolSigner::S3(_) => "x-amz-copy-source",
            ProtocolSigner::Oss { .. } => "x-oss-copy-source",
        };
        let copies = headers.get_all(copy_header);
        let mut copies = copies.iter();
        if let Some(copy) = copies.next() {
            if copies.next().is_some() {
                return Err(scope_denied());
            }
            let copy = copy.to_str().map_err(|_| scope_denied())?;
            let copy = copy.split('?').next().unwrap_or_default();
            let copy = percent_encoding::percent_decode_str(copy).collect::<Vec<_>>();
            let bucket = format!("{}/", self.bucket);
            let copy = copy.strip_prefix(b"/").unwrap_or(&copy);
            let key = copy
                .strip_prefix(bucket.as_bytes())
                .ok_or_else(scope_denied)?;
            let mut path = Vec::with_capacity(key.len() + 1);
            path.push(b'/');
            path.extend_from_slice(key);
            check(&path)?;
        }
        Ok(())
    }

    fn object_path<'a>(&self, uri: &'a Uri) -> opendal::Result<&'a str> {
        if self.use_path_style {
            uri.path()
                .strip_prefix(&format!("/{}", self.bucket))
                .filter(|path| path.is_empty() || path.starts_with('/'))
                .ok_or_else(scope_denied)
        } else {
            Ok(uri.path())
        }
    }

    async fn credential_in(
        &self,
        request: Option<&novarocks_connector_api::connector::ConnectorRequestContext>,
    ) -> opendal::Result<Cow<'_, ObjectStoreSecretMaterial>> {
        match &self.material {
            SigningMaterial::Static(value) => Ok(Cow::Borrowed(value)),
            SigningMaterial::Aws(provider) => {
                provider
                    .credentials()
                    .await
                    .map(Cow::Owned)
                    .map_err(|error| {
                        Error::new(ErrorKind::PermissionDenied, error.to_string()).set_permanent()
                    })
            }
            SigningMaterial::Anonymous => Err(presign_unsupported()),
            SigningMaterial::Authority(loader) => {
                // Call the original authority on every real sign, including
                // each replay. No SDK cache or invented wall-clock expiry.
                match loader.credential_for_request_in(request).await {
                    Ok(value) => Ok(Cow::Owned(value)),
                    Err(error) => Err(self.denial.classify(
                        Error::new(
                            ErrorKind::Unexpected,
                            "acquire object-store signing material",
                        )
                        .set_temporary()
                        .set_source(error),
                    )),
                }
            }
        }
    }

    async fn sign_header(&self, request: &mut Request<Buffer>) -> opendal::Result<()> {
        let selected = self.selected_request(request.uri())?;
        // Pure selected facts only. No admission has occurred in this slice.
        let _service_base = selected.service_base();
        if matches!(self.protocol, ProtocolSigner::Oss { .. }) {
            super::oss_signing::authorize_request_shape(
                request.method(),
                self.object_path(request.uri())?,
                request.uri().query(),
            )?;
        }
        self.authorize_node_local_target(request.uri(), request.headers(), Some(request.body()))?;
        clear_signing_headers(request.headers_mut());
        if matches!(self.material, SigningMaterial::Anonymous) {
            request.headers_mut().remove("x-amz-content-sha256");
            return Ok(());
        }
        let context = request
            .extensions()
            .get::<novarocks_connector_api::connector::ConnectorRequestContext>();
        let credential = self.credential_in(context).await?;
        match &self.protocol {
            ProtocolSigner::S3(signer) => {
                signer
                    .sign(request, &aws_credential(&credential))
                    .map_err(|error| invalid("sign actual S3 request").set_source(error))?;
                // Match the S3 SDK's original HTTP/2-compatible host handling.
                request.headers_mut().remove(header::HOST);
            }
            ProtocolSigner::Oss { signer, .. } => signer.sign(request, &credential).await?,
        }
        Ok(())
    }

    async fn presign(
        &self,
        original: PresignedRequest,
        expiry: Duration,
    ) -> opendal::Result<PresignedRequest> {
        let mut request: Request<()> = original.into();
        let selected = self.selected_request(request.uri())?;
        let _service_base = selected.service_base();
        self.authorize_node_local_target(request.uri(), request.headers(), None)?;
        clear_signing_headers(request.headers_mut());
        let credential = self.credential_in(None).await?;
        let ProtocolSigner::S3(signer) = &self.protocol else {
            return Err(presign_unsupported());
        };
        signer
            .sign_query(&mut request, expiry, &aws_credential(&credential))
            .map_err(|error| invalid("presign actual S3 request").set_source(error))?;
        request.headers_mut().remove(header::HOST);
        let (parts, ()) = request.into_parts();
        Ok(PresignedRequest::new(
            parts.method,
            parts.uri,
            parts.headers,
        ))
    }
}

fn aws_credential(material: &ObjectStoreSecretMaterial) -> reqsign::AwsCredential {
    reqsign::AwsCredential {
        access_key_id: material.access_key_id.expose_secret().to_owned(),
        secret_access_key: material.access_key_secret.expose_secret().to_owned(),
        session_token: material
            .session_token
            .as_ref()
            .map(|token| token.expose_secret().to_owned()),
        expires_in: None,
    }
}

fn presign_unsupported() -> Error {
    Error::new(ErrorKind::Unsupported, "OSS presign is not supported")
}

pub(super) fn invalid(message: &'static str) -> Error {
    Error::new(ErrorKind::Unexpected, message).set_permanent()
}
pub(super) fn scope_denied() -> Error {
    Error::new(
        ErrorKind::PermissionDenied,
        "object-store request leaves its configured scope",
    )
    .set_permanent()
}
fn clear_signing_headers(headers: &mut http::HeaderMap) {
    for name in [
        "authorization",
        "host",
        "x-amz-date",
        "x-amz-security-token",
        "x-oss-date",
        "x-oss-security-token",
        "x-oss-content-sha256",
    ] {
        headers.remove(name);
    }
}

/// The supplied inner client must have automatic redirection disabled.
pub(super) struct ObjectStoreSigningTransport<T> {
    inner: T,
    signer: Arc<ObjectStoreRequestSigner>,
}
impl<T> ObjectStoreSigningTransport<T> {
    pub(super) fn new(inner: T, signer: Arc<ObjectStoreRequestSigner>) -> Self {
        Self { inner, signer }
    }
}
/// Region discovery belongs to one read operation. Derived operators share
/// only the original pool and signing source.
pub(super) struct CrossRegionReads {
    pub(super) inner: opendal::HttpTransporter,
    pub(super) fixed_endpoint: bool,
}

#[derive(Clone, Copy)]
struct DiscoverBucketRegion {
    fixed_endpoint: bool,
}

impl HttpTransport for CrossRegionReads {
    async fn fetch(&self, mut request: Request<Buffer>) -> opendal::Result<Response<HttpBody>> {
        if matches!(*request.method(), Method::GET | Method::HEAD) {
            request.extensions_mut().insert(DiscoverBucketRegion {
                fixed_endpoint: self.fixed_endpoint,
            });
        }
        self.inner.fetch(request).await
    }
}

impl ObjectStoreRequestSigner {
    fn for_bucket_region(
        &self,
        region: &str,
        fixed_endpoint: bool,
        uri: &mut Uri,
    ) -> opendal::Result<Self> {
        let base =
            super::regional_s3_endpoint(region).map_err(|_| invalid("invalid S3 bucket region"))?;
        let endpoint = if fixed_endpoint {
            self.aws_endpoint.clone()
        } else {
            let endpoint =
                Url::parse(&base).map_err(|_| invalid("invalid regional S3 endpoint"))?;
            let host = endpoint
                .host_str()
                .ok_or_else(|| invalid("missing regional S3 host"))?;
            let authority = if self.use_path_style {
                host.to_string()
            } else {
                format!("{}.{host}", self.bucket)
            };
            let mut parts = uri.clone().into_parts();
            parts.authority = Some(
                authority
                    .parse()
                    .map_err(|_| invalid("invalid regional S3 authority"))?,
            );
            *uri = Uri::from_parts(parts).map_err(|_| invalid("invalid regional S3 URI"))?;
            Some(endpoint)
        };
        Ok(Self {
            bucket: self.bucket.clone(),
            use_path_style: self.use_path_style,
            protocol: ProtocolSigner::S3(reqsign::AwsV4Signer::new("s3", region)),
            aws_endpoint: endpoint,
            denial: self.denial.clone(),
            material: self.material.clone(),
        })
    }
}

impl<T: HttpTransport> HttpTransport for ObjectStoreSigningTransport<T> {
    async fn fetch(&self, mut request: Request<Buffer>) -> opendal::Result<Response<HttpBody>> {
        // Redirects cannot acquire a different object, version or subresource
        // using the original handle's permission.
        let frozen_target = request.uri().path_and_query().cloned();
        let discovery = request.extensions().get::<DiscoverBucketRegion>().copied();
        let mut regional = None;
        for redirects in 0..=MAX_REDIRECTS {
            let signer = regional.as_ref().unwrap_or(self.signer.as_ref());
            let selected = signer.selected_request(request.uri())?;
            let original = request
                .extensions()
                .get::<novarocks_connector_api::connector::ConnectorRequestContext>()
                .cloned();
            let permit = match original.as_ref() {
                Some(context) => {
                    let dependency =
                        novarocks_resource_api::NetworkServiceOrigin::from_selected_url(
                            selected.service_base(),
                        )
                        .map(novarocks_resource_api::SharedDependency::Network)
                        .map_err(|e| {
                            invalid("invalid selected object-store service origin").set_source(e)
                        })?;
                    context.admit_selected_io(dependency).await.map_err(|e| {
                        invalid("original object-store I/O admission refused").set_source(e)
                    })?
                }
                None => None,
            };
            // Nested credential traffic extends THIS paid phase atomically.
            if let (Some(context), Some(permit)) = (original.as_ref(), permit.as_ref()) {
                request
                    .extensions_mut()
                    .insert(context.clone().with_io_phase(permit.retain()));
            }
            signer.sign_header(&mut request).await?;
            // Buffer clone shares the original payload; no detached byte copy.
            let mut replay = Request::new(request.body().clone());
            *replay.method_mut() = request.method().clone();
            *replay.uri_mut() = request.uri().clone();
            *replay.version_mut() = request.version();
            *replay.headers_mut() = request.headers().clone();
            if let Some(context) = original {
                replay.extensions_mut().insert(context);
            }
            let response = self.inner.fetch(request).await?;
            if matches!(self.signer.protocol, ProtocolSigner::Oss { .. }) {
                tracing::trace!(
                    marker = novarocks_observation_markers::NATIVE_OSS_RESPONSE,
                    host = selected.actual().host_str().unwrap_or_default(),
                    method = %replay.method(),
                    signing = replay.headers().get(header::AUTHORIZATION)
                        .and_then(|value| value.to_str().ok())
                        .and_then(|value| value.split_ascii_whitespace().next())
                        .filter(|scheme| *scheme == "OSS4-HMAC-SHA256")
                        .unwrap_or("unknown"),
                    status = response.status().as_u16(),
                    request_id = response.headers().get("x-oss-request-id")
                        .and_then(|value| value.to_str().ok())
                        .filter(|id| id.bytes().all(|byte| byte.is_ascii_hexdigit()))
                        .unwrap_or_default(),
                    "Native OSS response"
                );
            }
            let response = retain_response_phase(response, permit);
            // A wrong-region response can select a different signing region
            // once. Re-enter admission for the derived service, preserving the
            // original bucket, key, query and credential source.
            if let Some(policy) = discovery
                && regional.is_none()
                && matches!(signer.protocol, ProtocolSigner::S3(_))
                && matches!(
                    response.status(),
                    StatusCode::MOVED_PERMANENTLY
                        | StatusCode::TEMPORARY_REDIRECT
                        | StatusCode::BAD_REQUEST
                )
                && let Some(value) = response.headers().get("x-amz-bucket-region")
            {
                let region = value
                    .to_str()
                    .map_err(|_| invalid("invalid S3 bucket region"))?;
                regional = Some(signer.for_bucket_region(
                    region,
                    policy.fixed_endpoint,
                    replay.uri_mut(),
                )?);
                request = replay;
                continue;
            }
            if !matches!(
                response.status(),
                StatusCode::MOVED_PERMANENTLY
                    | StatusCode::FOUND
                    | StatusCode::SEE_OTHER
                    | StatusCode::TEMPORARY_REDIRECT
                    | StatusCode::PERMANENT_REDIRECT
            ) {
                return Ok(response);
            }
            let Some(location) = response.headers().get(header::LOCATION) else {
                return Ok(response);
            };
            if redirects == MAX_REDIRECTS {
                return Err(invalid("object-store redirect limit exceeded"));
            }
            // Do not silently turn a write into a GET after 301/302/303.
            if matches!(
                response.status(),
                StatusCode::MOVED_PERMANENTLY | StatusCode::FOUND | StatusCode::SEE_OTHER
            ) && !matches!(*replay.method(), Method::GET | Method::HEAD)
            {
                return Err(invalid(
                    "object-store redirect cannot change a mutating request method",
                ));
            }
            let location = location.to_str().map_err(|error| {
                invalid("invalid object-store redirect Location").set_source(error)
            })?;
            let mut next = selected.actual().join(location).map_err(|error| {
                invalid("invalid object-store redirect target").set_source(error)
            })?;
            next.set_fragment(None);
            // A future original joint owner must authorize a new service route
            // before credentials or dispatch. Do not leak authentication now.
            if next.origin() != selected.actual().origin()
                || !next.username().is_empty()
                || next.password().is_some()
            {
                return Err(Error::new(
                    ErrorKind::Unsupported,
                    "cross-origin object-store redirect requires governed target admission",
                )
                .set_permanent());
            }
            *replay.uri_mut() = next.as_str().parse().map_err(|error| {
                invalid("invalid object-store redirect request URI").set_source(error)
            })?;
            if replay.uri().path_and_query() != frozen_target.as_ref() {
                return Err(Error::new(ErrorKind::Unsupported,
                    "object-store redirect changes the frozen object target; scoped target authorization is required")
                    .set_permanent());
            }
            clear_signing_headers(replay.headers_mut());
            // Exit the actual response stream before issuing its replacement.
            // This does not manufacture a physical-exit receipt or a grant.
            drop(response);
            request = replay;
        }
        unreachable!("finite redirect loop returns on its final turn")
    }
}

/// SDK skip_signature also affects presign, which never calls HttpTransport.
/// Forward the SDK's actual unsigned request through the same Provider signer.
#[derive(Clone, Debug)]
pub(super) struct ObjectStorePresignLayer {
    signer: Arc<ObjectStoreRequestSigner>,
    bucket_url: Arc<str>,
}
impl ObjectStorePresignLayer {
    pub(super) fn new(signer: Arc<ObjectStoreRequestSigner>, bucket_url: Arc<str>) -> Self {
        Self { signer, bucket_url }
    }
}
impl Layer for ObjectStorePresignLayer {
    fn apply_service(&self, inner: Servicer) -> Servicer {
        Arc::new(ObjectStorePresignService {
            inner,
            signer: Arc::clone(&self.signer),
            bucket_url: self.bucket_url.clone(),
        })
    }
}
#[derive(Debug)]
struct ObjectStorePresignService {
    inner: Servicer,
    signer: Arc<ObjectStoreRequestSigner>,
    bucket_url: Arc<str>,
}
impl Service for ObjectStorePresignService {
    type Reader = oio::Reader;
    type Writer = oio::Writer;
    type Lister = oio::Lister;
    type Deleter = oio::Deleter;
    type Copier = oio::Copier;
    type Composer = oio::Composer;
    fn info(&self) -> ServiceInfo {
        self.inner.info()
    }
    fn capability(&self) -> opendal::Capability {
        self.inner.capability()
    }
    async fn create_dir(
        &self,
        ctx: &OperationContext,
        path: &str,
        args: OpCreateDir,
    ) -> opendal::Result<RpCreateDir> {
        self.inner.create_dir(ctx, path, args).await
    }
    fn read(
        &self,
        ctx: &OperationContext,
        path: &str,
        args: OpRead,
    ) -> opendal::Result<Self::Reader> {
        self.inner.read(ctx, path, args)
    }
    fn write(
        &self,
        ctx: &OperationContext,
        path: &str,
        args: OpWrite,
    ) -> opendal::Result<Self::Writer> {
        self.inner.write(ctx, path, args)
    }
    async fn stat(
        &self,
        ctx: &OperationContext,
        path: &str,
        args: OpStat,
    ) -> opendal::Result<RpStat> {
        self.inner.stat(ctx, path, args).await
    }
    fn delete(&self, ctx: &OperationContext) -> opendal::Result<Self::Deleter> {
        self.inner.delete(ctx)
    }
    fn list(
        &self,
        ctx: &OperationContext,
        path: &str,
        args: OpList,
    ) -> opendal::Result<Self::Lister> {
        // The qualified file API supplies an absolute bucket path. SDK
        // operations use relative paths or "/" and keep their own semantics.
        if path.is_empty() || (path.starts_with('/') && path != "/") {
            return super::object_keys::pages(
                ctx,
                self.bucket_url.clone(),
                path,
                args,
                matches!(self.signer.protocol, ProtocolSigner::S3(_)),
            );
        }
        self.inner.list(ctx, path, args)
    }
    fn copy(
        &self,
        ctx: &OperationContext,
        from: &str,
        to: &str,
        args: OpCopy,
    ) -> opendal::Result<Self::Copier> {
        self.inner.copy(ctx, from, to, args)
    }
    fn compose(
        &self,
        ctx: &OperationContext,
        to: &str,
        args: opendal::raw::OpCompose,
    ) -> opendal::Result<Self::Composer> {
        self.inner.compose(ctx, to, args)
    }

    async fn rename(
        &self,
        ctx: &OperationContext,
        from: &str,
        to: &str,
        args: OpRename,
    ) -> opendal::Result<RpRename> {
        self.inner.rename(ctx, from, to, args).await
    }
    async fn presign(
        &self,
        ctx: &OperationContext,
        path: &str,
        args: OpPresign,
    ) -> opendal::Result<RpPresign> {
        if !matches!(self.signer.protocol, ProtocolSigner::S3(_))
            || matches!(self.signer.material, SigningMaterial::Anonymous)
        {
            return Err(presign_unsupported());
        }
        let expiry = args.expire();
        let unsigned = self
            .inner
            .presign(ctx, path, args)
            .await?
            .into_presigned_request();
        Ok(RpPresign::new(self.signer.presign(unsigned, expiry).await?))
    }
}

/// Explicit per-request context over the same pooled transport. The typed
/// extension belongs to this actual HTTP Request, not an authority lookup.
pub(super) struct GovernedRequestTransport {
    inner: opendal::HttpTransporter,
    request: novarocks_connector_api::connector::ConnectorRequestContext,
}
impl GovernedRequestTransport {
    pub(super) fn new(
        inner: opendal::HttpTransporter,
        request: novarocks_connector_api::connector::ConnectorRequestContext,
    ) -> Self {
        Self { inner, request }
    }
}
impl HttpTransport for GovernedRequestTransport {
    async fn fetch(&self, mut request: Request<Buffer>) -> opendal::Result<Response<HttpBody>> {
        if request
            .extensions()
            .get::<novarocks_connector_api::connector::ConnectorRequestContext>()
            .is_none()
        {
            request.extensions_mut().insert(self.request.clone());
        }
        self.inner.fetch(request).await
    }
}
fn retain_response_phase(
    response: Response<HttpBody>,
    phase: Option<novarocks_connector_api::connector::ConnectorIoPermit>,
) -> Response<HttpBody> {
    let Some(phase) = phase else {
        return response;
    };
    let (parts, body) = response.into_parts();
    // The original body validates content length. The wrapper retains its
    // paid alias through actual body/F Drop, including partial reads/unwind.
    let stream = futures::stream::try_unfold((body, phase), |(mut body, phase)| async move {
        let chunk = opendal::raw::oio::ReadStream::read(&mut body).await?;
        if chunk.is_empty() {
            Ok(None)
        } else {
            Ok(Some((chunk, (body, phase))))
        }
    });
    Response::from_parts(parts, HttpBody::new(Box::pin(stream), None))
}

#[cfg(test)]
#[path = "object_store_signing/tests.rs"]
mod tests;
