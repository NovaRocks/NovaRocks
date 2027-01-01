// SPDX-License-Identifier: Apache-2.0

use super::super::{ObjectStoreEndpointConfig, ObjectStoreSecretMaterial};
use super::*;
use crate::SecretValue;
use crate::storage_authority::{
    AcquisitionFailure, AuthorityCapabilityPath, AuthorityMaterial, AuthorityMaterialSource,
    RefreshExecutor, RefreshPolicy, StorageAuthority, StorageAuthorityId,
};
use novarocks_connector_types::{
    CatalogHandle, CatalogName, CatalogVersion, StorageCredentialScopePrefix,
};
use opendal::{HttpTransporter, Operator};
use std::collections::VecDeque;
use std::sync::Mutex;
use std::time::Instant;

type ReplyQueue = VecDeque<(StatusCode, Option<&'static str>)>;

#[derive(Clone, Default)]
struct CapturedHttp {
    requests: Arc<Mutex<Vec<(Uri, http::HeaderMap)>>>,
    replies: Arc<Mutex<ReplyQueue>>,
    rotate_on_redirect: Arc<Mutex<Option<Arc<StorageAuthority>>>>,
}
impl HttpTransport for CapturedHttp {
    async fn fetch(&self, request: Request<Buffer>) -> opendal::Result<Response<HttpBody>> {
        self.requests
            .lock()
            .unwrap()
            .push((request.uri().clone(), request.headers().clone()));
        let (status, location) = self
            .replies
            .lock()
            .unwrap()
            .pop_front()
            .unwrap_or((StatusCode::OK, None));
        if status == StatusCode::TEMPORARY_REDIRECT {
            let rotate = self.rotate_on_redirect.lock().unwrap().take();
            if let Some(authority) = rotate {
                install(&authority, "redirect-next");
            }
        }
        let mut response = Response::new(HttpBody::new(
            futures::stream::empty::<opendal::Result<Buffer>>(),
            Some(0),
        ));
        *response.status_mut() = status;
        response
            .headers_mut()
            .insert(header::CONTENT_LENGTH, "0".parse().unwrap());
        response
            .headers_mut()
            .insert(header::ETAG, "\"fixture\"".parse().unwrap());
        response.headers_mut().insert(
            header::LAST_MODIFIED,
            "Mon, 01 Jan 2024 00:00:00 GMT".parse().unwrap(),
        );
        if let Some(location) = location {
            response
                .headers_mut()
                .insert(header::LOCATION, location.parse().unwrap());
        }
        Ok(response)
    }
}
fn endpoint(bucket: &str, address: &str, path_style: bool) -> ObjectStoreEndpointIdentity {
    ObjectStoreEndpointIdentity::try_new(
        bucket,
        &ObjectStoreEndpointConfig {
            endpoint: address.to_owned(),
            protocol: super::super::ObjectStoreProtocol::S3,
            enable_path_style_access: Some(path_style),
            region: Some("us-east-1".to_owned()),
            retry_max_times: None,
            retry_min_delay_ms: None,
            retry_max_delay_ms: None,
            timeout_ms: None,
            io_timeout_ms: None,
        },
    )
    .unwrap()
}
fn static_material() -> ObjectStoreCredentialSource {
    ObjectStoreCredentialSource::Static {
        reference: novarocks_connector_types::StaticCredentialReference::try_new(
            "signing-fixture",
            "v1",
        )
        .unwrap(),
        material: ObjectStoreSecretMaterial {
            access_key_id: SecretValue::new("access-static"),
            access_key_secret: SecretValue::new("secret-static"),
            session_token: Some(SecretValue::new("token-static")),
        },
    }
}
fn sdk_operator(
    endpoint: &ObjectStoreEndpointIdentity,
    material: &ObjectStoreCredentialSource,
    capture: CapturedHttp,
) -> (Operator, Arc<ObjectStoreRequestSigner>) {
    let signer = Arc::new(
        ObjectStoreRequestSigner::new(
            endpoint,
            material,
            Arc::new(CredentialDenialLatch::default()),
        )
        .unwrap(),
    );
    let mut builder = opendal::services::S3::default()
        .bucket(&endpoint.bucket)
        .endpoint(&endpoint.endpoint)
        .region(&endpoint.region)
        .skip_signature()
        .disable_config_load()
        .disable_ec2_metadata();
    if !endpoint.use_path_style {
        builder = builder.enable_virtual_host_style();
    }
    let operator = Operator::new(builder)
        .unwrap()
        .layer(ObjectStorePresignLayer::new(
            Arc::clone(&signer),
            super::super::object_keys::bucket_url(endpoint).unwrap(),
        ));
    let context = operator
        .base_context()
        .with_http_transport(HttpTransporter::new(ObjectStoreSigningTransport::new(
            capture,
            Arc::clone(&signer),
        )));
    (operator.with_context(context), signer)
}

/// The oracle observes requests emitted by the real SDK, not hand-made URIs.
#[tokio::test]
async fn real_sdk_requests_keep_one_service_base_across_buckets_and_addressing() {
    for (address, path_style, expected) in [
        ("http://127.0.0.1:9000", true, "http://127.0.0.1:9000/"),
        ("http://[::1]:9000", true, "http://[::1]:9000/"),
        (
            "https://objects.example.test:9443",
            true,
            "https://objects.example.test:9443/",
        ),
        (
            "https://objects.example.test:9443",
            false,
            "https://objects.example.test:9443/",
        ),
        (
            "https://s3.amazonaws.com",
            false,
            "https://s3.us-east-1.amazonaws.com/",
        ),
    ] {
        let mut bases = Vec::new();
        for bucket in ["one", "two"] {
            let capture = CapturedHttp::default();
            let (operator, signer) = sdk_operator(
                &endpoint(bucket, address, path_style),
                &static_material(),
                capture.clone(),
            );
            operator.stat("object").await.unwrap();
            let requests = capture.requests.lock().unwrap();
            assert_eq!(requests.len(), 1);
            let (uri, headers) = &requests[0];
            assert!(
                headers[header::AUTHORIZATION]
                    .to_str()
                    .unwrap()
                    .contains("Credential=access-static/")
            );
            assert_eq!(headers["x-amz-security-token"], "token-static");
            let selected = signer.selected_request(uri).unwrap();
            assert_eq!(selected.service_base().as_str(), expected);
            if !path_style {
                assert!(uri.host().unwrap().starts_with(&format!("{bucket}.")));
            }
            bases.push(selected.service_base().clone());
        }
        assert_eq!(bases[0], bases[1]);
    }
}

struct NeverAcquires;
impl AuthorityMaterialSource for NeverAcquires {
    fn acquire(&self, _: Instant) -> Result<AuthorityMaterial, AcquisitionFailure> {
        Err(AcquisitionFailure::NoRenewalCapability)
    }
}
impl RefreshExecutor for NeverAcquires {
    fn execute(&self, _: Box<dyn FnOnce() + Send + 'static>) {
        panic!("seeded signing fixture must not schedule acquisition");
    }
}
fn authority() -> Arc<StorageAuthority> {
    authority_for_scope("s3://one/")
}
fn authority_for_scope(scope: &str) -> Arc<StorageAuthority> {
    Arc::new(StorageAuthority::new(
        StorageAuthorityId::new(
            CatalogHandle::new(
                CatalogName::parse("lake").unwrap(),
                CatalogVersion::from_bytes([0x11; 32]),
            ),
            StorageCredentialScopePrefix::try_from_normalized(scope).unwrap(),
            AuthorityCapabilityPath::SeededWithoutRenewal { grant: None },
        ),
        Arc::new(NeverAcquires),
        Arc::new(NeverAcquires),
        RefreshPolicy::default(),
    ))
}
fn install(authority: &StorageAuthority, suffix: &str) {
    authority.install_material(AuthorityMaterial::new(
        SecretValue::new(format!("access-{suffix}")),
        SecretValue::new(format!("secret-{suffix}")),
        Some(SecretValue::new(format!("token-{suffix}"))),
        Instant::now() + Duration::from_secs(3600),
    ));
}

fn node_local_authority(scope: &str) -> Arc<StorageAuthority> {
    use novarocks_connector_types::{CatalogCredentialPurpose, NodeLocalCredentialReference};
    Arc::new(StorageAuthority::new(
        StorageAuthorityId::new(
            authority_for_scope(scope).id().catalog().clone(),
            StorageCredentialScopePrefix::try_from_normalized(scope).unwrap(),
            AuthorityCapabilityPath::NodeLocalProvider {
                purpose: CatalogCredentialPurpose::ObjectStoreData,
                principal: NodeLocalCredentialReference::try_new("ecs", "v1").unwrap(),
                provider: crate::AliyunEcsRamRoleConfig::try_new("role", vec![scope.to_owned()])
                    .unwrap(),
            },
        ),
        Arc::new(NeverAcquires),
        Arc::new(NeverAcquires),
        RefreshPolicy::default(),
    ))
}

#[tokio::test]
async fn oss_v4_binds_actual_origin_and_each_object_before_reading_authority() {
    let mut endpoint = endpoint("one", "https://oss-cn-beijing-internal.example.test", false);
    endpoint.region = "cn-beijing".into();
    endpoint.protocol = ObjectStoreProtocol::Oss;
    let authority = node_local_authority("s3://one/allowed/");
    let signer = ObjectStoreRequestSigner::new(
        &endpoint,
        &ObjectStoreCredentialSource::Authority(Arc::clone(&authority)),
        Arc::new(CredentialDenialLatch::default()),
    )
    .unwrap();
    let base = "https://one.oss-cn-beijing-internal.example.test";
    let cases = [
        (
            Method::GET,
            format!("{base}/?bucketInfo&prefix=allowed/"),
            "",
            None,
        ),
        (
            Method::GET,
            format!("{base}/?list-type=2&prefix=other/"),
            "",
            None,
        ),
        (
            Method::GET,
            "https://one.other.example.test/allowed/file".into(),
            "",
            None,
        ),
        (
            Method::POST,
            format!("{base}/allowed/%2e%2e/other/file?uploads"),
            "",
            None,
        ),
        (
            Method::PUT,
            format!("{base}/other/file?uploadId=upload&partNumber=1"),
            "",
            None,
        ),
        (
            Method::PUT,
            format!("{base}/allowed/file?uploadId=upload&partNumber=0"),
            "",
            None,
        ),
        (
            Method::PUT,
            format!("{base}/allowed/file"),
            "",
            Some("/one/other/source"),
        ),
        (
            Method::POST,
            format!("{base}/?delete"),
            "<Delete><Object><Key>allowed/a</Key></Object><Object><Key>other/b</Key></Object></Delete>",
            None,
        ),
    ];
    for (method, uri, body, source) in cases {
        let mut request = Request::builder().method(method).uri(uri);
        if let Some(source) = source {
            request = request.header("x-oss-copy-source", source);
        }
        let mut request = request.body(Buffer::from(body)).unwrap();
        assert_eq!(
            signer.sign_header(&mut request).await.unwrap_err().kind(),
            ErrorKind::PermissionDenied
        );
    }
    assert_eq!(authority.metrics().cache_hits, 0);
    for (suffix, target) in [
        ("first", "/?list-type=2&prefix=allowed%2F"),
        ("rotated", "/allowed/file?uploads"),
    ] {
        install(&authority, suffix);
        let mut request = Request::builder()
            .method(if target.contains("uploads") {
                Method::POST
            } else {
                Method::GET
            })
            .uri(format!("{base}{target}"))
            .body(Buffer::new())
            .unwrap();
        signer.sign_header(&mut request).await.unwrap();
        let authorization = request.headers()[header::AUTHORIZATION].to_str().unwrap();
        assert!(
            authorization.starts_with(&format!("OSS4-HMAC-SHA256 Credential=access-{suffix}/"))
        );
        assert!(authorization.contains("/cn-beijing/oss/aliyun_v4_request"));
        assert_eq!(
            request.headers()["x-oss-security-token"],
            format!("token-{suffix}")
        );
    }
}

#[tokio::test]
async fn node_local_signer_refuses_every_escaped_target_before_acquisition_or_http() {
    for path_style in [true, false] {
        let scope = "s3://one/allowed/";
        let authority = node_local_authority(scope);
        let capture = CapturedHttp::default();
        let (operator, signer) = sdk_operator(
            &endpoint("one", "https://objects.example.test", path_style),
            &ObjectStoreCredentialSource::Authority(Arc::clone(&authority)),
            capture.clone(),
        );
        for error in [
            operator.stat("outside/key").await.unwrap_err(),
            operator.stat("allowed").await.unwrap_err(),
            operator.stat("allowed/../outside/key").await.unwrap_err(),
            operator.list("outside/").await.unwrap_err(),
            operator.list("allowed-sibling/").await.unwrap_err(),
            operator.write("outside/key", "data").await.unwrap_err(),
            operator.delete("outside/key").await.unwrap_err(),
            operator
                .presign_read("outside/key", Duration::from_secs(30))
                .await
                .unwrap_err(),
            operator
                .copy("outside/key", "allowed/copied")
                .await
                .unwrap_err(),
        ] {
            assert_eq!(error.kind(), ErrorKind::PermissionDenied, "{error}");
        }
        assert!(capture.requests.lock().unwrap().is_empty());
        // Cover multipart and a mixed-key batch emitted at the bucket URL.
        let base = if path_style {
            "https://objects.example.test/one"
        } else {
            "https://one.objects.example.test"
        };
        for (target, body) in [
            ("/outside/key?uploads", ""),
            ("/allowed/../outside/key", ""),
            ("/allowed/%2e%2e/outside/key", ""),
            ("/allowed/%2E/outside/key", ""),
            ("/allowed/%5c..%5coutside/key", ""),
            ("/outside/key?uploadId=id&partNumber=1", ""),
            (
                "/?delete",
                "<Delete><Quiet>true</Quiet><Object><Key>allowed/a</Key></Object><Object><Key>outside/b</Key></Object></Delete>",
            ),
        ] {
            let mut request = Request::builder()
                .method(Method::POST)
                .uri(format!("{base}{target}"))
                .body(Buffer::from(body.to_owned()))
                .unwrap();
            assert_eq!(
                signer.sign_header(&mut request).await.unwrap_err().kind(),
                ErrorKind::PermissionDenied
            );
        }
        for target in ["/allowed/../outside", "/allowed/%2e%2e/outside", "/allowed"] {
            let request = PresignedRequest::new(
                Method::GET,
                format!("{base}{target}").parse().unwrap(),
                http::HeaderMap::new(),
            );
            assert_eq!(
                signer
                    .presign(request, Duration::from_secs(30))
                    .await
                    .unwrap_err()
                    .kind(),
                ErrorKind::PermissionDenied
            );
        }
        // In-scope targets continue through the original signer and token.
        install(&authority, "scoped");
        operator.stat("allowed/key").await.unwrap();
        operator
            .presign_read("allowed/key", Duration::from_secs(30))
            .await
            .unwrap();
        let uri: Uri = format!("{base}/?delete").parse().unwrap();
        assert!(signer.authorize_node_local_target(&uri, &http::HeaderMap::new(), Some(&Buffer::from("<Delete><Quiet>true</Quiet><Object><Key>allowed/a&amp;b</Key></Object></Delete>"))).is_ok());
        assert_eq!(capture.requests.lock().unwrap().len(), 1);
        for copy_source in ["one/allowed/source", "/one/allowed/source"] {
            let mut headers = http::HeaderMap::new();
            headers.insert("x-amz-copy-source", copy_source.parse().unwrap());
            let uri: Uri = format!("{base}/allowed/target?uploadId=id&partNumber=1")
                .parse()
                .unwrap();
            assert!(
                signer
                    .authorize_node_local_target(&uri, &headers, None)
                    .is_ok()
            );
        }
        // The mock HTTP body does not implement CopyObject's XML result;
        // observing its signed request proves the actual SDK header passed.
        let _ = operator.copy("allowed/source", "allowed/target").await;
        let requests = capture.requests.lock().unwrap();
        assert!(requests.len() >= 2);
        assert!(requests.iter().any(|(_, headers)| {
            headers
                .get("x-amz-copy-source")
                .is_some_and(|value| value == "one/allowed/source")
        }));
    }
}

#[tokio::test]
async fn node_local_scope_preserves_the_original_literal_percent_key() {
    let scope = "s3://one/allowed%20/";
    let config = crate::AliyunEcsRamRoleConfig::try_new("role", vec![scope.to_owned()]).unwrap();
    assert!(config.scope_for_locations(&[format!("{scope}key")]).is_ok());
    let authority = node_local_authority(scope);
    install(&authority, "percent");
    for path_style in [true, false] {
        let capture = CapturedHttp::default();
        let (operator, _) = sdk_operator(
            &endpoint("one", "https://objects.example.test", path_style),
            &ObjectStoreCredentialSource::Authority(Arc::clone(&authority)),
            capture.clone(),
        );
        operator.stat("allowed%20/key").await.unwrap();
        assert_eq!(
            operator.stat("allowed /key").await.unwrap_err().kind(),
            ErrorKind::PermissionDenied
        );
        let requests = capture.requests.lock().unwrap();
        assert_eq!(requests.len(), 1);
        assert!(requests[0].0.path().contains("allowed%2520/key"));
    }
}

#[tokio::test]
async fn real_sdk_signing_observes_authority_rotation_presign_and_original_denial() {
    let authority = authority();
    install(&authority, "one");
    let capture = CapturedHttp::default();
    let (operator, signer) = sdk_operator(
        &endpoint("one", "https://objects.example.test", true),
        &ObjectStoreCredentialSource::Authority(Arc::clone(&authority)),
        capture.clone(),
    );
    operator.stat("first").await.unwrap();
    install(&authority, "two");
    operator.stat("second").await.unwrap();
    {
        let requests = capture.requests.lock().unwrap();
        assert_eq!(requests.len(), 2);
        for (index, suffix) in ["one", "two"].into_iter().enumerate() {
            let headers = &requests[index].1;
            assert!(
                headers[header::AUTHORIZATION]
                    .to_str()
                    .unwrap()
                    .contains(&format!("Credential=access-{suffix}/"))
            );
            assert_eq!(
                headers["x-amz-security-token"].to_str().unwrap(),
                format!("token-{suffix}")
            );
        }
    }
    assert_eq!(
        authority.metrics().cache_hits,
        2,
        "each real SDK request reaches material_for_request"
    );
    install(&authority, "three");
    let signed = operator
        .presign_read("signed", Duration::from_secs(60))
        .await
        .unwrap();
    let signed = Url::parse(&signed.uri().to_string()).unwrap();
    assert!(
        signed
            .query_pairs()
            .any(|(name, value)| name == "X-Amz-Credential" && value.starts_with("access-three/"))
    );
    assert!(
        signed
            .query_pairs()
            .any(|(name, value)| name == "X-Amz-Security-Token" && value == "token-three")
    );
    assert!(
        signed
            .query_pairs()
            .any(|(name, value)| name == "X-Amz-Signature" && !value.is_empty())
    );
    assert_eq!(authority.metrics().cache_hits, 3);
    assert_eq!(
        capture.requests.lock().unwrap().len(),
        2,
        "real SDK presign is signed by the service layer without HTTP"
    );
    authority.close(AcquisitionFailure::Denied(
        "signing capability revoked".to_owned(),
    ));
    let failure = operator.stat("denied").await.unwrap_err();
    assert_eq!(failure.kind(), ErrorKind::PermissionDenied);
    assert!(!failure.is_temporary());
    assert!(signer.denial.observed().is_some());
    assert_eq!(
        capture.requests.lock().unwrap().len(),
        2,
        "denial cannot dispatch the SDK request"
    );
}

#[tokio::test]
async fn real_sdk_redirect_requires_the_original_object_target_before_resigning() {
    for (location, allowed, expected_calls) in [
        ("/one/allowed/original", true, 2),
        ("/other-bucket/allowed/original", false, 1),
        ("/one/outside/original", false, 1),
        ("/one/allowed/another-object", false, 1),
        ("/one/allowed/original?versionId=other", false, 1),
        (
            "https://foreign.example.test/one/allowed/original",
            false,
            1,
        ),
    ] {
        let authority = authority_for_scope("s3://one/allowed/");
        install(&authority, "redirect");
        let capture = CapturedHttp::default();
        capture
            .replies
            .lock()
            .unwrap()
            .push_back((StatusCode::TEMPORARY_REDIRECT, Some(location)));
        *capture.rotate_on_redirect.lock().unwrap() = Some(Arc::clone(&authority));
        let (operator, _) = sdk_operator(
            &endpoint("one", "https://objects.example.test", true),
            &ObjectStoreCredentialSource::Authority(Arc::clone(&authority)),
            capture.clone(),
        );
        let result = operator.stat("allowed/original").await;
        assert_eq!(result.is_ok(), allowed);
        if !allowed {
            assert_eq!(result.unwrap_err().kind(), ErrorKind::Unsupported);
        }
        let requests = capture.requests.lock().unwrap();
        assert_eq!(requests.len(), expected_calls);
        assert!(
            requests
                .iter()
                .all(|(_, headers)| headers.contains_key(header::AUTHORIZATION))
        );
        if allowed {
            assert_eq!(
                requests[0].0.path_and_query(),
                requests[1].0.path_and_query()
            );
            assert!(
                requests[0].1[header::AUTHORIZATION]
                    .to_str()
                    .unwrap()
                    .contains("Credential=access-redirect/")
            );
            assert!(
                requests[1].1[header::AUTHORIZATION]
                    .to_str()
                    .unwrap()
                    .contains("Credential=access-redirect-next/")
            );
            assert_eq!(requests[1].1["x-amz-security-token"], "token-redirect-next");
            assert_ne!(
                requests[0].1[header::AUTHORIZATION],
                requests[1].1[header::AUTHORIZATION],
                "the same authorized target is freshly signed with the authority's new material"
            );
        }
        assert_eq!(
            authority.metrics().cache_hits,
            expected_calls as u64,
            "a changed bucket, scope, object or query must not trigger a new sign"
        );
    }
}

struct Rotating(std::sync::atomic::AtomicUsize);
impl super::super::AwsSigningProvider for Rotating {
    fn credentials(&self) -> futures::future::BoxFuture<'_, FileResult<ObjectStoreSecretMaterial>> {
        let sequence = self.0.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        Box::pin(async move {
            Ok(ObjectStoreSecretMaterial {
                access_key_id: SecretValue::new(format!("access-{sequence}")),
                access_key_secret: SecretValue::new("secret"),
                session_token: Some(SecretValue::new(format!("session-{sequence}"))),
            })
        })
    }
}

#[tokio::test]
async fn aws_validates_the_target_before_each_lookup_and_anonymous_never_signs() {
    let catalog = CatalogHandle::new(
        CatalogName::parse("lake").unwrap(),
        CatalogVersion::from_bytes([1; 32]),
    );
    let provider = Arc::new(Rotating(Default::default()));
    let credentials = ObjectStoreCredentialSource::Aws(
        catalog.clone(),
        super::super::ProviderInstance(provider.clone()),
    );
    let endpoint = endpoint("bucket", "https://s3.example", true);
    let signer = ObjectStoreRequestSigner::new(&endpoint, &credentials, Arc::default()).unwrap();
    for url in [
        "https://another.example/bucket/file",
        "https://s3.example/wrong/file",
    ] {
        let mut request = Request::get(url).body(Buffer::new()).unwrap();
        assert!(signer.sign_header(&mut request).await.is_err());
    }
    let mut request = Request::get("https://s3.example/bucket/file")
        .body(Buffer::new())
        .unwrap();
    for i in 0..2 {
        signer.sign_header(&mut request).await.unwrap();
        assert!(
            request.headers()["authorization"]
                .to_str()
                .unwrap()
                .contains(&format!("Credential=access-{i}/"))
        );
        assert_eq!(
            request.headers()["x-amz-security-token"],
            format!("session-{i}")
        );
    }
    let unsigned = ObjectStoreRequestSigner::new(
        &endpoint,
        &ObjectStoreCredentialSource::Anonymous(catalog),
        Arc::default(),
    )
    .unwrap();
    unsigned.sign_header(&mut request).await.unwrap();
    assert!(request.headers().get("authorization").is_none());
    assert!(request.headers().get("x-amz-security-token").is_none());
    assert_eq!(provider.0.load(std::sync::atomic::Ordering::Relaxed), 2);
}

#[tokio::test]
async fn aws_sdk_keeps_provider_identity_through_rotation_and_returns_service_denial() {
    let catalog = CatalogHandle::new(
        CatalogName::parse("lake").unwrap(),
        CatalogVersion::from_bytes([1; 32]),
    );
    let source = |provider: Arc<Rotating>| {
        ObjectStoreCredentialSource::Aws(catalog.clone(), super::super::ProviderInstance(provider))
    };
    let provider = Arc::new(Rotating(Default::default()));
    let installed = source(provider.clone());
    let before = installed.identity();
    assert_ne!(
        before,
        source(Arc::new(Rotating(Default::default()))).identity()
    );
    assert_ne!(
        before,
        ObjectStoreCredentialSource::Anonymous(catalog.clone()).identity()
    );
    let capture = CapturedHttp::default();
    let (operator, _) = sdk_operator(
        &endpoint("one", "https://objects.example.test", false),
        &installed,
        capture.clone(),
    );
    operator.stat("first").await.unwrap();
    capture
        .replies
        .lock()
        .unwrap()
        .push_back((StatusCode::FORBIDDEN, None));
    let denied = operator.stat("second").await.unwrap_err();
    assert_eq!(denied.kind(), ErrorKind::PermissionDenied);
    assert_eq!(before, source(provider).identity());
    let requests = capture.requests.lock().unwrap();
    assert_eq!(requests.len(), 2);
    for (index, (uri, headers)) in requests.iter().enumerate() {
        assert_eq!(uri.host(), Some("one.objects.example.test"));
        assert_eq!(headers["x-amz-security-token"], format!("session-{index}"));
        assert!(
            headers[header::AUTHORIZATION]
                .to_str()
                .unwrap()
                .contains(&format!("Credential=access-{index}/"))
        );
    }
}
