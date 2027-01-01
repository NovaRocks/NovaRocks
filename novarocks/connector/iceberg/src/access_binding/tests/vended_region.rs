// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::catalog_config::{S3DeploymentInput, prepare_s3_deployment};
use novarocks_fs::SecretValue;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpListener;

const CASE: &str = "NOVA_TEST_VENDED_REGION";

#[test]
fn vended_requests_use_the_installed_region_without_local_credentials() {
    if let Ok(case) = std::env::var(CASE) {
        let runtime = tokio::runtime::Runtime::new().unwrap();
        runtime.block_on(check_region(&runtime, &case));
        return;
    }

    // Never change the environment of a concurrent test or read the developer's profile.
    let home = tempfile::tempdir().unwrap();
    let marker = home.path().join("credentials-requested");
    let profile = home.path().join("profile");
    std::fs::write(
        &profile,
        format!(
            "[default]\ncredential_process = touch {}\n",
            marker.display()
        ),
    )
    .unwrap();
    let probe = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    probe.set_nonblocking(true).unwrap();
    let endpoint = format!("http://{}", probe.local_addr().unwrap());
    for case in ["environment", "missing"] {
        let mut child = std::process::Command::new(std::env::current_exe().unwrap());
        child.args(["--exact", "access_binding::tests::vended_region::vended_requests_use_the_installed_region_without_local_credentials", "--nocapture"])
            .env_clear()
            .env("HOME", home.path())
            .env(CASE,case)
            .env("AWS_CONFIG_FILE",&profile)
            .env("AWS_EC2_METADATA_DISABLED","true")
            .env("AWS_ENDPOINT_URL_STS",&endpoint)
            .env("AWS_CONTAINER_CREDENTIALS_FULL_URI",&endpoint);
        if case == "environment" {
            child.env("AWS_REGION", "eu-west-1");
        }
        let output = child.output().unwrap();
        assert!(
            output.status.success() && String::from_utf8_lossy(&output.stdout).contains("1 passed"),
            "{case}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(!marker.exists());
        assert_eq!(
            probe.accept().unwrap_err().kind(),
            std::io::ErrorKind::WouldBlock
        );
    }
}

fn deployment(endpoint: Option<&str>) -> S3Deployment {
    prepare_s3_deployment(S3DeploymentInput {
        role: ClusterRole::Coordinator,
        enabled: true,
        vended: true,
        rest_signing: false,
        endpoint,
        region: None,
        path_style_access: Some(true),
        cross_region_access: None,
        protocol: None,
        auth_type: None,
        iam_role: None,
        role_session_name: None,
        external_id: None,
        sts_endpoint: None,
        sts_region: None,
        access_key: None,
        secret_key: None,
        session_token: None,
        credential_source: None,
        role_name: None,
        ecs_scopes: None,
    })
    .unwrap()
    .unwrap()
}

async fn check_region(runtime: &tokio::runtime::Runtime, case: &str) {
    let s3 = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", s3.local_addr().unwrap());
    let mut storage = deployment(Some(&endpoint));
    if case == "missing" {
        assert!(matches!(
            storage.install_storage().await,
            Err(novarocks_aws::IdentityError::Region)
        ));
        assert!(storage.endpoint_config().is_err());
        assert_eq!(
            s3.into_std().unwrap().accept().unwrap_err().kind(),
            std::io::ErrorKind::WouldBlock
        );
        return;
    }
    let mut default = deployment(None);
    default.install_storage().await.unwrap();
    assert_eq!(
        default.endpoint_config().unwrap().endpoint,
        "https://s3.eu-west-1.amazonaws.com"
    );
    storage.install_storage().await.unwrap();
    assert!(storage.region().is_none());
    assert!(storage.material().is_err());
    let properties = CatalogProperties::new(
        vended_catalog_properties().handle().clone(),
        ConnectorName::parse("iceberg").unwrap(),
        1,
        vec![],
        vec![],
    )
    .unwrap();
    let binding = IcebergReadBinding::new(
        None,
        FsAccessResolver::new(),
        Arc::new(TokioFileIoRuntime::new(runtime.handle().clone())),
        novarocks_fs::TokioRefreshExecutor::shared(runtime.handle().clone()),
        Arc::new(TokioFileIoSpawner::new(runtime.handle().clone())),
    )
    .bind_role_deployment(&properties, Some(&storage))
    .unwrap()
    .for_request(
        ConnectorRequestContext::try_new(
            Instant::now() + Duration::from_secs(15),
            novarocks_resource_api::stop::StopSource::new().view(),
            novarocks_connector_types::testkit::statement_operation_identity(),
        )
        .unwrap()
        .with_credential_set_id(novarocks_connector_types::CredentialSetId::from_bytes(
            [6; 16],
        ))
        .with_storage_resolver(Arc::new(TwoLocationVendedResolver {
            difference: None,
            calls: AtomicUsize::new(0),
        })),
    );
    let access = binding.resolve_access(MULTI_VENDED_LOCATIONS[0]).unwrap();
    let selected = binding
        .resolve_vended_location(properties.handle(), MULTI_VENDED_LOCATIONS[0])
        .unwrap();
    let id = StorageAuthorityId::new(
        properties.handle().clone(),
        novarocks_connector_types::StorageCredentialScopePrefix::try_from_normalized(
            "s3://warehouse/table",
        )
        .unwrap(),
        AuthorityCapabilityPath::SeededWithoutRenewal { grant: None },
    )
    .with_selection(&selected);
    let authority =
        binding
            .resources
            .storage_authority_registry()
            .authority(&id, Instant::now(), || panic!("missing original authority"));
    let operator = access.operator();
    // Supply both generations through the original authority, without rebuilding the client.
    for generation in ["first", "renewed"] {
        authority.install_material(AuthorityMaterial::new(
            SecretValue::new(format!("access-{generation}")),
            SecretValue::new(format!("secret-{generation}")),
            Some(SecretValue::new(format!("token-{generation}"))),
            Instant::now() + Duration::from_secs(3600),
        ));
        tokio::time::timeout(Duration::from_secs(5), async {
            let (stat, ()) = tokio::join!(
                operator.stat(access.paths()[0].operator_relative_path()),
                check_signature(&s3, generation)
            );
            assert!(stat.is_ok());
        })
        .await
        .unwrap();
    }
}

async fn check_signature(s3: &TcpListener, generation: &str) {
    let (stream, _) = s3.accept().await.unwrap();
    let mut request = BufReader::new(stream);
    let mut headers = String::new();
    while !headers.ends_with("\r\n\r\n") {
        assert_ne!(request.read_line(&mut headers).await.unwrap(), 0);
    }
    let headers = headers.to_ascii_lowercase();
    assert!(headers.starts_with("head /warehouse/table/a/data.parquet "));
    assert!(headers.contains(&format!("credential=access-{generation}/")));
    assert!(headers.contains("/eu-west-1/s3/aws4_request"));
    assert!(headers.contains(&format!("x-amz-security-token: token-{generation}\r\n")));
    request
        .get_mut()
        .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 10\r\nConnection: close\r\n\r\n")
        .await
        .unwrap();
}
