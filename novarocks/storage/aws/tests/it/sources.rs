// SPDX-License-Identifier: Apache-2.0

use std::{fs, process::Command};

use axum::{
    Router,
    http::HeaderMap,
    routing::{get, post, put},
};
use novarocks_aws::{AssumeRole, AwsIdentity, IdentityError, Region, resolve_region};

const ROLE: &str = "arn:aws:iam::123456789012:role/storage";
const CASE: &str = "NOVA_TEST_AWS_SOURCE";

fn response(action: &str, key: &str) -> String {
    format!(
        r#"<{action}Response xmlns="https://sts.amazonaws.com/doc/2011-06-15/">
        <{action}Result><Credentials><AccessKeyId>{key}</AccessKeyId>
        <SecretAccessKey>fixture</SecretAccessKey><SessionToken>temporary</SessionToken>
        <Expiration>2099-01-01T00:00:00Z</Expiration></Credentials></{action}Result>
        </{action}Response>"#
    )
}

async fn sts(headers: HeaderMap, body: String) -> String {
    if body.contains("Action=AssumeRoleWithWebIdentity") {
        assert!(body.contains("WebIdentityToken=web-token"));
        assert!(body.contains("RoleSessionName=web-session"));
        assert!(!headers.contains_key("authorization"));
        return response("AssumeRoleWithWebIdentity", "web");
    }
    assert!(body.contains("RoleSessionName=trino-filesystem"));
    assert!(body.contains("ExternalId=tenant"));
    let authorization = headers["authorization"].to_str().unwrap();
    assert!(authorization.contains("Credential=environment/"));
    assert!(authorization.contains("/eu-central-1/sts/"));
    assert_eq!(headers["x-amz-security-token"], "base-token");
    response("AssumeRole", "assumed")
}

fn metadata(key: &str) -> String {
    format!(
        r#"{{"Code":"Success","AccessKeyId":"{key}","SecretAccessKey":"secret","Token":"temporary","Expiration":"2099-01-01T00:00:00Z"}}"#
    )
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn selects_local_region_and_credentials() {
    if let Ok(case) = std::env::var(CASE) {
        check(&case).await;
        return;
    }
    let service = Router::new()
        .route("/", post(sts))
        .route("/container", get(|| async { metadata("container") }))
        .route(
            "/latest/api/token",
            put(|| async { ([("x-aws-ec2-metadata-token-ttl-seconds", "21600")], "token") }),
        )
        .route(
            "/latest/meta-data/placement/region",
            get(|| async { "us-east-2" }),
        )
        .route(
            "/latest/meta-data/iam/security-credentials/",
            get(|| async { "instance-role" }),
        )
        .route(
            "/latest/meta-data/iam/security-credentials/instance-role",
            get(|| async { metadata("instance") }),
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let runtime = tokio::runtime::Handle::current();
    std::thread::scope(|scope| {
        let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
        scope.spawn(move || {
            runtime.block_on(async move {
                axum::serve(listener, service)
                    .with_graceful_shutdown(async {
                        let _ = stopped.await;
                    })
                    .await
                    .unwrap();
            })
        });
        run_source_cases(&endpoint);
        stop.send(()).unwrap();
    });
}

fn run_source_cases(endpoint: &str) {
    let home = tempfile::tempdir().unwrap();
    let token = home.path().join("token");
    fs::write(&token, "web-token").unwrap();
    let credentials = home.path().join("credentials");
    let config = home.path().join("config");
    fs::write(&config, "[profile orders]\nregion=us-west-1\n").unwrap();
    fs::write(&credentials, "[orders]\nregion=us-west-2\naws_access_key_id=profile\naws_secret_access_key=profile-secret\n").unwrap();
    for case in [
        "environment",
        "web",
        "profile",
        "container",
        "instance",
        "missing",
    ] {
        let mut command = Command::new(std::env::current_exe().unwrap());
        command
            .args([
                "--exact",
                "sources::selects_local_region_and_credentials",
                "--nocapture",
            ])
            .env_clear()
            .env("HOME", home.path())
            .env(CASE, case)
            .env("AWS_PROFILE", "orders")
            .env("AWS_DEFAULT_REGION", "ignore")
            .env("AWS_ENDPOINT_URL_STS", endpoint)
            .env("AWS_EC2_METADATA_SERVICE_ENDPOINT", endpoint)
            .env(
                "AWS_EC2_METADATA_DISABLED",
                if case == "missing" { "true" } else { "false" },
            );
        if case == "environment" {
            command
                .env("AWS_REGION", "eu-west-1")
                .env("AWS_ACCESS_KEY_ID", "environment")
                .env("AWS_SECRET_ACCESS_KEY", "fixture-secret")
                .env("AWS_SESSION_TOKEN", "base-token");
        }
        if matches!(case, "environment" | "web") {
            command
                .env("AWS_WEB_IDENTITY_TOKEN_FILE", &token)
                .env("AWS_ROLE_SESSION_NAME", "web-session")
                .env("AWS_ROLE_ARN", ROLE);
        }
        if matches!(case, "environment" | "web" | "profile") {
            command
                .env("AWS_CONFIG_FILE", &config)
                .env("AWS_SHARED_CREDENTIALS_FILE", &credentials);
        }
        if !matches!(case, "instance" | "missing") {
            command.env(
                "AWS_CONTAINER_CREDENTIALS_FULL_URI",
                format!("{endpoint}/container"),
            );
        }
        let output = command.output().unwrap();
        assert!(
            output.status.success() && String::from_utf8_lossy(&output.stdout).contains("1 passed"),
            "{case} failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
    }
}

async fn check(case: &str) {
    let explicit = resolve_region(Some("eu-central-1")).await.unwrap();
    assert_eq!(explicit.as_ref(), "eu-central-1");
    if case == "missing" {
        assert_eq!(
            resolve_region(None).await.unwrap_err(),
            IdentityError::Region
        );
        assert_eq!(
            AwsIdentity::default_chain(explicit)
                .credentials()
                .await
                .unwrap_err(),
            IdentityError::Lookup
        );
        return;
    }
    let region = resolve_region(None).await.unwrap();
    assert_eq!(
        region.as_ref(),
        match case {
            "environment" => "eu-west-1",
            "web" | "profile" => "us-west-2",
            _ => "us-east-2",
        }
    );
    let identity = AwsIdentity::default_chain(region);
    let credentials = identity.credentials().await.unwrap();
    assert_eq!(credentials.access_key_id(), case);
    if case == "environment" {
        let endpoint = std::env::var("AWS_ENDPOINT_URL_STS").unwrap();
        let assumed = identity
            .assume_role(AssumeRole {
                arn: ROLE,
                session_name: "trino-filesystem",
                external_id: Some("tenant"),
                endpoint: Some(&endpoint),
                region: explicit,
            })
            .await;
        let value = assumed.credentials().await.unwrap();
        assert_eq!(value.access_key_id(), "assumed");
        assert_eq!(value.session_token(), Some("temporary"));
    }
    if case == "profile" {
        let forced = AwsIdentity::web_identity(Region::new("us-west-2"));
        assert_eq!(
            forced.credentials().await.unwrap_err(),
            IdentityError::WebIdentity
        );
    }
}
