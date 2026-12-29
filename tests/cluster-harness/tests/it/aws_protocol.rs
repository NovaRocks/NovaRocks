// SPDX-License-Identifier: Apache-2.0

use anyhow::{Result, ensure};
use http::{Method, StatusCode};
use novarocks_cluster_harness::aws_protocol::*;
use reqwest::blocking::Client;
use std::time::Duration;
use time::OffsetDateTime;

fn client() -> Client {
    Client::builder()
        .no_proxy()
        .retry(reqwest::retry::never())
        .timeout(Duration::from_secs(5))
        .build()
        .unwrap()
}

#[test]
fn records_alias_and_scope_but_never_credentials_or_external_id() -> Result<()> {
    let principal = Identity::new(1, "base-id", "base-secret", None);
    let session = Identity::new(2, "session-id", "session-secret", Some("session-token"));
    let action = StsAction::AssumeRole;
    let issue = Reply::sts(action, &session, OffsetDateTime::UNIX_EPOCH)?;
    let fixture = AwsProtocol::start(
        vec![principal, session],
        vec![
            Step::sts(action, "arn:fixture", "session", issue)
                .expect_form("ExternalId", "private-value"),
            Step::new(Method::GET, "/bucket/key", Reply::denied()),
            Step::sts(
                StsAction::AssumeRoleWithWebIdentity,
                "arn:fixture",
                "session",
                Reply::denied(),
            )
            .expect_form("WebIdentityToken", "private-token"),
        ],
    )?;
    let client = client();
    let response = client.post(fixture.endpoint())
        .header("authorization", "AWS4-HMAC-SHA256 Credential=base-id/20261229/eu-west-1/sts/aws4_request, SignedHeaders=host, Signature=private-signature")
        .body("Action=AssumeRole&RoleArn=arn%3Afixture&RoleSessionName=session&ExternalId=private-value")
        .send()?.error_for_status()?.text()?;
    assert!(response.contains("<Expiration>1970-01-01T00:00:00Z</Expiration>"));
    let denied = client.get(format!("{}/bucket/key", fixture.endpoint()))
        .header("authorization", "AWS4-HMAC-SHA256 Credential=session-id/20261229/us-east-2/s3/aws4_request, SignedHeaders=host, Signature=private-signature")
        .header("x-amz-security-token", "session-token").send()?;
    assert_eq!(denied.status(), StatusCode::FORBIDDEN);
    let denied = client.post(fixture.endpoint())
        .body("Action=AssumeRoleWithWebIdentity&RoleArn=arn%3Afixture&RoleSessionName=session&WebIdentityToken=private-token")
        .send()?;
    assert_eq!(denied.status(), StatusCode::FORBIDDEN);
    let events = fixture.finish()?;
    assert_eq!(events[0].principal, Principal::Known(1));
    assert_eq!(events[0].role_arn.as_deref(), Some("arn:fixture"));
    assert_eq!(events[0].session.as_deref(), Some("session"));
    assert_eq!(events[0].region.as_deref(), Some("eu-west-1"));
    assert_eq!(events[1].service.as_deref(), Some("s3"));
    assert_eq!(events[1].principal, Principal::Known(2));
    assert_eq!(events[2].principal, Principal::Anonymous);
    let audit = serde_json::to_string(&events)?;
    for value in [
        "base-id",
        "base-secret",
        "session-id",
        "session-secret",
        "session-token",
        "private-value",
        "private-signature",
        "private-token",
    ] {
        assert!(!audit.contains(value));
    }
    Ok(())
}

#[test]
fn distinguishes_transport_loss_before_and_after_the_effect() -> Result<()> {
    let path = "/bucket/object";
    let fixture = AwsProtocol::start(
        vec![],
        vec![
            Step::new(Method::PUT, path, Reply::Object).disconnect(Loss::BeforeProcessing),
            Step::new(Method::PUT, path, Reply::Object).disconnect(Loss::AfterProcessing),
            Step::new(Method::GET, path, Reply::Object),
            Step::new(Method::DELETE, path, Reply::Object).disconnect(Loss::AfterProcessing),
        ],
    )?;
    let url = format!("{}{path}", fixture.endpoint());
    let client = client();
    assert!(client.put(&url).body("first").send().is_err());
    assert!(fixture.object(path).is_none());
    assert!(client.put(&url).body("second").send().is_err());
    assert_eq!(
        client.get(&url).send()?.error_for_status()?.text()?,
        "second"
    );
    assert!(client.delete(&url).send().is_err());
    assert!(fixture.object(path).is_none());
    let events = fixture.finish()?;
    assert_eq!(events[0].status, None);
    assert_eq!(events[1].status, Some(200));
    assert_eq!(events[3].status, Some(204));
    Ok(())
}

#[test]
fn one_held_reply_does_not_block_a_new_request() -> Result<()> {
    let (held, release) = Step::new(
        Method::GET,
        "/a",
        Reply::http(StatusCode::OK, "text/plain", "a"),
    )
    .hold();
    let fixture = AwsProtocol::start(
        vec![],
        vec![held, Step::new(Method::GET, "/b", Reply::denied())],
    )?;
    let url = format!("{}/a", fixture.endpoint());
    let pending = std::thread::spawn(move || client().get(url).send()?.text());
    let until = std::time::Instant::now() + Duration::from_secs(5);
    while fixture.events().is_empty() {
        ensure!(
            std::time::Instant::now() < until,
            "fixture did not receive the first request"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
    assert_eq!(
        client()
            .get(format!("{}/b", fixture.endpoint()))
            .send()?
            .status(),
        StatusCode::FORBIDDEN
    );
    release.send(()).unwrap();
    assert_eq!(pending.join().unwrap()?, "a");
    fixture.finish()?;
    Ok(())
}
