// SPDX-License-Identifier: Apache-2.0

use super::*;
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use http::HeaderValue;
use std::time::Duration;

// Fixed AWS SigV4 signing test suite vectors. The oracle never calls the SDK.
fn example() -> Verifier {
    Verifier {
        region: "us-east-1".into(),
        service: "service".into(),
        keys: vec![SigningKey::new(
            7,
            "AKIDEXAMPLE",
            "wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY",
            None,
        )],
    }
}

#[test]
fn aws_form_vector_checks_credential_scope_headers_and_body() {
    // v4/post-x-www-form-urlencoded-parameters
    let (mut parts, body) = http::Request::post("/")
        .header("host", "example.amazonaws.com")
        .header(
            "content-type",
            "application/x-www-form-urlencoded; charset=utf-8",
        )
        .header("content-length", "13")
        .header("x-amz-date", "20150830T123600Z")
        .header(
            "x-amz-content-sha256",
            "9095672bbd1f56dfc5b65f3e153adc8731a4a654192329106275f4c7b24d0b6e",
        )
        .header(
            "authorization",
            concat!(
                "AWS4-HMAC-SHA256 Credential=AKIDEXAMPLE/20150830/us-east-1/service/aws4_request, ",
                "SignedHeaders=content-length;content-type;host;x-amz-content-sha256;x-amz-date, ",
                "Signature=328d1b9eaadca9f5818ef05e8392801e091653bafec24fcab71e7344e7f51422"
            ),
        )
        .body(b"Param1=value1")
        .unwrap()
        .into_parts();
    let mut verifier = example();
    assert_eq!(verifier.verify(&parts, &[], body), Some(7));
    assert_eq!(verifier.verify(&parts, &[], b"Param1=value2"), None);
    verifier.region = "us-west-2".into();
    assert_eq!(verifier.verify(&parts, &[], body), None);
    verifier.region = "us-east-1".into();
    verifier.service = "glue".into();
    assert_eq!(verifier.verify(&parts, &[], body), None);
    parts.headers.insert(
        "original-authorization",
        HeaderValue::from_static("Bearer unsigned"),
    );
    assert_eq!(example().verify(&parts, &[], body), None);
}

#[test]
fn aws_query_vector_sorts_keys_and_preserves_literal_plus() {
    // v4/get-vanilla-query-order-key-case
    let (parts, ()) = http::Request::get("/?Param2=value2&Param1=value1")
        .header("host", "example.amazonaws.com")
        .header("x-amz-date", "20150830T123600Z")
        .header(
            "authorization",
            concat!(
                "AWS4-HMAC-SHA256 Credential=AKIDEXAMPLE/20150830/us-east-1/service/aws4_request, ",
                "SignedHeaders=host;x-amz-date, ",
                "Signature=b97d918cfa904a5beff61c982a1b6f458b799221646efd99d3219ec94cdf2500"
            ),
        )
        .body(())
        .unwrap()
        .into_parts();
    let verifier = example();
    let query = pairs(parts.uri.query().unwrap()).unwrap();
    assert_eq!(verifier.verify(&parts, &query, b""), Some(7));
    assert_eq!(verifier.verify(&parts, &query[..1], b""), None);
    assert_eq!(
        pairs("tag=%2B&tag=+").unwrap(),
        [
            ("tag".to_owned(), "+".to_owned()),
            ("tag".to_owned(), " ".to_owned())
        ]
    );
}

#[test]
fn typed_object_exchange_requires_the_corresponding_actor_and_no_aws_headers() {
    let mut request = post();
    request.has_key = false;
    let (mut parts, ()) = http::Request::post("/v1/oauth/tokens")
        .header("content-type", "application/x-www-form-urlencoded")
        .header("authorization", format!("Bearer {USER_TOKEN}"))
        .body(())
        .unwrap()
        .into_parts();
    let data = format!(
        "scope=catalog&grant_type=urn:ietf:params:oauth:grant-type:token-exchange&subject_token_type=urn:ietf:params:oauth:token-type:id_token&subject_token={TABLE_SUBJECT}&actor_token_type=urn:ietf:params:oauth:token-type:access_token&actor_token={USER_TOKEN}"
    );
    request.body = data.as_bytes().to_vec();
    assert!(exchange::verify(&mut request, &parts).is_some());
    assert_eq!(request.actor, Authorization::User);
    assert_eq!(request.subject, Authorization::Table);
    assert!(request.body.is_empty());
    request.body = data.replace(USER_TOKEN, TABLE_TOKEN).into_bytes();
    assert!(exchange::verify(&mut request, &parts).is_none());
    request.body = data.into_bytes();
    parts
        .headers
        .insert("x-amz-date", HeaderValue::from_static("20150830T123600Z"));
    assert!(exchange::verify(&mut request, &parts).is_none());
}

fn post() -> Request {
    Request {
        principal: Principal::Known(1),
        method: "POST".into(),
        path: "/v1/namespaces/ab%1Fc%20d/tables/%2B%25%E4%B8%AD".into(),
        path_and_query: "/v1/namespaces/ab%1Fc%20d/tables/%2B%25%E4%B8%AD".into(),
        body: b"{}".to_vec(),
        query: vec![],
        authorization: Authorization::Table,
        actor: Authorization::None,
        user: None,
        refresh: false,
        subject: Authorization::None,
        delegated: false,
        has_key: true,
        logical_request: 1,
        attempt: 1,
    }
}

#[test]
fn rejected_then_applied_then_replayed_preserves_the_first_result() {
    let mut receiver = Receiver {
        host: "example.amazonaws.com".into(),
        verifier: example(),
        respond: Box::new(|r| {
            assert_eq!(r.namespace().unwrap(), ["ab", "c d"]);
            assert_eq!(r.table().as_deref(), Some("+%中"));
            match r.attempt {
                1 => Reply::empty(429).retry_after("1"),
                2 => Reply::json(200, json!({"snapshot":123}))
                    .applied()
                    .lose_reply(),
                _ => panic!("replayed a mutation instead of returning the saved result"),
            }
        }),
        by_key: HashMap::new(),
        events: vec![],
    };
    let mut event = Event {
        ordinal: 1,
        logical_request: 1,
        attempt: 1,
        principal: Principal::Known(7),
        authorization: Authorization::Table,
        delegated: false,
        has_key: true,
        matched: false,
        applied: false,
        replayed: false,
        status: None,
        loss: None,
    };
    let mut headers = HeaderMap::new();
    headers.insert("idempotency-key", HeaderValue::from_static("k"));
    let rejected = receiver.deliver(&headers, post(), &mut event).unwrap();
    assert_eq!(rejected.saved.status, 429);
    event.ordinal += 1;
    let applied = receiver.deliver(&headers, post(), &mut event).unwrap();
    assert!(applied.applied);
    assert_eq!(applied.loss, Some(Loss::AfterProcessing));
    event.ordinal += 1;
    let replay = receiver.deliver(&headers, post(), &mut event).unwrap();
    assert_eq!(event.logical_request, 1);
    assert_eq!(event.attempt, 3);
    assert!(event.replayed);
    assert!(!replay.applied);
    assert_eq!(replay.loss, None);
    assert_eq!(replay.saved.body, Some(json!({"snapshot":123})));
    headers.insert("if-match", HeaderValue::from_static("other"));
    assert!(receiver.deliver(&headers, post(), &mut event).is_none());
}

#[test]
fn exchange_observes_only_claims_and_shutdown_joins_held_connections() -> Result<()> {
    let (sent, observed) = std::sync::mpsc::channel();
    let (reply, release) = Reply::user_token().hold();
    let mut pending = Some(reply);
    let server = RestSigV4::start("us-east-1", "glue", vec![], move |r| {
        let valid = r.authorization == Authorization::Exchange
            && r.actor == Authorization::None
            && r.subject == Authorization::User
            && !r.delegated
            && r.body.is_empty()
            && r.user
                .as_ref()
                .is_some_and(|user| user.user == "alice" && user.catalog == "lake");
        let _ = sent.send(valid);
        pending.take().unwrap_or_else(Reply::reject)
    })?;
    let endpoint = server.endpoint().to_owned();
    let claims = json!({"user":"alice","sub":"alice","iss":"484","trinoVersion":"484",
        "trinoCatalog":"lake","iat":1234,"source":"fixture"});
    let assertion = format!(
        "{}.{}.",
        URL_SAFE_NO_PAD.encode(br#"{"alg":"none"}"#),
        URL_SAFE_NO_PAD.encode(claims.to_string())
    );
    let job = std::thread::spawn(move || {
        let body = format!(
            "scope=catalog&grant_type=urn:ietf:params:oauth:grant-type:token-exchange&subject_token_type=urn:ietf:params:oauth:token-type:jwt&subject_token={assertion}"
        );
        reqwest::blocking::Client::builder()
            .no_proxy()
            .timeout(Duration::from_secs(10))
            .build()
            .unwrap()
            .post(format!("{endpoint}/v1/oauth/tokens"))
            .header("content-type", "application/x-www-form-urlencoded")
            .body(body)
            .send()
            .is_err()
    });
    let valid = observed.recv_timeout(Duration::from_secs(10));
    let events = server.finish()?;
    assert!(release.send(()).is_err());
    assert!(job.join().expect("token request thread"));
    assert!(valid?);
    assert_eq!(events.len(), 1);
    let audit = serde_json::to_string(&events)?;
    for private in [
        "alice",
        "subject_token",
        "Bearer",
        USER_TOKEN,
        TABLE_TOKEN,
        "Signature=",
    ] {
        assert!(!audit.contains(private));
    }
    Ok(())
}
