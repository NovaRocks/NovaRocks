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

//! Exercise the private role transport with a real response and file owner.
use super::*;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

#[tokio::test]
async fn only_complete_rule_responses_are_accepted() {
    let reader = RoleReader::new("coordinator");
    reader.client().await.unwrap();
    for (status, accepted) in [("200 OK", true), ("206 Partial Content", false)] {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let source = RuleSource::Http(
            format!("http://{}/?secret=private", listener.local_addr().unwrap())
                .parse()
                .unwrap(),
        );
        let (result, ()) = tokio::time::timeout(Duration::from_secs(15), async {
            tokio::join!(reader.read(&source), async {
                let (mut stream, _) = listener.accept().await.unwrap();
                let mut request = Vec::new();
                while !request.ends_with(b"\r\n\r\n") {
                    request.push(stream.read_u8().await.unwrap());
                }
                assert!(
                    !String::from_utf8_lossy(&request)
                        .to_ascii_lowercase()
                        .contains("\r\naccept-encoding:")
                );
                stream
                .write_all(
                    format!(
                        "HTTP/1.1 {status}\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{{}}"
                    )
                    .as_bytes(),
                )
                .await
                .unwrap();
            })
        })
        .await
        .expect("rule response deadline");
        if accepted {
            assert_eq!(result.unwrap(), b"{}");
        } else {
            assert_eq!(
                result.unwrap_err(),
                "Authorization service returned HTTP 206"
            );
        }
    }
    reader.files.shutdown().await;
}

#[tokio::test]
async fn local_reads_close_with_the_role() {
    let reader = RoleReader::new("coordinator");
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("rules.json");
    std::fs::write(&file, b"{}").unwrap();
    let source = RuleSource::File(file);
    assert_eq!(reader.read(&source).await.unwrap(), b"{}");
    reader.files.shutdown().await;
    assert_eq!(
        reader.read(&source).await.unwrap_err(),
        "Authorization file service unavailable"
    );
}

#[tokio::test]
async fn stalled_rule_request_times_out() {
    let reader = RoleReader::new("worker");
    reader.client().await.unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let source = RuleSource::Http(
        format!("http://{}/", listener.local_addr().unwrap())
            .parse()
            .unwrap(),
    );
    let mut read = reader.read(&source);
    let (mut stream, _) = tokio::select! {
        result = listener.accept() => result.unwrap(),
        result = &mut read => panic!("unexpected rule response: {result:?}"),
    };
    tokio::select! {
        result = stream.read_u8() => { result.unwrap(); },
        result = &mut read => panic!("unexpected rule response: {result:?}"),
    }
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(11)).await;
    assert_eq!(read.await.unwrap_err(), "Authorization request timed out");
    reader.files.shutdown().await;
}

// Isolate SSL_CERT_FILE in a child so concurrent tests keep their own trust roots.
#[tokio::test]
async fn authorization_https_uses_role_system_roots() {
    use tokio_rustls::{
        TlsAcceptor,
        rustls::{ServerConfig, crypto::ring, pki_types::PrivatePkcs8KeyDer},
    };
    const CHILD: &str = "NOVAROCKS_TEST_RULE_ROOT";
    let Some(mode) = std::env::var_os(CHILD) else {
        let dir = tempfile::tempdir().unwrap();
        for case in ["trusted", "untrusted"] {
            let result = std::process::Command::new(std::env::current_exe().unwrap())
                .arg("authorization_https_uses_role_system_roots")
                .arg("--nocapture")
                .env(CHILD, case)
                .env_remove("SSL_CERT_DIR")
                .env("SSL_CERT_FILE", dir.path().join("ca.pem"))
                .output()
                .unwrap();
            assert!(
                result.status.success(),
                "{case}: {}",
                String::from_utf8_lossy(&result.stderr)
            );
            assert!(String::from_utf8_lossy(&result.stdout).contains("1 passed"));
        }
        return;
    };
    let trusted = mode == "trusted";
    let issue = || rcgen::generate_simple_self_signed(vec!["127.0.0.1".to_owned()]).unwrap();
    let pair = issue();
    std::fs::write(
        std::env::var_os("SSL_CERT_FILE").unwrap(),
        if trusted {
            pair.cert.pem()
        } else {
            issue().cert.pem()
        },
    )
    .unwrap();
    let server = ServerConfig::builder_with_provider(Arc::new(ring::default_provider()))
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(
            vec![pair.cert.der().clone()],
            PrivatePkcs8KeyDer::from(pair.key_pair.serialize_der()).into(),
        )
        .unwrap();
    let reader = RoleReader::new("coordinator");
    reader.client().await.unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let source = RuleSource::Http(
        format!("https://{}/", listener.local_addr().unwrap())
            .parse()
            .unwrap(),
    );
    let serve = async {
        let (stream, _) = listener.accept().await.unwrap();
        let session = TlsAcceptor::from(Arc::new(server)).accept(stream).await;
        if !trusted {
            assert!(session.is_err());
            return;
        }
        let mut tls = session.unwrap();
        let mut request = Vec::new();
        while !request.ends_with(b"\r\n\r\n") {
            request.push(tls.read_u8().await.unwrap());
        }
        tls.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}")
            .await
            .unwrap();
        tls.shutdown().await.unwrap();
    };
    let (result, ()) = tokio::time::timeout(Duration::from_secs(15), async {
        tokio::join!(reader.read(&source), serve)
    })
    .await
    .unwrap();
    if trusted {
        assert_eq!(result.unwrap(), b"{}");
    } else {
        assert_eq!(result.unwrap_err(), "Authorization request failed");
    }
    reader.files.shutdown().await;
}

#[tokio::test]
async fn hive_refresh_requires_a_procedure_grant_for_the_calling_user() {
    use novarocks_access_control::{AccessError, AccessSubject, CatalogAction};
    let dir = tempfile::tempdir().unwrap();
    let rules = dir.path().join("hive.json");
    std::fs::write(&rules, r#"{
        "tables":[{"privileges":["SELECT"]}],
        "procedures":[{"schema":"system","procedure":"flush_metadata_cache","group":"ops","privileges":["EXECUTE"]}]
    }"#).unwrap();
    let reader = Arc::new(RoleReader::new("coordinator"));
    let action = CatalogAction::ExecuteProcedure {
        schema: "system".into(),
        procedure: "flush_metadata_cache".into(),
    };
    for (mode, ordinary, operator) in [
        ("allow-all", true, true),
        ("read-only", false, false),
        ("file", false, true),
        ("system", true, true),
    ] {
        let mut config = BTreeMap::from([
            (
                "hive.metastore.uri".to_owned(),
                "thrift://hms.invalid:9083".to_owned(),
            ),
            ("hive.metastore.username".into(), "service".into()),
            ("hive.security".into(), mode.into()),
        ]);
        if mode == "file" {
            config.insert("security.config-file".into(), rules.display().to_string());
        }
        let local = novarocks_hive::properties::Config::parse(&config, true)
            .unwrap()
            .policy
            .unwrap()
            .load(reader.clone())
            .await
            .unwrap();
        let policy = AccessControlManager::new(
            vec![Arc::new(novarocks_access_control_rules::AllowAll)],
            move |_| Ok(Some(local.clone())),
        )
        .unwrap();
        for (user, group, granted) in [("alice", "analysts", ordinary), ("bob", "ops", operator)] {
            let subject = AccessSubject::new(user, vec![group.to_owned()]).unwrap();
            let result = policy.check_catalog(&subject, "shop", &action).await;
            match result {
                Ok(()) => assert!(granted, "{mode} {user}"),
                Err(AccessError::Denied(_)) => assert!(!granted, "{mode} {user}"),
                Err(other) => panic!("{other}"),
            }
        }
    }
    reader.files.shutdown().await;
}
