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

use crate::directory::{LdapServer, Request};
use base64::{Engine, engine::general_purpose::STANDARD};
use http::HeaderMap;
use novarocks_http_access::{
    AuthenticationError as Error, Authenticator,
    IdentityUse::{ManagementRead, Statement},
    Method,
};
use novarocks_http_security::{PasswordFailure, PreparedAuthentication, config::*};
use novarocks_secret::SecretValue;
use std::{fs::write, time::Duration};

// Trino 484 TestPasswordStore vectors.
const BCRYPT: &str = "$2y$10$BqTb8hScP5DfcpmHo5PeyugxHz5Ky/qf3wrpD7SNm8sWuA3VlGqsa";
const PBKDF: &str = "1000:5b4240333032306164:f38d165fce8ce42f59d366139ef5d9e1ca1247f0e06e503ee1a611dd9ec40876bb5edb8409f5abe5504aab6628e70cfb3d3a18e99d70357d295002c3d0a308a0";

fn config() -> AuthenticationConfig {
    AuthenticationConfig {
        https_methods: vec![Method::Insecure],
        allow_insecure_http: true,
        management_user: None,
        management_https: false,
        insecure_mapping: Mapping::Identity,
        password_mapping: Mapping::Identity,
        oauth2: None,
        jwt: None,
        passwords: vec![],
        groups: None,
    }
}
fn basic(value: &[u8]) -> HeaderMap {
    let mut headers = HeaderMap::new();
    headers.insert(
        "authorization",
        format!("Basic {}", STANDARD.encode(value)).parse().unwrap(),
    );
    headers
}

#[tokio::test]
async fn plaintext_and_fixed_management_never_grant_password_identity() {
    let mut cfg = config();
    cfg.management_user = Some("monitor".into());
    let prepared = PreparedAuthentication::prepare(cfg.clone()).unwrap();
    let role = prepared.start(0).unwrap();
    let empty = HeaderMap::new();
    assert_eq!(
        role.authenticate(&empty, origin(false), Statement).await,
        Err(Error::Unauthorized(
            novarocks_http_access::Challenges::basic()
        ))
    );
    assert_eq!(
        role.authenticate(&empty, origin(false), ManagementRead)
            .await
            .unwrap()
            .method,
        Method::FixedManagement
    );
    assert_eq!(
        role.authenticate(&empty, origin(true), ManagementRead)
            .await,
        Err(Error::Unauthorized(
            novarocks_http_access::Challenges::basic()
        ))
    );
    assert_eq!(
        role.authenticate(&basic(b"alice:pw"), origin(false), Statement)
            .await,
        Err(Error::Unauthorized(
            novarocks_http_access::Challenges::basic()
        ))
    );
    assert_eq!(
        role.authenticate(&basic(b"jos\xe9:"), origin(true), Statement)
            .await
            .unwrap()
            .user,
        "josé"
    );
    let mut headers = basic(b"alice");
    headers.insert("x-trino-original-user", "bob".parse().unwrap());
    headers.insert("x-trino-user", "alice".parse().unwrap());
    assert_eq!(
        role.authenticate(&headers, origin(false), Statement).await,
        Err(Error::PermissionDenied)
    );
    role.shutdown().await;
    cfg.allow_insecure_http = false;
    cfg.management_https = true;
    let role = PreparedAuthentication::prepare(cfg)
        .unwrap()
        .start(0)
        .unwrap();
    assert_eq!(
        role.authenticate(&empty, origin(false), Statement).await,
        Err(Error::Disabled)
    );
    assert_eq!(
        role.authenticate(&empty, origin(true), ManagementRead)
            .await
            .unwrap()
            .user,
        "monitor"
    );
    role.shutdown().await;
}

#[tokio::test]
async fn password_mapping_is_method_local_and_rewrites_only_the_selected_echo() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("password.db");
    let map = dir.path().join("mapping.json");
    write(&path, format!("ALICE@acme:{BCRYPT}\nbob:{PBKDF}\n")).unwrap();
    write(&map,r#"{"rules":[{"pattern":"admin","allow":false},{"pattern":"(.*?)@acme","user":" $1_ops ","case":"LOWER"},{"pattern":"(.*)"}]}"#).unwrap();
    let mut cfg = config();
    cfg.https_methods = vec![Method::Password, Method::Insecure];
    cfg.password_mapping = Mapping::File(map);
    cfg.passwords.push(
        PasswordFile {
            path,
            refresh: Duration::from_secs(30),
            cache_size: 10,
        }
        .into(),
    );
    let prepared = PreparedAuthentication::prepare(cfg).unwrap();
    assert!(!format!("{prepared:?}").contains("acme"));
    let role = prepared.start(1).unwrap();
    let mut headers = basic(b"ALICE@acme:user123");
    headers.insert("x-trino-user", "ALICE@acme".parse().unwrap());
    let alice = role
        .authenticate(&headers, origin(true), Statement)
        .await
        .unwrap();
    assert_eq!(alice.user, "alice_ops");
    assert_eq!(alice.mapped_user, "alice_ops");
    assert_eq!(alice.original_user, "alice_ops");
    assert_eq!(alice.original_groups.as_ref(), alice.groups);
    assert_eq!(alice.principal, "ALICE@acme");
    assert_eq!(alice.method, Method::Password);
    assert_eq!(
        role.authenticate(&headers, origin(false), Statement).await,
        Err(Error::Unauthorized(
            novarocks_http_access::Challenges::basic()
        ))
    );
    headers.insert("x-trino-original-user", "ALICE@acme".parse().unwrap());
    assert_eq!(
        role.authenticate(&headers, origin(true), Statement).await,
        Err(Error::PermissionDenied)
    );
    headers.insert("x-trino-user", "alice_ops".parse().unwrap());
    assert_eq!(
        role.authenticate(&headers, origin(true), Statement)
            .await
            .unwrap(),
        alice
    );
    assert_eq!(
        role.authenticate(&basic(b"bob:password"), origin(true), Statement)
            .await
            .unwrap()
            .method,
        Method::Password
    );
    assert_eq!(
        role.authenticate(&basic(b"bob:wrong"), origin(true), Statement)
            .await,
        Err(Error::Unauthorized(
            novarocks_http_access::Challenges::basic()
        ))
    );
    assert_eq!(
        role.authenticate(&basic(b"bob:"), origin(true), Statement)
            .await
            .unwrap()
            .method,
        Method::Insecure
    );
    role.shutdown().await;
}

#[tokio::test]
async fn expired_security_files_fail_closed_and_recover_without_changing_admitted_groups() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("password.db");
    let group = dir.path().join("groups");
    let mut cfg = config();
    cfg.https_methods = vec![Method::Password];
    let refresh = Duration::from_millis(1);
    cfg.passwords.push(
        PasswordFile {
            path: path.clone(),
            refresh,
            cache_size: 3,
        }
        .into(),
    );
    cfg.groups = Some(
        GroupFile {
            path: group.clone(),
            refresh,
            case: GroupCase::Lower,
        }
        .into(),
    );
    write(&group, "# users\nStaff: a, b\nstaff:b\nOther:b").unwrap();
    for invalid in [
        format!("b:{PBKDF}\nb:{PBKDF}"),
        "b:999:11:22".into(),
        format!("b:{}", BCRYPT.replace("$10$", "$07$")),
    ] {
        write(&path, invalid).unwrap();
        assert!(PreparedAuthentication::prepare(cfg.clone()).is_err());
    }
    write(&path, format!("b:{PBKDF}")).unwrap();
    let role = PreparedAuthentication::prepare(cfg)
        .unwrap()
        .start(1)
        .unwrap();
    let login = basic(b"b:password");
    let old = role
        .authenticate(&login, origin(true), Statement)
        .await
        .unwrap();
    assert_eq!(old.groups, ["other", "staff"]);
    write(&path, "broken").unwrap();
    tokio::time::sleep(refresh).await;
    assert_eq!(
        role.authenticate(&login, origin(true), Statement).await,
        Err(Error::Unavailable)
    );
    write(&path, format!("b:{PBKDF}")).unwrap();
    write(&group, "broken").unwrap();
    assert_eq!(
        role.authenticate(&login, origin(true), Statement).await,
        Err(Error::Unavailable)
    );
    write(&group, "Staff:a").unwrap();
    assert!(
        role.authenticate(&login, origin(true), Statement)
            .await
            .unwrap()
            .groups
            .is_empty()
    );
    assert_eq!(old.groups, ["other", "staff"]);
    write(&path, "").unwrap();
    tokio::time::sleep(refresh).await;
    assert_eq!(
        role.authenticate(&login, origin(true), Statement).await,
        Err(Error::Unauthorized(
            novarocks_http_access::Challenges::basic()
        ))
    );
    role.shutdown().await;
}

#[tokio::test]
async fn ordered_files_distinguish_rejection_from_a_service_failure() {
    use novarocks_http_security::AuthenticationSource;
    let dir = tempfile::tempdir().unwrap();
    let first = dir.path().join("a");
    let second = dir.path().join("b");
    write(&first, "").unwrap();
    let mut cfg = config();
    cfg.https_methods = vec![Method::Insecure, Method::Password];
    cfg.passwords = [first.clone(), second.clone()]
        .into_iter()
        .map(|path| {
            PasswordFile {
                path,
                refresh: Duration::from_millis(1),
                cache_size: 0,
            }
            .into()
        })
        .collect();
    let (source, _) = PreparedAuthentication::prepare_with_source(cfg.clone()).unwrap_err();
    assert_eq!(source, AuthenticationSource::Password(1));
    write(second, format!("alice:{PBKDF}")).unwrap();
    let role = PreparedAuthentication::prepare(cfg)
        .unwrap()
        .start(1)
        .unwrap();
    let headers = basic(b"alice:password");
    assert_eq!(
        role.authenticate(&headers, origin(true), Statement)
            .await
            .unwrap()
            .method,
        Method::Password
    );
    write(&first, "bad file").unwrap();
    tokio::time::sleep(Duration::from_millis(2)).await;
    assert_eq!(
        role.authenticate(&headers, origin(true), Statement).await,
        Err(Error::Unavailable)
    );
    assert_eq!(
        role.authenticate(&basic(b"alice"), origin(true), Statement)
            .await
            .unwrap()
            .method,
        Method::Insecure
    );
    role.shutdown().await;
}

#[tokio::test]
async fn insecure_mapping_preserves_original_header_and_rejects_unsupported_patterns() {
    let mut cfg = config();
    cfg.insecure_mapping = Mapping::Pattern(r"([a-z]+)@corp\.org".into());
    let role = PreparedAuthentication::prepare(cfg.clone())
        .unwrap()
        .start(0)
        .unwrap();
    let mut headers = basic(b"alice@corp.org");
    let identity = role
        .authenticate(&headers, origin(false), Statement)
        .await
        .unwrap();
    assert_eq!(identity.user, "alice");
    headers.insert("x-trino-user", "alice@corp.org".parse().unwrap());
    assert_eq!(
        role.authenticate(&headers, origin(false), Statement).await,
        Err(Error::PermissionDenied)
    );
    role.shutdown().await;
    for pattern in ["(?=foo)(.*)", "(.*)++", "no-capture", "(?P<name>.+)"] {
        cfg.insecure_mapping = Mapping::Pattern(pattern.into());
        assert!(PreparedAuthentication::prepare(cfg.clone()).is_err());
    }
}

async fn login(mapping: Mapping, principal: &str) -> Option<String> {
    let mut cfg = config();
    cfg.insecure_mapping = mapping;
    let role = PreparedAuthentication::prepare(cfg)
        .unwrap()
        .start(0)
        .unwrap();
    let headers = basic(principal.as_bytes());
    let result = role.authenticate(&headers, origin(false), Statement).await;
    role.shutdown().await;
    result.ok().map(|identity| identity.user)
}

fn mapping_file(dir: &tempfile::TempDir, rules: serde_json::Value) -> Mapping {
    let path = dir.path().join("mapping.json");
    write(&path, serde_json::json!({ "rules": rules }).to_string()).unwrap();
    Mapping::File(path)
}

fn mapping_refusal(mapping: Mapping) -> novarocks_http_security::MappingError {
    use novarocks_http_security::AuthenticationSource;
    let mut cfg = config();
    cfg.insecure_mapping = mapping;
    match PreparedAuthentication::prepare_with_source(cfg) {
        Err((AuthenticationSource::InsecureMapping(error), _)) => error,
        Err((source, _)) => panic!("unexpected source {source:?}"),
        Ok(_) => panic!("the mapping was accepted"),
    }
}

#[tokio::test]
async fn mapping_templates_replace_every_occurrence_like_trino() {
    let dir = tempfile::tempdir().unwrap();
    for (pattern, user, principal, expected) in [
        ("(.*)@corp", None, "alice@corp", Some("alice")),
        ("([^@]+)(?:@corp)?", None, "alice@corp", Some("alice")),
        // `(.*)` also matches the empty text at the end.
        ("(.*)", Some("$1_ops"), "alice", Some("alice_ops_ops")),
        (".*", Some("guest"), "alice", Some("guestguest")),
        ("(.+?).", None, "alice", Some("aie")),
        ("(.+)", Some("$1_ops"), "alice", Some("alice_ops")),
        ("^(.*)$", Some("$1_ops"), "alice", Some("alice_ops")),
        ("([a-z])([a-z]*)", Some("$2$1"), "alice", Some("licea")),
        ("(a)|(.+)", Some("[$1$2]"), "bob", Some("[bob]")),
        ("(.+)", Some(" \t$1 "), "alice", Some("alice")),
        ("(.*?)@.*", None, "@corp", None),
        ("(.*?)@.*", Some("  "), "alice@corp", None),
        ("(.+)@corp", None, "alice", None),
    ] {
        let rules = serde_json::json!([{ "pattern": pattern, "user": user }]);
        assert_eq!(
            login(mapping_file(&dir, rules), principal).await.as_deref(),
            expected,
            "{pattern} {user:?}"
        );
    }
}

/// Copied from `docs/src/main/sphinx/security/user-mapping.json` of Trino 484,
/// commit e2d50bb733e193607c44be84ad80ce2430ba1d01, Apache License 2.0.
const TRINO_MAPPING_EXAMPLE: &str = r#"{
    "rules": [
        {
            "pattern": "test@example\\.com",
            "allow": false
        },
        {
            "pattern": "(.+)@example\\.com"
        },
        {
            "pattern": "(?<user>.+)@(?<region>.+)\\.example\\.com",
            "user": "${user}_${region}"
        },
        {
            "pattern": "(.*)@uppercase.com",
            "case": "upper"
        }
    ]
}
"#;

#[tokio::test]
async fn documented_trino_mapping_example_gives_the_documented_users() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("user-mapping.json");
    write(&path, TRINO_MAPPING_EXAMPLE).unwrap();
    for (principal, expected) in [
        ("alice@example.com", Some("alice")),
        ("bob@uk.example.com", Some("bob_uk")),
        ("Eve@uppercase.com", Some("EVE")),
        ("test@example.com", None),
        ("alice@unknown.com", None),
    ] {
        assert_eq!(
            login(Mapping::File(path.clone()), principal)
                .await
                .as_deref(),
            expected,
            "{principal}"
        );
    }
}

#[tokio::test]
async fn mapping_case_names_ignore_case_and_unknown_names_are_located() {
    let dir = tempfile::tempdir().unwrap();
    for (case, expected) in [
        (serde_json::json!(null), "Alice"),
        (serde_json::json!("Keep"), "Alice"),
        (serde_json::json!("lower"), "alice"),
        (serde_json::json!("LOWER"), "alice"),
        (serde_json::json!(" uPPer "), "ALICE"),
    ] {
        let rules = serde_json::json!([{ "pattern": "(.+)", "case": case }]);
        assert_eq!(
            login(mapping_file(&dir, rules), "Alice").await.as_deref(),
            Some(expected),
            "{case}"
        );
    }
    for case in ["", "title"] {
        let rules = serde_json::json!([{ "pattern": "(.+)" }, { "pattern": "(.+)", "case": case }]);
        let error = mapping_refusal(mapping_file(&dir, rules));
        assert_eq!(error.path.as_deref(), Some("rules[1].case"), "{case:?}");
    }
    let rules = serde_json::json!([{ "pattern": "(.+)", "case": 1 }]);
    let error = mapping_refusal(mapping_file(&dir, rules));
    assert!(error.line.is_some() && error.column.is_some(), "{error}");
}

#[test]
fn refused_mappings_name_the_field_and_the_reason_without_the_expression() {
    let dir = tempfile::tempdir().unwrap();
    for (pattern, user, field, reason) in [
        ("abc)|(?:def", None, "pattern", "near index 3"),
        ("(a$)\\n", None, "pattern", "near index"),
        ("(.*)*", None, "pattern", "empty string"),
        ("([a-z])+", None, "pattern", "repetition"),
        ("private", None, "user", "capturing group"),
        ("(.+)", Some("${missing}"), "user", "Unknown group name"),
        ("(.+)", Some("${1}"), "user", "Unknown group name"),
        ("(.+)", Some("${"), "user", "Incomplete group reference"),
        ("(.+)", Some("$2"), "user", "Unknown group number"),
        ("(.+)", Some("$1\\"), "user", "Incomplete escape"),
    ] {
        let rules = serde_json::json!([{ "pattern": "(x)" }, { "pattern": pattern, "user": user }]);
        let error = mapping_refusal(mapping_file(&dir, rules));
        assert_eq!(
            error.path.as_deref(),
            Some(format!("rules[1].{field}").as_str()),
            "{pattern}: {error}"
        );
        assert!(error.reason.contains(reason), "{pattern}: {error}");
        assert!(!error.to_string().contains(pattern), "{error}");
    }
    let error = mapping_refusal(Mapping::Pattern("private[".into()));
    assert_eq!((error.path.as_deref(), error.line), (None, None));
    assert!(error.reason.contains("near index 7"), "{error}");
    assert!(!error.to_string().contains("private"), "{error}");

    let path = dir.path().join("broken.json");
    write(&path, "{\"rules\": [\n  private]}").unwrap();
    let error = mapping_refusal(Mapping::File(path.clone()));
    assert_eq!((error.path.as_deref(), error.line), (None, Some(2)));
    assert!(!error.to_string().contains("private"), "{error}");
    write(&path, "{\"rules\": []}").unwrap();
    let error = mapping_refusal(Mapping::File(path));
    assert_eq!(error.path.as_deref(), Some("rules"));
}

#[tokio::test]
async fn a_denying_rule_can_repeat_a_group_and_ignores_its_template() {
    let dir = tempfile::tempdir().unwrap();
    let mapping = mapping_file(
        &dir,
        serde_json::json!([
            { "pattern": "(tmp|test)+", "user": "${missing}", "allow": false },
            { "pattern": "(.+)" },
        ]),
    );
    assert_eq!(login(mapping.clone(), "tmptest").await, None);
    assert_eq!(login(mapping, "alice").await.as_deref(), Some("alice"));
}

fn jwt_config(path: &std::path::Path) -> (JwtConfig, HeaderMap) {
    use base64::engine::general_purpose::URL_SAFE_NO_PAD as url;
    use ring::hmac;
    let bytes = [31; 32];
    write(path, STANDARD.encode(bytes)).unwrap();
    let data = format!(
        "{}.{}",
        url.encode(br#"{"alg":"HS256"}"#),
        url.encode(br#"{"sub":"alice@corp"}"#)
    );
    let signature = hmac::sign(&hmac::Key::new(hmac::HMAC_SHA256, &bytes), data.as_bytes());
    let mut bearer = HeaderMap::new();
    bearer.insert(
        "authorization",
        format!("Bearer {data}.{}", url.encode(signature))
            .parse()
            .unwrap(),
    );
    (
        JwtConfig {
            key: JwtKeySource::Static(path.into()),
            mapping: Mapping::Pattern("(.*)@corp".into()),
            required_issuer: None,
            required_audience: None,
            principal_field: "sub".into(),
        },
        bearer,
    )
}

#[tokio::test]
async fn ui_only_jwt_ignores_sql_names_and_does_not_extend_sql_methods() {
    use novarocks_http_access::Challenges;
    let dir = tempfile::tempdir().unwrap();
    let (jwt, mut bearer) = jwt_config(&dir.path().join("key"));
    let path = dir.path().join("passwords");
    write(&path, format!("bob:{PBKDF}\n")).unwrap();
    let mut cfg = config();
    cfg.https_methods = vec![Method::Password];
    cfg.management_user = Some("monitor".into());
    cfg.management_https = true;
    cfg.jwt = Some(jwt);
    cfg.passwords.push(
        PasswordFile {
            path,
            refresh: Duration::from_secs(30),
            cache_size: 1,
        }
        .into(),
    );
    let role = PreparedAuthentication::prepare(cfg)
        .unwrap()
        .start(1)
        .unwrap();
    let password = basic(b"bob:password");
    assert_eq!(
        role.authenticate(&password, origin(true), Statement)
            .await
            .unwrap()
            .user,
        "bob"
    );
    assert!(role.jwt_viewer(&password).await.unwrap().is_none());
    assert_eq!(
        role.authenticate(&bearer, origin(true), Statement).await,
        Err(Error::Unauthorized(Challenges::basic()))
    );
    bearer.insert("x-trino-user", "bob".parse().unwrap());
    bearer.insert("x-trino-original-user", "bob".parse().unwrap());
    bearer.insert("cookie", "Trino-UI-Token=ignored".parse().unwrap());
    let token = bearer["authorization"]
        .to_str()
        .unwrap()
        .strip_prefix("Bearer ")
        .unwrap();
    let value = format!("bEaReR   {token} ").parse().unwrap();
    bearer.insert("authorization", value);
    let viewer = role.jwt_viewer(&bearer).await.unwrap().unwrap();
    assert_eq!(viewer.principal, "alice@corp");
    assert_eq!(viewer.user, "alice");
    let duplicate = bearer["authorization"].clone();
    bearer.append("authorization", duplicate);
    assert!(role.jwt_viewer(&bearer).await.unwrap().is_none());
    bearer.remove("authorization");
    assert!(role.jwt_viewer(&bearer).await.unwrap().is_none());
    role.shutdown().await;
}

#[tokio::test]
async fn jwt_viewer_distinguishes_rejection_from_unavailable_file_work() {
    let dir = tempfile::tempdir().unwrap();
    let (mut jwt, bearer) = jwt_config(&dir.path().join("key"));
    jwt.mapping = Mapping::Pattern("(.*)@other".into());
    let mut cfg = config();
    cfg.jwt = Some(jwt.clone());
    let role = PreparedAuthentication::prepare(cfg.clone())
        .unwrap()
        .start(0)
        .unwrap();
    assert!(role.jwt_viewer(&bearer).await.unwrap().is_none());
    role.shutdown().await;

    jwt.key = JwtKeySource::Template(dir.path().join("${KID}.key"));
    jwt.mapping = Mapping::Identity;
    cfg.jwt = Some(jwt);
    let role = PreparedAuthentication::prepare(cfg)
        .unwrap()
        .start(0)
        .unwrap();
    assert!(role.jwt_viewer(&bearer).await.unwrap().is_none());
    role.files().shutdown().await;
    assert!(matches!(
        role.jwt_viewer(&bearer).await,
        Err(Error::Unavailable)
    ));
    role.shutdown().await;
}

#[tokio::test]
async fn jwt_is_independently_mapped_and_never_rewrites_the_password_echo() {
    let dir = tempfile::tempdir().unwrap();
    let (jwt, mut bearer) = jwt_config(&dir.path().join("key"));
    let mut cfg = config();
    cfg.jwt = Some(jwt);
    cfg.https_methods = vec![Method::Jwt, Method::Insecure];
    cfg.password_mapping = Mapping::Pattern("(.*)@other".into());
    let role = PreparedAuthentication::prepare(cfg.clone())
        .unwrap()
        .start(0)
        .unwrap();
    let id = role
        .authenticate(&bearer, origin(true), Statement)
        .await
        .unwrap();
    assert_eq!(id.mapped_user, "alice");
    assert_eq!(id.original_user, "alice");
    assert_eq!(
        (id.principal.as_str(), id.user.as_str(), id.method),
        ("alice@corp", "alice", Method::Jwt)
    );
    bearer.insert("x-trino-user", "alice@corp".parse().unwrap());
    assert_eq!(
        role.authenticate(&bearer, origin(true), Statement).await,
        Err(Error::PermissionDenied)
    );
    bearer.insert("x-trino-user", "alice".parse().unwrap());
    assert_eq!(
        role.authenticate(&bearer, origin(true), Statement)
            .await
            .unwrap()
            .method,
        Method::Jwt
    );
    assert_eq!(
        role.authenticate(&bearer, origin(false), Statement)
            .await
            .unwrap()
            .method,
        Method::Insecure
    );
    role.shutdown().await;
    cfg.https_methods.reverse();
    let role = PreparedAuthentication::prepare(cfg)
        .unwrap()
        .start(0)
        .unwrap();
    assert_eq!(
        role.authenticate(&bearer, origin(true), Statement)
            .await
            .unwrap()
            .method,
        Method::Insecure
    );
    role.shutdown().await;
}

fn directory(address: std::net::SocketAddr) -> LdapConfig {
    LdapConfig {
        connection: LdapConnection {
            url: format!("ldap://{address}"),
            force_tls: false,
            tls: None,
            ignore_referrals: true,
            connect_timeout: Duration::from_secs(2),
            read_timeout: Duration::from_secs(2),
        },
        bind: LdapBind::Direct {
            patterns: vec!["uid=${USER}".into()],
            group: None,
        },
        cache_ttl: Duration::from_secs(60),
    }
}

#[tokio::test]
async fn directory_searches_dereference_aliases_and_announce_ignored_referrals() {
    for ignore_referrals in [true, false] {
        let server = LdapServer::start(|request| match request {
            Request::Bind { .. } => (0, vec![]),
            Request::Search { .. } => (0, vec![("uid=alice,dc=test", "unused", vec![])]),
        })
        .await;
        let mut connection = server.connection();
        connection.ignore_referrals = ignore_referrals;
        let mut cfg = config();
        cfg.https_methods = vec![Method::Password];
        cfg.passwords = vec![PasswordConfig::Ldap(Box::new(LdapConfig {
            connection,
            bind: LdapBind::Service {
                dn: "uid=service".into(),
                password: SecretValue::new("secret"),
                search: LdapSearch {
                    base: "dc=test".into(),
                    filter: "(uid=${USER})".into(),
                },
            },
            cache_ttl: Duration::ZERO,
        }))];
        let role = PreparedAuthentication::prepare(cfg)
            .unwrap()
            .start(0)
            .unwrap();
        let identity = role
            .authenticate(&basic(b"alice:pw"), origin(true), Statement)
            .await;
        assert_eq!(identity.unwrap().user, "alice");
        let requests = server.take();
        let bind = |dn: &str| Request::Bind { dn: dn.into() };
        assert_eq!(requests.len(), 3);
        assert_eq!(requests[0], bind("uid=service"));
        assert_eq!(requests[2], bind("uid=alice,dc=test"));
        let Request::Search {
            base,
            aliases,
            attributes,
            manage_dsa_it,
            ..
        } = &requests[1]
        else {
            panic!("expected a search");
        };
        assert_eq!((base.as_str(), *aliases), ("dc=test", 3));
        assert_eq!(attributes, &["1.1"]);
        assert_eq!(*manage_dsa_it, ignore_referrals);
        role.shutdown().await;
    }
}

fn directory_groups(server: &LdapServer) -> GroupConfig {
    GroupConfig::Ldap(Box::new(LdapGroups {
        connection: server.connection(),
        admin_user: "cn=admin".into(),
        admin_password: SecretValue::new("secret"),
        user_base: "ou=people".into(),
        user_filter: "(uid={0})".into(),
        name_attribute: "cn".into(),
        lookup: GroupLookup::MemberOf {
            attribute: "memberOf".into(),
        },
        case: GroupCase::Keep,
    }))
}

async fn staff_directory() -> LdapServer {
    LdapServer::start(|request| match request {
        Request::Bind { .. } => (0, vec![]),
        Request::Search { .. } => (
            0,
            vec![("uid=any,ou=people", "memberOf", vec!["cn=staff,ou=groups"])],
        ),
    })
    .await
}

#[tokio::test]
async fn directory_groups_are_requested_once_for_the_effective_and_original_users() {
    let server = staff_directory().await;
    let mut cfg = config();
    cfg.groups = Some(directory_groups(&server));
    let role = PreparedAuthentication::prepare(cfg)
        .unwrap()
        .with_access_control(std::sync::Arc::new(
            novarocks_access_control_testkit::TestPolicy::default(),
        ))
        .start(0)
        .unwrap();
    for (original, user, searched) in [
        (None, "alice", vec!["alice"]),
        (Some("carol"), "carol", vec!["carol"]),
        (Some("bob"), "carol", vec!["carol", "bob"]),
    ] {
        let mut headers = basic(b"alice:");
        if let Some(original) = original {
            headers.insert("x-trino-original-user", original.parse().unwrap());
        }
        headers.insert("x-trino-user", user.parse().unwrap());
        let identity = role
            .authenticate(&headers, origin(false), Statement)
            .await
            .unwrap();
        assert_eq!(identity.groups, ["staff"]);
        assert_eq!(identity.original_groups.as_ref(), ["staff"]);
        let filters: Vec<_> = server
            .take()
            .into_iter()
            .filter_map(|request| match request {
                Request::Search { filter, .. } => Some(filter),
                Request::Bind { .. } => None,
            })
            .collect();
        assert_eq!(filters.len(), searched.len());
        for (filter, name) in filters.iter().zip(searched) {
            assert!(filter.windows(name.len()).any(|w| w == name.as_bytes()));
        }
    }
    role.shutdown().await;
}

#[tokio::test]
async fn refused_lookup_credentials_precede_an_impersonation_denial() {
    use novarocks_access_control::AccessError;
    let server = LdapServer::start(|_| (49, vec![])).await;
    let mut cfg = config();
    cfg.groups = Some(directory_groups(&server));
    let policy = std::sync::Arc::new(novarocks_access_control_testkit::TestPolicy::default());
    policy.decide(|_, _| Err(AccessError::Denied("denied".into())));
    let prepared = PreparedAuthentication::prepare(cfg).unwrap();
    let role = prepared
        .clone()
        .with_access_control(policy.clone())
        .start(0)
        .unwrap();
    let mut headers = basic(b"alice:");
    headers.insert("x-trino-user", "bob".parse().unwrap());
    assert_eq!(
        role.authenticate(&headers, origin(false), Statement).await,
        Err(Error::ServiceCredentialRejected)
    );
    assert!(policy.calls().is_empty());
    use novarocks_access_control::UserGroups;
    assert_eq!(
        prepared.subject("alice").await,
        Err(AccessError::Denied("Invalid credentials".into()))
    );
    role.shutdown().await;
}

// The test thread never enters the runtime that serves the role and its directory.
#[test]
fn directory_groups_follow_the_role_and_need_no_caller_runtime() {
    use futures::executor::block_on;
    use novarocks_access_control::{AccessError, UserGroups};
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .unwrap();
    let server = runtime.block_on(staff_directory());
    let mut cfg = config();
    cfg.groups = Some(directory_groups(&server));
    let prepared = PreparedAuthentication::prepare(cfg).unwrap();
    let unavailable = || {
        let result = block_on(prepared.subject("alice"));
        assert!(matches!(result, Err(AccessError::SourceUnavailable(_))));
    };
    unavailable();
    let role = runtime.block_on(async { prepared.start(0) }).unwrap();
    let subject = block_on(prepared.subject("alice")).unwrap();
    assert_eq!(subject.groups(), ["staff"]);
    runtime.block_on(role.shutdown());
    unavailable();
}

// A single short-form BindResponse with the same message ID as the request.
async fn bind_once(listener: &tokio::net::TcpListener, code: u8) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let (mut socket, _) = listener.accept().await.unwrap();
    let mut header = [0; 2];
    socket.read_exact(&mut header).await.unwrap();
    assert_eq!(header[0], 0x30);
    let mut data = vec![0; header[1] as usize];
    socket.read_exact(&mut data).await.unwrap();
    assert_eq!(&data[..2], &[2, 1]);
    assert_eq!(data[3], 0x60);
    socket
        .write_all(&[0x30, 12, 2, 1, data[2], 0x61, 7, 10, 1, code, 4, 0, 4, 0])
        .await
        .unwrap();
    let _ = socket.read(&mut header).await;
}

#[tokio::test]
async fn only_explicit_service_account_rejection_advances_to_the_password_file() {
    use novarocks_http_access::Challenges;
    let dir = tempfile::tempdir().unwrap();
    let (jwt, bearer) = jwt_config(&dir.path().join("key"));
    let path = dir.path().join("passwords");
    write(&path, format!("alice:{PBKDF}\n")).unwrap();
    for (methods, all, attempted) in [
        (
            vec![Method::Jwt, Method::Password],
            Challenges::for_methods(&[Method::Jwt, Method::Password], None),
            Challenges::for_methods(&[Method::Jwt, Method::Password], None),
        ),
        (
            vec![Method::Password, Method::Jwt],
            Challenges::for_methods(&[Method::Password, Method::Jwt], None),
            Challenges::basic(),
        ),
    ] {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut ldap = directory(listener.local_addr().unwrap());
        ldap.bind = LdapBind::Service {
            dn: "uid=service".into(),
            password: novarocks_secret::SecretValue::new("wrong"),
            search: LdapSearch {
                base: "dc=test".into(),
                filter: "(uid=${USER})".into(),
            },
        };
        let mut cfg = config();
        cfg.jwt = Some(jwt.clone());
        cfg.https_methods = methods;
        cfg.passwords = vec![
            PasswordConfig::Ldap(Box::new(ldap)),
            PasswordFile {
                path: path.clone(),
                refresh: Duration::from_secs(30),
                cache_size: 1,
            }
            .into(),
        ];
        let prepared = PreparedAuthentication::prepare(cfg).unwrap();
        assert!(prepared.start(0).is_err());
        let role = prepared.start(1).unwrap();
        for headers in [HeaderMap::new(), basic(b"unknown")] {
            assert_eq!(
                role.authenticate(&headers, origin(true), Statement).await,
                Err(Error::Unauthorized(all.clone()))
            );
        }
        assert_eq!(
            role.authenticate(&bearer, origin(true), Statement)
                .await
                .unwrap()
                .method,
            Method::Jwt
        );
        let login = basic(b"alice:password");
        let ((), id) = tokio::join!(
            bind_once(&listener, 49),
            role.authenticate(&login, origin(true), Statement)
        );
        assert_eq!(id.unwrap().method, Method::Password);
        // The direct entry shares the sources but reports no SQL challenge.
        let secret = SecretValue::new("password");
        let ((), user) = tokio::join!(
            bind_once(&listener, 49),
            role.password_user("alice", &secret)
        );
        assert_eq!(user, Ok(Some("alice".into())));
        drop(listener);
        assert_eq!(
            role.authenticate(&login, origin(true), Statement).await,
            Err(Error::Unauthorized(attempted))
        );
        assert_eq!(
            role.password_user("alice", &secret).await,
            Err(PasswordFailure::Directory)
        );
        role.stop();
        assert_eq!(
            role.authenticate(&login, origin(true), Statement).await,
            Err(Error::Unavailable)
        );
        assert_eq!(
            role.password_user("alice", &secret).await,
            Err(PasswordFailure::Unavailable)
        );
        role.shutdown().await;
    }
}

#[tokio::test]
async fn password_sources_supplied_for_another_entry_leave_sql_methods_unchanged() {
    use novarocks_http_access::Challenges;
    let dir = tempfile::tempdir().unwrap();
    let (jwt, bearer) = jwt_config(&dir.path().join("key"));
    let path = dir.path().join("passwords");
    write(&path, format!("alice@corp:{PBKDF}\n")).unwrap();
    let mut cfg = config();
    cfg.https_methods = vec![Method::Jwt];
    cfg.allow_insecure_http = false;
    cfg.jwt = Some(jwt);
    cfg.insecure_mapping = Mapping::Pattern("(.*)@asserted".into());
    cfg.password_mapping = Mapping::Pattern("(.*)@corp".into());
    cfg.passwords = vec![
        PasswordFile {
            path,
            refresh: Duration::from_secs(30),
            cache_size: 1,
        }
        .into(),
    ];
    let role = PreparedAuthentication::prepare(cfg.clone())
        .unwrap()
        .start(1)
        .unwrap();
    let verify = async |user: &str, password: &str| {
        role.password_user(user, &SecretValue::new(password)).await
    };
    assert_eq!(
        verify("alice@corp", "password").await,
        Ok(Some("alice".into()))
    );
    assert_eq!(verify("alice@corp", "wrong").await, Ok(None));
    assert_eq!(verify("alice", "password").await, Ok(None));
    assert_eq!(
        role.map_insecure_user("bob@asserted").as_deref(),
        Some("bob")
    );
    assert_eq!(role.map_insecure_user("bob@corp"), None);
    assert!(!role.allows_insecure_http());
    assert_eq!(
        role.authenticate(&basic(b"alice@corp:password"), origin(true), Statement)
            .await,
        Err(Error::Unauthorized(Challenges::for_methods(
            &[novarocks_http_access::Method::Jwt],
            None
        )))
    );
    assert_eq!(
        role.authenticate(&bearer, origin(true), Statement)
            .await
            .unwrap()
            .method,
        Method::Jwt
    );
    role.shutdown().await;

    cfg.https_methods = vec![Method::Jwt, Method::Password];
    cfg.passwords.clear();
    assert!(PreparedAuthentication::prepare(cfg).is_err());
}

#[tokio::test]
async fn shared_and_cached_directory_logins_authorize_each_header_pair_independently() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut cfg = config();
    cfg.https_methods = vec![Method::Password];
    cfg.passwords = vec![PasswordConfig::Ldap(Box::new(directory(
        listener.local_addr().unwrap(),
    )))];
    let role = PreparedAuthentication::prepare(cfg)
        .unwrap()
        .start(0)
        .unwrap();
    let login = basic(b"alice:password");
    let mut other = login.clone();
    other.insert("x-trino-user", "bob".parse().unwrap());
    let ((), ok, bad) = tokio::join!(
        bind_once(&listener, 0),
        role.authenticate(&login, origin(true), Statement),
        role.authenticate(&other, origin(true), Statement)
    );
    assert_eq!(ok.unwrap().user, "alice");
    assert_eq!(bad, Err(Error::PermissionDenied));
    drop(listener);
    assert_eq!(
        role.authenticate(&other, origin(true), Statement).await,
        Err(Error::PermissionDenied)
    );
    assert_eq!(
        role.authenticate(&login, origin(true), Statement)
            .await
            .unwrap()
            .user,
        "alice"
    );
    role.shutdown().await;
}

#[tokio::test]
async fn each_username_and_impersonation_check_uses_its_original_subject() {
    use novarocks_access_control::{AccessError, SystemAction};
    use novarocks_access_control_testkit::{Call, TestPolicy};
    let dir = tempfile::tempdir().unwrap();
    let groups = dir.path().join("groups");
    write(&groups, "Staff:alice\nSales:bob\nAudit:carol").unwrap();
    let mut cfg = config();
    cfg.groups = Some(
        GroupFile {
            path: groups,
            refresh: Duration::from_secs(30),
            case: GroupCase::Lower,
        }
        .into(),
    );
    let policy = std::sync::Arc::new(TestPolicy::default());
    let role = PreparedAuthentication::prepare(cfg)
        .unwrap()
        .with_access_control(policy.clone())
        .start(1)
        .unwrap();
    let mut headers = basic(b"alice:");
    headers.insert("x-trino-original-user", "bob".parse().unwrap());
    headers.insert("x-trino-user", "carol".parse().unwrap());
    let identity = role
        .authenticate(&headers, origin(false), Statement)
        .await
        .unwrap();
    assert_eq!(identity.user, "carol");
    assert_eq!(identity.original_user, "bob");
    assert_eq!(identity.original_groups.as_ref(), ["sales"]);
    assert_eq!(identity.groups, ["audit"]);
    let set = |name: &str| SystemAction::SetUser {
        principal: "alice".into(),
        user: name.into(),
    };
    let calls = policy.calls();
    let expected = [
        // The mapped user's own groups never matter, so they are not looked up.
        ("alice", &[][..], set("bob")),
        ("alice", &[], SystemAction::Impersonate("bob".into())),
        ("bob", &["sales"], set("carol")),
        ("bob", &["sales"], SystemAction::Impersonate("carol".into())),
    ];
    assert_eq!(calls.len(), expected.len());
    for (index, (actor, groups, action)) in expected.into_iter().enumerate() {
        let (subject, call) = &calls[index];
        assert_eq!(subject.user().as_ref(), actor);
        assert_eq!(subject.groups(), groups);
        assert_eq!(call, &Call::System(action));
        let forbidden = call.clone();
        policy.decide(move |_, call| {
            if call == &forbidden {
                Err(AccessError::Denied("denied".into()))
            } else {
                Ok(())
            }
        });
        let before = policy.calls().len();
        assert_eq!(
            role.authenticate(&headers, origin(false), Statement).await,
            Err(Error::PermissionDenied)
        );
        assert_eq!(policy.calls().len() - before, index + 1);
    }
    policy.decide(|_, _| Err(AccessError::SourceUnavailable("offline".into())));
    assert_eq!(
        role.authenticate(&headers, origin(false), Statement).await,
        Err(Error::Unavailable)
    );
    role.shutdown().await;
}

#[tokio::test]
async fn submitted_original_groups_survive_a_refresh_between_requests() {
    let dir = tempfile::tempdir().unwrap();
    let groups = dir.path().join("groups");
    write(&groups, "staff:proxy\neast:alice\nreports:reporter").unwrap();
    let mut cfg = config();
    cfg.groups = Some(
        GroupFile {
            path: groups.clone(),
            refresh: Duration::from_millis(1),
            case: GroupCase::Keep,
        }
        .into(),
    );
    let role = PreparedAuthentication::prepare(cfg)
        .unwrap()
        .with_access_control(std::sync::Arc::new(
            novarocks_access_control_testkit::TestPolicy::default(),
        ))
        .start(1)
        .unwrap();
    let mut headers = basic(b"proxy:");
    headers.insert("x-trino-original-user", " alice ".parse().unwrap());
    headers.insert("x-trino-user", " reporter ".parse().unwrap());
    let submitted = role
        .authenticate(&headers, origin(false), Statement)
        .await
        .unwrap();
    assert_eq!(submitted.original_user, "alice");
    assert_eq!(submitted.user, "reporter");
    assert_eq!(submitted.groups, ["reports"]);

    write(&groups, "staff:proxy\nwest:alice\nreports:reporter").unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let next = role
                .authenticate(&headers, origin(false), Statement)
                .await
                .unwrap();
            if next.original_groups.as_ref() == ["west"] {
                assert_eq!(next.groups, ["reports"]);
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert_eq!(submitted.original_groups.as_ref(), ["east"]);

    for original in [Some("  "), None] {
        if let Some(value) = original {
            headers.insert("x-trino-original-user", value.parse().unwrap());
        } else {
            headers.remove("x-trino-original-user");
        }
        let next = role
            .authenticate(&headers, origin(false), Statement)
            .await
            .unwrap();
        assert_eq!(next.original_user, "reporter");
        assert_eq!(next.original_groups.as_ref(), ["reports"]);
    }
    role.shutdown().await;
}

#[tokio::test]
async fn management_reads_and_writes_share_one_identity_and_check_their_own_permission() {
    use novarocks_access_control::{AccessError, SystemAction};
    use novarocks_access_control_testkit::{Call, TestPolicy};
    use novarocks_http_access::IdentityUse::ManagementWrite;
    use std::sync::Arc;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("password.db");
    write(&path, format!("bob:{PBKDF}\n")).unwrap();
    let start = |fixed: Option<&str>, allow_http: bool, policy: &Arc<TestPolicy>| {
        let mut cfg = config();
        cfg.management_user = fixed.map(Into::into);
        cfg.allow_insecure_http = allow_http;
        cfg.https_methods = vec![Method::Password, Method::Insecure];
        cfg.passwords.push(
            PasswordFile {
                path: path.clone(),
                refresh: Duration::from_secs(30),
                cache_size: 2,
            }
            .into(),
        );
        PreparedAuthentication::prepare(cfg)
            .unwrap()
            .with_access_control(policy.clone())
            .start(1)
            .unwrap()
    };
    let requested = |user: &str| {
        let mut headers = HeaderMap::new();
        headers.insert("x-trino-user", user.parse().unwrap());
        headers
    };
    let monitor = Some("monitor");
    for (fixed, allow_http, secure, headers, expected) in [
        (
            monitor,
            true,
            false,
            HeaderMap::new(),
            Ok(("monitor", Method::FixedManagement)),
        ),
        (
            monitor,
            true,
            false,
            requested("ops"),
            Ok(("ops", Method::FixedManagement)),
        ),
        (
            monitor,
            false,
            false,
            HeaderMap::new(),
            Ok(("monitor", Method::FixedManagement)),
        ),
        (
            monitor,
            true,
            true,
            basic(b"bob:password"),
            Ok(("bob", Method::Password)),
        ),
        (
            None,
            true,
            false,
            requested("ops"),
            Ok(("ops", Method::Insecure)),
        ),
        (
            None,
            true,
            true,
            basic(b"bob:password"),
            Ok(("bob", Method::Password)),
        ),
        (None, false, false, requested("ops"), Err(Error::Disabled)),
    ] {
        let policy = Arc::new(TestPolicy::default());
        let role = start(fixed, allow_http, &policy);
        let read = role
            .authenticate(&headers, origin(secure), ManagementRead)
            .await;
        let reads = policy.calls();
        let written = role
            .authenticate(&headers, origin(secure), ManagementWrite)
            .await;
        assert_eq!(read, written);
        assert_eq!(
            written.as_ref().map(|id| (id.user.as_str(), id.method)),
            expected.as_ref().copied()
        );
        let mut calls = policy.calls().split_off(reads.len());
        if written.is_ok() {
            let last = calls.last_mut().unwrap();
            assert_eq!(last.1, Call::System(SystemAction::WriteSystemInformation));
            last.1 = Call::System(SystemAction::ReadSystemInformation);
        }
        assert_eq!(calls, reads);

        // Every check up to the final permission applies to both uses alike.
        if fixed.is_some() && written.is_ok_and(|id| id.user == "ops") {
            policy.decide(|_, call| match call {
                Call::System(SystemAction::Impersonate(_)) => {
                    Err(AccessError::Denied("impersonation".into()))
                }
                _ => Ok(()),
            });
            for purpose in [ManagementRead, ManagementWrite] {
                assert_eq!(
                    role.authenticate(&headers, origin(secure), purpose).await,
                    Err(Error::PermissionDenied)
                );
            }
        }
        role.shutdown().await;
    }

    let policy = Arc::new(TestPolicy::default());
    let role = start(None, true, &policy);
    let credentials = basic(b"bob:password");
    for (denied, granted, refused) in [
        (
            SystemAction::ReadSystemInformation,
            ManagementWrite,
            ManagementRead,
        ),
        (
            SystemAction::WriteSystemInformation,
            ManagementRead,
            ManagementWrite,
        ),
    ] {
        policy.decide(move |_, call| {
            if call == &Call::System(denied.clone()) {
                Err(AccessError::Denied("management".into()))
            } else {
                Ok(())
            }
        });
        assert!(
            role.authenticate(&credentials, origin(true), granted)
                .await
                .is_ok()
        );
        assert_eq!(
            role.authenticate(&credentials, origin(true), refused).await,
            Err(Error::PermissionDenied)
        );
    }
    policy.decide(|_, _| Err(AccessError::SourceUnavailable("offline".into())));
    for purpose in [ManagementRead, ManagementWrite] {
        assert_eq!(
            role.authenticate(&credentials, origin(true), purpose).await,
            Err(Error::Unavailable)
        );
    }
    role.shutdown().await;
}

#[tokio::test]
async fn owner_groups_are_available_only_while_the_role_runs() {
    use novarocks_access_control::{AccessError, UserGroups};
    let source = PreparedAuthentication::prepare(config()).unwrap();
    assert!(matches!(
        source.subject("Owner").await,
        Err(AccessError::SourceUnavailable(_))
    ));
    let role = source.clone().start(0).unwrap();
    let owner = source.subject("Owner").await.unwrap();
    assert_eq!(owner.user().as_ref(), "Owner");
    assert!(owner.groups().is_empty());
    role.shutdown().await;
    assert!(matches!(
        source.subject("Owner").await,
        Err(AccessError::SourceUnavailable(_))
    ));
}

#[tokio::test]
async fn owner_refresh_uses_the_login_snapshot_from_a_regular_thread() {
    use novarocks_access_control::{AccessError, UserGroups};
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("groups");
    let refresh = Duration::from_millis(100);
    let mut cfg = config();
    cfg.groups = Some(
        GroupFile {
            path: path.clone(),
            refresh,
            case: GroupCase::Lower,
        }
        .into(),
    );
    write(&path, "Staff:Owner").unwrap();
    let source = PreparedAuthentication::prepare(cfg).unwrap();
    let role = source.start(0).unwrap();
    let headers = basic(b"Owner:");
    let identity = role
        .authenticate(&headers, origin(false), Statement)
        .await
        .unwrap();
    assert_eq!(identity.groups, ["staff"]);
    assert_eq!(
        source.subject("Owner").await.unwrap().groups(),
        identity.groups
    );
    write(&path, "Loaders:Owner").unwrap();
    tokio::time::sleep(refresh).await;
    let owner = std::thread::scope(|threads| {
        threads
            .spawn(|| {
                assert!(tokio::runtime::Handle::try_current().is_err());
                futures::executor::block_on(source.subject("Owner"))
            })
            .join()
            .unwrap()
            .unwrap()
    });
    assert_eq!(owner.groups(), ["loaders"]);
    assert_eq!(identity.groups, ["staff"]);
    let (login, other) = tokio::join!(
        role.authenticate(&headers, origin(false), Statement),
        source.subject("Owner")
    );
    assert_eq!(login.unwrap().groups, owner.groups());
    assert_eq!(other.unwrap(), owner);
    std::fs::remove_file(&path).unwrap();
    tokio::time::sleep(refresh).await;
    let (login, other) = tokio::join!(
        role.authenticate(&headers, origin(false), Statement),
        source.subject("Owner")
    );
    assert_eq!(login, Err(Error::Unavailable));
    assert!(matches!(other, Err(AccessError::SourceUnavailable(_))));
    write(&path, "Recovered:Owner").unwrap();
    assert_eq!(
        source.subject("Owner").await.unwrap().groups(),
        ["recovered"]
    );
    role.shutdown().await;
    assert!(matches!(
        source.subject("Owner").await,
        Err(AccessError::SourceUnavailable(_))
    ));
}

#[test]
fn concurrent_login_and_owner_lookup_share_one_expired_group_read() {
    use novarocks_access_control::UserGroups;
    // Queue a file change between the two calls on the only file worker.
    // A second read would see "later" even though both waiters started together.
    let runtime = tokio::runtime::Builder::new_current_thread()
        .max_blocking_threads(1)
        .build()
        .unwrap();
    runtime.block_on(async {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("groups");
        let mut cfg = config();
        cfg.groups = Some(
            GroupFile {
                path: path.clone(),
                refresh: Duration::ZERO,
                case: GroupCase::Lower,
            }
            .into(),
        );
        write(&path, "initial:etl").unwrap();
        let source = PreparedAuthentication::prepare(cfg).unwrap();
        let role = source.start(0).unwrap();
        let files = role.files();
        let (release, wait) = std::sync::mpsc::channel();
        let mut blocked = Box::pin(files.run(move || wait.recv().unwrap()));
        assert!(futures::poll!(&mut blocked).is_pending());
        write(&path, "now:etl").unwrap();
        let headers = basic(b"etl:");
        let mut login = Box::pin(role.authenticate(&headers, origin(false), Statement));
        assert!(futures::poll!(&mut login).is_pending());
        let mut change = Box::pin(files.run(move || write(path, "later:etl").unwrap()));
        assert!(futures::poll!(&mut change).is_pending());
        let mut lookup = Box::pin(source.subject("etl"));
        assert!(futures::poll!(&mut lookup).is_pending());
        release.send(()).unwrap();
        blocked.await.unwrap();
        change.await.unwrap();
        assert_eq!(login.await.unwrap().groups, ["now"]);
        assert_eq!(lookup.await.unwrap().groups(), ["now"]);
        assert_eq!(source.subject("etl").await.unwrap().groups(), ["later"]);
        role.shutdown().await;
    });
}

#[tokio::test]
async fn oauth2_authenticates_at_the_secure_role_and_maps_the_selected_claim() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = url::Url::parse(&format!("http://{}/", listener.local_addr().unwrap())).unwrap();
    let mut cfg = config();
    cfg.https_methods = vec![Method::OAuth2];
    cfg.allow_insecure_http = false;
    cfg.oauth2 = Some(oauth2_settings(&url));
    let prepared = PreparedAuthentication::prepare(cfg).unwrap();
    assert!(prepared.start(0).is_err());
    prepared.initialize("test-version").await.unwrap();
    let role = prepared.start(0).unwrap();
    use axum::{Extension, Router, body::Body, routing::get};
    use novarocks_http_access::{
        AccessLevel, ConnectionFacts, ForwardedPolicy, HttpAccess, HttpRole,
    };
    use tower::ServiceExt;
    let access = HttpAccess::primary(HttpRole::Coordinator, ForwardedPolicy::Accept);
    let router = access
        .route(
            Router::new(),
            "/sql",
            AccessLevel::Statement,
            get(|| async { "unexpected" }),
        )
        .merge(role.oauth2_routes(access, None));
    let auth: std::sync::Arc<dyn Authenticator> = role.clone();
    let app = access.finish(router).layer(Extension(auth));
    let request = |uri: &str| {
        http::Request::get(uri)
            .header("host", "sql.example:8443")
            .extension(ConnectionFacts {
                tls: true,
                peer: "127.0.0.1:1234".parse().unwrap(),
            })
    };
    let conflict = app
        .clone()
        .oneshot(
            request("/sql")
                .header("x-forwarded-proto", "http")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(conflict.status(), 400);
    assert!(
        !conflict
            .headers()
            .contains_key(http::header::WWW_AUTHENTICATE)
    );
    let mut previous = None;
    for _ in 0..2 {
        let denial = app
            .clone()
            .oneshot(request("/sql").body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(denial.status(), 401);
        let challenge = &denial.headers()[http::header::WWW_AUTHENTICATE];
        assert!(challenge.is_sensitive() && previous.as_ref() != Some(challenge));
        previous = Some(challenge.clone());
        let fields = challenge.to_str().unwrap().split('"').collect::<Vec<_>>();
        let initiate = fields[1].strip_prefix("https://sql.example:8443").unwrap();
        assert!(fields[3].starts_with("https://sql.example:8443/oauth2/token/"));
        assert!(fields[5] == url.join("token").unwrap().as_str() && fields[7] == "openid");
        let answer = app
            .clone()
            .oneshot(request(initiate).body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(answer.status(), 303);
        assert!(
            answer.headers()[http::header::SET_COOKIE]
                .to_str()
                .unwrap()
                .contains("Path=/oauth2/callback;")
        );
    }
    let timer = role.login_timer().unwrap();
    let mut headers = HeaderMap::new();
    headers.insert("authorization", "Bearer opaque".parse().unwrap());
    assert_eq!(
        role.authenticate(&headers, origin(false), Statement).await,
        Err(Error::Disabled)
    );
    let endpoint = async {
        let (mut socket, _) = listener.accept().await.unwrap();
        let mut request = Vec::new();
        while !request.ends_with(b"\r\n\r\n") {
            request.push(socket.read_u8().await.unwrap());
        }
        assert!(request.starts_with(b"GET /info "));
        let body = r#"{"sub":"service","email":"etl@example.com"}"#;
        socket.write_all(format!("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",body.len()).as_bytes()).await.unwrap();
    };
    let (result, ()) = tokio::join!(
        role.authenticate(&headers, origin(true), Statement),
        endpoint
    );
    let id = result.unwrap();
    assert_eq!(id.method, Method::OAuth2);
    assert_eq!(id.principal, "etl@example.com");
    assert_eq!(id.mapped_user, "etl");
    assert_eq!(id.user, "etl");
    tokio::join!(timer, role.shutdown());
}

fn origin(secure: bool) -> &'static novarocks_http_access::PublicOrigin {
    use novarocks_http_access::PublicOrigin;
    use std::sync::LazyLock;
    static TLS: LazyLock<PublicOrigin> = LazyLock::new(|| PublicOrigin {
        secure: true,
        base: "https://example.org".into(),
    });
    static HTTP: LazyLock<PublicOrigin> = LazyLock::new(|| PublicOrigin {
        secure: false,
        base: "http://example.org".into(),
    });
    if secure { &TLS } else { &HTTP }
}

fn oauth2_settings(url: &url::Url) -> OAuth2Settings {
    OAuth2Settings {
        issuer: url.to_string(),
        client_id: "fe".into(),
        refresh: None,
        state_key: None,
        challenge_timeout: std::time::Duration::from_secs(900),
        domain_hint: None,
        client_secret: SecretValue::new("synthetic"),
        discovery: None,
        auth_url: Some(url.join("auth").unwrap()),
        token_url: Some(url.join("token").unwrap()),
        jwks_url: Some(url.join("keys").unwrap()),
        userinfo_url: Some(url.join("info").unwrap()),
        end_session_url: Some(url.join("end").unwrap()),
        access_token_issuer: None,
        scopes: vec!["openid".into()],
        principal_field: "email".into(),
        additional_audiences: vec![],
        jwt_type: None,
        max_clock_skew: Duration::from_secs(60),
        mapping: Mapping::Pattern("^([^@]+)@example[.]com$".into()),
    }
}

#[tokio::test]
async fn oauth2_refresh_only_challenges_and_delivers_until_the_client_resubmits() {
    use axum::{
        Extension, Form, Json, Router,
        body::{Body, to_bytes},
        routing::{get, post},
    };
    use http::{StatusCode, header};
    use novarocks_http_access::{
        AccessLevel, ConnectionFacts, ForwardedPolicy, HttpAccess, HttpRole, RequestIdentity,
    };
    use serde_json::{Value, json};
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering::SeqCst},
    };
    use tower::ServiceExt;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = url::Url::parse(&format!("http://{}/", listener.local_addr().unwrap())).unwrap();
    let refreshes = Arc::new(AtomicUsize::new(0));
    let idp=Router::new()
        .route("/token",post({
            let count=refreshes.clone();
            move |Form(data):Form<std::collections::HashMap<String,String>>| async move {
                match data["grant_type"].as_str(){
                    "authorization_code"=>(StatusCode::OK,Json(json!({"token_type":"Bearer","access_token":"old","refresh_token":"rotate","expires_in":120}))),
                    "refresh_token"=>{
                        assert!(data["refresh_token"]=="rotate");
                        assert_eq!(data["scope"],"email");
                        if count.fetch_add(1,SeqCst)==0 {
                            (StatusCode::OK,Json(json!({"token_type":"Bearer","access_token":"fresh","expires_in":120})))
                        }else{
                            (StatusCode::BAD_REQUEST,Json(json!({"error":"invalid_grant","error_description":"private"})))
                        }
                    }
                    _=>panic!("unexpected grant")
                }
            }
        }))
        .route("/info",get({
            let reads=Arc::new(AtomicUsize::new(0));
            move |headers:HeaderMap|async move {
                let user=match headers[header::AUTHORIZATION].to_str().unwrap(){
                    "Bearer old" if reads.fetch_add(1,SeqCst)<2=>"old",
                    "Bearer old"=>return (StatusCode::UNAUTHORIZED,Json(json!({"error":"invalid_token"}))),
                    "Bearer fresh"=>"new",
                    "Bearer opaque.with.five.token.parts"=>"native",
                    _=>panic!("unexpected user info request")
                };
                (StatusCode::OK,Json(json!({"sub":user,"email":format!("{user}@example.com")})))
            }
        }));
    let mut cfg = config();
    cfg.https_methods = vec![Method::OAuth2];
    cfg.allow_insecure_http = false;
    let mut settings = oauth2_settings(&url);
    settings.scopes = vec!["email".into()];
    settings.refresh = Some(RefreshTokens {
        key: None,
        timeout: Duration::from_secs(3600),
        issuer: "fe".into(),
        audience: "clients".into(),
    });
    cfg.oauth2 = Some(settings);
    let prepared = PreparedAuthentication::prepare(cfg).unwrap();
    prepared.initialize("v1").await.unwrap();
    let role = prepared.start(0).unwrap();
    let access = HttpAccess::primary(HttpRole::Coordinator, ForwardedPolicy::Accept);
    let admissions = Arc::new(AtomicUsize::new(0));
    let statement = post({
        let count = admissions.clone();
        move |Extension(id): Extension<RequestIdentity>| async move {
            count.fetch_add(1, SeqCst);
            id.user
        }
    });
    let router = access
        .route(Router::new(), "/sql", AccessLevel::Statement, statement)
        .merge(role.oauth2_routes(access, None));
    let auth: Arc<dyn Authenticator> = role.clone();
    let app = access.finish(router).layer(Extension(auth));
    let request = |path: &str, token: Option<&str>, conflict: bool| {
        let mut builder = if path == "/sql" {
            http::Request::post(path)
        } else {
            http::Request::get(path)
        }
        .header("host", "sql.example")
        .extension(ConnectionFacts {
            tls: true,
            peer: "127.0.0.1:1234".parse().unwrap(),
        });
        if let Some(token) = token {
            builder = builder.header(header::AUTHORIZATION, format!("Bearer {token}"));
        }
        if conflict {
            builder = builder.header("x-forwarded-proto", "http");
        }
        app.clone().oneshot(builder.body(Body::empty()).unwrap())
    };
    let poll = |uri: &str| {
        let response = request(
            uri.strip_prefix("https://sql.example").unwrap(),
            None,
            false,
        );
        async move {
            let response = response.await.unwrap();
            assert_eq!(response.status(), 200);
            serde_json::from_slice::<Value>(
                &to_bytes(response.into_body(), usize::MAX).await.unwrap(),
            )
            .unwrap()
        }
    };
    let exercise = async {
        let response = request("/sql", None, false).await.unwrap();
        assert_eq!(response.status(), 401);
        let challenge = response.headers()[header::WWW_AUTHENTICATE]
            .to_str()
            .unwrap()
            .split('"')
            .collect::<Vec<_>>();
        let start = request(
            challenge[1].strip_prefix("https://sql.example").unwrap(),
            None,
            false,
        )
        .await
        .unwrap();
        let redirect =
            url::Url::parse(start.headers()[header::LOCATION].to_str().unwrap()).unwrap();
        let state = redirect
            .query_pairs()
            .find(|(k, _)| k == "state")
            .unwrap()
            .1;
        let callback = request(
            &format!("/oauth2/callback?state={state}&code=one"),
            None,
            false,
        )
        .await
        .unwrap();
        assert_eq!(callback.status(), 200);
        let initial = poll(challenge[3]).await;
        let old = initial["token"].as_str().unwrap();
        assert!(old != "old");
        assert_eq!(
            request("/sql", Some(old), true).await.unwrap().status(),
            400
        );
        assert_eq!(refreshes.load(SeqCst), 0);
        for success in [true, false] {
            let response = request("/sql", Some(old), false).await.unwrap();
            assert_eq!(response.status(), 401);
            let hint = &response.headers()[header::WWW_AUTHENTICATE];
            assert!(hint.is_sensitive());
            let address = hint
                .to_str()
                .unwrap()
                .strip_prefix("Bearer x_token_server=\"")
                .unwrap()
                .strip_suffix('"')
                .unwrap();
            assert!(!address.contains('"'));
            let result = poll(address).await;
            if success {
                assert_eq!(admissions.load(SeqCst), 0);
                let token = result["token"].as_str().unwrap();
                assert!(token != old && token != "fresh");
                let response = request("/sql", Some(token), false).await.unwrap();
                assert_eq!(response.status(), 200);
                assert_eq!(
                    to_bytes(response.into_body(), usize::MAX).await.unwrap(),
                    "new"
                );
            } else {
                assert!(result.get("error").is_some() && !result.to_string().contains("private"));
            }
        }
        assert_eq!(admissions.load(SeqCst), 1);
        let response = request("/sql", Some("opaque.with.five.token.parts"), false)
            .await
            .unwrap();
        assert_eq!(
            to_bytes(response.into_body(), usize::MAX).await.unwrap(),
            "native"
        );
        assert_eq!(refreshes.load(SeqCst), 2);
    };
    tokio::select! {
        _=axum::serve(listener,idp)=> panic!("unexpected provider exit"),
        _=exercise=>{}
    }
    tokio::join!(role.login_timer().unwrap(), role.shutdown());
}
