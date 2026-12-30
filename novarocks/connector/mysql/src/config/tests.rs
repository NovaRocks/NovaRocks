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

use super::*;
use crate::columns::ColumnFacts;
use arrow_schema::DataType;
use novarocks_scalar_types::{ValueKind, ValueLogicalType};
pub(crate) fn parse(extra: &[(&str, &str)]) -> Result<Config> {
    let mut map = BTreeMap::from([
        ("connection-url".into(), "jdbc:mysql://db/".into()),
        ("connection-user".into(), "reader".into()),
        ("connection-password".into(), "credential-canary".into()),
    ]);
    for (key, value) in extra {
        map.insert((*key).into(), (*value).into());
    }
    Config::parse(&map, |_| panic!("unexpected FILE credentials"))
}
#[test]
fn deployment_defaults_and_explicit_driver_settings() {
    let config = parse(&[]).unwrap();
    assert!(matches!(config.endpoint.tls, Tls::Required));
    assert_eq!(config.endpoint.port, 3306);
    assert!(config.local_offset);
    assert_eq!(config.timeout, Duration::from_secs(10));
    assert!(config.cache.definitions.is_zero() && !config.cache.missing);
    assert_eq!(config.cache.capacity, 10000);
    assert_eq!(config.names_ttl, Duration::from_secs(60));
    let config=parse(&[("connection-url","jdbc:mysql://127.0.0.1:4412/?sslMode=DISABLED&allowPublicKeyRetrieval=true&zeroDateTimeBehavior=CONVERT_TO_NULL&connectionTimeZone=%2B08:30"),("metadata.cache-ttl","2m"),("metadata.tables.cache-ttl","5s")]).unwrap();
    assert!(matches!(config.endpoint.tls, Tls::Disabled));
    assert!(config.zero_to_null);
    assert_eq!(config.endpoint.offset.0, 510);
    assert_eq!(config.cache.tables, Duration::from_secs(5));
    assert_eq!(config.cache.schemas, Duration::from_secs(120));
}
#[test]
fn login_overrides_preserve_missing_fields_and_explicit_empty_values() {
    use novarocks_connector_types::{CatalogHandle, CatalogName, CatalogVersion, ExtraCredentials};

    let config = parse(&[
        ("user-credential-name", "shop_user"),
        ("password-credential-name", "shop_password"),
    ])
    .unwrap();
    let catalog = CatalogHandle::new(
        CatalogName::parse("shop").unwrap(),
        CatalogVersion::from_bytes([1; 32]),
    );
    let names = BTreeMap::from([(catalog.clone(), config.credential_names.clone())]);
    for user in [None, Some("shop-reader"), Some("")] {
        for password in [None, Some("query-password-canary"), Some("")] {
            let mut input = ExtraCredentials::default();
            input.insert("unmapped".into(), "unused".into());
            if let Some(value) = user {
                input.insert("shop_user".into(), value.into());
            }
            if let Some(value) = password {
                input.insert("shop_password".into(), value.into());
            }
            let selected = input.select(&names);
            let fields = selected.get(&catalog);
            let endpoint = config.endpoint_for(fields).unwrap();
            assert_eq!(fields.is_none(), user.is_none() && password.is_none());
            assert!(endpoint.user == user.unwrap_or("reader"));
            assert!(endpoint.password.expose_secret() == password.unwrap_or("credential-canary"));
            assert!(matches!(endpoint.tls, Tls::Required));
        }
    }
    let local = config.endpoint().unwrap();
    assert!(local.user == "reader" && local.password.expose_secret() == "credential-canary");
}

#[test]
fn role_rejects_a_field_not_declared_by_its_catalog_without_echoing_it() {
    for (key, fields) in [
        (
            "user-credential-name",
            LoginOverride {
                user: None,
                password: Some("override-canary".into()),
            },
        ),
        (
            "password-credential-name",
            LoginOverride {
                user: Some("override-canary".into()),
                password: None,
            },
        ),
    ] {
        let config = parse(&[(key, "remote")]).unwrap();
        let error = config.endpoint_for(Some(&fields)).err().unwrap();
        assert!(!format!("{error:#}").contains("override-canary"));
    }
}

#[tokio::test]
async fn read_connection_timeout_covers_a_stalled_handshake() {
    // A listening socket accepts TCP but never supplies the server greeting.
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("jdbc:mysql://{}/", listener.local_addr().unwrap());
    let config = parse(&[
        ("connection-url", &url),
        ("mysql.connection-timeout", "50ms"),
    ])
    .unwrap();
    let error = config.open_read(None).await.err().unwrap();
    assert_eq!(
        error.kind(),
        novarocks_connector_types::ConnectorErrorKind::DeadlineExceeded
    );
}
#[test]
fn fail_before_any_connection_without_echoing_values() {
    for suffix in [
        "a,b/",
        "a/db",
        "credential-canary@a",
        "a?secret=credential-canary",
        "a?sslMode=PREFERRED",
        "a?sslMode=VERIFY_CA",
        "a?sslMode=DISABLED",
        "a?connectionTimeZone=Asia/Tokyo",
        "a?sslMode=REQUIRED&sslmode=DISABLED",
    ] {
        let url = format!("jdbc:mysql://{suffix}");
        let error = parse(&[("connection-url", &url)]).err().unwrap();
        assert!(!format!("{error:#}").contains("credential-canary"));
    }
    for pair in [
        ("metadata.cache-maximum-size", "200"),
        ("credential-provider.type", "KEYSTORE"),
        ("credential-provider.type", "FILE"),
        ("decimal-default-scale", "39"),
        ("mysql.auto-reconnect", "true"),
        ("query.comment-format", "$PASSWORD"),
        ("query.comment-format", "*/"),
        ("unsupported-type-handling", "accept"),
    ] {
        assert!(parse(&[pair]).is_err(), "{pair:?}");
    }
}
#[test]
fn comments_use_original_values_and_validate_after_rendering() {
    let config = parse(&[(
        "query.comment-format",
        "$QUERY_ID,$USER,$SOURCE,$TRACE_TOKEN",
    )])
    .unwrap();
    let s = ConnectorSession::try_new("q1", "alice", "UTC", "en", std::time::SystemTime::now())
        .unwrap();
    assert_eq!(
        config.annotate("SELECT ?", Some(&s)).unwrap(),
        "SELECT ? /*q1,alice,,*/"
    );
    let s = s.with_source("shell").with_trace_token("trace");
    assert_eq!(
        config.annotate("SELECT ?", Some(&s)).unwrap(),
        "SELECT ? /*q1,alice,shell,trace*/"
    );
    assert!(
        config
            .annotate("SELECT ?", Some(&s.with_source("*/")))
            .is_err()
    );
}
pub(crate) fn column(kind: &str, declaration: &str) -> ColumnFacts {
    ColumnFacts {
        aggregate: None,
        is_view: false,
        name: "x".into(),
        ordinal: 1,
        kind: kind.into(),
        declaration: declaration.into(),
        precision: Some(40),
        scale: Some(8),
        fractional: Some(6),
        characters: None,
        bytes: None,
        collation: None,
        nullable: false,
        comment: None,
        primary_key_ordinal: None,
        locator: None,
    }
}
#[test]
fn remaps_one_decimal_declaration_without_remembering_an_ignored_column() {
    let c = column("decimal", "decimal(40,8)");
    let config = parse(&[]).unwrap();
    let mut options = config.types;
    let bind = |o| c.bind(o, &config.forced, false).unwrap();
    assert_eq!(
        bind(options).unwrap().mapping.output,
        ValueKind::Nominal(ValueLogicalType::Number)
    );
    options.decimals = "STRICT";
    assert!(bind(options).is_none());
    options.unsupported = "CONVERT_TO_VARCHAR";
    let text = bind(options).unwrap().mapping;
    assert_eq!(text.output, ValueKind::String);
    assert!(text.write.is_none());
    options.decimals = "ALLOW_OVERFLOW";
    options.rounding = "HALF_UP";
    let mapped = bind(options).unwrap().mapping;
    assert_eq!(
        mapped.output,
        ValueKind::Scalar(DataType::Decimal128(38, 0))
    );
    assert_eq!(mapped.read, crate::Conversion::RoundHalfUp { scale: 0 });
}
#[test]
fn preserve_unsigned_bounds_and_nullable_conversion() {
    let options = parse(&[]).unwrap().types;
    let bind = |name, decl| {
        column(name, decl)
            .bind(options, &Default::default(), true)
            .unwrap()
            .unwrap()
    };
    assert_eq!(
        bind("bigint", "bigint unsigned").mapping.output,
        ValueKind::Scalar(DataType::Decimal128(20, 0))
    );
    assert!(bind("datetime", "datetime(6)").nullable && bind("date", "date").nullable);
    assert!(!bind("time", "time(6)").nullable);
    assert_ne!(
        bind("timestamp", "timestamp(6)").mapping.output,
        bind("datetime", "datetime(6)").mapping.output
    );
    let forced = column("int", "int")
        .bind(options, &BTreeSet::from(["int".into()]), false)
        .unwrap()
        .unwrap();
    assert_eq!(forced.mapping.read, crate::Conversion::ToVarchar);
    assert!(forced.mapping.write.is_none());
}

#[test]
fn write_switches_are_independent_and_statement_local() {
    use novarocks_connector_types::ConnectorValue as V;
    let defaults = parse(&[]).unwrap();
    assert!(!defaults.non_transactional_insert(None).unwrap());
    assert!(!defaults.non_transactional_merge(None).unwrap());
    for (insert, merge) in [(false, false), (false, true), (true, false), (true, true)] {
        let config = parse(&[
            (
                "insert.non-transactional-insert.enabled",
                if insert { "true" } else { "false" },
            ),
            (
                "merge.non-transactional-merge.enabled",
                if merge { "true" } else { "false" },
            ),
        ])
        .unwrap();
        let session = ConnectorSession::try_new("q", "u", "UTC", "en", std::time::UNIX_EPOCH)
            .unwrap()
            .try_with_properties(BTreeMap::from([
                ("non_transactional_insert".into(), V::Boolean(!insert)),
                ("non_transactional_merge".into(), V::Boolean(!merge)),
            ]))
            .unwrap();
        assert_eq!(
            config.non_transactional_insert(Some(&session)).unwrap(),
            !insert
        );
        assert_eq!(
            config.non_transactional_merge(Some(&session)).unwrap(),
            !merge
        );
        assert_eq!(config.non_transactional_insert(None).unwrap(), insert);
        assert_eq!(config.non_transactional_merge(None).unwrap(), merge);
    }
    assert!(parse(&[("merge.non-transactional-merge.enabled", "yes")]).is_err());
}

#[test]
fn pushdown_defaults_are_overridden_only_in_the_current_session() {
    use novarocks_connector_types::{ConnectorValue as V, RelationPushdown as Mode};
    let p = parse(&[]).unwrap().pushdown;
    assert_eq!(p.capability(), Mode::Automatic);
    assert!(p.dynamic && p.aggregate && p.complex && p.topn);
    assert_eq!(p.wait.rounded_millis(), Some(20_000));
    assert_eq!(p.threshold, 256);
    assert_eq!(p.max_bytes, None);
    assert_eq!(p.ratio, 1.25);
    let s = ConnectorSession::try_new("q", "u", "UTC", "en", std::time::UNIX_EPOCH)
        .unwrap()
        .try_with_properties(BTreeMap::from([
            ("join_pushdown_enabled".into(), V::Boolean(false)),
            (
                "dynamic_filtering_wait_timeout".into(),
                V::Varchar("0s".into()),
            ),
        ]))
        .unwrap();
    let local = p.effective(Some(&s)).unwrap();
    assert_eq!(local.capability(), Mode::Unary);
    assert_eq!(local.wait.rounded_millis(), Some(0));
    assert!(local.dynamic);
    assert_eq!(p.effective(None).unwrap().capability(), Mode::Automatic);
    assert_eq!(
        parse(&[
            ("statistics.enabled", "false"),
            ("join-pushdown.strategy", "EAGER")
        ])
        .unwrap()
        .pushdown
        .capability(),
        Mode::Eager
    );
    assert!(parse(&[("domain-compaction-threshold", "0")]).is_err());
    assert!(parse(&[("join-pushdown.strategy", "ON")]).is_err());
}
