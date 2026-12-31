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

//! Inspect parsed request snapshots and the header projection before delivery.
mod authorization;
mod observation;

use super::*;
use novarocks_query::sql::session::{
    SessionSqlState,
    registry::{
        SessionCatalogPropertyAdmission, SessionCatalogPropertyPort, SessionPropertyRegistry,
        SessionPropertyValue,
    },
};
struct NoCatalogAccess;
impl SessionCatalogPropertyPort for NoCatalogAccess {
    fn session_property_catalog(
        &self,
        _: &str,
    ) -> Result<SessionCatalogPropertyAdmission, novarocks_query::session_error::QueryServiceError>
    {
        panic!("system-only session properties must not inspect catalog facts")
    }
}
fn headers() -> HeaderMap {
    let mut headers = HeaderMap::new();
    headers.insert("x-trino-user", HeaderValue::from_static("root"));
    headers
}
fn parse(headers: &HeaderMap) -> Result<ParsedStatementRequest, RequestRejection> {
    ParsedStatementRequest::parse(headers, "SELECT 1".into(), "root")
}

fn parse_secure(headers: &HeaderMap) -> Result<ParsedStatementRequest, RequestRejection> {
    use std::sync::Arc;
    let mut identity = novarocks_query::identity::StatementIdentity::declared("root").unwrap();
    Arc::make_mut(&mut identity).secure = true;
    ParsedStatementRequest::parse_with_identity(
        headers,
        StatementBody::Complete("SELECT 1".into()),
        None,
        identity,
        Arc::new(novarocks_access_control_rules::DefaultSystemAccessControl),
        QueryTextLimit::default(),
    )
}

#[test]
fn extra_credentials_decode_values_once_and_move_only_on_the_original_claim() {
    use novarocks_connector_types::{
        CATALOG_VERSION_BYTES, CatalogHandle, CatalogName, CatalogVersion, CredentialNames,
    };
    let mut input = headers();
    for value in [
        " , case%2Bkey = first,pass=ignored,, =value,",
        "case%2Bkey=second, case%2Bkey = +A%2BB%2C%3D%25%E4%B8%AD%FF,pass= ,",
        "Case%2Bkey=private-marker%252B,case+key=unused",
    ] {
        input.append("x-trino-extra-credential", HeaderValue::from_static(value));
    }
    let mut request = parse_secure(&input).unwrap();
    assert!(request.session_value().is_ok());
    assert_eq!(request.identity().user().as_ref(), "root");
    assert!(!format!("{request:?}").contains("private-marker"));
    let handle = CatalogHandle::new(
        CatalogName::parse("shop").unwrap(),
        CatalogVersion::from_bytes([1; CATALOG_VERSION_BYTES]),
    );
    let names = CredentialNames {
        user: Some("case%2Bkey".into()),
        password: Some("pass".into()),
    };
    let other = CatalogHandle::new(
        CatalogName::parse("other").unwrap(),
        CatalogVersion::from_bytes([2; CATALOG_VERSION_BYTES]),
    );
    let distinct = CredentialNames {
        user: Some(String::new()),
        password: Some("Case%2Bkey".into()),
    };
    let fields = request.take_extra_credentials();
    assert!(!format!("{fields:?}").contains("private-marker"));
    let mappings = [(handle.clone(), names), (other.clone(), distinct)].into();
    let selected = fields.select(&mappings);
    let login = selected.get(&handle).unwrap();
    assert!(login.user.as_deref() == Some(" A+B,=%中\u{fffd}"));
    assert!(login.password.as_deref() == Some(""));
    let login = selected.get(&other).unwrap();
    assert!(login.user.as_deref() == Some("value"));
    assert!(login.password.as_deref() == Some("private-marker%2B"));
    assert!(request.take_extra_credentials().is_empty());
}

#[test]
fn extra_credentials_replace_each_encoded_surrogate_once_like_java() {
    for (encoded, expected) in [
        ("%ED%A0%80", "\u{fffd}"),
        ("a%ED%BF%BFb", "a\u{fffd}b"),
        ("%FF%ED%A0%80%ED%B0%80", "\u{fffd}\u{fffd}\u{fffd}"),
        ("%ED%A0x%ED%BF", "\u{fffd}x\u{fffd}"),
        ("%ED%9F%BF", "\u{d7ff}"),
    ] {
        let bytes = decode_form_bytes(encoded).unwrap();
        assert_eq!(credential_text(bytes), expected);
    }
}

#[test]
fn extra_credentials_reject_malformed_or_reserved_fields_without_echoing_values() {
    for invalid in [
        "sensitive",
        "sensitive=a=b",
        "id=sensitive%Q0,id=valid",
        "id=sensitive%ZZ",
        "id=sensitive%",
        " internal$sensitive = ignored",
    ] {
        let mut input = headers();
        input.append(
            "x-trino-extra-credential",
            HeaderValue::from_static(invalid),
        );
        let error = parse_secure(&input).unwrap_err();
        assert_eq!(error.status, StatusCode::BAD_REQUEST);
        assert!(!format!("{error:?}").contains("sensitive"));
    }
    let mut input = headers();
    input.append("x-trino-extra-credential", HeaderValue::from_static(" ,, "));
    assert!(parse(&input).unwrap().take_extra_credentials().is_empty());
}

#[test]
fn query_length_accepts_the_exact_utf16_limit_and_rejects_one_more() {
    let limit = QueryTextLimit::new(8).unwrap();
    let mut exact = ParsedStatementRequest::parse_body(
        &headers(),
        StatementBody::Complete("SELECT 1".into()),
        "root",
        limit,
    )
    .unwrap();
    assert!(exact.session_value().is_ok());
    assert_eq!(exact.sql(), "SELECT 1");
    let mut over = ParsedStatementRequest::parse_body(
        &headers(),
        StatementBody::Complete("SELECT 1 ".into()),
        "root",
        limit,
    )
    .unwrap();
    let Err(RequestSessionError::QueryTextTooLarge(message)) = over.session_value() else {
        panic!("one extra original code unit must be rejected before opening a Session");
    };
    assert_eq!(
        message,
        "Query text length (9) exceeds the maximum length (8)"
    );
}
#[test]
fn query_length_counts_supplementary_characters_as_two_units() {
    for (text, limit, accepted) in [("😀", 2, true), ("😀x", 2, false), ("\u{0800}", 1, true)] {
        let mut request = ParsedStatementRequest::parse_body(
            &headers(),
            StatementBody::Complete(text.into()),
            "root",
            QueryTextLimit::new(limit).unwrap(),
        )
        .unwrap();
        assert_eq!(request.session_value().is_ok(), accepted, "{text:?}");
    }
}
#[test]
fn zero_query_limit_is_not_unlimited_and_early_stop_has_no_invented_length() {
    let limit = QueryTextLimit::new(0).unwrap();
    for body in [
        StatementBody::Complete("x".into()),
        StatementBody::ByteLimitExceeded,
    ] {
        let mut request =
            ParsedStatementRequest::parse_body(&headers(), body, "root", limit).unwrap();
        assert!(matches!(
            request.session_value(),
            Err(RequestSessionError::QueryTextTooLarge(_))
        ));
    }
    let mut stopped = ParsedStatementRequest::parse_body(
        &headers(),
        StatementBody::ByteLimitExceeded,
        "root",
        limit,
    )
    .unwrap();
    assert_eq!(
        stopped.sql(),
        "",
        "early stop retains only an empty diagnostic view"
    );
    assert_eq!(
        stopped.session_value().unwrap_err().to_string(),
        "Query text exceeds the maximum length (0)"
    );
    assert_eq!(
        ParsedStatementRequest::parse_body(
            &headers(),
            StatementBody::Complete(String::new()),
            "root",
            limit,
        )
        .unwrap_err()
        .message,
        "SQL statement is empty"
    );
}
#[test]
fn oversize_query_keeps_original_header_rejections() {
    let limit = QueryTextLimit::new(0).unwrap();
    let mut input = headers();
    input.insert("x-trino-schema", HeaderValue::from_static("sales"));
    assert_eq!(
        ParsedStatementRequest::parse_body(
            &input,
            StatementBody::ByteLimitExceeded,
            "root",
            limit,
        )
        .unwrap_err()
        .message,
        "Schema is set but catalog is not"
    );
}
#[test]
fn query_text_limit_has_validated_serde_and_exact_default_and_bounds() {
    let default = QueryTextLimit::default();
    assert_eq!(
        (default.units(), default.byte_limit()),
        (1_000_000, 3_000_000)
    );
    for (units, bytes) in [(0, 0), (1_000_000_000, 3_000_000_000)] {
        let limit: QueryTextLimit = serde_json::from_str(&units.to_string()).unwrap();
        assert_eq!((limit.units(), limit.byte_limit()), (units, bytes));
        assert_eq!(serde_json::to_string(&limit).unwrap(), units.to_string());
    }
    for text in ["-1", "1000000001", "4294967296", "1.5", "\"1000000\""] {
        assert!(
            serde_json::from_str::<QueryTextLimit>(text).is_err(),
            "{text}"
        );
    }
    assert!(QueryTextLimit::new(1_000_000_001).is_err());
}
#[test]
fn syntax_rejection_precedes_query_registration() {
    let mut input = headers();
    assert_eq!(
        ParsedStatementRequest::parse(&input, " \n\t".into(), "root")
            .unwrap_err()
            .status,
        StatusCode::BAD_REQUEST
    );
    input.insert("x-trino-schema", HeaderValue::from_static("sales"));
    assert_eq!(
        parse(&input).unwrap_err().message,
        "Schema is set but catalog is not"
    );
    input.insert("x-trino-catalog", HeaderValue::from_static(""));
    assert_eq!(parse(&input).unwrap_err().status, StatusCode::BAD_REQUEST);
    input.insert("x-trino-catalog", HeaderValue::from_static("lake"));
    assert!(parse(&input).is_ok());
    input.append("x-trino-catalog", HeaderValue::from_static("lake2"));
    assert_eq!(parse(&input).unwrap_err().status, StatusCode::BAD_REQUEST);
}
#[test]
fn session_headers_are_framed_then_decoded_and_last_assignment_wins() {
    let mut input = headers();
    input.append(
        "x-trino-session",
        HeaderValue::from_static("count=1, label=A%2CB%3DC+%2B%E4%B8%AD"),
    );
    input.append("x-trino-session", HeaderValue::from_static("count=2"));
    let request = parse(&input).unwrap();
    assert_eq!(
        request.properties,
        [
            ("count".into(), "2".into()),
            ("label".into(), "A,B=C +中".into())
        ]
    );
    for value in [
        "count",
        "=1",
        ".foo=1",
        "foo.=1",
        "count=1=2",
        "label=%",
        "label=%2G",
        "label=%FF",
    ] {
        let mut input = headers();
        input.insert("x-trino-session", HeaderValue::from_str(value).unwrap());
        assert_eq!(
            parse(&input).unwrap_err().status,
            StatusCode::BAD_REQUEST,
            "{value}"
        );
    }
}
#[test]
fn prepared_headers_are_validated_before_registration_and_captured_by_exact_name() {
    let mut input = headers();
    input.append(
        crate::prepared::HEADER,
        HeaderValue::from_static("p=SELECT+),P=SELECT+2"),
    );
    input.append(
        crate::prepared::HEADER,
        HeaderValue::from_static("p=SELECT+3,%E4%B8%AD%2B%2C%3D=SELECT+4"),
    );
    let mut request = parse(&input).unwrap();
    let value = request.session_value().unwrap();
    for (name, sql) in [("p", "SELECT 3"), ("P", "SELECT 2"), ("中+,=", "SELECT 4")] {
        assert_eq!(
            value
                .prepared_statements()
                .get(name)
                .unwrap()
                .sql()
                .as_ref(),
            sql
        );
    }

    for invalid in [
        "missing",
        "p=SELECT+%zz",
        "p=SELECT+%zz,p=SELECT+3",
        "p=SELECT+%FF",
        "p=SELECT+)",
        "p=SELECT+1%3BSELECT+2",
        "p=%24zstd%3Ainvalid",
        "p=SELECT+1,%70=SELECT+2",
    ] {
        input.remove(crate::prepared::HEADER);
        input.append(crate::prepared::HEADER, HeaderValue::from_static(invalid));
        assert_eq!(
            parse(&input).unwrap_err().status,
            StatusCode::BAD_REQUEST,
            "{invalid}"
        );
    }
}

#[test]
fn unsupported_features_and_invalid_zones_are_deferred_to_first_get() {
    for (name, value) in [
        ("x-trino-transaction-id", "123"),
        ("x-trino-role", "NONE"),
        ("x-trino-path", "lake.sales"),
    ] {
        let mut input = headers();
        input.insert(name, HeaderValue::from_static(value));
        let mut request = parse(&input).unwrap();
        assert!(
            matches!(
                request.session_value(),
                Err(RequestSessionError::Unsupported(_))
            ),
            "{name}"
        );
    }
    let mut input = headers();
    input.insert(
        "x-trino-time-zone",
        HeaderValue::from_static("invalid-zone"),
    );
    assert!(matches!(
        parse(&input).unwrap().session_value(),
        Err(RequestSessionError::Session(
            StatementSessionError::TimeZoneNotSupported { .. }
        ))
    ));
    input.remove("x-trino-time-zone");
    input.insert("x-trino-transaction-id", HeaderValue::from_static("none"));
    assert!(parse(&input).unwrap().session_value().is_ok());
}
#[test]
fn session_time_zone_header_survives_property_override_and_validates_independently() {
    let mut input = headers();
    input.insert("x-trino-time-zone", HeaderValue::from_static("+14:00"));
    input.insert(
        "x-trino-session",
        HeaderValue::from_static("time_zone_id=Asia%2FShanghai"),
    );
    let registry = SessionPropertyRegistry::new().unwrap();
    let state = SessionSqlState::from_session_value(
        parse(&input).unwrap().session_value().unwrap(),
        &registry,
        &NoCatalogAccess,
    )
    .unwrap();
    let header = *state.time_zone().unwrap();
    assert_eq!(header.name(), "+14:00");
    assert_eq!(state.effective_time_zone(header).name(), "Asia/Shanghai");

    input.insert("x-trino-time-zone", HeaderValue::from_static("+14:01"));
    assert!(matches!(
        parse(&input).unwrap().session_value(),
        Err(RequestSessionError::Session(
            StatementSessionError::TimeZoneNotSupported { .. }
        ))
    ));
}
#[test]
fn session_properties_reach_original_semantic_owner_without_remote_lookup() {
    let mut input = headers();
    input.insert("x-trino-catalog", HeaderValue::from_static("unknown_lake"));
    input.insert("x-trino-schema", HeaderValue::from_static("removed_schema"));
    let registry = SessionPropertyRegistry::new().unwrap();
    assert!(
        SessionSqlState::from_session_value(
            parse(&input).unwrap().session_value().unwrap(),
            &registry,
            &NoCatalogAccess,
        )
        .is_ok()
    );
    input.insert(
        "x-trino-session",
        HeaderValue::from_static("unknown_setting=1"),
    );
    assert!(matches!(
        SessionSqlState::from_session_value(
            parse(&input).unwrap().session_value().unwrap(), &registry, &NoCatalogAccess,
        ),
        Err(StatementSessionError::Service(error)) if error.user_error().is_some_and(
            |user| user.code().as_str() == "sql.admit.invalid_session_property"
        )
    ));
}
#[test]
fn language_header_survives_observation_and_session_projection() {
    for language in [
        None,
        Some("fR-Fr"),
        Some("zh-Hans-CN"),
        Some("ar-EG"),
        Some(""),
    ] {
        let mut input = headers();
        if let Some(tag) = language {
            input.insert("x-trino-language", HeaderValue::from_static(tag));
        }
        let mut request = parse(&input).unwrap();
        assert_eq!(request.session_value().unwrap().language(), language);
        assert_eq!(request.observation().language.as_deref(), language);
    }
}
#[test]
fn number_capability_is_exact_and_frozen_in_the_session() {
    for (advertised, number) in [
        (None, false),
        (Some("number,NUMBERS"), false),
        (Some("OTHER, NUMBER, parametric_datetime"), true),
    ] {
        let mut input = headers();
        if let Some(advertised) = advertised {
            input.insert(
                "x-trino-client-capabilities",
                HeaderValue::from_static(advertised),
            );
        }
        let mut request = parse(&input).unwrap();
        assert_eq!(
            request.session_value().unwrap().presentation(),
            &ClientPresentationFamily::TrinoJson(TrinoJsonFacts {
                number,
                ..TrinoJsonFacts::default()
            })
        );
    }
}

#[test]
fn response_headers_are_explicit_effects_with_java_form_encoding() {
    assert!(
        session_effect_headers(&SessionEffects::default())
            .unwrap()
            .is_empty()
    );
    let headers =
        session_effect_headers(&SessionEffects::set_catalog_schema(None, "db".into())).unwrap();
    assert!(!headers.contains_key("x-trino-set-catalog"));
    assert_eq!(headers["x-trino-set-schema"], "db");
    assert!(!headers.contains_key("x-trino-set-session"));
    assert!(!headers.contains_key("x-trino-clear-session"));
    let headers = session_effect_headers(&SessionEffects::set_catalog_schema(
        Some("lake".into()),
        "sales".into(),
    ))
    .unwrap();
    assert_eq!(headers["x-trino-set-catalog"], "lake");
    assert_eq!(headers["x-trino-set-schema"], "sales");
    assert!(!headers.contains_key("x-trino-set-session"));
    assert!(!headers.contains_key("x-trino-clear-session"));
    // This adapter consumes already admitted typed effects. SQL evaluation
    // belongs to the original required-constant service, not this test.
    let registry = SessionPropertyRegistry::new().unwrap();
    let mut effects = SessionEffects::property(
        registry
            .prepare_sql(
                "novarocks_sql_mode",
                SessionPropertyValue::Varchar("A,B=C +中".into()),
            )
            .unwrap(),
    );
    effects.append(SessionEffects::property(
        registry
            .prepare_sql("task_concurrency", SessionPropertyValue::Integer(2))
            .unwrap(),
    ));
    let headers = session_effect_headers(&effects).unwrap();
    assert_eq!(
        headers
            .get_all("x-trino-set-session")
            .iter()
            .map(|value| value.to_str().unwrap())
            .collect::<Vec<_>>(),
        [
            "novarocks_sql_mode=A%2CB%3DC+%2B%E4%B8%AD",
            "task_concurrency=2"
        ]
    );
    assert!(!headers.contains_key("x-trino-set-catalog"));
    for value in ["A,B=C +中", "a*b._-", "a/b", ""] {
        assert_eq!(
            decode_form_value(&encode_form_value(value)).as_deref(),
            Some(value)
        );
    }
    assert_eq!(encode_form_value("A,B=C +中"), "A%2CB%3DC+%2B%E4%B8%AD");
}
#[test]
fn sql_property_names_are_normalized_in_errors_and_session_effects() {
    use novarocks_query::sql::session::registry::SessionPropertyError;
    let registry = SessionPropertyRegistry::new().unwrap();
    assert!(matches!(
        registry.prepare_sql("UNKNOWN_KEY", SessionPropertyValue::Varchar("new_rule".into())),
        Err(SessionPropertyError::UnknownProperty { name }) if name == "unknown_key"
    ));
    let effects = SessionEffects::property(
        registry
            .prepare_sql(
                "NOVAROCKS_DISABLE_OPTIMIZER_RULES",
                SessionPropertyValue::Varchar("FoldConstant".into()),
            )
            .unwrap(),
    );
    let headers = session_effect_headers(&effects).unwrap();
    assert_eq!(
        headers["x-trino-set-session"],
        "novarocks_disable_optimizer_rules=FoldConstant"
    );
    assert!(!headers.contains_key("x-trino-clear-session"));
}
