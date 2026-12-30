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

// Private preview exposes provenance and redaction without opening a listener.
use super::*;

const BASE: &str = "http-server.authentication.type=oauth2\nhttp-server.process-forwarded=ACCEPT\nhttp-server.authentication.oauth2.issuer=https://id.example\nhttp-server.authentication.oauth2.client-id=fe\nhttp-server.authentication.oauth2.client-secret=synthetic-secret\n";
const STATIC: &str = "http-server.authentication.oauth2.oidc.discovery=false\nhttp-server.authentication.oauth2.auth-url=https://id.example/a\nhttp-server.authentication.oauth2.token-url=https://id.example/t\nhttp-server.authentication.oauth2.jwks-url=https://id.example/k\n";
const END: &str = "http-server.authentication.oauth2.end-session-url";

#[test]
fn provider_inputs_follow_the_selected_binding_and_redact_secrets() {
    let root = tempfile::tempdir().unwrap();
    let role = ClusterRole::Coordinator;
    for extra in [
        String::new(),
        STATIC.to_owned(),
        format!("{STATIC}{END}=https://id.example/end\n"),
    ] {
        let (_, report) = prepare(root.path(), role, &format!("{BASE}{extra}"));
        assert_eq!(
            fact(&report, "http-server.authentication.oauth2.client-secret").runtime,
            RuntimeState::Redacted
        );
        assert_eq!(
            fact(&report, "http-server.authentication.oauth2.scopes").runtime,
            RuntimeState::Effective("openid".into())
        );
        assert_eq!(
            fact(
                &report,
                "http-server.authentication.oauth2.challenge-timeout"
            )
            .runtime,
            RuntimeState::Effective("15m".into())
        );
        assert!(!format!("{report:?}").contains("synthetic-secret"));
    }
    let (_, report) = prepare(
        root.path(),
        role,
        &format!(
            "{BASE}http-server.authentication.oauth2.state-key=synthetic-state\nhttp-server.authentication.oauth2.domain-hint=example.org\n"
        ),
    );
    assert_eq!(
        fact(&report, "http-server.authentication.oauth2.state-key").runtime,
        RuntimeState::Redacted
    );
    assert!(!format!("{report:?}").contains("synthetic-state"));
    for (extra, expected) in [
        (
            format!("{END}=https://id.example/end\n"),
            DiagnosticKind::WrongBinding,
        ),
        (
            format!("{STATIC}{END}=not a URI\n"),
            DiagnosticKind::InvalidValue,
        ),
    ] {
        let error = try_prepare(root.path(), role, &format!("{BASE}{extra}"))
            .err()
            .unwrap();
        assert_eq!(error.source.key.as_deref(), Some(END));
        assert_eq!(error.kind, expected);
    }
}

#[test]
fn oauth2_reports_mapping_conflicts_and_inactive_discovery_properties() {
    let root = tempfile::tempdir().unwrap();
    let role = ClusterRole::Coordinator;
    let prefix = "http-server.authentication.oauth2";
    for (extra, suffix, kind) in [
        (
            format!("{prefix}.user-mapping.file=rules.json\n{prefix}.user-mapping.pattern=(.*)\n"),
            "user-mapping.pattern",
            DiagnosticKind::InvalidValue,
        ),
        (
            format!("{STATIC}{prefix}.oidc.discovery.timeout=30s\n"),
            "oidc.discovery.timeout",
            DiagnosticKind::WrongBinding,
        ),
        (
            format!("{STATIC}{prefix}.oidc.use-userinfo-endpoint=false\n"),
            "oidc.use-userinfo-endpoint",
            DiagnosticKind::WrongBinding,
        ),
    ] {
        let error = try_prepare(root.path(), role, &format!("{BASE}{extra}"))
            .err()
            .unwrap();
        assert_eq!(error.source.key, Some(format!("{prefix}.{suffix}")));
        assert_eq!(error.kind, kind);
    }
}

#[test]
fn refresh_properties_are_opt_in_and_keep_secret_values_out_of_reports() {
    let root = tempfile::tempdir().unwrap();
    let role = ClusterRole::Coordinator;
    let prefix = "http-server.authentication.oauth2.refresh-tokens";
    let (_, report) = prepare(root.path(), role, BASE);
    assert_eq!(
        fact(&report, prefix).runtime,
        RuntimeState::Effective("false".into())
    );
    for (suffix, value) in [
        ("secret-key", "unused"),
        ("issued-token.timeout", "2h"),
        ("issued-token.audience", "client"),
        ("issued-token.issuer", "local"),
    ] {
        let key = format!("{prefix}.{suffix}");
        let err = try_prepare(root.path(), role, &format!("{BASE}{key}={value}\n"))
            .err()
            .unwrap();
        assert_eq!(err.source.key.as_deref(), Some(key.as_str()));
        assert_eq!(err.kind, DiagnosticKind::WrongBinding);
    }
    let on = format!("{BASE}{prefix}=true\n");
    let (_, report) = prepare(root.path(), role, &on);
    for (suffix, value) in [
        ("timeout", "1h"),
        ("issuer", "Trino_coordinator"),
        ("audience", "Trino_coordinator"),
    ] {
        assert_eq!(
            fact(&report, &format!("{prefix}.issued-token.{suffix}")).runtime,
            RuntimeState::Effective(value.into())
        );
    }
    for key in [
        "",
        "MDEyMzQ1Njc4OWFiY2RlZg==",
        "MDEyMzQ1Njc4OWFiY2RlZg",
        "MDEyMzQ1Njc4OWFiY2RlZzAxMjM0NTY3",
        "MDEyMzQ1Njc4OWFiY2RlZjAxMjM0NTY3ODlhYmNkZWY=",
    ] {
        let (_, report) = prepare(
            root.path(),
            role,
            &format!("{on}{prefix}.secret-key={key}\n{prefix}.issued-token.timeout=0s\n"),
        );
        assert_eq!(
            fact(&report, &format!("{prefix}.secret-key")).runtime,
            RuntimeState::Redacted
        );
        assert!(!format!("{report:?}").contains("MDEyMz"));
    }
    for (suffix, value) in [
        ("secret-key", "not-base64"),
        ("secret-key", "YWJj"),
        ("issued-token.timeout", "-1s"),
        ("issued-token.issuer", ""),
        ("issued-token.audience", ""),
    ] {
        let name = format!("{prefix}.{suffix}");
        let err = try_prepare(root.path(), role, &format!("{on}{name}={value}\n"))
            .err()
            .unwrap();
        assert_eq!(err.source.key.as_deref(), Some(name.as_str()));
        assert_eq!(err.kind, DiagnosticKind::InvalidValue);
    }
}
