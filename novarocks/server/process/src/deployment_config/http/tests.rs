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

//! The provisional listener policy and the source/default distinction in
//! EffectiveReport are private to role preparation.

use std::{fs, path::Path};

mod oauth2;
mod web_ui;

use super::*;
use crate::deployment_config::{EffectiveReport, PluginState};

const PASSWORD: &str = "alice:$2y$10$BqTb8hScP5DfcpmHo5PeyugxHz5Ky/qf3wrpD7SNm8sWuA3VlGqsa\n";

fn prepare(root: &Path, role: ClusterRole, settings: &str) -> (HttpPolicy, EffectiveReport) {
    try_prepare(root, role, settings).unwrap()
}

fn try_prepare(
    root: &Path,
    role: ClusterRole,
    settings: &str,
) -> Result<(HttpPolicy, EffectiveReport), Diagnostic> {
    try_prepare_with_web_ui(root, role, settings, None)
}

fn try_prepare_with_web_ui(
    root: &Path,
    role: ClusterRole,
    settings: &str,
    web_ui_root: Option<&Path>,
) -> Result<(HttpPolicy, EffectiveReport), Diagnostic> {
    let etc = root.join("role");
    fs::create_dir_all(&etc).unwrap();
    fs::write(
        etc.join("config.properties"),
        format!(
            "coordinator={}\n{settings}",
            role == ClusterRole::Coordinator
        ),
    )
    .unwrap();
    fs::write(
        etc.join("node.properties"),
        format!("node.data-dir={}\n", root.join("state").display()),
    )
    .unwrap();
    let mut directory = RoleDirectory::read_with_env(
        &etc,
        root,
        &root.join("install"),
        role,
        cfg!(novarocks_dev_controls),
        |key| match key {
            "AUTH_PASSWORD_PATH" => Some("passwords".into()),
            "LDAP_PATTERN" => Some(" : uid=${USER},ou=${USER} :: cn=${USER} : ".into()),
            _ => None,
        },
    )
    .unwrap();
    let policy = http_policy(&mut directory, web_ui_root)?;
    Ok((policy, directory.finish()?))
}

fn fact<'a>(
    report: &'a EffectiveReport,
    key: &str,
) -> &'a crate::deployment_config::PropertyReport {
    report
        .properties
        .iter()
        .find(|p| p.property == key)
        .unwrap_or_else(|| panic!("Missing {key}"))
}

#[test]
fn role_authentication_reports_actual_methods_and_original_case_default() {
    for role in [ClusterRole::Coordinator, ClusterRole::Worker] {
        let root = tempfile::tempdir().unwrap();
        let etc = root.path().join("role");
        fs::create_dir_all(&etc).unwrap();
        fs::write(
            etc.join("password-authenticator.properties"),
            "password-authenticator.name=file\nfile.password-file=etc/passwords\n",
        )
        .unwrap();
        fs::write(etc.join("passwords"), PASSWORD).unwrap();
        for (protocol, methods, explicit, allow) in [
            ("dual", "", "", true),
            ("dual", "insecure", "", true),
            ("dual", "INSECURE", "", false),
            ("proxy", "INSECURE", "", false),
            ("proxy", "insecure", "", true),
            ("plain", "PASSWORD", "", true),
            ("dual", "PASSWORD", "", false),
            ("dual", "PASSWORD", "true", true),
            ("proxy", "PASSWORD", "", false),
            ("dual", "PASSWORD,insecure", "", false),
            ("dual", "INSECURE,PASSWORD", "false", false),
        ] {
            let mut config = match protocol {
                "dual" => {
                    "http-server.https.enabled=true\ninternal-communication.https.required=true\n"
                }
                "proxy" => "http-server.process-forwarded=ACCEPT\n",
                _ => "http-server.process-forwarded=false\n",
            }
            .to_owned();
            if !methods.is_empty() {
                config.push_str(&format!("{METHODS}={methods}\n"));
            }
            if !explicit.is_empty() {
                config.push_str(&format!("{INSECURE}={explicit}\n"));
            }
            let (policy, report) = prepare(root.path(), role, &config);
            assert_eq!(policy.http_port, Some(8080));
            assert_eq!(policy.https_port, (protocol == "dual").then_some(8443));
            assert_eq!(
                fact(&report, INSECURE).source.line.is_some(),
                !explicit.is_empty()
            );
            let expected_http = if allow { "INSECURE" } else { "forbidden" };
            let expected_https = if protocol == "plain" {
                "disabled".to_owned()
            } else if methods.is_empty() {
                "INSECURE".to_owned()
            } else {
                methods.to_ascii_uppercase()
            };
            for (key, expected) in [
                (INSECURE, allow.to_string()),
                (
                    "novarocks.effective.http.authentication",
                    expected_http.to_owned(),
                ),
                ("novarocks.effective.https.authentication", expected_https),
            ] {
                assert_eq!(
                    fact(&report, key).runtime,
                    RuntimeState::Effective(expected),
                    "{config}"
                );
            }
        }
    }
}

#[test]
fn idle_time_uses_airlift_rounding_for_both_roles() {
    let root = tempfile::tempdir().unwrap();
    let key = "http-server.net.max-idle-time";
    for role in [ClusterRole::Coordinator, ClusterRole::Worker] {
        for (raw, millis) in [
            ("", 200_000),
            ("0s", 0),
            ("0.4ms", 0),
            ("0.5ms", 1),
            ("12.3s", 12_300),
        ] {
            let config = if raw.is_empty() {
                String::new()
            } else {
                format!("{key}={raw}\n")
            };
            let (policy, report) = prepare(root.path(), role, &config);
            assert_eq!(policy.max_idle, Duration::from_millis(millis));
            assert_eq!(
                fact(&report, key).runtime,
                RuntimeState::Effective(millis.to_string())
            );
        }
    }
}

#[test]
fn role_paths_and_secret_sources_survive_separate_install_data_and_config_roots() {
    for role in [ClusterRole::Coordinator, ClusterRole::Worker] {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().canonicalize().unwrap();
        let etc = root.join("role");
        let data = root.join("state");
        fs::create_dir_all(&etc).unwrap();
        fs::create_dir_all(&data).unwrap();
        fs::write(
            etc.join("password-authenticator.properties"),
            "password-authenticator.name=ldap",
        )
        .unwrap();
        fs::write(etc.join("selected.properties"), "password-authenticator.name=file\nfile.password-file=${ENV:AUTH_PASSWORD_PATH}\nfile.refresh-period=1ms\nfile.auth-token-cache.max-size=0").unwrap();
        fs::write(
            data.join("second.properties"),
            "password-authenticator.name=file\nfile.password-file=etc/second-passwords",
        )
        .unwrap();
        fs::write(data.join("passwords"), PASSWORD).unwrap();
        fs::write(etc.join("second-passwords"), PASSWORD).unwrap();
        fs::write(
            etc.join("group-provider.properties"),
            format!(
                "group-provider.name=file\nfile.group-file={}\ngroup-provider.group-case=LOWER",
                data.join("groups").display()
            ),
        )
        .unwrap();
        fs::write(data.join("groups"), "Engineering:alice\n").unwrap();
        let rules = r#"{"rules":[{"pattern":"(.*)"}]}"#;
        fs::write(etc.join("insecure.json"), rules).unwrap();
        fs::write(data.join("password.json"), rules).unwrap();
        let (policy, report) = prepare(
            &root,
            role,
            concat!(
                "http-server.http.enabled=false\nhttp-server.https.enabled=true\n",
                "http-server.https.keystore.path=certs/server.pem\n",
                "http-server.authentication.type=PASSWORD,INSECURE\n",
                "password-authenticator.config-files=etc/selected.properties,second.properties\n",
                "http-server.authentication.insecure.user-mapping.file=etc/insecure.json\n",
                "http-server.authentication.password.user-mapping.file=password.json\n",
                "management.user=private-user\nmanagement.user.https-enabled=true\n"
            ),
        );
        assert_eq!(policy.http_port, None);
        assert_eq!(policy.pem.unwrap().0, data.join("certs/server.pem"));
        assert_eq!(policy.refresh, Duration::from_secs(60));
        let sources = report
            .plugins
            .iter()
            .filter(|p| p.id == "password-authenticator" && p.state == PluginState::Active)
            .map(|p| p.source.path.clone())
            .collect::<Vec<_>>();
        assert_eq!(
            sources,
            [
                etc.join("selected.properties"),
                data.join("second.properties")
            ]
        );
        for key in [
            "management.user",
            KEYSTORE,
            "file.group-file",
            "file.password-file",
        ] {
            assert_eq!(fact(&report, key).runtime, RuntimeState::Redacted);
        }
        let printed = format!("{report:?}");
        for private in [
            "private-user",
            "AUTH_PASSWORD_PATH",
            "$2y$10$",
            "certs/server.pem",
        ] {
            assert!(!printed.contains(private));
        }
    }
}

#[test]
fn selected_ldap_templates_are_validated_after_resolution_and_mode_selection() {
    for role in [ClusterRole::Coordinator, ClusterRole::Worker] {
        let root = tempfile::tempdir().unwrap();
        let etc = root.path().join("role");
        fs::create_dir_all(&etc).unwrap();
        let plugin = "password-authenticator.name=ldap\nldap.url=ldap://localhost\nldap.allow-insecure=true\nldap.ignore-referrals=true\n";
        let service = "ldap.bind-dn=private-service\nldap.bind-password=private-password\nldap.user-base-dn=private-base\n";
        let settings = "http-server.authentication.type=PaSsWoRd,jWt\nhttp-server.process-forwarded=ACCEPT\nhttp-server.authentication.jwt.key-file=etc/private-${KID}.pem\npassword-authenticator.config-files=etc/a,etc/b,etc/c\n";
        fs::write(
            etc.join("password-authenticator.properties"),
            format!("{plugin}ldap.user-bind-pattern=fixed"),
        )
        .unwrap();
        fs::write(
            etc.join("a"),
            format!("{plugin}ldap.user-bind-pattern=${{ENV:LDAP_PATTERN}}"),
        )
        .unwrap();
        fs::write(
            etc.join("b"),
            "password-authenticator.name=file\nfile.password-file=etc/passwords",
        )
        .unwrap();
        fs::write(etc.join("passwords"), PASSWORD).unwrap();
        for (body,key,reason) in [
            ("ldap.user-bind-pattern=uid=${USER},ou=a:uid=private-fixed,ou=b".to_owned(),"ldap.user-bind-pattern","candidate 2"),
            ("ldap.user-bind-pattern=${user}".to_owned(),"ldap.user-bind-pattern","${USER}"),
            ("ldap.user-bind-pattern= : :".to_owned(),"ldap.user-bind-pattern","${USER}"),
            ("ldap.user-bind-pattern=${USER}\nldap.user-base-dn=private-base\nldap.group-auth-pattern=(uid=private-fixed)".to_owned(),"ldap.group-auth-pattern","${USER}"),
            (format!("{service}ldap.group-auth-pattern=(uid=private-fixed)"),"ldap.group-auth-pattern","${USER}"),
            ("file.password-file=private-path".to_owned(),"file.password-file","Unsupported"),
            ("ldap.user-bind-pattern=uid=${USER}\nldap.ssl.keystore.path=etc/private.jks".to_owned(),"ldap.ssl.keystore.path","Cannot read the file"),
        ] {
            fs::write(etc.join("c"),format!("{plugin}{body}")).unwrap();
            let failure = try_prepare(root.path(),role,settings).err().unwrap();
            assert_eq!(failure.role,Some(role));
            assert_eq!(failure.source.key.as_deref(), Some(key));
            assert!(failure.source.path.ends_with("c"));
            assert!(failure.source.line.is_some());
            let message=failure.to_string();
            assert!(message.contains(reason),"{message}");
            assert!(!message.contains("private-"));
        }
        fs::write(etc.join("c"),format!("{plugin}{service}ldap.group-auth-pattern=(uid=${{USER}})\nldap.user-bind-pattern=private-fixed")).unwrap();
        let (_, report) = prepare(root.path(), role, settings);
        assert_eq!(
            fact(&report, INSECURE).runtime,
            RuntimeState::Effective("false".into())
        );
        for key in [
            "ldap.bind-password",
            "ldap.group-auth-pattern",
            "ldap.user-bind-pattern",
            "http-server.authentication.jwt.key-file",
        ] {
            assert_eq!(fact(&report, key).runtime, RuntimeState::Redacted);
        }
        assert!(!format!("{report:?}").contains("private-"));
    }
}

#[test]
fn jwt_requires_a_source_and_rejects_client_overrides() {
    for role in [ClusterRole::Coordinator, ClusterRole::Worker] {
        let root = tempfile::tempdir().unwrap();
        let settings =
            "http-server.authentication.type=Jwt\nhttp-server.process-forwarded=ACCEPT\n";
        let failure = try_prepare(root.path(), role, settings).err().unwrap();
        assert_eq!(
            failure.source.key.as_deref(),
            Some("http-server.authentication.jwt.key-file")
        );
        let remote =
            format!("{settings}http-server.authentication.jwt.key-file=https://localhost/keys\n");
        prepare(root.path(), role, &remote);
        let failure = try_prepare(
            root.path(),
            role,
            &format!("{remote}jwk.http-client.connect-timeout=2s\n"),
        )
        .err()
        .unwrap();
        assert_eq!(
            failure.source.key.as_deref(),
            Some("jwk.http-client.connect-timeout")
        );
    }
}

const LDAP_LOGIN: &str = "password-authenticator.name=ldap\nldap.user-bind-pattern=uid=${USER}\n";
const LDAP_GROUPS: &str =
    "group-provider.name=ldap\nldap.admin-user=\nldap.admin-password=\nldap.user-base-dn=\n";

/// Prepare one selected LDAP plugin file, whose own keys start with `plugin`.
fn try_ldap(role: ClusterRole, plugin: &str, body: &str) -> Result<EffectiveReport, Diagnostic> {
    let root = tempfile::tempdir().unwrap();
    let etc = root.path().join("role");
    fs::create_dir_all(&etc).unwrap();
    let certificate = rcgen::generate_simple_self_signed(["directory.test".to_owned()]).unwrap();
    fs::write(etc.join("ca.pem"), certificate.cert.pem()).unwrap();
    let (file, settings) = if plugin == LDAP_LOGIN {
        (
            "password-authenticator.properties",
            "http-server.authentication.type=PASSWORD\nhttp-server.process-forwarded=ACCEPT\n",
        )
    } else {
        ("group-provider.properties", "")
    };
    fs::write(etc.join(file), format!("{plugin}{body}")).unwrap();
    try_prepare(root.path(), role, settings).map(|(_, report)| report)
}

#[test]
fn both_ldap_plugins_accept_trino_connection_settings() {
    for role in [ClusterRole::Coordinator, ClusterRole::Worker] {
        for plugin in [LDAP_LOGIN, LDAP_GROUPS] {
            for body in [
                "ldap.url=ldap://a ldaps://b:636/dc=x\nldap.allow-insecure=true",
                // Malformed addresses fail when they are used.
                "ldap.url=ldaps://a,ldaps://b",
                "ldap.url=ldaps://a ldap://b\nldap.timeout.connect=0s\nldap.timeout.read=0s",
                "ldap.url=ldaps://a\nldap.ssl.truststore.path=etc/ca.pem\nldap.ssl.truststore.password=ignored",
                "ldap.url=ldaps://a\nldap.ssl-trust-certificate=etc/ca.pem",
                "ldap.url=ldap://a\nldap.allow-insecure=TRUE\nldap.ignore-referrals=true",
                "ldap.url=ldaps://a\nldap.ssl.keystore.password=\nldap.ssl.truststore.password=",
            ] {
                if let Err(error) = try_ldap(role, plugin, body) {
                    panic!("{plugin}{body}: {error}");
                }
            }
        }
    }
}

#[test]
fn invalid_ldap_connection_settings_name_their_line() {
    let missing = DiagnosticKind::MissingValue;
    let invalid = DiagnosticKind::InvalidValue;
    let tls = "ldap.url=ldaps://a\n";
    for plugin in [LDAP_LOGIN, LDAP_GROUPS] {
        for (body, key, kind) in [
            ("".to_owned(), "ldap.url", missing),
            ("ldap.url=a:636".to_owned(), "ldap.url", invalid),
            ("ldap.url=LDAPS://a".to_owned(), "ldap.url", invalid),
            (
                "ldap.url=ldap://a ldaps://b".to_owned(),
                "ldap.url",
                invalid,
            ),
            (
                format!("{tls}ldap.allow-insecure=maybe"),
                "ldap.allow-insecure",
                invalid,
            ),
            (
                format!("{tls}ldap.timeout.read=-1s"),
                "ldap.timeout.read",
                invalid,
            ),
            (
                format!("{tls}ldap.ssl.keystore.path=etc/ca.pem"),
                "ldap.ssl.keystore.path",
                invalid,
            ),
            (
                format!("{tls}ldap.ssl-trust-certificate=etc/private-ca.jks"),
                "ldap.ssl-trust-certificate",
                invalid,
            ),
            (
                format!(
                    "{tls}ldap.ssl.truststore.path=etc/ca.pem\nldap.ssl-trust-certificate=etc/ca.pem"
                ),
                "ldap.ssl.truststore.path",
                DiagnosticKind::AliasConflict,
            ),
        ] {
            let error = try_ldap(ClusterRole::Coordinator, plugin, &body).unwrap_err();
            assert_eq!(error.source.key.as_deref(), Some(key), "{body}: {error}");
            assert_eq!(error.kind, kind, "{body}");
            let line = plugin.lines().count()
                + body
                    .lines()
                    .position(|line| line.starts_with(&format!("{key}=")))
                    .unwrap_or(0)
                + 1;
            assert_eq!(
                error.source.line.map(|n| n as usize),
                (kind != missing).then_some(line)
            );
            assert!(!error.to_string().contains("private-"), "{error}");
        }
    }
}

#[test]
fn ldap_group_settings_follow_the_selected_lookup() {
    let url = "ldap.url=ldaps://a\n";
    let search = format!("{url}ldap.use-group-filter=true\nldap.group-base-dn=\n");
    for body in [
        url.to_owned(),
        // Filters are checked by each lookup, not at startup.
        format!("{url}ldap.user-search-filter=((uid={{0}}))\nldap.user-member-of-attribute=groups"),
        format!(
            "{url}ldap.use-group-filter=false\nldap.group-name-attribute=\ngroup-provider.group-case=uPPer"
        ),
        search.clone(),
        format!("{search}ldap.group-search-filter=\nldap.group-search-member-attribute="),
    ] {
        for role in [ClusterRole::Coordinator, ClusterRole::Worker] {
            if let Err(error) = try_ldap(role, LDAP_GROUPS, &body) {
                panic!("{body}: {error}");
            }
        }
    }
    let unsupported = DiagnosticKind::UnsupportedPlugin(crate::deployment_config::Impact::Security);
    for (body, key, kind) in [
        (
            format!("{url}ldap.use-group-filter=true"),
            "ldap.group-base-dn",
            DiagnosticKind::MissingValue,
        ),
        (
            format!("{url}ldap.group-base-dn=ou=g"),
            "ldap.group-base-dn",
            DiagnosticKind::WrongBinding,
        ),
        (
            format!("{url}ldap.group-search-filter=(cn=a)"),
            "ldap.group-search-filter",
            DiagnosticKind::WrongBinding,
        ),
        (
            format!("{url}ldap.group-search-member-attribute=member"),
            "ldap.group-search-member-attribute",
            DiagnosticKind::WrongBinding,
        ),
        (
            format!("{search}ldap.user-member-of-attribute=memberOf"),
            "ldap.user-member-of-attribute",
            DiagnosticKind::WrongBinding,
        ),
        (
            format!("{url}ldap.user-member-of-attribute="),
            "ldap.user-member-of-attribute",
            DiagnosticKind::InvalidValue,
        ),
        (
            format!("{url}group-provider.group-case=title"),
            "group-provider.group-case",
            DiagnosticKind::InvalidValue,
        ),
        (
            format!("{url}ldap.group-search-mode=NESTED"),
            "ldap.group-search-mode",
            unsupported,
        ),
        (
            format!("{url}file.group-file=a"),
            "file.group-file",
            unsupported,
        ),
        (format!("{url}ldap.bind-dn=a"), "ldap.bind-dn", unsupported),
    ] {
        let error = try_ldap(ClusterRole::Coordinator, LDAP_GROUPS, &body).unwrap_err();
        assert_eq!(error.source.key.as_deref(), Some(key), "{body}: {error}");
        assert_eq!(error.kind, kind, "{body}");
    }
    for key in [
        "ldap.admin-user",
        "ldap.admin-password",
        "ldap.user-base-dn",
    ] {
        let plugin = LDAP_GROUPS.replace(&format!("{key}=\n"), "");
        let error = try_ldap(ClusterRole::Worker, &plugin, url).unwrap_err();
        assert_eq!(error.source.key.as_deref(), Some(key));
        assert_eq!(error.kind, DiagnosticKind::MissingValue);
    }
}

#[test]
fn ldap_passwords_are_redacted_from_the_preview() {
    let plugin = "group-provider.name=ldap\nldap.admin-user=cn=private-admin\nldap.admin-password=private-one\nldap.user-base-dn=ou=private-people\n";
    let body = "ldap.url=ldaps://a\nldap.ssl.truststore.path=etc/ca.pem\nldap.ssl.truststore.password=private-two\nldap.ssl.keystore.password=private-three\n";
    let report = try_ldap(ClusterRole::Coordinator, plugin, body).unwrap();
    for key in [
        "ldap.admin-password",
        "ldap.ssl.truststore.password",
        "ldap.ssl.keystore.password",
    ] {
        assert_eq!(fact(&report, key).runtime, RuntimeState::Redacted);
    }
    assert!(!format!("{report:?}").contains("private-"));
}

#[test]
fn omitted_ldap_group_settings_use_trino_defaults() {
    use novarocks_http_security::config::{GroupCase, GroupConfig, GroupLookup};
    let groups = |body: &str| {
        let root = tempfile::tempdir().unwrap();
        for (file, text) in [
            ("config.properties", "coordinator=true\n".to_owned()),
            (
                "node.properties",
                format!("node.data-dir={}\n", root.path().join("state").display()),
            ),
            (
                "group-provider.properties",
                format!("{LDAP_GROUPS}ldap.url=ldaps://a\n{body}"),
            ),
        ] {
            fs::write(root.path().join(file), text).unwrap();
        }
        let mut directory = RoleDirectory::read_with_env(
            root.path(),
            root.path(),
            &root.path().join("install"),
            ClusterRole::Coordinator,
            false,
            |_| None,
        )
        .unwrap();
        match security_plugins(&mut directory, false).unwrap().groups {
            Some(GroupConfig::Ldap(groups)) => *groups,
            _ => panic!("expected LDAP groups"),
        }
    };
    let default = groups("");
    assert_eq!(default.user_filter, "(uid={0})");
    assert_eq!(default.name_attribute, "cn");
    assert!(matches!(default.case, GroupCase::Keep));
    assert!(matches!(
        &default.lookup,
        GroupLookup::MemberOf { attribute } if attribute == "memberOf"
    ));
    let connection = &default.connection;
    assert_eq!(connection.url, "ldaps://a");
    assert!(connection.tls.is_some());
    assert!(!connection.force_tls && !connection.ignore_referrals);
    assert_eq!(connection.connect_timeout, Duration::from_secs(60));
    assert_eq!(connection.read_timeout, Duration::from_secs(60));
    let search = groups("ldap.use-group-filter=true\nldap.group-base-dn=ou=g\n");
    assert!(matches!(
        &search.lookup,
        GroupLookup::Search { base, filter: None, member_attribute }
            if base == "ou=g" && member_attribute == "member"
    ));
}
