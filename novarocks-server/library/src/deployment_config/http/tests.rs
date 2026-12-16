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

use super::*;
use crate::deployment_config::{EffectiveReport, PluginState};

const PASSWORD: &str = "alice:$2y$10$BqTb8hScP5DfcpmHo5PeyugxHz5Ky/qf3wrpD7SNm8sWuA3VlGqsa\n";

fn prepare(root: &Path, role: ClusterRole, settings: &str) -> (HttpPolicy, EffectiveReport) {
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
        |key| (key == "AUTH_PASSWORD_PATH").then(|| "passwords".into()),
    )
    .unwrap();
    let policy = http_policy(&mut directory).unwrap();
    (policy, directory.finish().unwrap())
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
