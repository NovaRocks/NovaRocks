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

//! What an installation and the UI keys decide during role preparation.

use std::{io::ErrorKind, os::unix::fs::symlink};

use novarocks_http_access::{AuthenticationError, Authenticator, Challenges, IdentityUse};
use novarocks_http_security::PasswordFailure;

use super::*;

const ENABLED: &str = "web-ui.enabled";
const TYPE: &str = "web-ui.authentication.type";
const PASSWORD_FILE: &str = "password-authenticator.properties";
const PROXY: &str = "http-server.process-forwarded=ACCEPT\n";

struct Deployment(tempfile::TempDir);

impl Deployment {
    fn new() -> Self {
        let deployment = Self(tempfile::tempdir().unwrap());
        fs::create_dir_all(deployment.ui()).unwrap();
        fs::create_dir_all(deployment.etc("")).unwrap();
        deployment
    }

    fn installed() -> Self {
        let deployment = Self::new();
        deployment.install(&deployment.ui());
        deployment
    }

    fn install(&self, root: &Path) {
        for tree in ["assets", "static"] {
            fs::create_dir_all(root.join(tree)).unwrap();
        }
        fs::write(root.join("index.html"), "entry").unwrap();
    }

    fn ui(&self) -> std::path::PathBuf {
        self.0.path().join("install/web-ui")
    }

    fn etc(&self, name: &str) -> std::path::PathBuf {
        self.0.path().join("role").join(name)
    }

    fn passwords(&self) {
        fs::write(self.etc("passwords"), PASSWORD).unwrap();
        fs::write(
            self.etc(PASSWORD_FILE),
            "password-authenticator.name=file\nfile.password-file=etc/passwords\n",
        )
        .unwrap();
    }

    fn prepare(&self, settings: &str) -> Result<(HttpPolicy, EffectiveReport), Diagnostic> {
        try_prepare_with_web_ui(
            self.0.path(),
            ClusterRole::Coordinator,
            settings,
            Some(&self.0.path().join("install")),
        )
    }

    fn refuse(&self, settings: &str) -> Diagnostic {
        self.prepare(settings).err().expect("rejected settings")
    }
}

fn effective(report: &EffectiveReport, key: &str, value: &str) {
    assert_eq!(
        fact(report, key).runtime,
        RuntimeState::Effective(value.into())
    );
}

#[test]
fn the_installation_and_the_switch_decide_whether_the_ui_starts() {
    for prepare in [|ui: &Path| fs::remove_dir(ui).unwrap(), |_: &Path| {}] {
        let deployment = Deployment::new();
        prepare(&deployment.ui());
        let (policy, report) = deployment.prepare("").unwrap();
        assert!(policy.web_ui.is_none());
        effective(&report, ENABLED, "false");
        assert_eq!(fact(&report, ENABLED).source.line, None);

        let failure = deployment.refuse("web-ui.enabled=true\n");
        assert_eq!(failure.kind, DiagnosticKind::MissingFile);
        assert_eq!(failure.source.key.as_deref(), Some(ENABLED));
        assert_eq!(failure.source.line, Some(2));
        assert_eq!(failure.content.unwrap().file, Some(deployment.ui()));
    }

    let deployment = Deployment::installed();
    for (settings, line) in [("", None), ("web-ui.enabled=true\n", Some(2))] {
        let (policy, report) = deployment.prepare(settings).unwrap();
        assert!(policy.web_ui.is_some());
        effective(&report, ENABLED, "true");
        assert_eq!(fact(&report, ENABLED).source.line, line);
    }
}

#[test]
fn a_faulty_installation_is_reported_unless_the_ui_is_off() {
    type Damage = fn(&Deployment);
    let nested: Damage = |deployment| deployment.install(&deployment.ui().join("dist"));
    let file: Damage = |deployment| {
        fs::remove_dir(deployment.ui()).unwrap();
        fs::write(deployment.ui(), "").unwrap();
    };
    let dangling: Damage = |deployment| {
        deployment.install(&deployment.ui());
        symlink("gone.js", deployment.ui().join("assets/app.js")).unwrap();
    };
    for (damage, kind, path) in [
        (nested, ErrorKind::NotFound, "index.html"),
        (file, ErrorKind::NotADirectory, ""),
        (dangling, ErrorKind::NotFound, "assets/app.js"),
    ] {
        let deployment = Deployment::new();
        damage(&deployment);
        for settings in ["", "web-ui.enabled=true\n"] {
            let failure = deployment.refuse(settings);
            assert_eq!(failure.kind, DiagnosticKind::UnreadableFile(kind));
            assert_eq!(failure.source.key.as_deref(), Some(ENABLED));
            // Joining an empty name only adds a trailing separator.
            assert_eq!(
                failure
                    .content
                    .unwrap()
                    .file
                    .unwrap()
                    .components()
                    .collect::<Vec<_>>(),
                deployment.ui().join(path).components().collect::<Vec<_>>()
            );
        }
        // An explicitly disabled UI never reads the damaged installation.
        let off = format!(
            "web-ui.enabled=false\n{TYPE}=FORM\n{PROXY}{METHODS}=JWT\nhttp-server.authentication.jwt.key-file=https://localhost/keys\n"
        );
        let (policy, report) = deployment.prepare(&off).unwrap();
        assert!(policy.web_ui.is_none());
        assert_eq!(fact(&report, TYPE).runtime, RuntimeState::AcceptedNoEffect);
    }
}

#[test]
fn the_explicit_type_precedes_the_sql_methods() {
    let deployment = Deployment::installed();
    deployment.passwords();
    let jwt = "http-server.authentication.jwt.key-file=https://localhost/keys\n";
    for (methods, explicit, selected, password) in [
        ("", "", "insecure", false),
        ("INSECURE,PASSWORD", "", "form", true),
        ("JWT,PASSWORD", "", "form", true),
        ("PASSWORD,JWT", "", "form", true),
        ("JWT,INSECURE", "", "jwt", false),
        ("JWT", "", "jwt", false),
        ("JWT,OAUTH2", "", "jwt", false),
        ("OAUTH2,JWT", "", "oauth2", false),
        ("OAUTH2,PASSWORD", "", "form", true),
        ("PASSWORD,OAUTH2", "", "form", true),
        ("PASSWORD", "oAuth2", "oauth2", false),
        ("OAUTH2", "FIXED", "fixed", false),
        ("PASSWORD", "jWt", "jwt", false),
        ("JWT", "Form", "form", true),
        ("JWT", "insecure", "insecure", false),
        ("PASSWORD", "FIXED", "fixed", false),
    ] {
        let mut settings = PROXY.to_owned();
        if !methods.is_empty() {
            settings.push_str(&format!("{METHODS}={methods}\n"));
        }
        if methods.contains("JWT") || selected == "jwt" {
            settings.push_str(jwt);
        }
        if methods.contains("OAUTH2") || selected == "oauth2" {
            settings.push_str("http-server.authentication.oauth2.issuer=https://id.example\nhttp-server.authentication.oauth2.client-id=fe\nhttp-server.authentication.oauth2.client-secret=synthetic\n");
        }
        if !explicit.is_empty() {
            settings.push_str(&format!("{TYPE}={explicit}\n"));
        }
        if explicit == "FIXED" {
            settings.push_str("web-ui.user=private-viewer\n");
        }
        let (policy, report) = deployment.prepare(&settings).unwrap();
        effective(&report, TYPE, selected);
        assert_eq!(
            fact(&report, TYPE).source.line.is_some(),
            !explicit.is_empty()
        );
        let ui = policy.web_ui.unwrap();
        assert_eq!(ui.requires_password_sources(), password, "{settings}");
        assert_eq!(ui.requires_jwt(), selected == "jwt");
        assert!(!format!("{report:?}").contains("private-viewer"));
        assert_eq!(ui.oauth2_cookies().is_some(), selected == "oauth2");
        if !matches!(selected, "fixed" | "oauth2") {
            effective(&report, "web-ui.session-timeout", "86400000");
        }
    }

    let settings = format!("web-ui.enabled=false\n{TYPE}=JWT\n{jwt}");
    let failure = deployment.refuse(&settings);
    assert_eq!(failure.kind, DiagnosticKind::WrongBinding);
    assert_eq!(
        failure.source.key.as_deref(),
        Some("http-server.authentication.jwt.key-file")
    );
}

#[test]
fn ui_settings_belong_to_their_login_and_keep_their_source() {
    let deployment = Deployment::installed();
    let user = "web-ui.user";
    let timeout = "web-ui.session-timeout";
    let secret = "web-ui.shared-secret";
    let unsupported = DiagnosticKind::Unsupported(Impact::Security);
    for (settings, kind, key) in [
        (
            format!("{TYPE}=OAUTH2\n"),
            DiagnosticKind::MissingValue,
            "http-server.authentication.oauth2.issuer",
        ),
        (
            format!("{TYPE}=OAUTH2\n{timeout}=1h\n"),
            DiagnosticKind::WrongBinding,
            timeout,
        ),
        (
            format!("{TYPE}=OAUTH2\n{secret}=test\n"),
            DiagnosticKind::WrongBinding,
            secret,
        ),
        (
            format!("{TYPE}=OAUTH2\n{user}=alice\n"),
            DiagnosticKind::WrongBinding,
            user,
        ),
        (
            format!("{TYPE}=JWT\n"),
            DiagnosticKind::MissingValue,
            "http-server.authentication.jwt.key-file",
        ),
        (format!("{TYPE}=private-type\n"), unsupported, TYPE),
        (
            format!("{TYPE}=FIXED\n"),
            DiagnosticKind::MissingValue,
            user,
        ),
        (
            format!("{TYPE}=FIXED\n{user}=\\ \n"),
            DiagnosticKind::InvalidValue,
            user,
        ),
        (
            format!("{TYPE}=FIXED\n{user}=a\n{timeout}=1h\n"),
            DiagnosticKind::WrongBinding,
            timeout,
        ),
        (
            format!("{TYPE}=FIXED\n{user}=a\n{secret}=private-key\n"),
            DiagnosticKind::WrongBinding,
            secret,
        ),
        (format!("{user}=a\n"), DiagnosticKind::WrongBinding, user),
        (
            format!("{timeout}=private-time\n"),
            DiagnosticKind::InvalidValue,
            timeout,
        ),
        (format!("{secret}=\n"), DiagnosticKind::InvalidValue, secret),
        (
            format!("{ENABLED}=private-switch\n"),
            DiagnosticKind::InvalidValue,
            ENABLED,
        ),
        (
            "web-ui.legacy.enabled=true\n".into(),
            DiagnosticKind::Unsupported(Impact::Unclassified),
            "web-ui.legacy.enabled",
        ),
    ] {
        let failure = deployment.refuse(&settings);
        assert_eq!(failure.source.key.as_deref(), Some(key), "{settings}");
        assert_eq!(failure.kind, kind, "{settings}");
        assert!(!failure.to_string().contains("private-"));
    }
    let settings = format!("{timeout}=90m\n{secret}=private-key\n");
    let (_, report) = deployment.prepare(&settings).unwrap();
    effective(&report, timeout, "5400000");
    assert_eq!(fact(&report, secret).runtime, RuntimeState::Redacted);
    assert!(!format!("{report:?}").contains("private-key"));
}

#[tokio::test]
async fn a_password_form_brings_its_sources_without_extending_sql() {
    let deployment = Deployment::installed();
    fs::write(
        deployment.etc("jwt.key"),
        format!("{}Hx8=", "Hx8f".repeat(10)),
    )
    .unwrap();
    let sql =
        format!("{PROXY}{METHODS}=JWT\nhttp-server.authentication.jwt.key-file=etc/jwt.key\n");
    let form = format!(
        "{sql}{TYPE}=FORM\nhttp-server.authentication.password.user-mapping.pattern=(al)ice\n"
    );
    let failure = deployment.refuse(&form);
    assert_eq!(failure.kind, DiagnosticKind::MissingFile);
    let etc = deployment.etc("").canonicalize().unwrap();
    assert_eq!(failure.source.path, etc.join(PASSWORD_FILE));

    deployment.passwords();
    let (policy, _) = deployment.prepare(&form).unwrap();
    let role = policy.authentication.start(1).unwrap();
    let right = SecretValue::new("user123".to_owned());
    let wrong = SecretValue::new("wrong".to_owned());
    assert_eq!(role.password_user("alice", &wrong).await, Ok(None));
    let user: Result<_, PasswordFailure> = role.password_user("alice", &right).await;
    assert_eq!(user, Ok(Some("al".into())));
    // "alice:user123", the pair that the UI just accepted.
    let basic = (
        "authorization".parse().unwrap(),
        "Basic YWxpY2U6dXNlcjEyMw==".parse().unwrap(),
    );
    assert_eq!(
        role.authenticate(
            &[basic].into_iter().collect(),
            &novarocks_http_access::PublicOrigin {
                secure: true,
                base: "https://example.org".into()
            },
            IdentityUse::Statement
        )
        .await,
        Err(AuthenticationError::Unauthorized(Challenges::for_methods(
            &[novarocks_http_access::Method::Jwt],
            None
        )))
    );
    role.shutdown().await;

    // Without either consumer, password settings keep their binding error.
    let unused = format!("{sql}{TYPE}=INSECURE\npassword-authenticator.config-files=etc/a\n");
    let failure = deployment.refuse(&unused);
    assert_eq!(failure.kind, DiagnosticKind::WrongBinding);
    assert_eq!(
        failure.source.key.as_deref(),
        Some("password-authenticator.config-files")
    );
}

const EVERY_KEY: [&str; 5] = [
    "web-ui.enabled=false",
    "web-ui.authentication.type=INSECURE",
    "web-ui.session-timeout=1h",
    "web-ui.shared-secret=private-key",
    "web-ui.user=private-viewer",
];

#[test]
fn a_switched_off_ui_accepts_its_other_keys_without_reading_them() {
    let deployment = Deployment::installed();
    let (policy, report) = deployment.prepare(&EVERY_KEY.join("\n")).unwrap();
    assert!(policy.web_ui.is_none());
    effective(&report, ENABLED, "false");
    for setting in &EVERY_KEY[1..] {
        let key = setting.split('=').next().unwrap();
        assert_eq!(fact(&report, key).runtime, RuntimeState::AcceptedNoEffect);
    }
    assert!(!format!("{report:?}").contains("private-"));
}

#[test]
fn a_worker_refuses_every_ui_key_and_no_role_knows_the_other_uis() {
    let deployment = Deployment::installed();
    let prepare = |role, setting: &str| {
        let root = deployment.0.path().join("install");
        let root = (role == ClusterRole::Coordinator).then_some(root.as_path());
        try_prepare_with_web_ui(deployment.0.path(), role, setting, root)
    };
    let (policy, _) = prepare(ClusterRole::Worker, "").unwrap();
    assert!(policy.web_ui.is_none());
    for setting in EVERY_KEY {
        let failure = prepare(ClusterRole::Worker, setting).err().unwrap();
        assert_eq!(failure.source.key.as_deref(), setting.split('=').next());
        assert_eq!(failure.kind, DiagnosticKind::WrongBinding);
        assert!(!failure.to_string().contains("private-"));
    }
    for role in [ClusterRole::Coordinator, ClusterRole::Worker] {
        for setting in ["web-ui.preview.enabled=true", "web-ui.legacy.enabled=false"] {
            let failure = prepare(role, setting).err().unwrap();
            assert_eq!(failure.source.key.as_deref(), setting.split('=').next());
            match role {
                ClusterRole::Coordinator => {
                    assert!(matches!(failure.kind, DiagnosticKind::Unsupported(_)));
                }
                ClusterRole::Worker => assert_eq!(failure.kind, DiagnosticKind::WrongBinding),
            }
        }
    }
}
