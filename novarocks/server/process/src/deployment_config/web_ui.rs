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

//! The coordinator's web UI decision from its role input and installation.

use std::{path::Path, sync::Arc, time::Duration};

use novarocks_config_value::{parse_boolean, parse_duration};
use novarocks_http_access::Method;
use novarocks_secret::SecretValue;
use novarocks_web_ui::{AssetTable, FormKind, Installation, InstallationError, PreparedWebUi};

use super::{
    ContentOrigin, DefaultSource, Diagnostic, DiagnosticKind, FilePurpose, Impact, RoleDirectory,
    RoleValue, RuntimeState, Source, declarations::public_declaration,
};
use crate::app_config::role_settings::{invalid, public_default, public_record};

const DIRECTORY: &str = "web-ui";
const ENABLED: &str = "web-ui.enabled";
const TYPE: &str = "web-ui.authentication.type";
const USER: &str = "web-ui.user";
const TIMEOUT: &str = "web-ui.session-timeout";
const SECRET: &str = "web-ui.shared-secret";
const DEFAULT_TIMEOUT: Duration = Duration::from_secs(24 * 60 * 60);

enum Mode {
    OAuth2,
    Fixed(RoleValue),
    Form {
        kind: FormKind,
        timeout: Duration,
        secret: Option<SecretValue>,
    },
}

/// Prepare the UI for the files installed under `install_root`. An absent
/// result keeps the coordinator without any UI route.
pub(super) fn prepare(
    input: &mut RoleDirectory,
    install_root: &Path,
    sql_methods: &[Method],
) -> Result<Option<Arc<PreparedWebUi>>, Diagnostic> {
    let root = install_root.join(DIRECTORY);
    let explicit = take(input, ENABLED)?;
    let source = explicit.as_ref().map_or_else(
        || input.source(FilePurpose::Server, ENABLED),
        |value| value.source.clone(),
    );
    let requested = explicit
        .as_ref()
        .map(|value| {
            parse_boolean(value.as_str())
                .map_err(|_| invalid(input, value, "Expected true or false"))
        })
        .transpose()?;
    let state = match requested {
        Some(false) => None,
        _ => Some(
            Installation::inspect(&root)
                .map_err(|error| installation_error(input, &source, &error))?,
        ),
    };
    let enabled = state == Some(Installation::Present);
    if requested == Some(true) && !enabled {
        return Err(input.content_error(
            &source,
            DiagnosticKind::MissingFile,
            Some("The enabled web UI is not installed"),
            ContentOrigin {
                file: Some(root),
                reason: "Install the contents of the Trino 484 web UI dist directory here".into(),
                ..Default::default()
            },
        ));
    }
    let description = "Serve the installed web UI";
    match &explicit {
        Some(value) => public_record(input, ENABLED, value, enabled, description),
        None => derived_default(input, ENABLED, enabled.to_string(), description),
    }
    if !enabled {
        for key in [TYPE, USER, TIMEOUT, SECRET] {
            if let Some(value) = take(input, key)? {
                input.record_value(
                    key,
                    &value,
                    RuntimeState::AcceptedNoEffect,
                    "Web UI disabled",
                );
            }
        }
        return Ok(None);
    }

    let mode = mode(input, sql_methods)?;
    let assets = AssetTable::load(&root)
        .map(Arc::new)
        .map_err(|error| installation_error(input, &source, &error))?;
    let prepared = match mode {
        Mode::OAuth2 => PreparedWebUi::oauth2(assets),
        Mode::Fixed(user) => PreparedWebUi::fixed(assets, user.as_str().to_owned())
            .map_err(|_| invalid(input, &user, "Expected a nonempty web UI user"))?,
        Mode::Form {
            kind,
            timeout,
            secret,
        } => PreparedWebUi::form(assets, kind, timeout, secret.as_ref()),
    };
    Ok(Some(Arc::new(prepared)))
}

/// Trino 484 prefers the explicit type, then PASSWORD anywhere in the SQL
/// list, then the first SQL method.
fn mode(input: &mut RoleDirectory, sql_methods: &[Method]) -> Result<Mode, Diagnostic> {
    let description = "Web UI authentication";
    let explicit = take(input, TYPE)?;
    let name = match &explicit {
        Some(value) => value.as_str().to_ascii_lowercase(),
        None if sql_methods.contains(&Method::Password) => "form".into(),
        None => match sql_methods.first() {
            Some(Method::Insecure) => "insecure".into(),
            Some(Method::Jwt) => "jwt".into(),
            Some(Method::OAuth2) => "oauth2".into(),
            _ => {
                return Err(input.error(
                    &input.source(FilePurpose::Server, TYPE),
                    DiagnosticKind::MissingValue,
                    Some("No web UI authentication method"),
                ));
            }
        },
    };
    if let Some(value) = &explicit {
        if !matches!(
            name.as_str(),
            "fixed" | "form" | "insecure" | "jwt" | "oauth2"
        ) {
            return Err(input.error(&value.source, DiagnosticKind::Unsupported(Impact::Security),
                Some("Supported web UI authentication types are FORM, INSECURE, JWT, OAUTH2 and FIXED")));
        }
        public_record(input, TYPE, value, name.clone(), description);
    } else {
        derived_default(input, TYPE, name.clone(), description);
    }
    if matches!(name.as_str(), "fixed" | "oauth2") {
        for key in [TIMEOUT, SECRET] {
            unused(input, key, "Select a web UI login form")?;
        }
        if name == "oauth2" {
            unused(input, USER, "Select FIXED web UI authentication")?;
            return Ok(Mode::OAuth2);
        }
        let user = take(input, USER)?.ok_or_else(|| {
            input.error(
                &input.source(FilePurpose::Server, USER),
                DiagnosticKind::MissingValue,
                Some("FIXED web UI authentication requires a user"),
            )
        })?;
        input.record_value(USER, &user, RuntimeState::Redacted, "Fixed web UI identity");
        return Ok(Mode::Fixed(user));
    };
    unused(input, USER, "Select FIXED web UI authentication")?;
    let kind = match name.as_str() {
        "form" => FormKind::Password,
        "jwt" => FormKind::Jwt,
        "insecure" => FormKind::Insecure,
        _ => unreachable!("selected web UI form"),
    };
    Ok(Mode::Form {
        kind,
        timeout: session_timeout(input)?,
        secret: shared_secret(input)?,
    })
}

fn session_timeout(input: &mut RoleDirectory) -> Result<Duration, Diagnostic> {
    let description = "Web UI session lifetime in milliseconds";
    let Some(value) = take(input, TIMEOUT)? else {
        public_default(input, TIMEOUT, DEFAULT_TIMEOUT.as_millis(), description);
        return Ok(DEFAULT_TIMEOUT);
    };
    let millis = parse_duration(value.as_str())
        .and_then(|duration| duration.round_millis())
        .map_err(|_| {
            invalid(
                input,
                &value,
                "Expected a nonnegative duration representable in milliseconds",
            )
        })?;
    public_record(input, TIMEOUT, &value, millis, description);
    Ok(Duration::from_millis(millis))
}

fn shared_secret(input: &mut RoleDirectory) -> Result<Option<SecretValue>, Diagnostic> {
    let Some(value) = take(input, SECRET)? else {
        return Ok(None);
    };
    if value.as_str().is_empty() {
        // Anyone can sign a session with the digest of an empty secret.
        return Err(invalid(input, &value, "Expected a nonempty shared secret"));
    }
    input.record_value(
        SECRET,
        &value,
        RuntimeState::Redacted,
        "Web UI session signing secret",
    );
    Ok(Some(SecretValue::new(value.as_str().to_owned())))
}

fn take(input: &mut RoleDirectory, key: &str) -> Result<Option<RoleValue>, Diagnostic> {
    input.take_public(public_declaration(key))
}

fn unused(
    input: &mut RoleDirectory,
    key: &str,
    requirement: &'static str,
) -> Result<(), Diagnostic> {
    match take(input, key)? {
        Some(value) => Err(input.error(
            &value.source,
            DiagnosticKind::WrongBinding,
            Some(requirement),
        )),
        None => Ok(()),
    }
}

fn derived_default(input: &mut RoleDirectory, key: &str, value: String, description: &'static str) {
    input.record_default(
        FilePurpose::Server,
        key,
        RuntimeState::Effective(value),
        DefaultSource::DerivedByOwner,
        description,
    );
}

fn installation_error(
    input: &RoleDirectory,
    source: &Source,
    error: &InstallationError,
) -> Diagnostic {
    input.content_error(
        source,
        DiagnosticKind::UnreadableFile(error.kind()),
        Some("Cannot load the installed web UI"),
        ContentOrigin {
            file: Some(error.path().to_owned()),
            reason: error.reason(),
            ..Default::default()
        },
    )
}
