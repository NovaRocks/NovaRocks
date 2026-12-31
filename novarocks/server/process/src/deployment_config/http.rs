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

//! A single role-local decision for preflight, effective settings and listener startup.

use std::{
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

use novarocks_cluster_types::{ClusterRole, ReferenceHost};
use novarocks_config_value::{parse_boolean, parse_duration, parse_list};
use novarocks_http_access::{ForwardedPolicy, Method};
use novarocks_http_security::{
    AuthenticationSource, MappingError, PreparedAuthentication,
    config::{AuthenticationConfig, JwtConfig, JwtKeySource, Mapping},
    tls::{HttpTls, PEM_REQUIREMENTS},
    transport::DEFAULT_MAX_IDLE_TIME,
};
use novarocks_rpc_trust::{AutomaticTlsMaterial, DeploymentId, ValidatedSharedSecret};
use novarocks_secret::SecretValue;
use novarocks_web_ui::PreparedWebUi;

use super::{
    ContentOrigin, DefaultSource, Diagnostic, DiagnosticKind, FilePurpose, Impact, RoleDirectory,
    RuntimeState, Source, plugins::security_plugins, public_declaration, web_ui,
};
use crate::app_config::role_settings::{
    invalid, public_bool, public_default, public_record, scalar,
};

mod oauth2;

const HTTPS: &str = "http-server.https.enabled";
const INTERNAL: &str = "internal-communication.https.required";
const KEYSTORE: &str = "http-server.https.keystore.path";
const REFRESH: &str = "http-server.https.ssl-context.refresh-time";
const METHODS: &str = "http-server.authentication.type";
const INSECURE: &str = "http-server.authentication.allow-insecure-over-http";

pub(crate) struct HttpPolicy {
    pub forwarded: ForwardedPolicy,
    pub authentication: PreparedAuthentication,
    pub web_ui: Option<Arc<PreparedWebUi>>,
    pub http_port: Option<u16>,
    pub https_port: Option<u16>,
    pub internal_https: bool,
    pub max_idle: Duration,
    pem: Option<(PathBuf, Source)>,
    refresh: Duration,
}

impl HttpPolicy {
    pub(crate) fn prepare_tls(
        &self,
        input: &RoleDirectory,
        domain: &DeploymentId,
        secret: &SecretValue,
        host: &ReferenceHost,
    ) -> Result<Option<HttpTls>, Diagnostic> {
        if self.https_port.is_none() {
            return Ok(None);
        }
        let secret = self
            .internal_https
            .then(|| ValidatedSharedSecret::new(secret.clone()))
            .transpose()
            .map_err(|_| {
                input.error(
                    &source(input, INTERNAL),
                    DiagnosticKind::InvalidValue,
                    Some("Invalid automatic HTTPS trust material"),
                )
            })?;
        secret
            .as_ref()
            .map(|secret| {
                AutomaticTlsMaterial::http_certificate(domain, secret, host)
                    .map_err(|_| "Cannot issue the automatic HTTP certificate for the node address")
            })
            .transpose()
            .and_then(|node| {
                HttpTls::prepare(
                    node,
                    self.pem.as_ref().map(|(path, _)| path.clone()),
                    self.refresh,
                )
            })
            .map(Some)
            .map_err(|reason| {
                let source = self
                    .pem
                    .as_ref()
                    .map(|(_, source)| source.clone())
                    .unwrap_or_else(|| source(input, INTERNAL));
                input.error(&source, DiagnosticKind::InvalidValue, Some(reason))
            })
    }
}

fn source(input: &RoleDirectory, key: &str) -> Source {
    input
        .observed_public_source(key)
        .cloned()
        .unwrap_or_else(|| input.source(FilePurpose::Server, key))
}

/// `web_ui_root` is the installation that can hold the UI files. A worker has
/// none, and its declarations refuse every UI key.
pub(crate) fn http_policy(
    input: &mut RoleDirectory,
    web_ui_root: Option<&Path>,
) -> Result<HttpPolicy, Diagnostic> {
    let http = public_bool(
        input,
        "http-server.http.enabled",
        true,
        "Primary HTTP listener",
    )?;
    let https = public_bool(input, HTTPS, false, "Primary HTTPS listener")?;
    if !http && !https {
        return Err(input.error(
            &source(input, "http-server.http.enabled"),
            DiagnosticKind::InvalidValue,
            Some("Enable at least one primary HTTP or HTTPS listener"),
        ));
    }
    let http_port = port(input, "http-server.http.port", 8080, http)?;
    let https_port = port(input, "http-server.https.port", 8443, https)?;
    if http_port.is_some_and(|p| p != 0 && Some(p) == https_port) {
        return Err(input.error(
            &source(input, "http-server.https.port"),
            DiagnosticKind::InvalidValue,
            Some("HTTP and HTTPS cannot share a fixed port"),
        ));
    }
    let internal_https = public_bool(
        input,
        INTERNAL,
        false,
        "Require internal HTTPS with automatic certificates",
    )?;
    if internal_https && !https {
        return Err(input.error(
            &source(input, INTERNAL),
            DiagnosticKind::InvalidValue,
            Some("Internal HTTPS requires primary HTTPS"),
        ));
    }
    for key in [
        "internal-communication.https.keystore.path",
        "internal-communication.https.keystore.key",
        "internal-communication.https.truststore.path",
        "internal-communication.https.truststore.key",
        "http-server.https.keystore.type",
        "http-server.https.keystore.key",
        "http-server.https.keymanager.password",
        "http-server.https.truststore.path",
        "http-server.https.truststore.key",
        "http-server.https.truststore.type",
        "http-server.https.included-cipher",
        "http-server.https.excluded-cipher",
    ] {
        if let Some(source) = input.observed_public_source(key) {
            return Err(input.error(
                source,
                DiagnosticKind::Unsupported(Impact::Security),
                Some(PEM_REQUIREMENTS),
            ));
        }
    }
    let pem = match input.take_public(public_declaration(KEYSTORE))? {
        Some(value) if !https || value.as_str().is_empty() => {
            return Err(invalid(
                input,
                &value,
                "The HTTPS keystore requires an active HTTPS listener and a non-empty PEM path",
            ));
        }
        Some(value) => {
            input.record_value(
                KEYSTORE,
                &value,
                RuntimeState::Redacted,
                "Public HTTPS PEM file",
            );
            Some((input.loader_path(value.as_str()), value.source))
        }
        None if https && !internal_https => {
            return Err(input.error(
                &input.source(FilePurpose::Server, KEYSTORE),
                DiagnosticKind::MissingValue,
                Some(PEM_REQUIREMENTS),
            ));
        }
        None => None,
    };
    let refresh = match input.take_public(public_declaration(REFRESH))? {
        Some(value) => {
            if !https {
                return Err(input.error(
                    &value.source,
                    DiagnosticKind::WrongBinding,
                    Some("Enable primary HTTPS"),
                ));
            }
            let interval = refresh_interval(value.as_str(), 1000).ok_or_else(|| {
                invalid(
                    input,
                    &value,
                    "Expected an HTTPS refresh interval of at least 1s",
                )
            })?;
            public_record(
                input,
                REFRESH,
                &value,
                interval.as_millis(),
                "HTTPS PEM refresh interval in milliseconds",
            );
            interval
        }
        None => {
            if pem.is_some() {
                public_default(
                    input,
                    REFRESH,
                    60_000,
                    "HTTPS PEM refresh interval in milliseconds",
                );
            }
            Duration::from_secs(60)
        }
    };
    let idle_key = "http-server.net.max-idle-time";
    let idle_description = "HTTP and HTTPS connection idle timeout in milliseconds (0 disables)";
    let max_idle = match input.take_public(public_declaration(idle_key))? {
        Some(value) => {
            let millis = parse_duration(value.as_str())
                .and_then(|d| d.round_millis())
                .map_err(|_| {
                    invalid(
                        input,
                        &value,
                        "Expected a nonnegative duration representable in milliseconds",
                    )
                })?;
            public_record(input, idle_key, &value, millis, idle_description);
            Duration::from_millis(millis)
        }
        None => {
            public_default(
                input,
                idle_key,
                DEFAULT_MAX_IDLE_TIME.as_millis(),
                idle_description,
            );
            DEFAULT_MAX_IDLE_TIME
        }
    };
    let forwarded = forwarded_policy(input)?;
    let (authentication, web_ui) = authentication(input, http, https, forwarded, web_ui_root)?;
    Ok(HttpPolicy {
        forwarded,
        authentication,
        web_ui,
        http_port,
        https_port,
        internal_https,
        max_idle,
        pem,
        refresh,
    })
}

fn port(
    input: &mut RoleDirectory,
    key: &str,
    default: u16,
    enabled: bool,
) -> Result<Option<u16>, Diagnostic> {
    let description = "Primary listener port (0 requests OS allocation)";
    match input.take_public(public_declaration(key))? {
        Some(value) => {
            let port = scalar::<u16>(input, &value, "Expected a port between 0 and 65535")?;
            if enabled {
                public_record(input, key, &value, port, description);
            } else {
                input.record_value(
                    key,
                    &value,
                    RuntimeState::AcceptedNoEffect,
                    "Listener disabled",
                );
            }
            Ok(enabled.then_some(port))
        }
        None => {
            if enabled {
                public_default(input, key, default, description);
            }
            Ok(enabled.then_some(default))
        }
    }
}

fn forwarded_policy(input: &mut RoleDirectory) -> Result<ForwardedPolicy, Diagnostic> {
    let key = "http-server.process-forwarded";
    let description = "Forwarded request header handling";
    let Some(value) = input.take_public(public_declaration(key))? else {
        public_default(input, key, "REJECT", description);
        return Ok(ForwardedPolicy::Reject);
    };
    let (selected, label) = match value.as_str().to_ascii_uppercase().as_str() {
        "REJECT" | "FALSE" => (ForwardedPolicy::Reject, "REJECT"),
        "IGNORE" => (ForwardedPolicy::Ignore, "IGNORE"),
        "ACCEPT" | "TRUE" => (ForwardedPolicy::Accept, "ACCEPT"),
        _ => {
            return Err(invalid(
                input,
                &value,
                "Expected REJECT, IGNORE, ACCEPT, true or false",
            ));
        }
    };
    public_record(input, key, &value, label, description);
    Ok(selected)
}

fn authentication(
    input: &mut RoleDirectory,
    http: bool,
    https: bool,
    forwarded: ForwardedPolicy,
    web_ui_root: Option<&Path>,
) -> Result<(PreparedAuthentication, Option<Arc<PreparedWebUi>>), Diagnostic> {
    let value = input.take_public(public_declaration(METHODS))?;
    let raw = value
        .as_ref()
        .map_or_else(|| vec!["insecure"], |v| parse_list(v.as_str()));
    let methods_source = value
        .as_ref()
        .map(|v| v.source.clone())
        .unwrap_or_else(|| input.source(FilePurpose::Server, METHODS));
    let secure = https || forwarded == ForwardedPolicy::Accept;
    // Trino computes the default against the original, case-sensitive list.
    let default = !secure || raw == ["insecure"];
    let mut methods = Vec::new();
    if raw.is_empty() {
        return Err(input.error(
            &methods_source,
            DiagnosticKind::MissingValue,
            Some("Expected an ordered authentication method list"),
        ));
    }
    for method in &raw {
        methods.push(match method.to_ascii_lowercase().as_str() {
            "insecure" => Method::Insecure,
            "password" => Method::Password,
            "jwt" => Method::Jwt,
            "oauth2" if input.role() == ClusterRole::Coordinator => Method::OAuth2,
            _ => {
                return Err(input.error(
                    &methods_source,
                    DiagnosticKind::Unsupported(Impact::Security),
                    Some(if input.role() == ClusterRole::Coordinator {
                        "Supported authentication methods are INSECURE, PASSWORD, JWT and OAUTH2"
                    } else {
                        "Supported authentication methods are INSECURE, PASSWORD and JWT"
                    }),
                ));
            }
        });
    }
    let description = "Ordered authentication methods for effective HTTPS";
    let sensitive = value.as_ref().is_some_and(|v| v.is_sensitive());
    if let Some(value) = &value {
        public_record(input, METHODS, value, raw.join(","), description);
    } else {
        public_default(input, METHODS, "insecure", description);
    }
    let description = "Allow self-reported identity over effective HTTP";
    let allow = match input.take_public(public_declaration(INSECURE))? {
        Some(value) => {
            let allow = parse_boolean(value.as_str())
                .map_err(|_| invalid(input, &value, "Expected true or false"))?;
            public_record(input, INSECURE, &value, allow, description);
            allow
        }
        None => {
            input.record_default(
                FilePurpose::Server,
                INSECURE,
                RuntimeState::Effective(default.to_string()),
                DefaultSource::DerivedByOwner,
                description,
            );
            default
        }
    };
    if input.role() == ClusterRole::Coordinator && !allow && !secure {
        return Err(input.error(&source(input, INSECURE), DiagnosticKind::InvalidValue,
            Some("Enable HTTPS, accept trusted HTTPS forwarding, or allow HTTP self-identification for SQL")));
    }
    input.record_default(
        FilePurpose::Sidecar,
        "novarocks.effective.http.authentication",
        RuntimeState::Effective(
            if !http {
                "disabled"
            } else if allow {
                "INSECURE"
            } else {
                "forbidden"
            }
            .to_owned(),
        ),
        DefaultSource::DerivedByOwner,
        "Authentication on effective HTTP",
    );
    input.record_default(
        FilePurpose::Sidecar,
        "novarocks.effective.https.authentication",
        if sensitive {
            RuntimeState::Redacted
        } else {
            RuntimeState::Effective(if secure {
                raw.join(",").to_ascii_uppercase()
            } else {
                "disabled".to_owned()
            })
        },
        DefaultSource::DerivedByOwner,
        "Authentication on direct or forwarded HTTPS",
    );

    let fixed_key = "management.user";
    let management_user = match input.take_public(public_declaration(fixed_key))? {
        Some(value) => {
            if value.as_str().trim().is_empty() {
                return Err(invalid(
                    input,
                    &value,
                    "Expected a nonempty management user",
                ));
            }
            input.record_value(
                fixed_key,
                &value,
                RuntimeState::Redacted,
                "Fixed management identity",
            );
            Some(value.as_str().to_owned())
        }
        None => None,
    };
    let management_https = public_bool(
        input,
        "management.user.https-enabled",
        false,
        "Apply fixed management identity to HTTPS",
    )?;
    let web_ui = web_ui_root
        .map(|root| web_ui::prepare(input, root, &methods))
        .transpose()?
        .flatten();
    // Either entry may need password or JWT sources. Only SQL's own list decides
    // which credentials an SQL request can use.
    let password = methods.contains(&Method::Password)
        || web_ui
            .as_ref()
            .is_some_and(|ui| ui.requires_password_sources());
    let (insecure_mapping, insecure_source) = mapping(input, "insecure", true)?;
    let (password_mapping, password_source) = mapping(input, "password", password)?;
    let selected =
        methods.contains(&Method::Jwt) || web_ui.as_ref().is_some_and(|ui| ui.requires_jwt());
    let (jwt_mapping, jwt_mapping_source) = mapping(input, "jwt", selected)?;
    let (jwt, jwt_source) = jwt_config(input, selected, jwt_mapping)?;
    let selected =
        methods.contains(&Method::OAuth2) || web_ui.as_ref().is_some_and(|ui| ui.uses_oauth2());
    let (oauth_mapping, oauth_source) = mapping(input, "oauth2", selected)?;
    let oauth2 = selected
        .then(|| oauth2::prepare(input, oauth_mapping))
        .transpose()?;
    let plugins = security_plugins(input, password)?;
    PreparedAuthentication::prepare_with_source(AuthenticationConfig {
        https_methods: methods,
        allow_insecure_http: allow,
        management_user,
        management_https,
        insecure_mapping,
        password_mapping,
        jwt,
        oauth2,
        passwords: plugins.passwords,
        groups: plugins.groups,
    })
    .map(|authentication| (authentication, web_ui))
    .map_err(|(failure, _)| {
        let mapping_error = |source: &Option<Source>, basis, error: MappingError| {
            input.content_error(
                source.as_ref().unwrap_or(&methods_source),
                DiagnosticKind::InvalidValue,
                Some(basis),
                ContentOrigin {
                    // The property already identifies the mapping file.
                    file: None,
                    path: error.path,
                    line: error.line,
                    column: error.column,
                    reason: error.reason,
                },
            )
        };
        let (source, reason) = match failure {
            AuthenticationSource::Methods => (None, "Invalid authentication method list"),
            AuthenticationSource::Password(index) => (plugins.password_sources.get(index), "Cannot load the password file. Check readability, unique users and supported password hashes"),
            AuthenticationSource::OAuth2Mapping(error)=>return mapping_error(&oauth_source,"OAuth2 user mapping",error),
            AuthenticationSource::JwtKey => (jwt_source.as_ref(), "Cannot prepare JWT verification keys or TLS roots"),
            AuthenticationSource::JwtMapping(error) => return mapping_error(&jwt_mapping_source, "JWT user mapping", error),
            AuthenticationSource::Groups => (plugins.group_source.as_ref(), "Cannot load the group file. Check readability and group records"),
            AuthenticationSource::InsecureMapping(error) => return mapping_error(&insecure_source, "INSECURE user mapping", error),
            AuthenticationSource::PasswordMapping(error) => return mapping_error(&password_source, "PASSWORD user mapping", error),
        };
        input.error(source.unwrap_or(&methods_source), DiagnosticKind::InvalidValue, Some(reason))
    })
}

fn jwt_config(
    input: &mut RoleDirectory,
    selected: bool,
    mapping: Mapping,
) -> Result<(Option<JwtConfig>, Option<Source>), Diagnostic> {
    const KEY: &str = "http-server.authentication.jwt.key-file";
    let mut take = |key| -> Result<_, Diagnostic> {
        let declaration = public_declaration(key);
        let Some(value) = input.take_public(declaration)? else {
            return Ok(None);
        };
        if !selected {
            return Err(input.error(
                &value.source,
                DiagnosticKind::WrongBinding,
                Some("Select JWT authentication"),
            ));
        }
        if value.as_str().is_empty() {
            return Err(invalid(input, &value, "Expected a nonempty JWT setting"));
        }
        input.record_value(key, &value, RuntimeState::Redacted, declaration.description);
        Ok(Some(value))
    };
    let key = take(KEY)?;
    let required_issuer =
        take("http-server.authentication.jwt.required-issuer")?.map(|v| v.as_str().to_owned());
    let required_audience =
        take("http-server.authentication.jwt.required-audience")?.map(|v| v.as_str().to_owned());
    let principal_field = take("http-server.authentication.jwt.principal-field")?
        .map_or_else(|| "sub".into(), |v| v.as_str().to_owned());
    if !selected {
        return Ok((None, None));
    }
    let value = key.ok_or_else(|| {
        input.error(
            &input.source(FilePurpose::Server, KEY),
            DiagnosticKind::MissingValue,
            Some("JWT requires a verification key source"),
        )
    })?;
    let raw = value.as_str();
    let key = if raw.starts_with("http://") || raw.starts_with("https://") {
        let url =
            url::Url::parse(raw).map_err(|_| invalid(input, &value, "Expected a JWKS URL"))?;
        JwtKeySource::Remote(url)
    } else if raw.contains("${KID}") {
        JwtKeySource::Template(input.loader_path(raw))
    } else {
        JwtKeySource::Static(input.loader_path(raw))
    };
    Ok((
        Some(JwtConfig {
            key,
            required_issuer,
            required_audience,
            principal_field,
            mapping,
        }),
        Some(value.source),
    ))
}

fn mapping(
    input: &mut RoleDirectory,
    method: &str,
    selected: bool,
) -> Result<(Mapping, Option<Source>), Diagnostic> {
    let mut result = (Mapping::Identity, None);
    for kind in ["file", "pattern"] {
        let key = format!("http-server.authentication.{method}.user-mapping.{kind}");
        if let Some(value) = input.take_public(public_declaration(&key))? {
            if !selected {
                return Err(input.error(
                    &value.source,
                    DiagnosticKind::WrongBinding,
                    Some("Select the matching authentication method"),
                ));
            }
            if value.as_str().is_empty() || result.1.is_some() {
                return Err(invalid(
                    input,
                    &value,
                    "Select exactly one nonempty user mapping file or pattern",
                ));
            }
            input.record_value(&key, &value, RuntimeState::Redacted, "User mapping");
            let mapping = if kind == "file" {
                Mapping::File(input.loader_path(value.as_str()))
            } else {
                Mapping::Pattern(value.as_str().to_owned())
            };
            result = (mapping, Some(value.source));
        }
    }
    Ok(result)
}

pub(super) fn refresh_interval(raw: &str, minimum_ms: u32) -> Option<Duration> {
    let duration = parse_duration(raw).ok()?;
    // Compare the original duration before rounding to the scheduling unit.
    let factor = match duration.unit() {
        "ns" => 0.000_001,
        "us" => 0.001,
        "ms" => 1.0,
        "s" => 1_000.0,
        "m" => 60_000.0,
        "h" => 3_600_000.0,
        "d" => 86_400_000.0,
        _ => unreachable!("frozen duration parser units"),
    };
    if duration.value() * factor < f64::from(minimum_ms) {
        return None;
    }
    Some(Duration::from_millis(duration.round_millis().ok()?))
}

#[cfg(test)]
mod tests;
