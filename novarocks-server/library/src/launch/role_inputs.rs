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

use std::fmt::Display;
use std::net::IpAddr;

use anyhow::Result;
use novarocks_config_value::{parse_boolean, parse_list};
use novarocks_http_access::{ForwardedPolicy, WORKER_ANNOUNCE_PATH};
use novarocks_rpc_trust::{DeploymentId, RpcTransportMode};
use novarocks_types::{ClusterRole, ReferenceHost, RpcEndpoint};

use super::WorkerRpcListeners;
use crate::app_config::{
    NovaRocksConfig, RpcTrustConfig, RpcTrustTransportConfig, StandaloneServerConfig,
    role_settings::{
        apply_query_settings, invalid, public_bool, public_default, public_record, scalar,
    },
};
use crate::deployment_config::{
    DISCOVERY_URI, DefaultPolicy, DefaultSource, DiagnosticKind, FilePurpose, Impact,
    RoleDirectory, RoleValue, RuntimeState, declared, public_declaration,
};
use crate::rpc_trust::address::{
    NodeAddressOrigin, NodeAddressSelection, NodeAddressSource, select_node_address,
};
use crate::rpc_trust::{PEM_CERTIFICATE_CHAIN, PEM_PRIVATE_KEY, PEM_TRUST_ROOTS, PemSources};

#[derive(Clone)]
pub(crate) struct RoleHttpConfig {
    pub environment: String,
    pub installation_id: String,
    pub reference_host: ReferenceHost,
    pub bind_ip: IpAddr,
    pub forwarded: ForwardedPolicy,
    pub management_read_enabled: bool,
}

pub(super) struct RoleEndpoints {
    pub http: RoleHttpConfig,
    pub worker_rpc: Option<WorkerRpcEndpoints>,
    pub discovery_announce_urls: Vec<url::Url>,
    pub pem_sources: PemSources,
}

pub(super) struct WorkerRpcEndpoints {
    pub listeners: WorkerRpcListeners,
    pub published: (RpcEndpoint, RpcEndpoint),
}

pub(super) fn apply_endpoints(
    input: &mut RoleDirectory,
    config: &mut NovaRocksConfig,
) -> Result<RoleEndpoints> {
    let role = input.role();
    let environment = required_public(input, "node.environment")?;
    let domain = DeploymentId::from_node_environment(environment.as_str()).map_err(|_| {
        invalid(
            input,
            &environment,
            "Expected a lowercase Trino environment name",
        )
    })?;
    public_record(
        input,
        "node.environment",
        &environment,
        environment.as_str(),
        "Trino environment name",
    );
    let installation_id = match input.take_public(public_declaration("node.id"))? {
        Some(value) => {
            if !value
                .as_str()
                .as_bytes()
                .first()
                .is_some_and(u8::is_ascii_alphanumeric)
                || !value
                    .as_str()
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || b"_-".contains(&byte))
            {
                return Err(invalid(input, &value, "Expected a Trino installation ID").into());
            }
            public_record(
                input,
                "node.id",
                &value,
                value.as_str(),
                "Public installation ID",
            );
            value.as_str().to_owned()
        }
        None => {
            let id = uuid::Uuid::now_v7().to_string();
            input.record_default(
                FilePurpose::Server,
                "node.id",
                RuntimeState::Effective(id.clone()),
                DefaultSource::DerivedByOwner,
                "Generated installation ID",
            );
            id
        }
    };
    input.report_mut().node.clone_from(&installation_id);
    input.record_default(
        FilePurpose::Sidecar,
        "novarocks.effective.internal-communication-domain",
        RuntimeState::Effective(domain.as_str().to_owned()),
        DefaultSource::DerivedByOwner,
        "Deployment JWT, RPC key derivation and membership domain",
    );
    let address = select_address(input)?;
    let public_port = input.take_public(public_declaration("http-server.http.port"))?;
    config.server.http_port = match public_port {
        Some(value) => {
            let port: u16 = scalar(input, &value, "Expected an HTTP port between 0 and 65535")?;
            public_record(
                input,
                "http-server.http.port",
                &value,
                port,
                "Primary HTTP port, or 0 for OS allocation",
            );
            port
        }
        None => {
            public_default(input, "http-server.http.port", 8080, "Primary HTTP port");
            8080
        }
    };
    let worker_rpc = worker_rpc_endpoints(input, &address)?;
    let (forwarded, management_read_enabled) = http_policy(input)?;
    let port = sidecar(input, "novarocks.local-client.port", "Loopback SQL port")?;
    let user = input.take_sidecar(declared(
        FilePurpose::Sidecar,
        "novarocks.local-client.user",
    ))?;
    let time_zone = input.take_sidecar(declared(
        FilePurpose::Sidecar,
        "novarocks.local-client.default-time-zone",
    ))?;
    if role == ClusterRole::Fe {
        let mut local = StandaloneServerConfig {
            trino_port: port.ok_or_else(|| missing(input, "novarocks.local-client.port", false))?,
            ..Default::default()
        };
        if let Some(value) = user {
            if value.as_str().trim().is_empty() {
                return Err(invalid(input, &value, "The loopback user must not be empty").into());
            }
            public_record(
                input,
                "novarocks.local-client.user",
                &value,
                value.as_str(),
                "Loopback SQL user",
            );
            local.user = value.as_str().to_owned();
        } else {
            fixed(
                input,
                "novarocks.local-client.user",
                &local.user,
                "Loopback SQL user",
            );
        }
        if let Some(value) = time_zone {
            local.trino_default_time_zone = value.as_str().to_owned();
            local
                .validated_trino_time_zone()
                .map_err(|_| invalid(input, &value, "Invalid SQL time zone"))?;
            public_record(
                input,
                "novarocks.local-client.default-time-zone",
                &value,
                value.as_str(),
                "SQL time zone",
            );
        } else {
            fixed(
                input,
                "novarocks.local-client.default-time-zone",
                &local.trino_default_time_zone,
                "SQL time zone",
            );
        }
        config.prepared_session_defaults = Some(apply_query_settings(input, &mut local)?);
        config.standalone_server = Some(local);
    }

    let shared_secret = required_public(input, "internal-communication.shared-secret")?;
    if shared_secret.as_str().len() < 32 {
        return Err(invalid(
            input,
            &shared_secret,
            "Shared secret must contain at least 32 UTF-8 bytes",
        )
        .into());
    }
    input.record_value(
        "internal-communication.shared-secret",
        &shared_secret,
        RuntimeState::Redacted,
        "Deployment authentication material",
    );
    let transport = input.take_sidecar(declared(
        FilePurpose::Sidecar,
        "novarocks.internal-communication.transport",
    ))?;
    let mode = match &transport {
        Some(value) => match value.as_str() {
            "h2c" => RpcTransportMode::Disabled,
            "automatic" => RpcTransportMode::Automatic,
            "pem" => RpcTransportMode::Pem,
            _ => return Err(invalid(input, value, "Expected h2c, automatic or pem").into()),
        },
        None => RpcTransportMode::Disabled,
    };
    let discovery_announce_urls = discovery_announce_urls(input, mode)?;
    if let Some(value) = transport {
        public_record(
            input,
            "novarocks.internal-communication.transport",
            &value,
            value.as_str(),
            "RPC transport",
        );
    } else {
        fixed(
            input,
            "novarocks.internal-communication.transport",
            "h2c",
            "RPC transport",
        );
    }
    let mut material = RpcTrustTransportConfig {
        mode,
        certificate_chain_path: None,
        private_key_path: None,
        trust_roots_path: None,
    };
    let mut pem_sources = PemSources::new();
    for (key, destination) in [
        (PEM_CERTIFICATE_CHAIN, &mut material.certificate_chain_path),
        (PEM_PRIVATE_KEY, &mut material.private_key_path),
        (PEM_TRUST_ROOTS, &mut material.trust_roots_path),
    ] {
        let value = input.take_sidecar(declared(FilePurpose::Sidecar, key))?;
        let required =
            mode == RpcTransportMode::Pem && (role == ClusterRole::Be || key == PEM_TRUST_ROOTS);
        if required {
            let value = value.ok_or_else(|| missing(input, key, false))?;
            if value.as_str().is_empty() {
                return Err(invalid(input, &value, "A PEM file path must not be empty").into());
            }
            let path = input.resolve_etc_path(&value).path().to_owned();
            pem_sources.insert(
                key,
                input.error(
                    &value.source,
                    DiagnosticKind::UnreadableFile(std::io::ErrorKind::Other),
                    Some("Read RPC PEM material"),
                ),
            );
            input.record_value(key, &value, RuntimeState::Redacted, "RPC PEM material path");
            *destination = Some(path);
        } else if let Some(value) = value {
            return Err(input
                .error(
                    &value.source,
                    DiagnosticKind::WrongBinding,
                    Some("Manual PEM files require novarocks.internal-communication.transport=pem"),
                )
                .into());
        }
    }
    config.native_trust = Some(RpcTrustConfig {
        deployment_id: domain.as_str().to_owned(),
        shared_secret: novarocks_secret::SecretValue::new(shared_secret.as_str().to_owned()),
        transport: material,
    });
    Ok(RoleEndpoints {
        http: RoleHttpConfig {
            environment: environment.as_str().to_owned(),
            installation_id,
            reference_host: address.reference_host,
            bind_ip: address.http_bind_ip,
            forwarded,
            management_read_enabled,
        },
        worker_rpc,
        discovery_announce_urls,
        pem_sources,
    })
}

fn worker_rpc_endpoints(
    input: &mut RoleDirectory,
    address: &NodeAddressSelection,
) -> Result<Option<WorkerRpcEndpoints>> {
    let data_key = "novarocks.internal-communication.port";
    let control_key = "novarocks.internal-communication.control-port";
    let data_advertise_key = "novarocks.internal-communication.advertise-port";
    let control_advertise_key = "novarocks.internal-communication.advertise-control-port";
    let data_port = sidecar(input, data_key, "Data RPC listen port")?;
    let control_port = sidecar(input, control_key, "Control RPC listen port")?;
    let data_advertise = sidecar(input, data_advertise_key, "Advertised Data RPC port")?;
    let control_advertise = sidecar(input, control_advertise_key, "Advertised Control RPC port")?;
    if input.role() == ClusterRole::Fe {
        return Ok(None);
    }
    let data_port =
        data_port.unwrap_or_else(|| fixed_listen_port(input, data_key, "Data RPC listen port"));
    let control_port = control_port
        .unwrap_or_else(|| fixed_listen_port(input, control_key, "Control RPC listen port"));
    if data_port == control_port {
        return Err(input.error(
            &input.source(FilePurpose::Sidecar, control_key),
            DiagnosticKind::InvalidValue,
            Some("Worker Control listen port must differ from novarocks.internal-communication.port"),
        ).into());
    }
    let data_advertise = data_advertise.unwrap_or_else(|| {
        report_listen_port_default(
            input,
            data_advertise_key,
            data_port,
            "Advertised Data RPC port",
        );
        data_port
    });
    let control_advertise = control_advertise.unwrap_or_else(|| {
        report_listen_port_default(
            input,
            control_advertise_key,
            control_port,
            "Advertised Control RPC port",
        );
        control_port
    });
    if data_advertise == control_advertise {
        return Err(input.error(
            &input.source(FilePurpose::Sidecar, control_advertise_key),
            DiagnosticKind::InvalidValue,
            Some("Worker advertised Control port must differ from novarocks.internal-communication.advertise-port"),
        ).into());
    }
    let data = RpcEndpoint::new(address.reference_host.clone(), data_advertise)
        .map_err(anyhow::Error::msg)?;
    let control = RpcEndpoint::new(address.reference_host.clone(), control_advertise)
        .map_err(anyhow::Error::msg)?;
    Ok(Some(WorkerRpcEndpoints {
        listeners: WorkerRpcListeners {
            bind_ip: address.rpc_bind_ip,
            data_port,
            control_port,
        },
        published: (data, control),
    }))
}

fn fixed_listen_port(input: &mut RoleDirectory, key: &str, description: &'static str) -> u16 {
    let DefaultPolicy::Fixed(value) = declared(FilePurpose::Sidecar, key).default else {
        unreachable!("worker listen ports declare a fixed default");
    };
    let port = value
        .parse()
        .expect("worker listen port defaults are valid");
    fixed(input, key, port, description);
    port
}

fn report_listen_port_default(
    input: &mut RoleDirectory,
    key: &str,
    port: u16,
    description: &'static str,
) {
    input.record_default(
        FilePurpose::Sidecar,
        key,
        RuntimeState::Effective(port.to_string()),
        DefaultSource::DerivedByOwner,
        description,
    );
}

fn discovery_announce_urls(
    input: &mut RoleDirectory,
    transport: RpcTransportMode,
) -> Result<Vec<url::Url>> {
    let Some(value) = input.take_public(public_declaration(DISCOVERY_URI))? else {
        return if input.role() == ClusterRole::Be {
            Err(missing(input, DISCOVERY_URI, true))
        } else {
            Ok(Vec::new())
        };
    };
    let mut endpoints = Vec::new();
    for part in value.as_str().split(',') {
        let endpoint = parse_discovery_announce_url(part.trim()).ok_or_else(|| {
            invalid(
                input,
                &value,
                "Expected a nonempty list of absolute HTTP(S) URIs with a host and without userinfo, query or fragment",
            )
        })?;
        if input.role() == ClusterRole::Be
            && transport != RpcTransportMode::Disabled
            && endpoint.scheme() != "https"
        {
            return Err(invalid(
                input,
                &value,
                "Every worker discovery URI must use HTTPS when the RPC transport uses TLS",
            )
            .into());
        }
        if !endpoints.contains(&endpoint) {
            endpoints.push(endpoint);
        }
    }
    if input.role() == ClusterRole::Fe {
        if input.defaulted_coordinator() {
            warn_coordinator(
                "discovery.uri has no runtime effect on a coordinator. coordinator defaults to true; worker directories must set coordinator=false.",
            );
        }
        input.record_value(
            DISCOVERY_URI,
            &value,
            RuntimeState::AcceptedNoEffect,
            "The coordinator validates the discovery URI syntax",
        );
        return Ok(Vec::new());
    }
    let effective = endpoints
        .iter()
        .map(url::Url::as_str)
        .collect::<Vec<_>>()
        .join(",");
    public_record(
        input,
        DISCOVERY_URI,
        &value,
        effective,
        "Worker HTTP announcement targets",
    );
    Ok(endpoints)
}

fn parse_discovery_announce_url(base: &str) -> Option<url::Url> {
    let (scheme, following) = base.split_once("://")?;
    if !(scheme.eq_ignore_ascii_case("http") || scheme.eq_ignore_ascii_case("https"))
        || base.contains(['?', '#', '\\'])
        || base
            .bytes()
            .any(|byte| byte.is_ascii_whitespace() || byte.is_ascii_control())
    {
        return None;
    }
    let authority = following.split('/').next()?;
    if authority.is_empty() || authority.contains('@') {
        return None;
    }
    if !base.match_indices('%').all(|(index, _)| {
        base.as_bytes()
            .get(index + 1..index + 3)
            .is_some_and(|bytes| bytes.iter().all(u8::is_ascii_hexdigit))
    }) {
        return None;
    }
    base.parse::<http::Uri>().ok()?;
    let mut endpoint = url::Url::parse(base).ok()?;
    endpoint.host()?;
    let path = format!(
        "{}{WORKER_ANNOUNCE_PATH}",
        endpoint.path().trim_end_matches('/')
    );
    endpoint.set_path(&path);
    Some(endpoint)
}

fn select_address(input: &mut RoleDirectory) -> Result<NodeAddressSelection> {
    let host = input.take_public(public_declaration("node.internal-address"))?;
    let source = input.take_public(public_declaration("node.internal-address-source"))?;
    let prefer_ipv6 = input.take_public(public_declaration("node.prefer-ipv6-address"))?;
    let bind_ip = input.take_public(public_declaration("node.bind-ip"))?;
    let rpc_bind_ip = input.take_sidecar(declared(
        FilePurpose::Sidecar,
        "novarocks.internal-communication.bind-ip",
    ))?;
    let source_setting = source
        .as_ref()
        .map(|value| scalar::<NodeAddressSource>(input, value, "Invalid node address source"))
        .transpose()?;
    let prefer = prefer_ipv6
        .as_ref()
        .map(|value| {
            parse_boolean(value.as_str())
                .map_err(|_| invalid(input, value, "Expected true or false"))
        })
        .transpose()?;
    let prefer = prefer.unwrap_or_else(|| {
        input
            .lookup_env("java.net.preferIPv6Address")
            .and_then(|value| value.into_string().ok())
            .is_some_and(|value| value.eq_ignore_ascii_case("true"))
    });
    let parse_ip = |value: &RoleValue| scalar(input, value, "Expected an IP literal");
    let selected = select_node_address(
        host.as_ref().map(RoleValue::as_str),
        source_setting,
        Some(prefer),
        bind_ip.as_ref().map(parse_ip).transpose()?,
        rpc_bind_ip.as_ref().map(parse_ip).transpose()?,
    ).map_err(|error| {
        if let Some(value) = &host {
            invalid(input, value, "Invalid RPC reference host; configure an addressable IP or DNS name").into()
        } else if let Some(value) = &source {
            invalid(input, value, "Cannot obtain a RPC reference host from the selected node address source; configure an addressable IP or DNS name").into()
        } else {
            error
        }
    })?;
    for (key, value, actual, description) in [
        (
            "node.internal-address",
            host,
            selected.reference_host.to_string(),
            "Public node address",
        ),
        (
            "node.bind-ip",
            bind_ip,
            selected.http_bind_ip.to_string(),
            "Primary HTTP bind address",
        ),
        (
            "novarocks.internal-communication.bind-ip",
            rpc_bind_ip,
            selected.rpc_bind_ip.to_string(),
            "RPC bind address",
        ),
    ] {
        if let Some(value) = &value {
            public_record(input, key, value, &actual, description);
        } else if key != "novarocks.internal-communication.bind-ip"
            || input.role() == ClusterRole::Be
        {
            input.record_default(
                if key.starts_with("novarocks.") {
                    FilePurpose::Sidecar
                } else {
                    FilePurpose::Server
                },
                key,
                RuntimeState::Effective(actual),
                DefaultSource::DerivedByOwner,
                description,
            );
        }
    }
    if let Some(value) = &source {
        let state = if selected.origin == NodeAddressOrigin::Explicit {
            RuntimeState::AcceptedNoEffect
        } else if value.is_sensitive() {
            RuntimeState::Redacted
        } else {
            RuntimeState::Effective(value.as_str().to_owned())
        };
        input.record_value(
            "node.internal-address-source",
            value,
            state,
            "Node address selection",
        );
    }
    if let Some(value) = &prefer_ipv6 {
        public_record(
            input,
            "node.prefer-ipv6-address",
            value,
            prefer,
            "Preferred automatic address family",
        );
    }
    Ok(selected)
}

fn http_policy(input: &mut RoleDirectory) -> Result<(ForwardedPolicy, bool)> {
    if !public_bool(
        input,
        "http-server.http.enabled",
        true,
        "Primary HTTP listener",
    )? {
        return Err(unsupported(
            input,
            "http-server.http.enabled",
            "Primary HTTP is required in this deployment mode",
        ));
    }
    let https = public_bool(
        input,
        "http-server.https.enabled",
        false,
        "Primary HTTPS listener",
    )?;
    let internal_https = public_bool(
        input,
        "internal-communication.https.required",
        false,
        "Trino internal HTTPS",
    )?;
    if internal_https && !https {
        return Err(unsupported(
            input,
            "internal-communication.https.required",
            "Trino internal HTTPS requires primary HTTPS",
        ));
    }
    if https {
        return Err(unsupported(
            input,
            "http-server.https.enabled",
            "Primary HTTPS requires support for the Trino SQL listener authentication and TLS",
        ));
    }
    for key in [
        "internal-communication.https.keystore.path",
        "internal-communication.https.keystore.key",
        "internal-communication.https.truststore.path",
        "internal-communication.https.truststore.key",
        "management.user",
    ] {
        if input.contains_public(key) {
            return Err(unsupported(
                input,
                key,
                "This setting requires authentication support on the Trino SQL listener",
            ));
        }
    }
    if let Some(value) = input.take_public(public_declaration("http-server.authentication.type"))? {
        let methods = parse_list(value.as_str());
        if !matches!(methods.as_slice(), [method] if method.eq_ignore_ascii_case("insecure")) {
            return Err(invalid(
                input,
                &value,
                "This authentication method is unavailable on the Trino SQL listener",
            )
            .into());
        }
        input.record_value(
            "http-server.authentication.type",
            &value,
            RuntimeState::AcceptedNoEffect,
            "HTTP admission follows the selected listener's access policy",
        );
    }
    let insecure = "http-server.authentication.allow-insecure-over-http";
    let management_read_enabled = if let Some(value) =
        input.take_public(public_declaration(insecure))?
    {
        let allow = parse_boolean(value.as_str())
            .map_err(|_| invalid(input, &value, "Expected true or false"))?;
        if allow || input.role() == ClusterRole::Fe {
            return Err(unsupported(
                input,
                insecure,
                "Explicit insecure HTTP authentication conflicts with the supported listener policy",
            ));
        }
        public_record(
            input,
            insecure,
            &value,
            false,
            "HTTP self-reported management identity disabled",
        );
        false
    } else {
        input.record_default(
            FilePurpose::Server,
            insecure,
            RuntimeState::AcceptedNoEffect,
            DefaultSource::FixedByOwner,
            "The primary listener permits self-reported identity for management reads only",
        );
        true
    };
    let forwards = "http-server.process-forwarded";
    let forwarded = match input.take_public(public_declaration(forwards))? {
        Some(value) => {
            let selected = match value.as_str().to_ascii_uppercase().as_str() {
                "REJECT" => ForwardedPolicy::Reject,
                "IGNORE" => ForwardedPolicy::Ignore,
                _ => {
                    return Err(invalid(
                        input,
                        &value,
                        "Expected REJECT or IGNORE; accepting forwarded headers requires a trusted ingress boundary",
                    )
                    .into());
                }
            };
            public_record(
                input,
                forwards,
                &value,
                value.as_str(),
                "Forwarded request header handling",
            );
            selected
        }
        None => {
            public_default(
                input,
                forwards,
                "REJECT",
                "Forwarded request header handling",
            );
            ForwardedPolicy::Reject
        }
    };
    if let Some(value) =
        input.take_public(public_declaration("node-scheduler.include-coordinator"))?
    {
        let include = parse_boolean(value.as_str())
            .map_err(|_| invalid(input, &value, "Expected true or false"))?;
        if include && input.role() == ClusterRole::Fe {
            warn_coordinator(
                "node-scheduler.include-coordinator=true has no effect. Deploy an independent worker to execute fragments.",
            );
        }
        input.record_value(
            "node-scheduler.include-coordinator",
            &value,
            RuntimeState::AcceptedNoEffect,
            "The coordinator does not execute fragments",
        );
    }
    Ok((forwarded, management_read_enabled))
}

fn warn_coordinator(message: &str) {
    eprintln!("Warning: {message}");
}

fn sidecar(input: &mut RoleDirectory, key: &str, description: &'static str) -> Result<Option<u16>> {
    input
        .take_sidecar(declared(FilePurpose::Sidecar, key))?
        .map(|value| {
            let parsed: u16 = scalar(input, &value, "Invalid sidecar setting value")?;
            if key.starts_with("novarocks.internal-communication.") && parsed == 0 {
                return Err(invalid(input, &value, "A RPC port must be nonzero").into());
            }
            public_record(input, key, &value, parsed, description);
            Ok(parsed)
        })
        .transpose()
}

fn fixed(input: &mut RoleDirectory, key: &str, default: impl Display, description: &'static str) {
    input.record_default(
        FilePurpose::Sidecar,
        key,
        RuntimeState::Effective(default.to_string()),
        DefaultSource::FixedByOwner,
        description,
    );
}

fn required_public(input: &mut RoleDirectory, key: &str) -> Result<RoleValue> {
    input
        .take_public(public_declaration(key))?
        .ok_or_else(|| missing(input, key, true))
}

fn missing(input: &RoleDirectory, key: &str, public: bool) -> anyhow::Error {
    input
        .error(
            &input.source(
                if public {
                    FilePurpose::Server
                } else {
                    FilePurpose::Sidecar
                },
                key,
            ),
            DiagnosticKind::MissingValue,
            Some("The selected role requires this setting"),
        )
        .into()
}

fn unsupported(input: &RoleDirectory, key: &str, reason: &'static str) -> anyhow::Error {
    input
        .error(
            input
                .observed_public_source(key)
                .unwrap_or(&input.source(FilePurpose::Server, key)),
            DiagnosticKind::Unsupported(Impact::Security),
            Some(reason),
        )
        .into()
}
