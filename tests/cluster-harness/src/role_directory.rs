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

use std::{
    fs,
    path::{Path, PathBuf},
};

use anyhow::{Context, Result, ensure};

use crate::{
    ClusterProcessRole, CrossProcessConfigOverlay, CrossProcessRuntime, LaunchProfile,
    PreparedRpcTrustFixture, RoleFile, RoleOverride, RoleTarget, RpcTrustFixtureMode,
    SYSTEM_RPC_TRUST_SECRET_ENV,
    preconfigured_catalog::{java_properties, launcher_property_value},
    role_catalog_directory, stage_role_catalogs,
};

impl RoleTarget {
    fn matches(self, role: ClusterProcessRole, index: usize) -> bool {
        match self {
            Self::Fe => role == ClusterProcessRole::Coordinator,
            Self::AllBe => role == ClusterProcessRole::Worker,
            Self::Be(target) => role == ClusterProcessRole::Worker && target == index,
        }
    }
}

impl RoleFile {
    fn path(&self) -> Result<PathBuf> {
        Ok(match self {
            Self::Node => "node.properties".into(),
            Self::Config => "config.properties".into(),
            Self::PasswordAuthenticator => "password-authenticator.properties".into(),
            Self::GroupProvider => "group-provider.properties".into(),
            Self::Log => "log.properties".into(),
            Self::Sidecar => "novarocks.properties".into(),
            Self::Secrets => "secrets.toml".into(),
            Self::Catalog(name) => {
                ensure!(
                    !name.is_empty()
                        && name.bytes().all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-')),
                    "catalog property override requires a catalog name"
                );
                PathBuf::from("catalog").join(format!("{name}.properties"))
            }
        })
    }
}

pub(crate) fn validate_overlay(
    overlay: &CrossProcessConfigOverlay,
    cluster_size: usize,
) -> Result<()> {
    for target in overlay
        .role_overrides
        .iter()
        .map(|item| item.target)
        .chain(overlay.catalogs.iter().map(|(target, _)| *target))
    {
        if let RoleTarget::Be(index) = target {
            ensure!(
                index < cluster_size,
                "backend config index {index} is outside cluster size {cluster_size}"
            );
        }
    }
    for item in &overlay.role_overrides {
        let reserved = match item.file {
            RoleFile::Node => matches!(
                item.key.as_str(),
                "node.data-dir" | "node.internal-address" | "node.bind-ip" | "node.environment"
            ),
            RoleFile::Config => matches!(
                item.key.as_str(),
                "http-server.http.port" | "discovery.uri" | "internal-communication.shared-secret"
            ),
            RoleFile::Sidecar => item.key.starts_with("novarocks.internal-communication."),
            _ => false,
        };
        ensure!(
            !reserved,
            "role config override cannot modify harness-owned property {}",
            item.key
        );
    }
    Ok(())
}

pub(crate) struct RoleDirectoryInput<'a> {
    pub template: &'a Path,
    pub runtime: &'a CrossProcessRuntime,
    pub runtime_dir: &'a Path,
    pub overlay: &'a CrossProcessConfigOverlay,
    pub rpc_trust: &'a PreparedRpcTrustFixture,
    pub profile: LaunchProfile,
    pub discovery_uri: Option<&'a str>,
}

impl RoleDirectoryInput<'_> {
    pub fn write(
        &self,
        role: ClusterProcessRole,
        index: usize,
        advertised: Option<(u16, u16)>,
    ) -> Result<(PathBuf, Option<PathBuf>)> {
        let profile = &self.rpc_trust.fixture.primary;
        if profile.primary_https() {
            ensure!(
                !self.overlay.role_overrides.iter().any(|item| {
                    item.file == RoleFile::Config && item.key == "http-server.https.port"
                }),
                "primary HTTPS port is reserved by the harness"
            );
        }
        let coordinator = role == ClusterProcessRole::Coordinator;
        let role_base = self.template.join(if coordinator { "fe" } else { "be" });
        let root = role_catalog_directory(self.runtime_dir, role, index);
        fs::create_dir_all(
            root.parent()
                .context("role template output has no parent")?,
        )?;
        copy_template(&role_base, &root)?;

        let node = if coordinator {
            "fe".to_owned()
        } else {
            format!("be-{index}")
        };
        let host = self.rpc_trust.fixture.advertise_host();
        let data = self.runtime_dir.join("data").join(&node);
        for (key, value) in [
            ("node.id", node),
            ("node.data-dir", path_value(&data)?),
            (
                "node.environment",
                self.rpc_trust.fixture.deployment_id.clone(),
            ),
            ("node.internal-address", host.to_owned()),
            ("node.bind-ip", "127.0.0.1".to_owned()),
        ] {
            set(&root, &RoleFile::Node, key, Some(&value))?;
        }
        set(
            &root,
            &RoleFile::Config,
            "internal-communication.shared-secret",
            Some(&format!("${{ENV:{SYSTEM_RPC_TRUST_SECRET_ENV}}}")),
        )?;
        let scheme = if profile.primary_https() {
            "https"
        } else {
            "http"
        };
        let direct_discovery_uri = format!("{scheme}://127.0.0.1:{}", self.runtime.fe_trino_port);
        if coordinator && profile.external_clients() {
            set(&root, &RoleFile::Node, "node.bind-ip", Some("0.0.0.0"))?;
        }
        let discovery_uri = self.discovery_uri.unwrap_or(&direct_discovery_uri);
        set(
            &root,
            &RoleFile::Config,
            "discovery.uri",
            (!coordinator).then_some(discovery_uri),
        )?;
        if coordinator && self.discovery_uri.is_some() {
            set(
                &root,
                &RoleFile::Config,
                "http-server.process-forwarded",
                Some("IGNORE"),
            )?;
        }

        let http = if coordinator {
            ensure!(
                advertised.is_none(),
                "only a backend can advertise proxy ports"
            );
            self.runtime.fe_trino_port
        } else {
            let be = &self.runtime.be[index];
            sidecar(
                &root,
                "novarocks.internal-communication.control-port",
                be.control_grpc,
            )?;
            sidecar(&root, "novarocks.internal-communication.port", be.grpc)?;
            if let Some((data, control)) = advertised {
                ensure!(
                    data != 0 && control != 0,
                    "backend proxy ports must be nonzero"
                );
                sidecar(
                    &root,
                    "novarocks.internal-communication.advertise-port",
                    data,
                )?;
                sidecar(
                    &root,
                    "novarocks.internal-communication.advertise-control-port",
                    control,
                )?;
            }
            be.http
        };
        set(
            &root,
            &RoleFile::Config,
            if profile.primary_https() {
                "http-server.https.port"
            } else {
                "http-server.http.port"
            },
            Some(&http.to_string()),
        )?;

        if let crate::PrimaryFixture::BearerHttps { dual, .. }
        | crate::PrimaryFixture::PasswordHttps { dual, .. } = profile
        {
            set(
                &root,
                &RoleFile::Config,
                "http-server.http.port",
                dual.then_some("0"),
            )?;
        }
        let mode = self.rpc_trust.fixture.mode();
        let transport = match mode {
            RpcTrustFixtureMode::Plaintext => "h2c",
            _ => mode.config_mode(),
        };
        sidecar(
            &root,
            "novarocks.internal-communication.transport",
            transport,
        )?;
        for (key, path) in [
            (
                "novarocks.internal-communication.tls.certificate-chain-path",
                &self.rpc_trust.pem_paths.certificate_chain,
            ),
            (
                "novarocks.internal-communication.tls.private-key-path",
                &self.rpc_trust.pem_paths.private_key,
            ),
            (
                "novarocks.internal-communication.tls.trust-roots-path",
                &self.rpc_trust.pem_paths.trust_roots,
            ),
        ] {
            let client_roots = key == "novarocks.internal-communication.tls.trust-roots-path";
            let path = (mode == RpcTrustFixtureMode::Pem && (!coordinator || client_roots))
                .then(|| path_value(path))
                .transpose()?;
            set(&root, &RoleFile::Sidecar, key, path.as_deref())?;
        }

        apply_overlay(&root, self.overlay, role, index)?;
        let log = read_setting(&root, &RoleFile::Config, "log.path")?
            .map(|path| self.runtime_dir.join(path))
            .or_else(|| {
                (coordinator && self.profile == LaunchProfile::FaultScenario)
                    .then(|| self.runtime_dir.join("fe-server-log/novarocks.INFO"))
            });
        if let Some(log) = &log {
            set(
                &root,
                &RoleFile::Config,
                "log.path",
                Some(&path_value(log)?),
            )?;
        }
        Ok((root, log))
    }
}

fn copy_template(source: &Path, destination: &Path) -> Result<()> {
    fs::create_dir(destination)
        .with_context(|| format!("create role directory {}", destination.display()))?;
    let entries =
        fs::read_dir(source).with_context(|| format!("read role template {}", source.display()))?;
    for entry in entries {
        let entry = entry?;
        let kind = entry.file_type()?;
        let path = destination.join(entry.file_name());
        if kind.is_dir() {
            copy_template(&entry.path(), &path)?;
        } else {
            ensure!(
                kind.is_file(),
                "role template entry must be a regular file: {}",
                entry.path().display()
            );
            fs::write(path, fs::read(entry.path())?)?;
        }
    }
    Ok(())
}

fn apply_overlay(
    root: &Path,
    overlay: &CrossProcessConfigOverlay,
    role: ClusterProcessRole,
    index: usize,
) -> Result<()> {
    // A backend-specific overlay follows the common backend overlay.
    for target in [
        if role == ClusterProcessRole::Coordinator {
            RoleTarget::Fe
        } else {
            RoleTarget::AllBe
        },
        RoleTarget::Be(index),
    ] {
        if !target.matches(role, index) {
            continue;
        }
        for (_, catalog) in overlay
            .catalogs
            .iter()
            .filter(|(candidate, _)| *candidate == target)
        {
            stage_role_catalogs(root, catalog)?;
        }
        for RoleOverride {
            file, key, value, ..
        } in overlay
            .role_overrides
            .iter()
            .filter(|item| item.target == target)
        {
            set(root, file, key, value.as_deref())?;
        }
    }
    Ok(())
}

fn path_value(path: &Path) -> Result<String> {
    path.to_str()
        .map(ToOwned::to_owned)
        .context("role runtime path must be UTF-8")
}

fn sidecar(root: &Path, key: &str, value: impl ToString) -> Result<()> {
    set(root, &RoleFile::Sidecar, key, Some(&value.to_string()))
}

pub(crate) fn set_node_id(root: &Path, node_id: &str) -> Result<()> {
    set(root, &RoleFile::Node, "node.id", Some(node_id))
}

fn set(root: &Path, file: &RoleFile, key: &str, value: Option<&str>) -> Result<()> {
    let path = root.join(file.path()?);
    let previous = read_optional(&path)?;
    let updated = if matches!(file, RoleFile::Secrets) {
        edit_secret_provider(&previous, key, value)?
    } else {
        let assignment = value.map(|value| {
            if matches!(file, RoleFile::Node) {
                format!("{key}={}\n", launcher_property_value(value))
            } else {
                java_properties(&[(key.to_owned(), value.to_owned())].into())
            }
        });
        replace_property(&previous, key, assignment.as_deref())
    };
    if updated != previous {
        fs::create_dir_all(path.parent().context("role file has no parent")?)?;
        fs::write(path, updated)?;
    }
    Ok(())
}

fn read_optional(file: &Path) -> Result<Vec<u8>> {
    match fs::read(file) {
        Ok(bytes) => Ok(bytes),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(Vec::new()),
        Err(error) => {
            Err(error).with_context(|| format!("read role template file {}", file.display()))
        }
    }
}

pub(crate) fn read_setting(root: &Path, file: &RoleFile, key: &str) -> Result<Option<String>> {
    let source = read_optional(&root.join(file.path()?))?;
    Ok(source
        .split(|&byte| byte == b'\n')
        .filter_map(property_fields)
        .rfind(|(candidate, _)| decode_property(candidate) == key)
        .map(|(_, value)| decode_property(value.trim_ascii_end())))
}

fn property_fields(line: &[u8]) -> Option<(&[u8], &[u8])> {
    let line = line.trim_ascii_start();
    if line.is_empty() || matches!(line[0], b'#' | b'!') {
        return None;
    }
    let mut escaped = false;
    let end = line
        .iter()
        .position(|&byte| {
            let separator = !escaped && (byte.is_ascii_whitespace() || matches!(byte, b'=' | b':'));
            escaped = !escaped && byte == b'\\';
            separator
        })
        .unwrap_or(line.len());
    let value = line[end..].trim_ascii_start();
    let value = value
        .strip_prefix(b"=")
        .or_else(|| value.strip_prefix(b":"))
        .unwrap_or(value);
    Some((&line[..end], value.trim_ascii_start()))
}

fn decode_property(mut source: &[u8]) -> String {
    let mut decoded = Vec::with_capacity(source.len());
    while let Some((&byte, rest)) = source.split_first() {
        source = rest;
        if byte != b'\\' {
            decoded.push(byte);
            continue;
        }
        let Some((&escaped, rest)) = source.split_first() else {
            decoded.push(byte);
            break;
        };
        source = rest;
        if escaped == b'u'
            && let Some(hex) = source.get(..4)
            && let Ok(hex) = std::str::from_utf8(hex)
            && let Ok(unit) = u16::from_str_radix(hex, 16)
            && let Some(character) = char::from_u32(u32::from(unit))
        {
            let mut bytes = [0; 4];
            decoded.extend_from_slice(character.encode_utf8(&mut bytes).as_bytes());
            source = &source[4..];
            continue;
        }
        decoded.push(match escaped {
            b't' => b'\t',
            b'n' => b'\n',
            b'r' => b'\r',
            b'f' => b'\x0c',
            other => other,
        });
    }
    String::from_utf8_lossy(&decoded).into_owned()
}

fn replace_property(source: &[u8], key: &str, assignment: Option<&str>) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(source.len() + assignment.map_or(0, str::len));
    let mut continuation = false;
    let mut remove = false;
    for line in source.split_inclusive(|&byte| byte == b'\n') {
        if !continuation {
            remove = property_fields(line)
                .is_some_and(|(candidate, _)| decode_property(candidate) == key);
        }
        if !remove {
            bytes.extend_from_slice(line);
        }
        continuation = line
            .trim_ascii_end()
            .iter()
            .rev()
            .take_while(|&&byte| byte == b'\\')
            .count()
            % 2
            == 1;
    }
    if let Some(assignment) = assignment {
        if !bytes.is_empty() && !bytes.ends_with(b"\n") {
            bytes.push(b'\n');
        }
        bytes.extend_from_slice(assignment.as_bytes());
    }
    bytes
}

fn edit_secret_provider(source: &[u8], key: &str, value: Option<&str>) -> Result<Vec<u8>> {
    let (table, key) = key
        .split_once('.')
        .context("secrets override requires a provider and key")?;
    ensure!(
        !table.is_empty() && !key.is_empty(),
        "secrets override requires a provider and key"
    );
    for name in [table, key] {
        ensure!(
            name.bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-' | b'.')),
            "invalid secrets provider override key"
        );
    }
    let document = std::str::from_utf8(source).context("secrets configuration must be UTF-8")?;
    let header = format!("[{table}]");
    let mut lines = document.split_inclusive('\n').peekable();
    let mut result = String::new();
    let mut found = false;
    while let Some(line) = lines.next() {
        result.push_str(line);
        if line.trim() == header {
            found = true;
            let mut section = String::new();
            while let Some(line) = lines.next_if(|line| !line.trim_start().starts_with('[')) {
                section.push_str(line);
            }
            let value = value
                .map(|value| -> Result<String> {
                    Ok(format!("{key} = {}\n", serde_json::to_string(value)?))
                })
                .transpose()?;
            if !result.ends_with('\n') {
                result.push('\n');
            }
            result.push_str(std::str::from_utf8(&replace_property(
                section.as_bytes(),
                key,
                value.as_deref(),
            ))?);
        }
    }
    if !found && let Some(value) = value {
        if !result.is_empty() && !result.ends_with('\n') {
            result.push('\n');
        }
        result.push_str(&format!(
            "{header}\n{key} = {}\n",
            serde_json::to_string(value)?
        ));
    }
    Ok(result.into_bytes())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{BePorts, RpcTrustFixture};

    fn test_template() -> PathBuf {
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../../tools/ci/fixtures/system-scenarios-base")
    }

    #[test]
    fn role_templates_keep_unrelated_files_and_isolate_indexed_overrides() {
        let work = tempfile::tempdir().unwrap();
        let template = work.path().join("template");
        copy_template(&test_template(), &template).unwrap();
        fs::write(template.join("be/auxiliary"), b"unchanged role input\n").unwrap();
        let mut overlay = CrossProcessConfigOverlay::default();
        let threads = "novarocks.runtime.data-runtime-worker-threads";
        overlay.set(RoleTarget::Be(1), RoleFile::Sidecar, threads, "4");
        overlay.set(RoleTarget::AllBe, RoleFile::Sidecar, threads, "3");
        overlay.set(RoleTarget::AllBe, RoleFile::Log, "io.trino", "INFO");
        overlay.delete(RoleTarget::Be(1), RoleFile::Log, "io.trino");
        let fixture = work.path().join("catalog-fixture");
        fs::create_dir_all(fixture.join("catalog")).unwrap();
        fs::write(
            fixture.join("catalog/lake.properties"),
            b"connector.name=iceberg\n",
        )
        .unwrap();
        overlay.install_catalogs(RoleTarget::Be(1), &fixture);
        overlay.set(
            RoleTarget::Be(1),
            RoleFile::Catalog("lake".into()),
            "iceberg.catalog.type",
            "rest",
        );
        validate_overlay(&overlay, 2).unwrap();
        let runtime = CrossProcessRuntime {
            fe_trino_port: 12,
            fe_http_port: 12,
            be: vec![
                BePorts {
                    http: 14,
                    grpc: 15,
                    control_grpc: 16,
                },
                BePorts {
                    http: 17,
                    grpc: 18,
                    control_grpc: 19,
                },
            ],
        };
        let fixture = RpcTrustFixture::default()
            .with_deployment_id("harness_test")
            .unwrap();
        let trust = PreparedRpcTrustFixture::prepare(fixture, work.path()).unwrap();
        let input = RoleDirectoryInput {
            template: &template,
            runtime: &runtime,
            runtime_dir: work.path(),
            overlay: &overlay,
            rpc_trust: &trust,
            discovery_uri: None,
            profile: LaunchProfile::FaultScenario,
        };
        let (fe, log) = input
            .write(ClusterProcessRole::Coordinator, 0, None)
            .unwrap();
        let (be0, _) = input.write(ClusterProcessRole::Worker, 0, None).unwrap();
        let (be1, _) = input
            .write(ClusterProcessRole::Worker, 1, Some((21, 22)))
            .unwrap();
        let config = |path, file, key| read_setting(path, &file, key).unwrap();
        assert_eq!(
            config(&fe, RoleFile::Config, "http-server.http.port").as_deref(),
            Some("12")
        );
        assert_eq!(
            config(
                &be1,
                RoleFile::Sidecar,
                "novarocks.internal-communication.port"
            )
            .as_deref(),
            Some("18")
        );
        assert_eq!(
            config(
                &be1,
                RoleFile::Sidecar,
                "novarocks.internal-communication.advertise-port"
            )
            .as_deref(),
            Some("21")
        );
        assert_eq!(
            config(&be1, RoleFile::Node, "node.environment").as_deref(),
            Some("harness_test")
        );
        assert_eq!(
            config(&be0, RoleFile::Sidecar, threads).as_deref(),
            Some("3")
        );
        assert_eq!(
            config(&be1, RoleFile::Sidecar, threads).as_deref(),
            Some("4")
        );
        assert_eq!(
            config(&be0, RoleFile::Log, "io.trino").as_deref(),
            Some("INFO")
        );
        assert_eq!(config(&be1, RoleFile::Log, "io.trino"), None);
        assert_eq!(
            config(&be0, RoleFile::Config, "catalog.management").as_deref(),
            Some("dynamic")
        );
        assert_eq!(
            config(&be1, RoleFile::Config, "catalog.management").as_deref(),
            Some("static")
        );
        assert_eq!(
            config(
                &be1,
                RoleFile::Catalog("lake".into()),
                "iceberg.catalog.type"
            )
            .as_deref(),
            Some("rest")
        );
        assert_eq!(
            fs::read(be1.join("auxiliary")).unwrap(),
            b"unchanged role input\n"
        );
        assert!(!log.unwrap().exists());
        assert!(!work.path().join("data").exists());
    }

    #[test]
    fn validates_every_target_and_rejects_owned_keys_before_rendering() {
        for (file, key) in [
            (RoleFile::Node, "node.data-dir"),
            (RoleFile::Config, "http-server.http.port"),
            (
                RoleFile::Sidecar,
                "novarocks.internal-communication.control-port",
            ),
        ] {
            let mut overlay = CrossProcessConfigOverlay::default();
            overlay.delete(RoleTarget::Be(0), file, key);
            let err = validate_overlay(&overlay, 1).unwrap_err().to_string();
            assert!(err.contains(key));
        }
        let mut overlay = CrossProcessConfigOverlay::default();
        overlay.set(
            RoleTarget::Be(2),
            RoleFile::Config,
            "query.max-run-time",
            "2m",
        );
        assert!(validate_overlay(&overlay, 2).is_err());
    }

    #[test]
    fn primary_probe_uses_the_discovery_listener_and_reloads_bearer_credentials() {
        use crate::{PrimaryFixture, primary::management_request};
        for dual in [None, Some(false), Some(true)] {
            let work = tempfile::tempdir().unwrap();
            let template = test_template();
            let token_file = work.path().join("token");
            let primary = dual.map_or(PrimaryFixture::Http, |dual| PrimaryFixture::BearerHttps {
                token_file: token_file.clone(),
                dual,
            });
            let fixture = RpcTrustFixture::automatic_encoded_ip().with_primary(primary);
            let trust = PreparedRpcTrustFixture::prepare(fixture, work.path()).unwrap();
            let runtime = CrossProcessRuntime {
                fe_trino_port: 8001,
                fe_http_port: 8001,
                be: vec![BePorts {
                    http: 8002,
                    grpc: 8003,
                    control_grpc: 8004,
                }],
            };
            let mut overlay = CrossProcessConfigOverlay::default();
            for target in [RoleTarget::Fe, RoleTarget::AllBe] {
                overlay.set(
                    target,
                    RoleFile::Config,
                    "http-server.https.enabled",
                    dual.is_some().to_string(),
                );
                overlay.set(
                    target,
                    RoleFile::Config,
                    "http-server.http.enabled",
                    (dual != Some(false)).to_string(),
                );
            }
            let input = RoleDirectoryInput {
                template: &template,
                runtime: &runtime,
                runtime_dir: work.path(),
                overlay: &overlay,
                rpc_trust: &trust,
                profile: LaunchProfile::FaultScenario,
                discovery_uri: None,
            };
            let (fe, _) = input
                .write(ClusterProcessRole::Coordinator, 0, None)
                .unwrap();
            let (be, _) = input.write(ClusterProcessRole::Worker, 0, None).unwrap();
            let get = |root: &Path, key| read_setting(root, &RoleFile::Config, key).unwrap();
            let scheme = if dual.is_some() { "https" } else { "http" };
            let key = format!("http-server.{scheme}.port");
            assert_eq!(get(&fe, &key).as_deref(), Some("8001"));
            assert_eq!(get(&be, &key).as_deref(), Some("8002"));
            assert_eq!(
                get(&be, "discovery.uri").unwrap(),
                format!("{scheme}://127.0.0.1:8001")
            );
            if let Some(both) = dual {
                assert_eq!(
                    get(&fe, "http-server.http.port").as_deref(),
                    both.then_some("0")
                );
            }
            let ports = match dual {
                None => "http_port=8001",
                Some(false) => "https_port=8001",
                Some(true) => "https_port=8001 http_port=8003",
            };
            let fields = format!(
                "role=coordinator pid=42 process_id={} environment={} node_id=fe {ports}",
                trust.probe_coordinator, trust.fixture.deployment_id
            );
            let ready = crate::parse_ready_fields(&fields, "fe", 42, &fe).unwrap();
            assert!(trust.fixture.primary.matches(&ready, runtime.fe_trino_port));
            assert!(!trust.fixture.primary.matches(&ready, 8003));
            for token in ["before", "after"] {
                fs::write(&token_file, token).unwrap();
                let probe = management_request(
                    Some(&trust),
                    "127.0.0.1",
                    8001,
                    "/metrics",
                    std::time::Duration::from_secs(1),
                )
                .unwrap()
                .build()
                .unwrap();
                assert_eq!(probe.url().scheme(), scheme);
                if dual.is_some() {
                    assert_eq!(probe.headers()["authorization"], format!("Bearer {token}"));
                } else {
                    assert!(probe.headers().get("authorization").is_none());
                }
            }
            if dual.is_some() {
                let mut invalid = CrossProcessConfigOverlay::default();
                invalid.set(
                    RoleTarget::Fe,
                    RoleFile::Config,
                    "http-server.https.port",
                    "1",
                );
                let invalid_input = RoleDirectoryInput {
                    overlay: &invalid,
                    ..input
                };
                let error = invalid_input
                    .write(ClusterProcessRole::Coordinator, 0, None)
                    .unwrap_err();
                assert!(error.to_string().contains("reserved"));
            }
        }
    }

    #[test]
    fn protected_dual_listener_reloads_monitor_password() {
        use crate::{PrimaryFixture, primary::management_request};
        let work = tempfile::tempdir().unwrap();
        let path = work.path().join("monitor");
        let fixture =
            RpcTrustFixture::automatic_encoded_ip().with_primary(PrimaryFixture::PasswordHttps {
                user: "monitor".into(),
                password_file: path.clone(),
                dual: true,
            });
        let trust = PreparedRpcTrustFixture::prepare(fixture, work.path()).unwrap();
        for value in ["first", "second"] {
            fs::write(&path, value).unwrap();
            let probe = management_request(
                Some(&trust),
                "127.0.0.1",
                8001,
                "/metrics",
                std::time::Duration::from_secs(1),
            )
            .unwrap()
            .build()
            .unwrap();
            let expected = reqwest::blocking::Client::new()
                .get("https://localhost")
                .basic_auth("monitor", Some(value))
                .build()
                .unwrap();
            assert_eq!(probe.url().scheme(), "https");
            assert_eq!(
                probe.headers()["authorization"],
                expected.headers()["authorization"]
            );
        }
    }

    #[test]
    fn exact_key_edits_decode_escaped_log_targets() {
        let source = b"novarocks\\:\\:query_work=INFO\nother=keep\n";
        assert_eq!(
            replace_property(source, "novarocks::query_work", None),
            b"other=keep\n"
        );
        assert_eq!(
            replace_property(
                b"\\u006eode.id=before\n",
                "node.id",
                Some("node.id=after\n")
            ),
            b"node.id=after\n"
        );
    }

    #[test]
    fn editing_properties_skips_continuations_and_preserves_other_lines() {
        let source =
            b"# Comment\r\na=previous\\\n  continued\nother=keep\\\na=continued\na=duplicate\n";
        let edited = replace_property(source, "a", Some("a=replacement\n"));
        assert_eq!(
            edited,
            b"# Comment\r\nother=keep\\\na=continued\na=replacement\n"
        );
    }
}
