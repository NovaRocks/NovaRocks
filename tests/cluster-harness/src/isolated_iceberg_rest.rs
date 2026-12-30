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

//! Scenario-owned Iceberg REST services, MinIO, and their exact teardown.

pub mod oss;
pub mod shared_minio;
use anyhow::{Context, Result, bail, ensure};
use hmac::{Hmac, Mac};
use serde::Serialize;
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::cell::RefCell;
use std::collections::BTreeMap;
use std::ffi::{OsStr, OsString};
use std::fmt;
use std::fs;
use std::io::{Read, Seek, SeekFrom};
use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use time::OffsetDateTime;
use time::format_description::well_known::Rfc3339;

use crate::resource_registration::{Registration, register};

const FIXTURE_PREFIX: &str = "isolated-rest";
const MAX_DIAGNOSTIC_BYTES: usize = 8 * 1024;
const MINIO_STS_DURATION_SECONDS: u32 = 900;
static NEXT_FIXTURE_ID: AtomicU64 = AtomicU64::new(1);

/// Independent operation cap for private service startup and hook image creation.
const FIXTURE_SCRIPT_TIMEOUT: Duration = Duration::from_secs(20 * 60);
/// How long one direct `docker` or `docker compose` invocation may take.
///
/// Every such call here is a small control-plane operation against containers
/// that are already running, or a reclaim of a project that already exists.
const FIXTURE_DOCKER_TIMEOUT: Duration = Duration::from_secs(120);
/// How long one HTTP request against the fixture's own MinIO or REST Catalog
/// may take after the original local Compose services become healthy.
const FIXTURE_HTTP_TIMEOUT: Duration = Duration::from_secs(60);
/// How often a bounded external command is checked for completion.
const FIXTURE_COMMAND_POLL_INTERVAL: Duration = Duration::from_millis(20);
#[cfg(test)]
const FIXTURE_PROBE_TIMEOUT: Duration = Duration::from_secs(30);
/// How long a command that already exited may keep its output pipes open.
///
/// A command whose own output this fixture parses closes both pipes as it
/// exits; a longer hold means something it spawned outlived it, and the
/// capture can no longer be trusted to be the whole answer.
const MAX_COMMAND_CAPTURE_BYTES: u64 = 16 * 1024 * 1024;

/// The non-secret endpoint facts consumed by a vended REST scenario.
#[derive(Clone, Eq, PartialEq)]
pub struct IsolatedIcebergRestEndpoints {
    pub rest_uri: String,
    pub rest_warehouse: String,
    pub rest_mv_uri: String,
    pub rest_mv_warehouse: String,
    pub minio_endpoint: String,
    pub compose_project: String,
}

#[derive(Clone, Debug)]
enum WarehouseScope {
    Private([String; 2]),
    Shared(String),
}

impl WarehouseScope {
    fn roots(&self) -> &[String] {
        match self {
            Self::Private(roots) => roots,
            Self::Shared(root) => std::slice::from_ref(root),
        }
    }

    fn check_object(&self, location: &str) -> Result<()> {
        if let Self::Shared(root) = self {
            let relative = location
                .strip_prefix(root)
                .and_then(|path| path.strip_prefix('/'))
                .context("object outside this scenario warehouse")?;
            let decoded = percent_encoding::percent_decode_str(relative).decode_utf8()?;
            ensure!(
                !decoded.is_empty()
                    && !decoded
                        .split(['/', '\\'])
                        .any(|part| matches!(part, "." | "..")),
                "object escapes the shared warehouse"
            );
        }
        Ok(())
    }
}

/// Direct object access for one fixture, addressed by exact `s3://` location.
#[derive(Clone, Debug)]
pub struct FixtureObjectStore {
    endpoint: String,
    warehouses: WarehouseScope,
    identity: IsolatedS3Identity,
    work_limit: Option<Instant>,
}

impl FixtureObjectStore {
    pub fn exists(&self, location: &str) -> Result<bool> {
        Ok(self
            .request_exact_object(reqwest::Method::HEAD, location, Vec::new())?
            .is_some())
    }

    pub fn read_digest(&self, location: &str) -> Result<Option<FixtureObjectRead>> {
        let Some(mut object) =
            self.request_exact_object(reqwest::Method::GET, location, Vec::new())?
        else {
            return Ok(None);
        };
        let mut digest = Sha256::new();
        let mut bytes = 0_u64;
        let mut buffer = [0_u8; 65536];
        loop {
            let count = object.read(&mut buffer)?;
            if count == 0 {
                break;
            }
            digest.update(&buffer[..count]);
            bytes = bytes
                .checked_add(count as u64)
                .context("fixture object is too large")?;
        }
        Ok(Some(FixtureObjectRead {
            bytes,
            sha256: hex_encode(&digest.finalize()),
        }))
    }

    pub fn read(&self, location: &str) -> Result<Option<Vec<u8>>> {
        self.request_exact_object(reqwest::Method::GET, location, Vec::new())?
            .map(|response| Ok(response.bytes()?.to_vec()))
            .transpose()
    }

    /// Store one object as an engine outside the cluster would.
    pub fn write(&self, location: &str, bytes: Vec<u8>) -> Result<()> {
        self.request_exact_object(reqwest::Method::PUT, location, bytes)?
            .context("fixture object store has no such bucket")?;
        Ok(())
    }

    /// Remove one existing object behind the engine's back.
    pub fn delete(&self, location: &str) -> Result<()> {
        ensure!(
            self.exists(location)?,
            "fixture object to delete does not exist"
        );
        self.request_exact_object(reqwest::Method::DELETE, location, Vec::new())?;
        Ok(())
    }

    fn request_exact_object(
        &self,
        method: reqwest::Method,
        location: &str,
        body: Vec<u8>,
    ) -> Result<Option<reqwest::blocking::Response>> {
        self.warehouses.check_object(location)?;
        self.request(method, location, body, "")
    }

    /// List the direct metadata JSON children of a single private table.
    /// Request URL-encoded keys so XML escaping cannot change their identity.
    pub fn metadata_files(
        &self,
        table_location: &str,
    ) -> Result<std::collections::BTreeSet<String>> {
        self.list_table_files(table_location, true)
    }

    pub fn table_files(&self, table_location: &str) -> Result<std::collections::BTreeSet<String>> {
        self.list_table_files(table_location, false)
    }

    fn list_table_files(
        &self,
        table_location: &str,
        metadata_only: bool,
    ) -> Result<std::collections::BTreeSet<String>> {
        let location = table_location.trim_end_matches('/');
        let (bucket, table) = location
            .strip_prefix("s3://")
            .and_then(|s| s.split_once('/'))
            .context("expected a private S3 table location")?;
        ensure!(
            !table.is_empty()
                && table
                    .split('/')
                    .all(|part| !matches!(part, "" | "." | ".."))
                && (matches!(&self.warehouses, WarehouseScope::Shared(root) if location == root)
                    || self.warehouses.roots().iter().any(|warehouse| location
                        .starts_with(&format!("{}/", warehouse.trim_end_matches('/'))))),
            "metadata listing requires a table within the private warehouse"
        );
        let prefix = if metadata_only {
            format!("{table}/metadata/")
        } else {
            format!("{table}/")
        };
        let bucket_uri = format!("s3://{bucket}/");
        let mut files = std::collections::BTreeSet::new();
        let mut continuation = String::new();
        let mut seen = std::collections::BTreeSet::new();
        loop {
            let query = format!(
                "{continuation}encoding-type=url&list-type=2&prefix={}",
                encode_query_value(&prefix)
            );
            let xml = self
                .request(reqwest::Method::GET, &bucket_uri, Vec::new(), &query)?
                .context("private bucket not found")?
                .text()?;
            for item in xml.split("<Contents>").skip(1) {
                let key = sts_xml_value(
                    item.split_once("</Contents>")
                        .context("missing end of Contents")?
                        .0,
                    "Key",
                )?;
                let key = percent_encoding::percent_decode_str(&key).decode_utf8()?;
                if key.strip_prefix(&prefix).is_some_and(|name| {
                    !metadata_only || (!name.contains('/') && name.ends_with(".metadata.json"))
                }) {
                    files.insert(format!("{bucket_uri}{key}"));
                }
            }
            if !sts_xml_value(&xml, "IsTruncated")?.parse::<bool>()? {
                return Ok(files);
            }
            let token = sts_xml_value(&xml, "NextContinuationToken")?;
            ensure!(
                !token.is_empty() && seen.insert(token.clone()),
                "metadata listing did not advance"
            );
            continuation = format!("continuation-token={}&", encode_query_value(&token));
        }
    }

    fn request(
        &self,
        method: reqwest::Method,
        location: &str,
        body: Vec<u8>,
        query: &str,
    ) -> Result<Option<reqwest::blocking::Response>> {
        let path = location
            .strip_prefix("s3://")
            .context("fixture object oracle requires s3 URI")?;
        let (bucket, _) = path
            .split_once('/')
            .context("fixture object URI lacks key")?;
        let owns_bucket = self.warehouses.roots().iter().any(|warehouse| {
            warehouse
                .strip_prefix("s3://")
                .is_some_and(|value| value.split('/').next() == Some(bucket))
        });
        ensure!(
            owns_bucket,
            "object oracle refuses a bucket outside its fixture"
        );
        let mut endpoint: reqwest::Url = self.endpoint.parse()?;
        endpoint.set_path(&format!("/{}", encode_object_path(path)));
        if !query.is_empty() {
            endpoint.set_query(Some(query));
        }
        ensure!(
            endpoint.path().starts_with(&format!("/{bucket}/")),
            "fixture object URI escapes its owned bucket"
        );
        let host = endpoint
            .host_str()
            .context("fixture object endpoint lacks host")?;
        let host = endpoint
            .port()
            .map_or_else(|| host.to_owned(), |port| format!("{host}:{port}"));
        let timestamp = aws_amz_timestamp()?;
        let date = &timestamp[..8];
        let payload_hash = sha256_hex(&body);
        let headers =
            format!("host:{host}\nx-amz-content-sha256:{payload_hash}\nx-amz-date:{timestamp}\n");
        let signed = "host;x-amz-content-sha256;x-amz-date";
        let canonical = format!(
            "{method}\n{}\n{query}\n{headers}\n{signed}\n{payload_hash}",
            endpoint.path()
        );
        let scope = format!("{date}/us-east-1/s3/aws4_request");
        let to_sign = format!(
            "AWS4-HMAC-SHA256\n{timestamp}\n{scope}\n{}",
            sha256_hex(canonical.as_bytes())
        );
        let key = aws_v4_signing_key(&self.identity.secret_access_key, date, "us-east-1", "s3");
        let signature = hex_encode(&hmac_sha256(&key, to_sign.as_bytes()));
        let authorization = format!(
            "AWS4-HMAC-SHA256 Credential={}/{scope}, SignedHeaders={signed}, Signature={signature}",
            self.identity.access_key_id
        );
        let response = fixture_http_client()?
            .request(method, endpoint)
            .timeout(remaining_command_timeout(
                FIXTURE_HTTP_TIMEOUT,
                self.work_limit,
            )?)
            .header("host", host)
            .header("x-amz-date", timestamp)
            .header("x-amz-content-sha256", payload_hash)
            .header("authorization", authorization)
            .body(body)
            .send()?;
        let status = response.status();
        if status == reqwest::StatusCode::NOT_FOUND {
            return Ok(None);
        }
        ensure!(
            status.is_success(),
            "fixture object oracle returned HTTP {status}"
        );
        Ok(Some(response))
    }
}

/// Direct read from the fixture's object store.
#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct FixtureObjectRead {
    pub bytes: u64,
    pub sha256: String,
}

/// Safe, immutable identity of one image actually running in the fixture.
#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct IsolatedIcebergRestImageIdentity {
    pub image_id: String,
    pub image_reference: String,
    pub platform: String,
}

/// Provider facts that are safe to place in a benchmark artifact.
///
/// This deliberately contains neither the compose project nor endpoints,
/// ports, warehouses, access keys, or other generated configuration. Image
/// identities come from the original creation outputs, while the three hashes bind the
/// checked-in fixture implementation that started them.
#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct IsolatedIcebergRestRuntimeIdentity {
    pub schema_version: u32,
    pub images: BTreeMap<String, IsolatedIcebergRestImageIdentity>,
    pub compose_sha256: String,
    pub scripts_sha256: String,
    pub model_sha256: String,
    pub rest_version: Option<String>,
    pub minio_version: Option<String>,
}

impl fmt::Debug for IsolatedIcebergRestEndpoints {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("IsolatedIcebergRestEndpoints")
            .field("rest_uri", &self.rest_uri)
            .field("rest_warehouse", &self.rest_warehouse)
            .field("rest_mv_uri", &self.rest_mv_uri)
            .field("rest_mv_warehouse", &self.rest_mv_warehouse)
            .field("minio_endpoint", &self.minio_endpoint)
            .field("compose_project", &self.compose_project)
            .finish()
    }
}

/// One test-only S3 access-key identity provisioned by the isolated MinIO.
///
/// The secret is needed to construct a vended credential response, but its
/// `Debug` representation remains redacted so it cannot leak through scenario
/// diagnostics.
#[derive(Clone, Eq, PartialEq)]
pub struct IsolatedS3Identity {
    pub access_key_id: String,
    pub secret_access_key: String,
}

impl fmt::Debug for IsolatedS3Identity {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("IsolatedS3Identity")
            .field("access_key_id", &self.access_key_id)
            .field("secret_access_key", &"<redacted>")
            .finish()
    }
}

/// One short-lived S3 identity issued by the fixture's own MinIO STS endpoint.
///
/// A vended Iceberg response carries all three AWS STS scalars, so a normal
/// MinIO access key plus an invented token is not a valid test substitute.
#[derive(Clone, Eq, PartialEq)]
pub struct IsolatedStsS3Identity {
    pub access_key_id: String,
    pub secret_access_key: String,
    pub session_token: String,
    pub not_after_unix_ms: u64,
}

impl fmt::Debug for IsolatedStsS3Identity {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("IsolatedStsS3Identity")
            .field("access_key_id", &self.access_key_id)
            .field("secret_access_key", &"<redacted>")
            .field("session_token", &"<redacted>")
            .field("not_after_unix_ms", &self.not_after_unix_ms)
            .finish()
    }
}

/// The two distinct usable identities required to verify initial credential
/// use and the subsequent refresh.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct IsolatedVendedS3Identities {
    pub initial: IsolatedStsS3Identity,
    pub rotated: IsolatedStsS3Identity,
}

/// A per-scenario REST Catalog and object-store environment.
// Design: ADR-0323 (docs/adr/ADR-0323-consume-documented-sql-fixture-inputs.md)
pub struct IsolatedIcebergRestFixture {
    repo_root: PathBuf,
    fixture_root: PathBuf,
    compose_env: PathBuf,
    compose_override: Option<PathBuf>,
    endpoints: IsolatedIcebergRestEndpoints,
    minio_root_identity: IsolatedS3Identity,
    vended_s3_identities: Option<IsolatedVendedS3Identities>,
    hook_service: Option<&'static str>,
    spark: bool,
    runtime_identity: Option<IsolatedIcebergRestRuntimeIdentity>,
    registration: Registration,
    active: bool,
    work_limit: Option<Instant>,
}

impl IsolatedIcebergRestFixture {
    pub fn check_private_inputs() -> Result<()> {
        PrivateRestInputs::Compose
            .references(&repository_root()?)
            .map(drop)
    }

    /// Start the catalogs and the object store. This fixture has no Spark
    /// container and does not need a Spark image.
    pub fn start_until(scenario_root: impl AsRef<Path>, deadline: Instant) -> Result<Self> {
        Self::start_profile(
            scenario_root.as_ref(),
            Some(deadline),
            None,
            PrivateRestInputs::Compose,
        )
    }

    /// Start the same services together with the Spark container and the
    /// client environment that the Spark scripts consume.
    pub fn start_with_spark_until(
        scenario_root: impl AsRef<Path>,
        deadline: Instant,
    ) -> Result<Self> {
        Self::start_profile(
            scenario_root.as_ref(),
            Some(deadline),
            None,
            PrivateRestInputs::ComposeWithSpark,
        )
    }

    pub fn start_with_mv_publication_hook(
        scenario_root: impl AsRef<Path>,
        deadline: Option<Instant>,
    ) -> Result<(Self, String)> {
        Self::start_hook(scenario_root.as_ref(), deadline, "rest-mv")
    }

    pub fn start_with_publication_hook(scenario_root: impl AsRef<Path>) -> Result<(Self, String)> {
        Self::start_hook(scenario_root.as_ref(), None, "rest")
    }

    pub fn start_with_publication_hook_until(
        scenario_root: impl AsRef<Path>,
        deadline: Instant,
    ) -> Result<(Self, String)> {
        Self::start_hook(scenario_root.as_ref(), Some(deadline), "rest")
    }

    fn start_hook(
        scenario_root: &Path,
        deadline: Option<Instant>,
        service: &'static str,
    ) -> Result<(Self, String)> {
        let profile = if service == "rest" {
            PrivateRestInputs::Publication
        } else {
            PrivateRestInputs::Compose
        };
        let mut fixture = Self::start_profile(scenario_root, deadline, Some(service), profile)?;
        match fixture.observe_publication_hook(service) {
            Ok(uri) => Ok((fixture, uri)),
            Err(error) => Err(fixture.cleanup_after_failure(error)),
        }
    }

    fn start_profile(
        scenario_root: &Path,
        deadline: Option<Instant>,
        hook_service: Option<&'static str>,
        profile: PrivateRestInputs,
    ) -> Result<Self> {
        remaining_command_timeout(FIXTURE_SCRIPT_TIMEOUT, deadline)?;
        let repo_root = repository_root()?;
        let mut images = profile.references(&repo_root)?;
        if hook_service == Some("rest-mv") {
            let input = fixture_input_directory(&repo_root).join("compose-exclusive.env");
            images.insert(
                "REST_MV_IMAGE",
                read_compose_image(&input, "REST_MV_IMAGE")?,
            );
        }
        let bound = PRIVATE_IMAGES.with_borrow(Option::is_some);
        if bound {
            for (key, reference) in &images {
                resolve_start_image(&repo_root, key, reference, deadline)?;
            }
        }
        let scenario_root = ensure_absolute_directory(scenario_root)?;
        let fixture_id = unique_fixture_id(&scenario_root);
        // The hook is a fixture output. Freeze its source and build inputs,
        // then retain the actual build ID independently of the mutable tag.
        let mut built_hook = None;
        if profile == PrivateRestInputs::Publication {
            let digest = publication_hook_digest(&repo_root)?;
            let target = format!(
                "novarocks/iceberg-rest-publication-fixture:uea7-{}",
                &digest[..16]
            );
            let output = bound.then(|| scenario_root.join(format!("{fixture_id}-hook.iid")));
            check_selected("hook_sources_sha256", &digest)?;
            build_publication_hook_image_until(
                &repo_root,
                &target,
                &images,
                output.as_deref(),
                deadline,
            )?;
            if let Some(path) = output {
                let id = fs::read_to_string(path)?;
                let (alias_id, _) = inspect_image_until(&repo_root, &target, deadline)?;
                ensure!(
                    id.trim() == alias_id,
                    "publication hook tag differs from its build"
                );
                built_hook = Some(alias_id);
            }
            images.remove("HOOK_REST_IMAGE");
            images.remove("HOOK_BUILDER_IMAGE");
            images.insert("REST_IMAGE", target);
        }
        let compose_project = format!("nr-{fixture_id}");
        let fixture_root = scenario_root.join(&fixture_id);
        let compose_env = fixture_root.join("compose.env");
        let (access_key_id, secret_access_key) = fixture_credentials(&fixture_id);
        let registration = register(
            &scenario_root,
            "isolated-iceberg-rest",
            &fixture_id,
            &compose_project,
        )?;
        let mut fixture = Self {
            repo_root,
            fixture_root,
            compose_env,
            compose_override: None,
            endpoints: IsolatedIcebergRestEndpoints {
                rest_uri: String::new(),
                rest_mv_uri: String::new(),
                minio_endpoint: String::new(),
                rest_warehouse: format!("s3://warehouse/{fixture_id}/rest"),
                rest_mv_warehouse: format!("s3://warehouse/{fixture_id}/rest-mv"),
                compose_project,
            },
            minio_root_identity: IsolatedS3Identity {
                access_key_id,
                secret_access_key,
            },
            vended_s3_identities: None,
            hook_service,
            spark: profile == PrivateRestInputs::ComposeWithSpark,
            runtime_identity: None,
            registration,
            active: true,
            work_limit: deadline,
        };
        if let Err(error) = fixture.open(images, built_hook.as_deref()) {
            return Err(fixture.cleanup_after_failure(error));
        }
        Ok(fixture)
    }

    pub fn fixture_id(&self) -> Result<&str> {
        let name = self
            .fixture_root
            .file_name()
            .and_then(|name| name.to_str())
            .context("private REST fixture has no workspace identity")?;
        ensure!(
            self.compose_env == self.fixture_root.join("compose.env")
                && self.endpoints.compose_project == format!("nr-{name}"),
            "private REST fixture project differs from its workspace identity"
        );
        Ok(name)
    }

    fn open(&mut self, mut images: BTreeMap<&str, String>, built_hook: Option<&str>) -> Result<()> {
        use std::os::unix::fs::DirBuilderExt;
        fs::DirBuilder::new()
            .mode(0o700)
            .create(&self.fixture_root)
            .context("create private REST fixture workspace")?;
        // Reserve all ports simultaneously, then let Docker acquire those exact
        // addresses. A contested bind is a startup failure for this project.
        let listeners = (0..6)
            .map(|_| TcpListener::bind("127.0.0.1:0"))
            .collect::<std::io::Result<Vec<_>>>()?;
        let ports = listeners
            .iter()
            .map(|listener| listener.local_addr().map(|address| address.port()))
            .collect::<std::io::Result<Vec<_>>>()?;
        for (key, value) in [
            ("NOVA_ENV_MINIO_PORT", ports[0].to_string()),
            ("NOVA_ENV_MINIO_CONSOLE_PORT", ports[1].to_string()),
            ("NOVA_ENV_REST_PORT", ports[2].to_string()),
            ("NOVA_ENV_REST_MV_PORT", ports[3].to_string()),
            ("NOVA_ENV_SPARK_PORT", ports[4].to_string()),
            (
                "MINIO_ROOT_USER",
                self.minio_root_identity.access_key_id.clone(),
            ),
            (
                "MINIO_ROOT_PASSWORD",
                self.minio_root_identity.secret_access_key.clone(),
            ),
            (
                "NOVA_ENV_REST_SERVER_WAREHOUSE_URI",
                self.endpoints.rest_warehouse.clone(),
            ),
            (
                "NOVA_ENV_REST_MV_SERVER_WAREHOUSE_URI",
                self.endpoints.rest_mv_warehouse.clone(),
            ),
        ] {
            images.insert(key, value);
        }
        if !self.spark {
            // Compose interpolates every service, including those this
            // project never starts. No image has this name.
            images.insert("SPARK_IMAGE", "spark-is-not-part-of-this-fixture".into());
        }
        write_private_file(
            &self.compose_env,
            images
                .iter()
                .map(|(key, value)| format!("{key}='{}'\n", value))
                .collect::<String>(),
        )?;
        if let Some(service) = self.hook_service {
            let path = self.fixture_root.join("hook.json");
            let spec = serde_json::json!({"services": {
                (service): {"ports": [format!("127.0.0.1:{}:8182", ports[5])]},
            }});
            write_private_file(&path, serde_json::to_vec_pretty(&spec)?)?;
            self.compose_override = Some(path);
        }
        let mut command = self.compose_command();
        command.args(["up", "-d", "--wait", "--no-build", "--pull", "never"]);
        command.args(self.services());
        let deadline =
            Instant::now() + remaining_command_timeout(FIXTURE_SCRIPT_TIMEOUT, self.work_limit)?;
        drop(listeners);
        let output = run_managed_command_until(command, deadline)?;
        fs::write(
            self.fixture_root.join("compose-start.json"),
            serde_json::to_vec_pretty(&serde_json::json!({
                "exit": output.status.code(),
                "success": output.status.success(),
            }))?,
        )?;
        ensure!(
            output.status.success(),
            "private REST fixture startup exited with {}: {}",
            output.status,
            safe_diagnostics(&output, &[&self.minio_root_identity.secret_access_key]),
        );
        for &service in self.services() {
            let (binding, expected) = match service {
                "minio" => ("9000/tcp", ports[0]),
                "rest" => ("8181/tcp", ports[2]),
                "rest-mv" => ("8181/tcp", ports[3]),
                _ => ("4040/tcp", ports[4]),
            };
            ensure!(
                self.live_port(service, binding)? == expected,
                "private REST fixture service {service} differs from its requested host binding",
            );
        }
        self.endpoints.minio_endpoint = format!("http://127.0.0.1:{}", ports[0]);
        self.endpoints.rest_uri = format!("http://127.0.0.1:{}", ports[2]);
        self.endpoints.rest_mv_uri = format!("http://127.0.0.1:{}", ports[3]);
        if self.spark {
            self.write_spark_env(&ports)?;
        }
        let runtime = self.observe_runtime_identity(built_hook)?;
        if PRIVATE_IMAGES.with_borrow(Option::is_some) {
            write_private_file(
                &self.fixture_root.join("private-images.json"),
                serde_json::to_vec_pretty(&runtime.images)?,
            )?;
        }
        self.runtime_identity = Some(runtime);
        Ok(())
    }

    /// Long-running services of this project. Compose adds the bucket
    /// initializer as their dependency.
    fn services(&self) -> &'static [&'static str] {
        if self.spark {
            &["minio", "rest", "rest-mv", "spark"]
        } else {
            &["minio", "rest", "rest-mv"]
        }
    }

    fn compose_file(&self) -> PathBuf {
        self.repo_root.join("docker/iceberg-rest/compose.yml")
    }

    fn compose_command(&self) -> Command {
        let mut command = controlled_command("docker");
        command
            .current_dir(&self.repo_root)
            .args(["compose", "--env-file"])
            .arg(&self.compose_env)
            .args(["-p", &self.endpoints.compose_project, "-f"])
            .arg(self.compose_file());
        if let Some(path) = &self.compose_override {
            command.arg("-f").arg(path);
        }
        command
    }

    fn live_port(&self, service: &str, binding: &str) -> Result<u16> {
        let container = service_container_until(
            &self.repo_root,
            &self.endpoints.compose_project,
            service,
            self.work_limit,
        )?;
        let output = run_docker_until(
            &self.repo_root,
            &["port", &container, binding],
            self.work_limit,
        )?;
        ensure!(
            output.status.success(),
            "private REST fixture {service} port {binding} is not published"
        );
        let address: std::net::SocketAddr = String::from_utf8(output.stdout)?.trim().parse()?;
        ensure!(
            address.ip().is_loopback(),
            "private REST fixture binding is not loopback"
        );
        Ok(address.port())
    }

    fn cleanup_after_failure(&mut self, error: anyhow::Error) -> anyhow::Error {
        match self.shutdown() {
            Ok(()) => error,
            Err(cleanup) => {
                error.context(format!("isolated fixture cleanup also failed: {cleanup:#}"))
            }
        }
    }

    pub fn endpoints(&self) -> &IsolatedIcebergRestEndpoints {
        &self.endpoints
    }

    fn work_limit(&self) -> Option<Instant> {
        self.work_limit
    }

    pub fn publication_hook_service(&self) -> Option<&'static str> {
        self.hook_service
    }

    fn observe_publication_hook(&self, service: &str) -> Result<String> {
        let port = self.live_port(service, "8182/tcp")?;
        let control_uri = format!("http://127.0.0.1:{port}");
        let client = fixture_http_client()?;
        let deadline =
            Instant::now() + remaining_command_timeout(FIXTURE_HTTP_TIMEOUT, self.work_limit)?;
        loop {
            let timeout = remaining_command_timeout(Duration::from_secs(1), Some(deadline))?;
            if client
                .get(format!("{control_uri}/health"))
                .timeout(timeout)
                .send()
                .is_ok_and(|response| response.status().is_success())
            {
                return Ok(control_uri);
            }
            thread::sleep(
                Duration::from_millis(100).min(deadline.saturating_duration_since(Instant::now())),
            );
        }
    }

    /// The fixture's own environment for Spark clients and observers.
    pub fn runtime_env_file(&self) -> Result<PathBuf> {
        ensure!(
            self.spark,
            "isolated provider was started without its Spark client"
        );
        let path = self.fixture_root.join("env.sh");
        ensure!(
            self.active && path.is_file(),
            "isolated provider environment is missing"
        );
        Ok(path)
    }

    /// Repository containing the fixture's checked-in producer scripts.
    pub fn workspace_root(&self) -> &Path {
        &self.repo_root
    }

    pub fn runtime_identity(&self) -> Result<IsolatedIcebergRestRuntimeIdentity> {
        self.runtime_identity
            .clone()
            .context("isolated fixture runtime was not observed")
    }

    fn observe_runtime_identity(
        &self,
        built_hook: Option<&str>,
    ) -> Result<IsolatedIcebergRestRuntimeIdentity> {
        let mut images = BTreeMap::new();
        for (service, key) in [
            ("minio", "MINIO_IMAGE"),
            ("mc-init", "MC_IMAGE"),
            ("rest", "REST_IMAGE"),
            ("rest-mv", "REST_MV_IMAGE"),
            ("spark", "SPARK_IMAGE"),
        ] {
            if service == "mc-init" && !PRIVATE_IMAGES.with_borrow(Option::is_some)
                || service == "spark" && !self.spark
            {
                continue;
            }
            let container = service_container_until(
                &self.repo_root,
                &self.endpoints.compose_project,
                service,
                self.work_limit,
            )?;
            let result = run_docker_until(
                &self.repo_root,
                &[
                    "inspect",
                    "--format",
                    "{{.Image}} {{.Config.Image}}",
                    &container,
                ],
                self.work_limit,
            )?;
            ensure!(
                result.status.success(),
                "observe private {service} image identity"
            );
            let output = String::from_utf8(result.stdout)?;
            let (id, reference) = output
                .trim()
                .split_once(' ')
                .context("missing private fixture image identity")?;
            let (image_id, platform) = inspect_image_until(&self.repo_root, id, self.work_limit)?;
            ensure!(
                id == image_id && !reference.is_empty(),
                "invalid private {service} image identity"
            );
            let observed = IsolatedIcebergRestImageIdentity {
                image_id,
                image_reference: reference.into(),
                platform,
            };
            if let Some(expected) = built_hook.filter(|_| service == "rest") {
                ensure!(
                    observed.image_id == expected,
                    "running publication hook differs from its build"
                );
            } else {
                check_selected(key, &observed)?;
            }
            images.insert(service.to_owned(), observed);
        }
        let compose_sha256 = hash_named_files(&self.repo_root, &[self.compose_file()])?;
        let rust_source = self
            .repo_root
            .join("tests/cluster-harness/src/isolated_iceberg_rest.rs");
        let fixture_dir = self.repo_root.join("docker/iceberg-rest");
        let scripts_sha256 = hash_named_files(
            &self.repo_root,
            &[rust_source.clone(), fixture_dir.join("spark-client.sh")],
        )?;
        let model_sha256 = hash_named_files(
            &self.repo_root,
            &[
                rust_source,
                self.compose_file(),
                fixture_dir.join("spark/Dockerfile"),
            ],
        )?;
        Ok(IsolatedIcebergRestRuntimeIdentity {
            schema_version: 1,
            images,
            compose_sha256,
            scripts_sha256,
            model_sha256,
            rest_version: None,
            minio_version: None,
        })
    }

    fn write_spark_env(&self, ports: &[u16]) -> Result<()> {
        let defaults = self.fixture_root.join("spark-defaults.conf");
        let mut config = String::new();
        use std::fmt::Write as _;
        config.push_str(concat!(
            "spark.master local[*]\n",
            "spark.app.name NovaRocksIcebergSpark\n",
            "spark.ui.bindAddress 0.0.0.0\n",
            "spark.driver.bindAddress 0.0.0.0\n",
            "spark.sql.extensions org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions\n",
            "spark.sql.defaultCatalog ice_rest\n",
            "spark.hadoop.fs.s3a.endpoint http://minio:9000\n",
            "spark.hadoop.fs.s3a.path.style.access true\n",
            "spark.hadoop.fs.s3a.connection.ssl.enabled false\n",
            "spark.hadoop.fs.s3a.aws.credentials.provider org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider\n",
        ));
        let access = &self.minio_root_identity.access_key_id;
        let secret = &self.minio_root_identity.secret_access_key;
        writeln!(
            config,
            "spark.hadoop.fs.s3a.access.key {access}\nspark.hadoop.fs.s3a.secret.key {secret}"
        )?;
        for (catalog, uri, warehouse) in [
            (
                "ice_rest",
                "http://rest:8181",
                &self.endpoints.rest_warehouse,
            ),
            (
                "ice_rest_mv",
                "http://rest-mv:8181",
                &self.endpoints.rest_mv_warehouse,
            ),
        ] {
            let prefix = format!("spark.sql.catalog.{catalog}");
            writeln!(config, "{prefix} org.apache.iceberg.spark.SparkCatalog")?;
            for (key, value) in [
                ("type", "rest"),
                ("uri", uri),
                ("warehouse", warehouse),
                ("io-impl", "org.apache.iceberg.aws.s3.S3FileIO"),
                ("s3.endpoint", "http://minio:9000"),
                ("s3.path-style-access", "true"),
                ("s3.region", "us-east-1"),
                ("s3.access-key-id", access),
                ("s3.secret-access-key", secret),
            ] {
                writeln!(config, "{prefix}.{key} {value}")?;
            }
        }
        write_private_file(&defaults, config)?;
        let env_path = self.fixture_root.join("env.sh");
        let values = [
            ("NOVA_ENV_REST_ENV_FILE", env_path.display().to_string()),
            (
                "NOVA_ENV_COMPOSE_PROJECT",
                self.endpoints.compose_project.clone(),
            ),
            (
                "NOVA_ENV_COMPOSE_FILE",
                self.compose_file().display().to_string(),
            ),
            (
                "NOVA_ENV_COMPOSE_ENV",
                self.compose_env.display().to_string(),
            ),
            (
                "NOVA_ENV_RUNTIME_DIR",
                self.fixture_root.display().to_string(),
            ),
            (
                "NOVA_ENV_COMPOSE_NETWORK",
                format!("{}_iceberg_net", self.endpoints.compose_project),
            ),
            (
                "NOVA_ENV_REST_SERVER_WAREHOUSE_URI",
                self.endpoints.rest_warehouse.clone(),
            ),
            (
                "NOVA_ENV_REST_MV_SERVER_WAREHOUSE_URI",
                self.endpoints.rest_mv_warehouse.clone(),
            ),
            ("NOVA_ENV_MINIO_PORT", ports[0].to_string()),
            ("NOVA_ENV_MINIO_CONSOLE_PORT", ports[1].to_string()),
            ("NOVA_ENV_REST_PORT", ports[2].to_string()),
            ("NOVA_ENV_REST_MV_PORT", ports[3].to_string()),
            ("NOVA_ENV_SPARK_PORT", ports[4].to_string()),
            ("MINIO_ROOT_USER", access.clone()),
            ("MINIO_ROOT_PASSWORD", secret.clone()),
            ("NOVA_ENV_OBJECT_STORE_KIND", "minio".into()),
            ("AWS_S3_ENDPOINT", self.endpoints.minio_endpoint.clone()),
            ("AWS_S3_ACCESS_KEY_ID", access.clone()),
            ("AWS_S3_SECRET_ACCESS_KEY", secret.clone()),
            (
                "NOVAROCKS_ICEBERG_REST_URI",
                self.endpoints.rest_uri.clone(),
            ),
            (
                "NOVAROCKS_ICEBERG_REST_MV_URI",
                self.endpoints.rest_mv_uri.clone(),
            ),
            (
                "NOVAROCKS_ICEBERG_REST_WAREHOUSE",
                self.endpoints.rest_warehouse.clone(),
            ),
            (
                "NOVAROCKS_ICEBERG_REST_MV_WAREHOUSE",
                self.endpoints.rest_mv_warehouse.clone(),
            ),
            ("NOVAROCKS_SPARK_DEFAULTS", defaults.display().to_string()),
            ("NOVAROCKS_SPARK_REST_URI", "http://rest:8181".into()),
            ("NOVAROCKS_SPARK_REST_MV_URI", "http://rest-mv:8181".into()),
            ("NOVAROCKS_SPARK_S3_ENDPOINT", "http://minio:9000".into()),
            (
                "NOVAROCKS_SPARK_UI",
                format!("http://127.0.0.1:{}", ports[4]),
            ),
            (
                "NOVAROCKS_PAIMON_DOCKER_NETWORK",
                format!("{}_iceberg_net", self.endpoints.compose_project),
            ),
        ];
        let contents = values
            .iter()
            .map(|(key, value)| format!("export {key}={}\n", shell_literal(value)))
            .collect::<String>();
        write_private_file(&env_path, contents)
    }

    pub fn static_s3_identity(&self) -> IsolatedS3Identity {
        self.minio_root_identity.clone()
    }

    fn http_timeout(&self) -> Result<Duration> {
        remaining_command_timeout(FIXTURE_HTTP_TIMEOUT, self.work_limit)
    }

    pub fn object_exists(&self, location: &str) -> Result<bool> {
        self.object_store().exists(location)
    }

    pub fn read_object_digest(&self, location: &str) -> Result<Option<FixtureObjectRead>> {
        self.object_store().read_digest(location)
    }

    /// Direct access to this fixture's objects, past every role and fault
    /// proxy that a scenario installs in front of the private store.
    pub fn object_store(&self) -> FixtureObjectStore {
        FixtureObjectStore {
            endpoint: self.endpoints.minio_endpoint.clone(),
            warehouses: WarehouseScope::Private([
                self.endpoints.rest_warehouse.clone(),
                self.endpoints.rest_mv_warehouse.clone(),
            ]),
            identity: self.minio_root_identity.clone(),
            work_limit: self.work_limit,
        }
    }

    /// Creates two distinct, valid MinIO STS identities. The fixture first
    /// provisions ordinary users and then signs AssumeRole requests as those
    /// users, yielding the access key, secret, and session token that MinIO
    /// itself will verify on the S3 data plane.
    pub fn provision_vended_s3_identities(&mut self) -> Result<IsolatedVendedS3Identities> {
        if let Some(identities) = &self.vended_s3_identities {
            return Ok(identities.clone());
        }
        self.fixture_id()?;
        let initial = self.new_sts_identity("ccai")?;
        let rotated = self.new_sts_identity("ccar")?;
        ensure!(
            initial.access_key_id != rotated.access_key_id,
            "isolated fixture generated duplicate vended access keys"
        );
        let identities = IsolatedVendedS3Identities { initial, rotated };
        self.vended_s3_identities = Some(identities.clone());
        Ok(identities)
    }

    /// Creates an empty Iceberg table through the isolated fixture's own
    /// privileged REST Catalog before a vended client is admitted.
    ///
    /// This is intentionally fixture setup rather than a NovaRocks DDL helper:
    /// a vended catalog must not receive the fixture's MinIO root credential.
    /// The resulting table is subsequently accessed only through the vended
    /// REST proxy.
    ///
    /// The two REST calls below replace one `spark-sql` run inside the
    /// fixture's Spark container. That run produced the same empty table, but
    /// the generated `spark.master local[*]` gave its JVM one task slot per
    /// logical core of the Docker VM, so preparing a table for a 1FE+3BE
    /// scenario saturated the machine that cluster was about to start on.
    /// Creating a table is a catalog fact, and the catalog states it directly.
    pub fn provision_empty_table(&self, namespace: &str, table: &str) -> Result<()> {
        self.fixture_id()?;
        ensure!(
            self.active,
            "refusing to provision a table in an isolated fixture that is no longer active"
        );
        validate_catalog_identifier("namespace", namespace)?;
        validate_catalog_identifier("table", table)?;

        let catalog = self.rest_catalog_base()?;
        create_rest_namespace_until(&catalog, namespace, self.http_timeout()?)
            .with_context(|| format!("provision isolated Iceberg namespace {namespace}"))?;
        create_rest_empty_table_until(&catalog, namespace, table, self.http_timeout()?)
            .with_context(|| format!("provision empty isolated Iceberg table {namespace}.{table}"))
    }

    /// Prepare the two-column refund relation in an existing namespace.
    pub fn provision_table_with_amount(&self, namespace: &str, table: &str) -> Result<()> {
        self.fixture_id()?;
        ensure!(self.active, "isolated fixture has stopped");
        validate_catalog_identifier("namespace", namespace)?;
        validate_catalog_identifier("table", table)?;
        create_rest_table_until(
            &self.rest_catalog_base()?,
            namespace,
            rest_create_table_body(table, true),
            self.http_timeout()?,
        )
    }

    /// Prepare an independent collection of real, single-column tables in
    /// one private namespace. The fixture owns partial setup on failure.
    pub fn provision_empty_tables(
        &self,
        namespace: &str,
        stem: &str,
        count: usize,
    ) -> Result<Vec<String>> {
        self.fixture_id()?;
        ensure!(self.active, "isolated fixture has stopped");
        validate_catalog_identifier("namespace", namespace)?;
        validate_catalog_identifier("table", stem)?;
        let catalog = self.rest_catalog_base()?;
        create_rest_namespace_until(&catalog, namespace, self.http_timeout()?)?;
        (0..count)
            .map(|index| {
                let table = format!("{stem}_{index}");
                validate_catalog_identifier("table", &table)?;
                create_rest_empty_table_until(&catalog, namespace, &table, self.http_timeout()?)
                    .with_context(|| format!("provision isolated table {namespace}.{table}"))?;
                Ok(table)
            })
            .collect()
    }

    /// The fixture's own REST Catalog root, without a trailing separator.
    ///
    /// This is the privileged endpoint `up.sh` generated and proved ready. It
    /// is never the vended proxy a scenario later puts in front of it.
    fn rest_catalog_base(&self) -> Result<String> {
        let base = self.endpoints.rest_uri.trim_end_matches('/');
        ensure!(
            base.starts_with("http://") || base.starts_with("https://"),
            "isolated fixture REST Catalog endpoint is not an HTTP(S) URL"
        );
        Ok(base.to_string())
    }

    /// Stops the exact compose project created by this fixture and removes its
    /// generated runtime entry.  It never addresses `nr-iceberg-rest`.
    ///
    /// Teardown is idempotent and does its best to leave nothing behind: the
    /// orderly script path runs first, and a direct label-driven reclaim runs
    /// unconditionally after it.  The script can fail for reasons unrelated to
    /// whether anything actually leaked — a workspace root that no longer
    /// exists, a half-written manifest, a Compose hiccup — and a scenario must
    /// not strand a Docker project on the machine because of one.
    pub fn shutdown(&mut self) -> Result<()> {
        if !self.active {
            return Ok(());
        }
        let cleanup = self.shutdown_active();
        let settlement = self.registration.settle(&cleanup);
        match (cleanup, settlement) {
            (result, Ok(())) => result,
            (Ok(()), Err(error)) => Err(error),
            (Err(cleanup), Err(settlement)) => Err(cleanup.context(format!(
                "isolated fixture cleanup registration also failed: {settlement:#}"
            ))),
        }
    }

    fn shutdown_active(&mut self) -> Result<()> {
        self.active = false;
        let deadline = Instant::now() + FIXTURE_DOCKER_TIMEOUT;
        let project = &self.endpoints.compose_project;
        // Confirm exact project removal even when Compose reports success.
        let ordered = self.compose_env.is_file().then(|| {
            let mut command = self.compose_command();
            command.args(["down", "--volumes", "--remove-orphans"]);
            let ordered_end = deadline.min(Instant::now() + Duration::from_secs(60));
            run_managed_command_until(command, ordered_end)
        });
        let exact = remove_project_docker_state_until(&self.repo_root, project, Some(deadline));
        if self.fixture_root.is_dir() {
            let receipt = match &ordered {
                Some(Ok(output)) => serde_json::json!({
                    "exit": output.status.code(),
                    "success": output.status.success(),
                    "diagnostic": (!output.status.success()).then(|| safe_diagnostics(
                        output, &[&self.minio_root_identity.secret_access_key],
                    )),
                }),
                Some(Err(error)) => serde_json::json!({"error": format!("{error:#}")}),
                None => serde_json::Value::Null,
            };
            let written = fs::write(
                self.fixture_root.join("compose-down.json"),
                serde_json::to_vec_pretty(&serde_json::json!({
                    "compose_down": receipt,
                    "project_resources_removed": exact.is_ok(),
                    "project_cleanup_error": exact.as_ref().err().map(|error| format!("{error:#}")),
                }))?,
            );
            if let Err(error) = written {
                eprintln!("record private REST fixture teardown {project}: {error}");
            }
        }
        exact?;
        for file in ["compose.env", "hook.json", "env.sh", "spark-defaults.conf"] {
            match fs::remove_file(self.fixture_root.join(file)) {
                Ok(()) => {}
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => {
                    return Err(error).context("remove private REST fixture configuration");
                }
            }
        }
        Ok(())
    }

    /// The ordinary user lives in the same disposable MinIO instance as the
    /// catalog. Its lifecycle, including partial startup, is owned by shutdown.
    pub(crate) fn table_issuer(&self) -> Result<TableIssuer> {
        Ok(TableIssuer {
            endpoint: self.endpoints.minio_endpoint.clone(),
            user: self.new_builtin_user_identity("tabl", &uuid::Uuid::now_v7().to_string())?,
            work_limit: self.work_limit,
        })
    }

    fn new_sts_identity(&self, prefix: &str) -> Result<IsolatedStsS3Identity> {
        let user = self.new_builtin_user_identity(prefix, &self.endpoints.compose_project)?;
        mint_minio_sts_identity_until(
            &self.endpoints.minio_endpoint,
            &user,
            self.http_timeout()?,
            None,
        )
        .context("mint isolated MinIO STS credential")
    }

    fn new_builtin_user_identity(&self, prefix: &str, seed: &str) -> Result<IsolatedS3Identity> {
        let identity = IsolatedS3Identity {
            access_key_id: access_key(prefix, seed),
            // MinIO built-in-user secrets are bounded to 8..=40 bytes.
            // Derive a compact test-only value rather than embedding the
            // unbounded unique compose-project name.
            secret_access_key: secret_key(prefix, seed),
        };
        if PRIVATE_IMAGES.with_borrow(Option::is_some) {
            let reference = read_compose_image(&self.compose_env, "MC_IMAGE")?;
            resolve_start_image(&self.repo_root, "MC_IMAGE", &reference, self.work_limit)?;
        }
        let mut command = self.compose_command();
        command
            .args(["run", "--rm", "--no-deps", "-T"])
            .args(["-e", "MINIO_ROOT_USER", "-e", "MINIO_ROOT_PASSWORD"])
            .args(["-e", "VENDED_ACCESS_KEY", "-e", "VENDED_SECRET_KEY"])
            .args(["--entrypoint", "/bin/sh", "mc", "-c"])
            .arg(
                "set -eu; \\
                 /usr/bin/mc alias set minio http://minio:9000 \"$MINIO_ROOT_USER\" \"$MINIO_ROOT_PASSWORD\" >/dev/null; \\
                 /usr/bin/mc admin user add minio \"$VENDED_ACCESS_KEY\" \"$VENDED_SECRET_KEY\" >/dev/null; \\
                 /usr/bin/mc admin policy attach minio readwrite --user \"$VENDED_ACCESS_KEY\" >/dev/null",
            )
            .env("MINIO_ROOT_USER", &self.minio_root_identity.access_key_id)
            .env("MINIO_ROOT_PASSWORD", &self.minio_root_identity.secret_access_key)
            .env("VENDED_ACCESS_KEY", &identity.access_key_id)
            .env("VENDED_SECRET_KEY", &identity.secret_access_key);
        let output = run_bounded_command(
            command,
            remaining_command_timeout(FIXTURE_DOCKER_TIMEOUT, self.work_limit())?,
            "provision isolated MinIO built-in user",
            &[
                &self.minio_root_identity.secret_access_key,
                &identity.secret_access_key,
            ],
        )?;
        if !output.status.success() {
            bail!(
                "provision isolated MinIO built-in user exited with {}; diagnostics: {}",
                output.status,
                safe_diagnostics(
                    &output,
                    &[
                        &self.minio_root_identity.secret_access_key,
                        &identity.secret_access_key,
                    ],
                )
            );
        }
        Ok(identity)
    }
}

pub struct LoopbackS3RestStorage<'a> {
    pub warehouse_uri: &'a str,
    pub endpoint: &'a str,
    pub access_key_id: &'a str,
    pub secret_access_key: &'a str,
}

struct OssRestStorage<'a> {
    pub warehouse_uri: &'a str,
    pub region: &'a str,
    pub role: &'a str,
}

enum RestStorage<'a> {
    File,
    Loopback(LoopbackS3RestStorage<'a>),
    Oss(OssRestStorage<'a>),
}

/// A private REST catalog with a dedicated SQLite database and warehouse.
pub struct LocalWarehouseRestFixture {
    repository: PathBuf,
    warehouse: PathBuf,
    warehouse_uri: String,
    warehouse_created: bool,
    container: String,
    network: String,
    label: String,
    uri: String,
    s3_bridge: Option<LocalRestS3Bridge>,
    work_deadline: Instant,
    registration: Registration,
    closed: bool,
}

impl LocalWarehouseRestFixture {
    pub fn start(root: &Path, name: &str, deadline: Instant) -> Result<Self> {
        Self::start_profile(
            root,
            name,
            PrivateRestInputs::Local,
            deadline,
            RestStorage::File,
        )
    }

    /// Use the prepared storage-table-capable image with the same local FileIO.
    pub fn start_mv(root: &Path, deadline: Instant) -> Result<Self> {
        Self::start_profile(
            root,
            "w6",
            PrivateRestInputs::LocalMv,
            deadline,
            RestStorage::File,
        )
    }

    pub fn start_loopback_s3(
        root: &Path,
        name: &str,
        deadline: Instant,
        storage: LoopbackS3RestStorage<'_>,
    ) -> Result<Self> {
        Self::start_profile(
            root,
            name,
            PrivateRestInputs::Local,
            deadline,
            RestStorage::Loopback(storage),
        )
    }

    fn start_oss(
        root: &Path,
        view_storage: bool,
        deadline: Instant,
        storage: OssRestStorage<'_>,
    ) -> Result<Self> {
        let (name, profile) = if view_storage {
            ("mv-oss", PrivateRestInputs::LocalMv)
        } else {
            ("stock-oss", PrivateRestInputs::Local)
        };
        Self::start_profile(root, name, profile, deadline, RestStorage::Oss(storage))
    }

    fn start_profile(
        root: &Path,
        name: &str,
        profile: PrivateRestInputs,
        deadline: Instant,
        storage: RestStorage<'_>,
    ) -> Result<Self> {
        ensure!(
            !name.is_empty()
                && name.bytes().all(|byte| byte.is_ascii_lowercase()
                    || byte.is_ascii_digit()
                    || matches!(byte, b'-' | b'_')),
            "invalid private local REST fixture name"
        );
        remaining_command_timeout(FIXTURE_DOCKER_TIMEOUT, Some(deadline))?;
        let root = root.canonicalize()?;
        let repository = repository_root()?;
        let (key, reference) = profile
            .references(&repository)?
            .into_iter()
            .next()
            .context("local REST requires one private image")?;
        let image = resolve_start_image(&repository, key, &reference, Some(deadline))?;
        fs::write(
            root.join(format!("{name}-local-rest-image.json")),
            serde_json::to_vec_pretty(&image)?,
        )?;

        let warehouse = root.join(format!("{name}-local-warehouse"));
        let warehouse_uri = reqwest::Url::from_directory_path(&warehouse)
            .map_err(|_| anyhow::anyhow!("local warehouse has no file URI"))?
            .to_string();
        // These Docker resources use exact owner labels. Hash the original
        // scope and fixture path to fit both names within a DNS label.
        let suffix = hex_encode(
            &Sha256::new()
                .chain_update(unique_fixture_id(&root).as_bytes())
                .chain_update(b"\0")
                .chain_update(warehouse.as_os_str().as_encoded_bytes())
                .finalize(),
        );
        let warehouse_uri = match &storage {
            RestStorage::Loopback(storage) => {
                let location = reqwest::Url::parse(storage.warehouse_uri)?;
                ensure!(
                    location.scheme() == "s3"
                        && location.host_str().is_some()
                        && !location.path().trim_matches('/').is_empty()
                        && location.query().is_none()
                        && location.fragment().is_none(),
                    "loopback REST warehouse requires an S3 bucket and key prefix",
                );
                storage.warehouse_uri.to_owned()
            }
            RestStorage::File => warehouse_uri,
            RestStorage::Oss(oss) => oss.warehouse_uri.to_owned(),
        };
        let container = format!("nr-local-rest-{}", &suffix[..32]);
        let network = format!("nr-local-rest-net-{}", &suffix[..32]);
        let label = format!("novarocks.local-rest-fixture={container}");
        let registration = register(&root, "local-warehouse-rest", &container, &label)?;
        let mut fixture = Self {
            repository,
            warehouse,
            warehouse_uri,
            warehouse_created: false,
            container,
            network,
            label,
            uri: String::new(),
            s3_bridge: None,
            work_deadline: deadline,
            registration,
            closed: false,
        };
        let start = fixture.open(&image.image_id, deadline, storage);
        if let Err(error) = start {
            return match fixture.shutdown() {
                Ok(()) => Err(error),
                Err(cleanup) => Err(anyhow::anyhow!(
                    "local REST startup failed: {error:#}; cleanup failed: {cleanup:#}"
                )),
            };
        }
        Ok(fixture)
    }

    fn open(&mut self, image: &str, deadline: Instant, storage: RestStorage<'_>) -> Result<()> {
        let output = run_docker_until(
            &self.repository,
            &["network", "create", "--label", &self.label, &self.network],
            Some(deadline),
        )?;
        ensure!(
            output.status.success(),
            "create the private local REST network"
        );
        let mut command = controlled_command("docker");
        let warehouse_env = format!("CATALOG_WAREHOUSE={}", self.warehouse_uri);
        command.args([
            "run",
            "--pull=never",
            "--detach",
            "--name",
            &self.container,
            "--label",
            &self.label,
            "--network",
            &self.network,
            "--publish",
            "127.0.0.1::8181",
            "--env",
            &warehouse_env,
            "--env",
            "CATALOG_URI=jdbc:sqlite:/tmp/novarocks-local-rest.db",
        ]);
        command.current_dir(&self.repository);
        match storage {
            RestStorage::Oss(oss) => {
                let region = oss.region;
                let role = oss.role;
                let oss_env = [
                    format!("AWS_REGION={region}"),
                    format!("CATALOG_S3_ENDPOINT=https://s3.oss-{region}-internal.aliyuncs.com"),
                    format!("CATALOG_S3_REGION={region}"),
                    format!("CATALOG_CLIENT_REGION={region}"),
                    format!("NOVA_OSS_ROLE_NAME={role}"),
                    format!("CATALOG_CLIENT_CREDENTIALS__PROVIDER_ROLE__NAME={role}"),
                ];
                for entry in &oss_env {
                    command.args(["--env", entry.as_str()]);
                }
                for value in [
                    "CATALOG_IO__IMPL=org.apache.iceberg.aws.s3.S3FileIO",
                    "CATALOG_S3_PATH__STYLE__ACCESS=false",
                    // OSS requires Content-MD5 on S3 DeleteObjects, including
                    // Iceberg's removal of previous metadata after a commit.
                    "CATALOG_CLIENT_LEGACY__MD5__PLUGIN__ENABLED=true",
                    "CATALOG_CLIENT_CREDENTIALS__PROVIDER=org.novarocks.fixture.auth.AliyunEcsCredentialsProvider",
                    "AWS_REQUEST_CHECKSUM_CALCULATION=WHEN_REQUIRED",
                    "AWS_RESPONSE_CHECKSUM_VALIDATION=WHEN_REQUIRED",
                ] {
                    command.args(["--env", value]);
                }
            }
            RestStorage::Loopback(storage) => {
                let endpoint = self.loopback_s3_endpoint(storage.endpoint, deadline)?;
                let endpoint_env = format!("CATALOG_S3_ENDPOINT={endpoint}");
                command.args([
                    "--env",
                    "CATALOG_IO__IMPL=org.apache.iceberg.aws.s3.S3FileIO",
                    "--env",
                    &endpoint_env,
                    "--env",
                    "CATALOG_S3_PATH__STYLE__ACCESS=true",
                    "--env",
                    "AWS_REGION=us-east-1",
                    "--env",
                    "AWS_REQUEST_CHECKSUM_CALCULATION=WHEN_REQUIRED",
                    "--env",
                    "AWS_RESPONSE_CHECKSUM_VALIDATION=WHEN_REQUIRED",
                    "--env",
                    "AWS_ACCESS_KEY_ID",
                    "--env",
                    "AWS_SECRET_ACCESS_KEY",
                ]);
                command
                    .env("AWS_ACCESS_KEY_ID", storage.access_key_id)
                    .env("AWS_SECRET_ACCESS_KEY", storage.secret_access_key);
            }
            RestStorage::File => {
                fs::create_dir(&self.warehouse).context("create the private local warehouse")?;
                self.warehouse_created = true;
                let path = self
                    .warehouse
                    .to_str()
                    .context("local warehouse path must be UTF-8")?;
                let local_mount = format!("type=bind,source={path},target={path}");
                command.args([
                    "--mount",
                    &local_mount,
                    "--env",
                    "CATALOG_IO__IMPL=org.apache.iceberg.hadoop.HadoopFileIO",
                ]);
                if cfg!(target_os = "linux") {
                    use std::os::unix::fs::MetadataExt;
                    let owner = fs::metadata(&self.warehouse)?;
                    let local_user = format!("{}:{}", owner.uid(), owner.gid());
                    command.args(["--user", &local_user]);
                }
            }
        }
        command.arg(image);
        let output = run_managed_command_until(command, deadline)?;
        ensure!(
            output.status.success(),
            "start private local-warehouse REST container"
        );
        let output = run_docker_until(
            &self.repository,
            &["port", &self.container, "8181/tcp"],
            Some(deadline),
        )?;
        ensure!(
            output.status.success(),
            "resolve private local-warehouse REST endpoint"
        );
        let endpoint: std::net::SocketAddr = String::from_utf8(output.stdout)?.trim().parse()?;
        ensure!(
            endpoint.ip().is_loopback(),
            "private local REST endpoint is not loopback"
        );
        self.uri = format!("http://{endpoint}");
        let client = reqwest::blocking::Client::builder().no_proxy().build()?;
        loop {
            let timeout = remaining_command_timeout(Duration::from_secs(1), Some(deadline))?;
            if client
                .get(format!("{}/v1/config", self.uri))
                .timeout(timeout)
                .send()
                .is_ok_and(|reply| reply.status().is_success())
            {
                return Ok(());
            }
            thread::sleep(
                Duration::from_millis(25).min(deadline.saturating_duration_since(Instant::now())),
            );
        }
    }

    fn loopback_s3_endpoint(&mut self, endpoint: &str, deadline: Instant) -> Result<String> {
        let upstream = endpoint
            .strip_prefix("http://")
            .context("audited S3 fixture endpoint must use HTTP")?
            .parse::<std::net::SocketAddr>()?;
        ensure!(
            upstream.ip().is_loopback(),
            "audited S3 fixture must use loopback"
        );
        if cfg!(target_os = "macos") {
            // Docker Desktop mediates connections from containers to the host.
            return Ok(format!("http://host.docker.internal:{}", upstream.port()));
        }
        let output = run_docker_until(
            &self.repository,
            &[
                "network",
                "inspect",
                "--format",
                "{{ (index .IPAM.Config 0).Gateway }}",
                &self.network,
            ],
            Some(deadline),
        )?;
        ensure!(
            output.status.success(),
            "read private Docker network gateway"
        );
        let gateway = String::from_utf8(output.stdout)?
            .trim()
            .parse::<std::net::Ipv4Addr>()?;
        ensure!(
            !gateway.is_unspecified(),
            "private Docker network has no gateway"
        );
        let listener = TcpListener::bind((gateway, 0))?;
        let address = listener.local_addr()?;
        self.s3_bridge = Some(LocalRestS3Bridge::start(listener, upstream)?);
        Ok(format!("http://{address}"))
    }

    pub fn uri(&self) -> &str {
        &self.uri
    }
    pub fn warehouse_uri(&self) -> &str {
        &self.warehouse_uri
    }

    pub fn warehouse_path(&self) -> &Path {
        &self.warehouse
    }

    /// Read the current metadata pointer through the real REST catalog.
    pub fn table_metadata_location(&self, namespace: &str, table: &str) -> Result<String> {
        validate_catalog_identifier("namespace", namespace)?;
        validate_catalog_identifier("table", table)?;
        let response: serde_json::Value = fixture_http_client()?
            .get(format!(
                "{}/v1/namespaces/{namespace}/tables/{table}",
                self.uri
            ))
            .timeout(remaining_command_timeout(
                Duration::from_secs(10),
                Some(self.work_deadline),
            )?)
            .send()?
            .error_for_status()?
            .json()?;
        response["metadata-location"]
            .as_str()
            .map(str::to_owned)
            .context("REST loadTable returned no metadata location")
    }

    pub fn shutdown(&mut self) -> Result<()> {
        if self.closed {
            return Ok(());
        }
        self.closed = true;
        let filter = format!("label={}", self.label);
        let deadline = Some(Instant::now() + FIXTURE_DOCKER_TIMEOUT);
        let cleanup = (|| -> Result<()> {
            let containers = docker_ids_until(
                &self.repository,
                &["ps", "-aq", "--filter", &filter],
                deadline,
            )?;
            ensure!(
                containers.len() <= 1,
                "local REST label resolved more than one private container"
            );
            if let Some(id) = containers.first() {
                let output = run_docker_until(&self.repository, &["rm", "--force", id], deadline)?;
                ensure!(
                    output.status.success(),
                    "remove private local REST REST container"
                );
            }
            ensure!(
                docker_ids_until(
                    &self.repository,
                    &["ps", "-aq", "--filter", &filter],
                    deadline
                )?
                .is_empty(),
                "private local REST REST container still exists"
            );
            if let Some(bridge) = self.s3_bridge.take() {
                bridge.shutdown()?;
            }
            let networks = docker_ids_until(
                &self.repository,
                &["network", "ls", "--quiet", "--filter", &filter],
                deadline,
            )?;
            ensure!(
                networks.len() <= 1,
                "local REST label resolved more than one private network"
            );
            if let Some(id) = networks.first() {
                let output = run_docker_until(&self.repository, &["network", "rm", id], deadline)?;
                ensure!(
                    output.status.success(),
                    "remove the private local REST network"
                );
            }
            ensure!(
                docker_ids_until(
                    &self.repository,
                    &["network", "ls", "--quiet", "--filter", &filter],
                    deadline,
                )?
                .is_empty(),
                "private local REST network still exists"
            );
            if self.warehouse_created {
                match fs::remove_dir_all(&self.warehouse) {
                    Ok(()) => {}
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                    Err(error) => return Err(error).context("remove private local warehouse"),
                }
            }
            Ok(())
        })();
        let receipt = self.registration.settle(&cleanup);
        match (cleanup, receipt) {
            (result, Ok(())) => result,
            (Ok(()), Err(receipt)) => Err(receipt),
            (Err(cleanup), Err(receipt)) => Err(cleanup.context(format!(
                "local REST cleanup reporting also failed: {receipt:#}"
            ))),
        }
    }
}

impl Drop for LocalWarehouseRestFixture {
    fn drop(&mut self) {
        if let Err(error) = self.shutdown() {
            eprintln!("local REST fixture cleanup failed: {error:#}");
        }
    }
}

/// Bridges only the private Docker network gateway to a host loopback S3
/// listener. Forward the bytes unchanged so its signed-request oracle sees
/// the actual credentials and headers selected by the catalog.
struct LocalRestS3Bridge {
    stop: Option<tokio::sync::oneshot::Sender<()>>,
    worker: Option<thread::JoinHandle<Result<()>>>,
}

impl LocalRestS3Bridge {
    fn start(listener: TcpListener, upstream: std::net::SocketAddr) -> Result<Self> {
        listener.set_nonblocking(true)?;
        let (stop, mut stopped) = tokio::sync::oneshot::channel();
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?;
        let worker = thread::Builder::new()
            .name("local-rest-s3-bridge".into())
            .spawn(move || runtime.block_on(async move {
                let listener = tokio::net::TcpListener::from_std(listener)?;
                let mut connections = tokio::task::JoinSet::new();
                loop {
                    tokio::select! {
                        _ = &mut stopped => break,
                        Some(_) = connections.join_next(), if !connections.is_empty() => {}
                        inbound = listener.accept(), if connections.len() < 16 => {
                            let (mut inbound, _) = inbound?;
                            connections.spawn(async move {
                                let Ok(mut outbound) = tokio::net::TcpStream::connect(upstream).await else {
                                    return;
                                };
                                let _ = tokio::io::copy_bidirectional(&mut inbound, &mut outbound).await;
                            });
                        }
                    }
                }
                connections.shutdown().await;
                Ok(())
            }))?;
        Ok(Self {
            stop: Some(stop),
            worker: Some(worker),
        })
    }

    fn shutdown(mut self) -> Result<()> {
        self.join()
    }

    fn join(&mut self) -> Result<()> {
        drop(self.stop.take());
        if let Some(worker) = self.worker.take() {
            worker
                .join()
                .map_err(|_| anyhow::anyhow!("private S3 bridge thread panicked"))??;
        }
        Ok(())
    }
}

impl Drop for LocalRestS3Bridge {
    fn drop(&mut self) {
        let _ = self.join();
    }
}

impl Drop for IsolatedIcebergRestFixture {
    fn drop(&mut self) {
        if let Err(error) = self.shutdown() {
            eprintln!("isolated Iceberg REST fixture cleanup failed: {error:#}");
        }
    }
}

/// Removes one fixture's Docker project and generated runtime entry without
/// depending on any generated file.
///
/// The compose file and env file may already be gone by the time teardown runs,
/// so this addresses containers, volumes, and networks through the
/// `com.docker.compose.project` label that Compose itself writes.  That makes
/// the reclaim safe to repeat and immune to a partially created environment.
fn remove_project_docker_state_until(
    repo_root: &Path,
    compose_project: &str,
    deadline: Option<Instant>,
) -> Result<()> {
    let label = format!("label=com.docker.compose.project={compose_project}");

    let containers = docker_ids_until(repo_root, &["ps", "-aq", "--filter", &label], deadline)?;
    if !containers.is_empty() {
        let mut args = vec!["rm", "-f", "-v"];
        args.extend(containers.iter().map(String::as_str));
        let _ = run_docker_until(repo_root, &args, deadline);
    }
    let networks = docker_ids_until(
        repo_root,
        &["network", "ls", "-q", "--filter", &label],
        deadline,
    )?;
    for network in &networks {
        let _ = run_docker_until(repo_root, &["network", "rm", network], deadline);
    }
    // Volumes must go last: Docker refuses to remove one that a container still
    // references.
    let volumes = docker_ids_until(
        repo_root,
        &["volume", "ls", "-q", "--filter", &label],
        deadline,
    )?;
    for volume in &volumes {
        let _ = run_docker_until(repo_root, &["volume", "rm", volume], deadline);
    }

    confirm_fixture_project_cleanup(compose_project, |args| {
        docker_ids_until(repo_root, args, deadline)
    })
}

/// A successful removal requires a successful final listing of every resource
/// family. Failed observation is an error, never evidence that no resource remains.
fn confirm_fixture_project_cleanup(
    compose_project: &str,
    mut list: impl FnMut(&[&str]) -> Result<Vec<String>>,
) -> Result<()> {
    let label = format!("label=com.docker.compose.project={compose_project}");
    let mut remaining = Vec::new();
    for (family, args) in [
        ("container", vec!["ps", "-aq", "--filter", label.as_str()]),
        (
            "network",
            vec!["network", "ls", "-q", "--filter", label.as_str()],
        ),
        (
            "volume",
            vec!["volume", "ls", "-q", "--filter", label.as_str()],
        ),
    ] {
        let left = list(&args).with_context(|| {
            format!("confirm Docker project {compose_project} {family} cleanup")
        })?;
        if !left.is_empty() {
            remaining.push(format!("{family}(s) {}", left.join(", ")));
        }
    }
    if remaining.is_empty() {
        Ok(())
    } else {
        bail!(
            "Docker project {compose_project} still holds {}",
            remaining.join(" and ")
        )
    }
}

fn service_container_until(
    repo_root: &Path,
    compose_project: &str,
    service: &str,
    deadline: Option<Instant>,
) -> Result<String> {
    let project_label = format!("label=com.docker.compose.project={compose_project}");
    let service_label = format!("label=com.docker.compose.service={service}");
    // mc-init completes before the REST containers start.
    let ps = if service == "mc-init" { "-aq" } else { "-q" };
    let containers = docker_ids_until(
        repo_root,
        &[
            "ps",
            ps,
            "--filter",
            &project_label,
            "--filter",
            &service_label,
        ],
        deadline,
    )?;
    ensure!(
        containers.len() == 1,
        "isolated fixture service {service} has {} containers",
        containers.len()
    );
    Ok(containers[0].clone())
}

fn publication_hook_digest(repo_root: &Path) -> Result<String> {
    let hook_root = repo_root.join("tests/fixtures/iceberg-rest-publication");
    let mut inputs = vec![
        hook_root.join("Dockerfile"),
        repo_root.join("docker/fixture-inputs/versions.json"),
    ];
    let source_root = hook_root.join("src/main/java/org/apache/iceberg/rest/fixture");
    for entry in fs::read_dir(&source_root).context("read publication hook sources")? {
        let path = entry?.path();
        if path
            .extension()
            .is_some_and(|extension| extension == "java")
        {
            inputs.push(path);
        }
    }
    hash_named_files(repo_root, &inputs)
}

fn publication_bases(repo_root: &Path) -> Result<[(&'static str, String); 2]> {
    let recommendation: serde_json::Value = serde_json::from_slice(&fs::read(
        repo_root.join("docker/fixture-inputs/versions.json"),
    )?)
    .context("read recommended hook build versions")?;
    let base = |name: &str| -> Result<String> {
        let item = &recommendation["images"][name];
        Ok(format!(
            "{}:{}",
            item["source"]
                .as_str()
                .context("hook image source is absent")?,
            item["version"]
                .as_str()
                .context("hook image version is absent")?
        ))
    };
    Ok([
        ("HOOK_REST_IMAGE", base("iceberg-rest")?),
        ("HOOK_BUILDER_IMAGE", base("iceberg-spark-base")?),
    ])
}

fn build_publication_hook_image_until(
    repo_root: &Path,
    image: &str,
    bases: &BTreeMap<&str, String>,
    output_id: Option<&Path>,
    deadline: Option<Instant>,
) -> Result<()> {
    let hook_root = repo_root.join("tests/fixtures/iceberg-rest-publication");
    // Preserve the standalone fixture's existing cached image behavior.
    if output_id.is_none() {
        let existing = run_docker_until(repo_root, &["image", "inspect", image], deadline)?;
        if existing.status.success() {
            return Ok(());
        }
        ensure!(
            inspection_failure(&existing.stderr) == ImageIssue::Missing,
            "cannot inspect hook build target: {}",
            safe_diagnostics(&existing, &[])
        );
    }
    let rest_image = &bases["HOOK_REST_IMAGE"];
    let builder_image = &bases["HOOK_BUILDER_IMAGE"];
    let mut command = controlled_command("docker");
    command.current_dir(repo_root).args([
        "build",
        "-t",
        image,
        "--build-arg",
        &format!("REST_IMAGE={rest_image}"),
        "--build-arg",
        &format!("BUILDER_IMAGE={builder_image}"),
    ]);
    if let Some(path) = output_id {
        command.arg("--iidfile").arg(path);
    }
    command.arg(&hook_root);
    let output = run_bounded_command(
        command,
        remaining_command_timeout(FIXTURE_SCRIPT_TIMEOUT, deadline)?,
        "build publication hook image before fixture creation",
        &[],
    )?;
    ensure!(
        output.status.success(),
        "build publication hook image {image}: {}",
        safe_diagnostics(&output, &[])
    );
    Ok(())
}

fn hash_named_files(repo_root: &Path, paths: &[PathBuf]) -> Result<String> {
    ensure!(!paths.is_empty(), "fixture identity file set is empty");
    let mut paths = paths.to_vec();
    paths.sort();
    paths.dedup();
    let mut hasher = Sha256::new();
    for path in paths {
        ensure!(
            path.starts_with(repo_root),
            "fixture identity refuses a file outside the repository"
        );
        let relative = path
            .strip_prefix(repo_root)
            .context("derive fixture identity relative path")?;
        let bytes = fs::read(&path)
            .with_context(|| format!("read fixture identity input {}", path.display()))?;
        ensure!(
            !bytes.is_empty(),
            "fixture identity input {} is empty",
            path.display()
        );
        let relative = relative.to_string_lossy();
        hasher.update((relative.len() as u64).to_le_bytes());
        hasher.update(relative.as_bytes());
        hasher.update((bytes.len() as u64).to_le_bytes());
        hasher.update(bytes);
    }
    Ok(hex_encode(&hasher.finalize()))
}

/// Runs one `docker` command and returns its non-empty output lines.
fn remaining_command_timeout(cap: Duration, deadline: Option<Instant>) -> Result<Duration> {
    let timeout = deadline.map_or(cap, |end| {
        cap.min(end.saturating_duration_since(Instant::now()))
    });
    ensure!(
        !timeout.is_zero(),
        "original private fixture deadline expired"
    );
    Ok(timeout)
}
pub(crate) fn run_docker_until(
    repo_root: &Path,
    args: &[&str],
    deadline: Option<Instant>,
) -> Result<Output> {
    let mut command = controlled_command("docker");
    command.current_dir(repo_root).args(args);
    let end = Instant::now() + remaining_command_timeout(FIXTURE_DOCKER_TIMEOUT, deadline)?;
    if deadline.is_some() {
        run_managed_command_until(command, end)
    } else {
        run_bounded_command(
            command,
            FIXTURE_DOCKER_TIMEOUT,
            "private fixture Docker operation",
            &[],
        )
    }
}
fn docker_ids_until(
    repo_root: &Path,
    args: &[&str],
    deadline: Option<Instant>,
) -> Result<Vec<String>> {
    let output = run_docker_until(repo_root, args, deadline)?;
    ensure!(
        output.status.success(),
        "private Docker listing failed with {}",
        output.status
    );
    Ok(String::from_utf8(output.stdout)?
        .lines()
        .map(str::trim)
        .filter(|v| !v.is_empty())
        .map(str::to_string)
        .collect())
}

fn run_managed_command_until(command: Command, deadline: Instant) -> Result<Output> {
    ensure!(
        Instant::now() < deadline,
        "original private fixture deadline expired"
    );
    let mut request = novarocks_test_support::ManagedCommand::new(command.get_program());
    request.env_clear().args(command.get_args());
    for (key, value) in command.get_envs() {
        match value {
            Some(value) => {
                request.env(key, value);
            }
            None => {
                request.env_remove(key);
            }
        }
    }
    if let Some(directory) = command.get_current_dir() {
        request.current_dir(directory);
    }
    let outcome = novarocks_test_support::capture_command_until(
        request,
        tempfile::tempfile()?,
        tempfile::tempfile()?,
        deadline,
    )?;
    ensure!(
        !outcome.timed_out && outcome.failures.is_empty(),
        "private fixture command failed to settle before its original deadline; diagnostics: {}",
        outcome.diagnostic_root().display()
    );
    let output = outcome.output.clone();
    outcome.release_diagnostics()?;
    Ok(output)
}

fn run_bounded_command(
    mut command: Command,
    timeout: Duration,
    what: &str,
    secrets: &[&str],
) -> Result<Output> {
    let mut stdout = tempfile::tempfile().context("create bounded command stdout capture")?;
    let mut stderr = tempfile::tempfile().context("create bounded command stderr capture")?;
    command
        .stdin(Stdio::null())
        .stdout(Stdio::from(
            stdout.try_clone().context("clone command stdout capture")?,
        ))
        .stderr(Stdio::from(
            stderr.try_clone().context("clone command stderr capture")?,
        ));
    let deadline = Instant::now() + timeout;
    let mut child = command.spawn().with_context(|| format!("start {what}"))?;

    let mut expired = false;
    let status = loop {
        match child
            .try_wait()
            .with_context(|| format!("wait for {what}"))?
        {
            Some(status) => break status,
            None if Instant::now() >= deadline => {
                expired = true;
                let _ = child.kill();
                break child.wait().with_context(|| format!("reap {what}"))?;
            }
            None => thread::sleep(FIXTURE_COMMAND_POLL_INTERVAL),
        }
    };

    let stdout_len = stdout
        .metadata()
        .context("stat command stdout capture")?
        .len();
    let stderr_len = stderr
        .metadata()
        .context("stat command stderr capture")?
        .len();
    let output = Output {
        status,
        stdout: read_command_capture(&mut stdout)?,
        stderr: read_command_capture(&mut stderr)?,
    };
    if expired {
        bail!(
            "{what} did not finish within {}s and was killed; diagnostics: {}",
            timeout.as_secs(),
            safe_diagnostics(&output, secrets)
        );
    }
    ensure!(
        stdout_len <= MAX_COMMAND_CAPTURE_BYTES && stderr_len <= MAX_COMMAND_CAPTURE_BYTES,
        "{what} exited with {status} but exceeded the bounded output capture of {MAX_COMMAND_CAPTURE_BYTES} bytes per stream"
    );
    Ok(output)
}

fn read_command_capture(file: &mut fs::File) -> Result<Vec<u8>> {
    file.seek(SeekFrom::Start(0))
        .context("rewind bounded command capture")?;
    let mut bytes = Vec::new();
    file.take(MAX_COMMAND_CAPTURE_BYTES)
        .read_to_end(&mut bytes)
        .context("read bounded command capture")?;
    Ok(bytes)
}

/// One HTTP client for every call this fixture makes against its own
/// containers, with an explicit bound rather than a library default.
///
/// The fixture must never route to these local endpoints through an ambient
/// proxy: a desktop shell that exports `HTTP_PROXY` would otherwise send
/// loopback catalog and STS traffic somewhere that cannot answer it.
fn fixture_http_client() -> Result<reqwest::blocking::Client> {
    reqwest::blocking::Client::builder()
        .timeout(FIXTURE_HTTP_TIMEOUT)
        .no_proxy()
        .build()
        .context("build isolated fixture HTTP client")
}

/// Creates one namespace in the fixture's own REST Catalog, tolerating a
/// namespace that already exists.
fn create_rest_namespace_until(
    catalog_base: &str,
    namespace: &str,
    timeout: Duration,
) -> Result<()> {
    let response = fixture_http_client()?
        .post(format!("{catalog_base}/v1/namespaces"))
        .timeout(timeout)
        .header("content-type", "application/json")
        .body(rest_create_namespace_body(namespace))
        .send()
        .context("send isolated Iceberg REST create-namespace request")?;
    let status = response.status();
    // `CREATE NAMESPACE IF NOT EXISTS` was the previous semantic, and several
    // scenarios provision more than one table into the same namespace.
    if status == reqwest::StatusCode::CONFLICT {
        return Ok(());
    }
    ensure!(
        status.is_success(),
        "isolated Iceberg REST create-namespace returned HTTP {status}: {}",
        rest_failure_body(response)
    );
    Ok(())
}

/// Creates one empty, unpartitioned Iceberg table with a single optional
/// `BIGINT` column.
///
/// An existing table is a failure rather than a no-op: the previous Spark
/// `CREATE TABLE` carried no `IF NOT EXISTS`, and a scenario that provisions
/// the same table twice has lost track of its own fixture.
fn create_rest_empty_table_until(
    catalog_base: &str,
    namespace: &str,
    table: &str,
    timeout: Duration,
) -> Result<()> {
    create_rest_table_until(
        catalog_base,
        namespace,
        rest_create_table_body(table, false),
        timeout,
    )
}
fn create_rest_table_until(
    catalog_base: &str,
    namespace: &str,
    body: String,
    timeout: Duration,
) -> Result<()> {
    let response = fixture_http_client()?
        .post(format!("{catalog_base}/v1/namespaces/{namespace}/tables"))
        .timeout(timeout)
        .header("content-type", "application/json")
        .body(body)
        .send()
        .context("send isolated Iceberg REST create-table request")?;
    let status = response.status();
    ensure!(
        status.is_success(),
        "isolated Iceberg REST create-table returned HTTP {status}: {}",
        rest_failure_body(response)
    );
    Ok(())
}

fn rest_create_namespace_body(namespace: &str) -> String {
    serde_json::json!({ "namespace": [namespace], "properties": {} }).to_string()
}

fn rest_create_table_body(table: &str, amount: bool) -> String {
    let mut fields = vec![serde_json::json!({"id":1,"name":"v","required":false,"type":"long"})];
    if amount {
        fields.push(serde_json::json!({"id":2,"name":"amount","required":false,"type":"long"}));
    }
    serde_json::json!({
        "name": table,
        "schema": {
            "type": "struct",
            "schema-id": 0,
            "fields":fields
        }
    })
    .to_string()
}

/// A bounded, printable rendering of a failed REST response.
///
/// The fixture's REST Catalog answers with its own error model, which carries
/// no credential material; only the response size needs bounding.
fn rest_failure_body(response: reqwest::blocking::Response) -> String {
    match response.text() {
        Ok(body) => truncate_for_diagnostics(body.trim()),
        Err(error) => format!("<unreadable response body: {error}>"),
    }
}

/// Mints per-table sessions from one ordinary user in this private instance.
pub(crate) struct TableIssuer {
    endpoint: String,
    user: IsolatedS3Identity,
    work_limit: Option<Instant>,
}

impl TableIssuer {
    pub(crate) fn timeout(&self) -> Result<Duration> {
        remaining_command_timeout(FIXTURE_HTTP_TIMEOUT, self.work_limit)
    }

    pub(crate) fn issue(&self, root: &str) -> Result<IsolatedStsS3Identity> {
        let (bucket, path) = root.split_once('/').context("missing table key")?;
        ensure!(
            !path.is_empty() && !root.contains(['*', '?', '$']),
            "invalid table root"
        );
        let policy = serde_json::json!({
            "Version": "2012-10-17",
            "Statement": [
                {
                    "Effect": "Allow",
                    "Action": ["s3:GetObject", "s3:PutObject", "s3:DeleteObject",
                               "s3:AbortMultipartUpload", "s3:ListMultipartUploadParts"],
                    "Resource": [format!("arn:aws:s3:::{root}/*")]
                },
                {
                    "Effect": "Allow",
                    "Action": ["s3:ListBucket"],
                    "Resource": [format!("arn:aws:s3:::{bucket}")],
                    "Condition": {"StringLike": {"s3:prefix": [path, format!("{path}/*")]}}
                }
            ]
        });
        mint_minio_sts_identity_until(
            &self.endpoint,
            &self.user,
            self.timeout()?,
            Some(&policy.to_string()),
        )
    }
}

fn mint_minio_sts_identity_until(
    endpoint: &str,
    user: &IsolatedS3Identity,
    timeout: Duration,
    policy: Option<&str>,
) -> Result<IsolatedStsS3Identity> {
    let endpoint = endpoint
        .parse::<reqwest::Url>()
        .context("parse isolated MinIO STS endpoint")?;
    ensure!(
        endpoint.scheme() == "http" || endpoint.scheme() == "https",
        "isolated MinIO STS endpoint must be HTTP(S)"
    );
    ensure!(
        endpoint.path() == "/" && endpoint.query().is_none(),
        "isolated MinIO STS endpoint must not include a path or query"
    );
    let host = endpoint
        .host_str()
        .context("isolated MinIO STS endpoint has no host")?;
    let canonical_host = endpoint
        .port()
        .map(|port| format!("{host}:{port}"))
        .unwrap_or_else(|| host.to_owned());
    let timestamp = aws_amz_timestamp()?;
    let date = &timestamp[..8];
    let mut body = format!(
        "Action=AssumeRole&Version=2011-06-15&DurationSeconds={MINIO_STS_DURATION_SECONDS}&RoleArn=arn%3Aaws%3Aiam%3A%3A123456789012%3Arole%2Fcca1-vended&RoleSessionName=cca1-vended"
    );
    if let Some(policy) = policy {
        body.push_str("&Policy=");
        body.push_str(
            &percent_encoding::utf8_percent_encode(policy, percent_encoding::NON_ALPHANUMERIC)
                .to_string(),
        );
    }
    let payload_hash = sha256_hex(body.as_bytes());
    let canonical_headers = format!(
        "content-type:application/x-www-form-urlencoded\nhost:{canonical_host}\nx-amz-content-sha256:{payload_hash}\nx-amz-date:{timestamp}\n"
    );
    let signed_headers = "content-type;host;x-amz-content-sha256;x-amz-date";
    let canonical_request =
        format!("POST\n/\n\n{canonical_headers}\n{signed_headers}\n{payload_hash}");
    let scope = format!("{date}/us-east-1/sts/aws4_request");
    let string_to_sign = format!(
        "AWS4-HMAC-SHA256\n{timestamp}\n{scope}\n{}",
        sha256_hex(canonical_request.as_bytes())
    );
    let signing_key = aws_v4_signing_key(&user.secret_access_key, date, "us-east-1", "sts");
    let signature = hex_encode(&hmac_sha256(&signing_key, string_to_sign.as_bytes()));
    let authorization = format!(
        "AWS4-HMAC-SHA256 Credential={}/{scope}, SignedHeaders={signed_headers}, Signature={signature}",
        user.access_key_id
    );

    let response = fixture_http_client()?
        .post(endpoint)
        .timeout(timeout)
        .header("content-type", "application/x-www-form-urlencoded")
        .header("host", canonical_host)
        .header("x-amz-content-sha256", payload_hash)
        .header("x-amz-date", timestamp)
        .header("authorization", authorization)
        .body(body)
        .send()
        .context("send isolated MinIO STS AssumeRole request")?;
    let status = response.status();
    ensure!(
        status.is_success(),
        "isolated MinIO STS AssumeRole returned HTTP {status}"
    );
    let xml = response
        .text()
        .context("read isolated MinIO STS AssumeRole response")?;
    let expiration = sts_xml_value(&xml, "Expiration")?;
    let not_after_unix_ms = OffsetDateTime::parse(&expiration, &Rfc3339)
        .context("parse isolated MinIO STS credential expiration")?
        .unix_timestamp_nanos()
        .checked_div(1_000_000)
        .and_then(|milliseconds| u64::try_from(milliseconds).ok())
        .context("isolated MinIO STS credential expiration is before the Unix epoch")?;
    Ok(IsolatedStsS3Identity {
        access_key_id: sts_xml_value(&xml, "AccessKeyId")?,
        secret_access_key: sts_xml_value(&xml, "SecretAccessKey")?,
        session_token: sts_xml_value(&xml, "SessionToken")?,
        not_after_unix_ms,
    })
}

/// The path of an object request as its signature must spell it. Callers pass
/// either an Iceberg location (`k=1`) or the path a relay observed (`k%3D1`),
/// so an existing escape stays as it is.
fn encode_query_value(value: &str) -> String {
    encode_object_path(&value.replace('%', "%25")).replace('/', "%2F")
}

fn encode_object_path(path: &str) -> String {
    use std::fmt::Write as _;
    let mut encoded = String::with_capacity(path.len());
    for byte in path.bytes() {
        if byte.is_ascii_alphanumeric() || b"-._~/%".contains(&byte) {
            encoded.push(char::from(byte));
        } else {
            write!(encoded, "%{byte:02X}").expect("writing to a String cannot fail");
        }
    }
    encoded
}

pub(crate) fn aws_amz_timestamp() -> Result<String> {
    let now = OffsetDateTime::now_utc();
    Ok(format!(
        "{:04}{:02}{:02}T{:02}{:02}{:02}Z",
        now.year(),
        u8::from(now.month()),
        now.day(),
        now.hour(),
        now.minute(),
        now.second()
    ))
}

pub(crate) fn aws_v4_signing_key(
    secret: &str,
    date: &str,
    region: &str,
    service: &str,
) -> [u8; 32] {
    let mut initial = b"AWS4".to_vec();
    initial.extend_from_slice(secret.as_bytes());
    let date_key = hmac_sha256(&initial, date.as_bytes());
    let region_key = hmac_sha256(&date_key, region.as_bytes());
    let service_key = hmac_sha256(&region_key, service.as_bytes());
    hmac_sha256(&service_key, b"aws4_request")
}

pub(crate) fn hmac_sha256(key: &[u8], message: &[u8]) -> [u8; 32] {
    let mut mac = Hmac::<Sha256>::new_from_slice(key).expect("HMAC accepts arbitrary key sizes");
    mac.update(message);
    mac.finalize().into_bytes().into()
}

pub(crate) fn sha256_hex(value: &[u8]) -> String {
    hex_encode(&Sha256::digest(value))
}

pub(crate) fn hex_encode(value: &[u8]) -> String {
    value.iter().map(|byte| format!("{byte:02x}")).collect()
}

fn sts_xml_value(xml: &str, element: &str) -> Result<String> {
    let open = format!("<{element}>");
    let close = format!("</{element}>");
    let (_, after_open) = xml
        .split_once(&open)
        .with_context(|| format!("isolated MinIO STS response has no {element}"))?;
    let (value, _) = after_open
        .split_once(&close)
        .with_context(|| format!("isolated MinIO STS response has no closing {element}"))?;
    ensure!(
        !value.is_empty(),
        "isolated MinIO STS response has an empty {element}"
    );
    Ok(value.to_owned())
}

fn repository_root() -> Result<PathBuf> {
    let manifest_dir = Path::new(env!("CARGO_MANIFEST_DIR"));
    manifest_dir
        .ancestors()
        .nth(2)
        .context("resolve repository root from cluster-harness manifest directory")?
        .canonicalize()
        .context("canonicalize repository root")
}

fn ensure_absolute_directory(path: &Path) -> Result<PathBuf> {
    fs::create_dir_all(path)
        .with_context(|| format!("create scenario runtime root {}", path.display()))?;
    path.canonicalize()
        .with_context(|| format!("canonicalize scenario runtime root {}", path.display()))
}

fn unique_fixture_id(scenario_root: &Path) -> String {
    let sequence = NEXT_FIXTURE_ID.fetch_add(1, Ordering::Relaxed);
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    let name = scenario_root
        .file_name()
        .and_then(OsStr::to_str)
        .unwrap_or_default();
    let name: String = name
        .bytes()
        .filter(|byte| byte.is_ascii_alphanumeric() || *byte == b'-')
        .take(24)
        .map(|byte| char::from(byte.to_ascii_lowercase()))
        .collect();
    format!(
        "{FIXTURE_PREFIX}-{name}-{}-{nanos}-{sequence}",
        std::process::id()
    )
}

fn fixture_credentials(fixture_id: &str) -> (String, String) {
    (
        access_key("cca", fixture_id),
        format!("cca1-root-secret-{fixture_id}"),
    )
}

fn access_key(prefix: &str, value: &str) -> String {
    debug_assert!(prefix.len() <= 4);
    let mut hash = 0xcbf29ce484222325_u64;
    for byte in value.bytes() {
        hash ^= u64::from(byte);
        hash = hash.wrapping_mul(0x100000001b3);
    }
    format!("{prefix}{hash:016x}")
}

fn secret_key(prefix: &str, value: &str) -> String {
    format!("s{}", access_key(prefix, value))
}

/// Bounds one namespace or table name to a lower-case identifier.
///
/// The name now lands in a REST Catalog URL path rather than in SQL text, so
/// this keeps a fixture name from having to be escaped, percent-encoded, or
/// reinterpreted as another path segment.
fn validate_catalog_identifier(kind: &str, value: &str) -> Result<()> {
    let mut characters = value.bytes();
    let Some(first) = characters.next() else {
        bail!("isolated fixture {kind} must not be empty");
    };
    if !(first.is_ascii_lowercase() || first == b'_')
        || !characters.all(|character| {
            character.is_ascii_lowercase() || character.is_ascii_digit() || character == b'_'
        })
    {
        bail!("isolated fixture {kind} must be a lower-case identifier, got {value:?}");
    }
    Ok(())
}

fn write_private_file(path: &Path, contents: impl AsRef<[u8]>) -> Result<()> {
    use std::io::Write as _;
    use std::os::unix::fs::OpenOptionsExt;
    fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(path)?
        .write_all(contents.as_ref())?;
    Ok(())
}

fn fixture_input_directory(repository: &Path) -> PathBuf {
    repository.join("docker/iceberg-rest/runtime/local")
}

fn read_compose_image(path: &Path, key: &str) -> Result<String> {
    let input = fs::read_to_string(path).with_context(|| {
        format!(
            "read explicit private fixture image input {}",
            path.display()
        )
    })?;
    let mut values = input.lines().filter_map(|line| {
        let (name, value) = line.split_once('=')?;
        (name.trim() == key).then_some(value.trim())
    });
    let value = values
        .next()
        .with_context(|| format!("missing private fixture image {key} in {}", path.display()))?;
    let image = value
        .strip_prefix('\'')
        .and_then(|value| value.strip_suffix('\''))
        .unwrap_or(value);
    ensure!(
        values.next().is_none()
            && !image.is_empty()
            && image
                .bytes()
                .all(|byte| { byte.is_ascii_alphanumeric() || b"./_:@-".contains(&byte) }),
        "invalid or duplicate private fixture image input {key} in {}",
        path.display()
    );
    Ok(image.to_owned())
}

/// Supply follows the fixture startup path, independent of scenario labels.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub enum PrivateRestInputs {
    Local,
    LocalMv,
    Compose,
    ComposeWithSpark,
    Publication,
}

impl PrivateRestInputs {
    fn references(self, repository: &Path) -> Result<BTreeMap<&'static str, String>> {
        let path = fixture_input_directory(repository).join("compose.env");
        let keys: &[&str] = match self {
            Self::Local => &["REST_IMAGE"],
            Self::LocalMv => &["REST_MV_IMAGE"],
            Self::Publication => &["MINIO_IMAGE", "MC_IMAGE", "REST_MV_IMAGE"],
            Self::Compose => &["MINIO_IMAGE", "MC_IMAGE", "REST_IMAGE", "REST_MV_IMAGE"],
            Self::ComposeWithSpark => &[
                "MINIO_IMAGE",
                "MC_IMAGE",
                "REST_IMAGE",
                "REST_MV_IMAGE",
                "SPARK_IMAGE",
            ],
        };
        let mut images = BTreeMap::new();
        for &key in keys {
            images.insert(key, read_compose_image(&path, key)?);
        }
        if self == Self::Publication {
            images.extend(publication_bases(repository)?);
        }
        Ok(images)
    }

    /// Read-only. The caller may share an inspection cache across members.
    pub fn resolve_with(
        self,
        mut inspect: impl FnMut(&str) -> Result<(String, String)>,
    ) -> Result<Value> {
        let mut images = serde_json::Map::new();
        let repository = repository_root()?;
        if self == Self::Publication {
            images.insert(
                "hook_sources_sha256".into(),
                Value::String(publication_hook_digest(&repository)?),
            );
        }
        for (key, image_reference) in self.references(&repository)? {
            let (image_id, platform) = inspect(&image_reference)
                .with_context(|| format!("private fixture image {key}"))?;
            images.insert(
                key.into(),
                serde_json::to_value(IsolatedIcebergRestImageIdentity {
                    image_reference,
                    image_id,
                    platform,
                })?,
            );
        }
        Ok(Value::Object(images))
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ImageIssue {
    Missing,
    Unavailable,
}

impl fmt::Display for ImageIssue {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::Missing => "missing local image",
            Self::Unavailable => "cannot inspect local image",
        })
    }
}

fn inspection_failure(stderr: &[u8]) -> ImageIssue {
    let diagnostic = String::from_utf8_lossy(stderr).to_ascii_lowercase();
    if diagnostic
        .trim_start()
        .starts_with("error response from daemon: no such image:")
        || diagnostic.trim_start().starts_with("error: no such image:")
    {
        ImageIssue::Missing
    } else {
        ImageIssue::Unavailable
    }
}

pub fn inspect_local_image(reference: &str) -> Result<(String, String)> {
    inspect_image_until(&repository_root()?, reference, None)
}

fn inspect_image_until(
    repository: &Path,
    reference: &str,
    deadline: Option<Instant>,
) -> Result<(String, String)> {
    let result = run_docker_until(
        repository,
        &[
            "image",
            "inspect",
            "--format",
            "{{.Id}} {{.Os}}/{{.Architecture}}",
            reference,
        ],
        deadline,
    )
    .context(ImageIssue::Unavailable)?;
    if !result.status.success() {
        return Err(anyhow::Error::msg(inspection_failure(&result.stderr)));
    }
    parse_image_identity(std::str::from_utf8(&result.stdout).context(ImageIssue::Unavailable)?)
        .context(ImageIssue::Unavailable)
}

fn parse_image_identity(output: &str) -> Result<(String, String)> {
    let (id, platform) = output
        .trim()
        .split_once(' ')
        .context("missing local image ID or platform")?;
    ensure!(
        id.strip_prefix("sha256:").is_some_and(|hex| hex.len() == 64
            && hex
                .bytes()
                .all(|byte| byte.is_ascii_hexdigit() && !byte.is_ascii_uppercase()))
            && platform
                .split_once('/')
                .is_some_and(|(os, arch)| !os.is_empty() && !arch.is_empty())
            && !platform.contains(char::is_whitespace),
        "invalid local image ID or platform"
    );
    Ok((id.into(), platform.into()))
}

// System starts private fixtures synchronously inside one member. Keep the
// selection local to that scope, including on panic and nested invocations.
thread_local! {
    static PRIVATE_IMAGES: RefCell<Option<Value>> = const { RefCell::new(None) };
}

pub fn with_private_images<T>(images: Option<&Value>, run: impl FnOnce() -> T) -> T {
    struct Restore(Option<Value>);
    impl Drop for Restore {
        fn drop(&mut self) {
            PRIVATE_IMAGES.set(self.0.take());
        }
    }
    let _restore = Restore(PRIVATE_IMAGES.replace(images.cloned()));
    run()
}

fn check_selected(key: &str, observed: &impl Serialize) -> Result<()> {
    PRIVATE_IMAGES.with_borrow(|images| {
        if let Some(images) = images {
            ensure!(
                images[key] == serde_json::to_value(observed)?,
                "private fixture {key} differs from selected input"
            );
        }
        Ok(())
    })
}

fn resolve_start_image(
    repository: &Path,
    key: &str,
    reference: &str,
    deadline: Option<Instant>,
) -> Result<IsolatedIcebergRestImageIdentity> {
    let (image_id, platform) = inspect_image_until(repository, reference, deadline)?;
    let observed = IsolatedIcebergRestImageIdentity {
        image_id,
        platform,
        image_reference: reference.into(),
    };
    check_selected(key, &observed)?;
    Ok(observed)
}

fn shell_literal(value: &str) -> String {
    let quoted = value.replace('\'', r#"'"'"'"#);
    format!("'{quoted}'")
}

pub(crate) fn controlled_environment_values(
    source: impl IntoIterator<Item = (OsString, OsString)>,
) -> Vec<(OsString, OsString)> {
    // Keep this transport and tooling allowlist aligned with trino_fixture.py.
    // Generated endpoints, credentials and Compose overrides are never inputs.
    const PRESERVED: &[&str] = &[
        "PATH",
        "HOME",
        "TMPDIR",
        "LANG",
        "LC_ALL",
        "SSL_CERT_FILE",
        "DOCKER_CONTEXT",
        "DOCKER_HOST",
        "DOCKER_TLS_VERIFY",
        "DOCKER_CERT_PATH",
        "DOCKER_CONFIG",
        "XDG_CONFIG_HOME",
        "XDG_CACHE_HOME",
        "XDG_STATE_HOME",
        "NOVA_FIXTURE_STORE",
    ];
    source
        .into_iter()
        .filter(|(key, _)| key.to_str().is_some_and(|key| PRESERVED.contains(&key)))
        .collect()
}

fn apply_controlled_environment(
    command: &mut Command,
    source: impl IntoIterator<Item = (OsString, OsString)>,
) {
    command
        .env_clear()
        .envs(controlled_environment_values(source));
}

fn controlled_command(program: impl AsRef<OsStr>) -> Command {
    let mut command = Command::new(program);
    apply_controlled_environment(&mut command, std::env::vars_os());
    command
}

fn safe_diagnostics(output: &Output, secrets: &[&str]) -> String {
    let mut text = String::from_utf8_lossy(&output.stderr).into_owned();
    if !output.stdout.is_empty() {
        if !text.is_empty() {
            text.push(' ');
        }
        text.push_str(&String::from_utf8_lossy(&output.stdout));
    }
    let mut text = text.replace('\n', " ");
    for secret in secrets.iter().copied().filter(|secret| !secret.is_empty()) {
        text = text.replace(secret, "<redacted>");
    }
    truncate_for_diagnostics(&text)
}

/// Bounds one diagnostic string without splitting a character.
///
/// Child output is lossily decoded before it reaches here, so the byte at the
/// cap can land inside a multi-byte character; slicing there would panic while
/// reporting some other failure.
fn truncate_for_diagnostics(text: &str) -> String {
    if text.len() <= MAX_DIAGNOSTIC_BYTES {
        return text.to_string();
    }
    let mut end = MAX_DIAGNOSTIC_BYTES;
    while end > 0 && !text.is_char_boundary(end) {
        end -= 1;
    }
    format!("{}...<truncated>", &text[..end])
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeSet;
    use std::os::unix::process::ExitStatusExt;

    #[test]
    fn controlled_environment_preserves_transport_and_private_supply_only() {
        let source = [
            ("PATH", "/usr/bin:/bin"),
            ("HOME", "/tmp/fixture-home"),
            ("DOCKER_CONTEXT", "test-daemon"),
            ("DOCKER_HOST", "unix:///tmp/fixture.sock"),
            ("XDG_CACHE_HOME", "/tmp/fixture-cache"),
            ("NOVA_FIXTURE_STORE", "/tmp/private-bom"),
            ("XDG_STATE_HOME", "/tmp/fixture-state"),
            ("NOVA_ENV_REST_PORT", "8181"),
            ("NOVA_ENV_UNKNOWN_FUTURE_OVERRIDE", "foreign"),
            ("NOVAROCKS_WORKSPACE_ROOT", "/foreign/worktree"),
            ("COMPOSE_PROJECT_NAME", "nr-iceberg-rest"),
            ("ICEBERG_REST_IMAGE", "foreign-image"),
            ("AWS_S3_SECRET_ACCESS_KEY", "foreign-secret"),
        ];
        let mut command = Command::new("/usr/bin/env");
        apply_controlled_environment(
            &mut command,
            source
                .into_iter()
                .map(|(key, value)| (key.into(), value.into())),
        );
        let output = run_bounded_command(command, FIXTURE_PROBE_TIMEOUT, "environment probe", &[])
            .expect("read controlled environment");
        assert!(output.status.success());
        let actual = String::from_utf8(output.stdout).unwrap();
        for expected in [
            "DOCKER_CONTEXT=test-daemon",
            "DOCKER_HOST=unix:///tmp/fixture.sock",
            "XDG_CACHE_HOME=/tmp/fixture-cache",
            "NOVA_FIXTURE_STORE=/tmp/private-bom",
            "XDG_STATE_HOME=/tmp/fixture-state",
        ] {
            assert!(actual.lines().any(|line| line == expected), "{actual}");
        }
        for forbidden in [
            "NOVA_ENV_",
            "NOVAROCKS_WORKSPACE_ROOT",
            "COMPOSE_",
            "ICEBERG_REST_IMAGE",
            "AWS_",
        ] {
            assert!(!actual.contains(forbidden), "{actual}");
        }
    }

    #[test]
    fn generated_access_keys_fit_minio_s3_limits_and_debug_is_redacted() {
        let initial = IsolatedS3Identity {
            access_key_id: access_key("ccai", "fixture"),
            secret_access_key: "do-not-print-this".to_string(),
        };
        assert_eq!(initial.access_key_id.len(), 20);
        assert!(!format!("{initial:?}").contains("do-not-print-this"));
    }

    #[test]
    fn expired_scenario_refuses_before_creating_private_resources() {
        let root = tempfile::tempdir().unwrap();
        let scenario = root.path().join("not-created");
        let error = IsolatedIcebergRestFixture::start_until(&scenario, Instant::now())
            .err()
            .expect("expired private fixture must fail");
        assert!(error.to_string().contains("deadline expired"));
        assert!(!scenario.exists());
    }

    #[test]
    fn diagnostics_redact_fixture_secrets() {
        let output = Output {
            status: std::process::ExitStatus::from_raw(1),
            stdout: b"first-secret".to_vec(),
            stderr: b"second-secret".to_vec(),
        };
        let diagnostics = safe_diagnostics(&output, &["first-secret", "second-secret"]);
        assert!(!diagnostics.contains("first-secret"));
        assert!(!diagnostics.contains("second-secret"));
        assert!(diagnostics.contains("<redacted>"));
    }

    #[test]
    fn fixture_table_identifiers_are_strictly_bounded() {
        validate_catalog_identifier("namespace", "vended_rest_db").expect("valid namespace");
        validate_catalog_identifier("table", "vended_rest_data").expect("valid table");
        assert!(validate_catalog_identifier("table", "vended-rest").is_err());
        assert!(validate_catalog_identifier("table", "vended_rest; DROP TABLE t").is_err());
        assert!(validate_catalog_identifier("table", "1vended").is_err());
        // The name reaches a URL path now, so anything that could open a new
        // path segment or a query has to be refused before it is formatted in.
        assert!(validate_catalog_identifier("table", "vended/../other").is_err());
        assert!(validate_catalog_identifier("table", "vended?purgeRequested=true").is_err());
    }

    #[test]
    fn provisioning_requests_are_exactly_the_iceberg_rest_create_payloads() {
        let namespace: serde_json::Value =
            serde_json::from_str(&rest_create_namespace_body("vended_refresh_db"))
                .expect("namespace body is JSON");
        assert_eq!(
            namespace,
            serde_json::json!({ "namespace": ["vended_refresh_db"], "properties": {} })
        );

        let table: serde_json::Value =
            serde_json::from_str(&rest_create_table_body("vended_refresh_data", false))
                .expect("table body is JSON");
        // One optional BIGINT column and no partition spec: exactly the table
        // the Spark `CREATE TABLE ... (v BIGINT) USING iceberg` used to make.
        assert_eq!(
            table,
            serde_json::json!({
                "name": "vended_refresh_data",
                "schema": {
                    "type": "struct",
                    "schema-id": 0,
                    "fields": [
                        { "id": 1, "name": "v", "required": false, "type": "long" }
                    ]
                }
            })
        );
    }

    #[test]
    fn a_bounded_command_returns_the_output_of_a_command_that_finishes() {
        let mut command = Command::new("/bin/sh");
        command.args(["-c", "printf out; printf err >&2; exit 3"]);
        let output = run_bounded_command(command, Duration::from_secs(30), "probe", &[])
            .expect("a finished command is not a timeout");
        assert_eq!(output.status.code(), Some(3));
        assert_eq!(output.stdout, b"out");
        assert_eq!(output.stderr, b"err");
    }

    #[test]
    fn a_bounded_command_kills_a_child_that_outlives_its_deadline() {
        let started = Instant::now();
        let mut command = Command::new("/bin/sh");
        command.args(["-c", "sleep 600"]);
        let error = run_bounded_command(command, Duration::from_millis(200), "probe", &[])
            .expect_err("a command that outlives its deadline must fail");
        assert!(
            format!("{error:#}").contains("did not finish within"),
            "unexpected error: {error:#}"
        );
        // The point of the bound is that the wait returns; a `wait_with_output`
        // here would still be blocked ten minutes from now.
        assert!(started.elapsed() < Duration::from_secs(30));
    }

    #[test]
    fn a_bounded_command_expires_even_while_its_child_is_still_writing() {
        // The child writes more than a pipe buffer before it sleeps. Capture
        // must not block its exit or wait for inherited handles after timeout.
        let started = Instant::now();
        let mut command = Command::new("/bin/sh");
        command.args(["-c", "yes novarocks | head -c 4000000; sleep 600"]);
        let error = run_bounded_command(command, Duration::from_millis(500), "probe", &[])
            .expect_err("a command that outlives its deadline must fail");
        assert!(
            format!("{error:#}").contains("did not finish within"),
            "unexpected error: {error:#}"
        );
        assert!(started.elapsed() < Duration::from_secs(30));
    }

    #[test]
    fn a_bounded_command_timeout_redacts_fixture_secrets() {
        let mut command = Command::new("/bin/sh");
        command.args(["-c", "echo leaked-fixture-secret; sleep 600"]);
        let error = run_bounded_command(
            command,
            Duration::from_millis(200),
            "probe",
            &["leaked-fixture-secret"],
        )
        .expect_err("a command that outlives its deadline must fail");
        let rendered = format!("{error:#}");
        assert!(!rendered.contains("leaked-fixture-secret"));
        assert!(rendered.contains("<redacted>"));
    }

    #[test]
    fn diagnostics_are_bounded_without_splitting_a_character() {
        let long = "\u{4e2d}".repeat(MAX_DIAGNOSTIC_BYTES);
        let truncated = truncate_for_diagnostics(&long);
        assert!(truncated.ends_with("...<truncated>"));
        assert!(truncated.len() <= MAX_DIAGNOSTIC_BYTES + "...<truncated>".len());
        assert!(truncate_for_diagnostics("short").eq("short"));
    }

    #[test]
    fn only_the_spark_supply_requires_the_spark_image() -> Result<()> {
        let repository = tempfile::tempdir()?;
        let directory = fixture_input_directory(repository.path());
        fs::create_dir_all(&directory)?;
        let env = directory.join("compose.env");
        for (profile, key) in [
            (PrivateRestInputs::Local, "REST_IMAGE"),
            (PrivateRestInputs::LocalMv, "REST_MV_IMAGE"),
        ] {
            fs::write(&env, format!("{key}='local:test'\n"))?;
            assert_eq!(
                profile.references(repository.path())?,
                BTreeMap::from([(key, "local:test".into())])
            );
        }
        let complete = "REST_IMAGE=rest\nREST_MV_IMAGE=mv\nMC_IMAGE=mc\nMINIO_IMAGE=minio\nSPARK_IMAGE=spark\n";
        fs::write(&env, complete)?;
        assert_eq!(
            PrivateRestInputs::ComposeWithSpark
                .references(repository.path())?
                .len(),
            5
        );
        fs::write(&env, complete.trim_end_matches("SPARK_IMAGE=spark\n"))?;
        assert_eq!(
            PrivateRestInputs::Compose.references(repository.path())?,
            BTreeMap::from([
                ("MINIO_IMAGE", "minio".into()),
                ("MC_IMAGE", "mc".into()),
                ("REST_IMAGE", "rest".into()),
                ("REST_MV_IMAGE", "mv".into()),
            ])
        );
        assert!(
            PrivateRestInputs::ComposeWithSpark
                .references(repository.path())
                .unwrap_err()
                .to_string()
                .contains("SPARK_IMAGE")
        );
        assert!(
            PrivateRestInputs::Local
                .references(repository.path())
                .is_ok()
        );
        assert!(
            PrivateRestInputs::LocalMv
                .references(repository.path())
                .is_ok()
        );
        Ok(())
    }

    #[test]
    fn image_inspection_distinguishes_missing_supply_from_daemon_failure() {
        for (stderr, expected) in [
            (
                "Error response from daemon: No such image: example",
                ImageIssue::Missing,
            ),
            ("Error: No such image: example", ImageIssue::Missing),
            (
                "Cannot connect to the Docker daemon",
                ImageIssue::Unavailable,
            ),
        ] {
            let error =
                anyhow::Error::msg(inspection_failure(stderr.as_bytes())).context("REST_IMAGE");
            assert_eq!(error.downcast_ref::<ImageIssue>(), Some(&expected));
        }
    }

    #[test]
    fn private_selection_rejects_retargeted_images_and_keeps_runtime_platform() -> Result<()> {
        let id = format!("sha256:{}", "b".repeat(64));
        for arch in ["amd64", "arm64"] {
            let (image_id, platform) = parse_image_identity(&format!("{id} linux/{arch}\n"))?;
            assert_eq!(platform, format!("linux/{arch}"));
            let selected = IsolatedIcebergRestImageIdentity {
                image_reference: "private/rest:local".into(),
                image_id,
                platform,
            };
            let inputs = serde_json::json!({"REST_IMAGE": selected});
            let mut changed = selected.clone();
            changed.image_id = format!("sha256:{}", "a".repeat(64));
            with_private_images(Some(&inputs), || {
                assert!(check_selected("REST_IMAGE", &selected).is_ok());
                assert!(check_selected("REST_IMAGE", &changed).is_err());
                assert!(check_selected("REST_MV_IMAGE", &selected).is_err());
            });
            assert!(check_selected("REST_IMAGE", &changed).is_ok());
        }
        assert!(parse_image_identity(&id).is_err());
        assert!(parse_image_identity("sha256:1 linux/amd64").is_err());
        Ok(())
    }

    #[test]
    fn provider_runtime_identity_serialization_is_safe_and_exact() {
        let identity = IsolatedIcebergRestRuntimeIdentity {
            schema_version: 1,
            images: BTreeMap::from([(
                "rest".to_string(),
                IsolatedIcebergRestImageIdentity {
                    image_id: format!("sha256:{}", "a".repeat(64)),
                    image_reference: "apache/iceberg-rest-fixture:1.10.1".to_string(),
                    platform: "linux/amd64".into(),
                },
            )]),
            compose_sha256: "b".repeat(64),
            scripts_sha256: "c".repeat(64),
            model_sha256: "d".repeat(64),
            rest_version: Some("1.10.1".to_string()),
            minio_version: None,
        };
        let value = serde_json::to_value(identity).expect("serialize runtime identity");
        let keys = value
            .as_object()
            .expect("runtime identity object")
            .keys()
            .map(String::as_str)
            .collect::<BTreeSet<_>>();
        assert_eq!(
            keys,
            BTreeSet::from([
                "compose_sha256",
                "images",
                "minio_version",
                "model_sha256",
                "rest_version",
                "schema_version",
                "scripts_sha256",
            ])
        );
        let text = value.to_string();
        for forbidden in ["endpoint", "port", "project", "secret", "warehouse"] {
            assert!(!text.to_ascii_lowercase().contains(forbidden));
        }
    }

    #[test]
    fn shared_warehouse_confines_oracle_access_to_one_scenario() {
        let scope = WarehouseScope::Shared("s3://warehouse/run".into());
        scope
            .check_object("s3://warehouse/run/ns/t/k%3D1/part.parquet")
            .unwrap();
        for path in [
            "run",
            "run-other/file",
            "run/../file",
            "run/%2E%2E/file",
            "run/ns%2F..%2F../x",
        ] {
            assert!(
                scope
                    .check_object(&format!("s3://warehouse/{path}"))
                    .is_err()
            );
        }
    }

    #[test]
    fn object_paths_accept_locations_and_observed_request_paths() {
        for path in ["warehouse/k=a b/f.parquet", "warehouse/k%3Da%20b/f.parquet"] {
            assert_eq!(encode_object_path(path), "warehouse/k%3Da%20b/f.parquet");
        }
    }

    #[test]
    fn private_metadata_listing_paginates_empty_pages_and_fails_closed_on_access_errors() {
        use std::io::{BufRead, BufReader, Write};
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let store = FixtureObjectStore {
            endpoint: format!("http://{}", listener.local_addr().unwrap()),
            warehouses: WarehouseScope::Private(["s3://owned/root".into(), "s3://other".into()]),
            identity: IsolatedS3Identity {
                access_key_id: "test".into(),
                secret_access_key: "secret".into(),
            },
            work_limit: Some(Instant::now() + Duration::from_secs(10)),
        };
        let server = thread::spawn(move || {
            for (token, status, page) in [
                (
                    "",
                    "200 OK",
                    "<Contents><Key>root%2Ft%2Fmetadata%2Fa.metadata.json</Key></Contents><IsTruncated>true</IsTruncated><NextContinuationToken>a+/=</NextContinuationToken>",
                ),
                (
                    "continuation-token=a%2B%2F%3D&",
                    "200 OK",
                    "<IsTruncated>true</IsTruncated><NextContinuationToken>b</NextContinuationToken>",
                ),
                (
                    "continuation-token=b&",
                    "200 OK",
                    "<Contents><Key>root/tt/metadata/x.metadata.json</Key></Contents><Contents><Key>root/t/metadata/sub/y.metadata.json</Key></Contents><Contents><Key>root/t/metadata/b.metadata.json</Key></Contents><IsTruncated>false</IsTruncated>",
                ),
                ("", "200 OK", "<IsTruncated>false</IsTruncated>"),
                ("", "403 Forbidden", ""),
            ] {
                let mut stream = BufReader::new(listener.accept().unwrap().0);
                let mut line = String::new();
                stream.read_line(&mut line).unwrap();
                assert_eq!(
                    line,
                    format!(
                        "GET /owned/?{token}encoding-type=url&list-type=2&prefix=root%2Ft%2Fmetadata%2F HTTP/1.1\r\n"
                    )
                );
                loop {
                    line.clear();
                    assert_ne!(stream.read_line(&mut line).unwrap(), 0);
                    if line == "\r\n" {
                        break;
                    }
                }
                write!(
                    stream.get_mut(),
                    "HTTP/1.1 {status}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{page}",
                    page.len()
                )
                .unwrap();
            }
        });
        assert!(store.metadata_files("s3://owned/root").is_err());
        let table = "s3://owned/root/t";
        assert_eq!(
            store.metadata_files(table).unwrap(),
            BTreeSet::from([
                format!("{table}/metadata/a.metadata.json"),
                format!("{table}/metadata/b.metadata.json")
            ])
        );
        assert!(store.metadata_files(table).unwrap().is_empty());
        assert!(store.metadata_files(table).is_err());
        server.join().unwrap();
    }

    #[test]
    fn publication_object_oracle_restricts_bucket_and_observes_exact_head_status() {
        use std::io::{Read, Write};
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().to_path_buf();
        let mut fixture = IsolatedIcebergRestFixture {
            repo_root: root.clone(),
            fixture_root: root.clone(),
            compose_env: root.join("compose.env"),
            compose_override: None,
            endpoints: IsolatedIcebergRestEndpoints {
                rest_uri: String::new(),
                rest_mv_uri: String::new(),
                minio_endpoint: String::new(),
                rest_warehouse: String::new(),
                rest_mv_warehouse: String::new(),
                compose_project: "nr-isolated-rest-test".into(),
            },
            minio_root_identity: IsolatedS3Identity {
                access_key_id: "test-key".into(),
                secret_access_key: "test-secret".into(),
            },
            vended_s3_identities: None,
            hook_service: None,
            runtime_identity: None,
            registration: register(&root, "test", "test", "test").unwrap(),
            active: false,
            work_limit: None,
            spark: false,
        };
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        fixture.endpoints.minio_endpoint = format!("http://{}", listener.local_addr().unwrap());
        fixture.endpoints.rest_warehouse = "s3://owned/warehouse".into();
        assert!(
            fixture
                .object_exists("s3://unowned/metadata/list.avro")
                .is_err()
        );
        let server = thread::spawn(move || {
            for (path, status) in [
                ("present.avro", "200 OK"),
                ("missing.avro", "404 Not Found"),
            ] {
                let (mut socket, _) = listener.accept().unwrap();
                socket
                    .set_read_timeout(Some(Duration::from_secs(3)))
                    .unwrap();
                let mut bytes = [0; 4096];
                let count = socket.read(&mut bytes).unwrap();
                let request = String::from_utf8_lossy(&bytes[..count]);
                assert!(request.starts_with(&format!("HEAD /owned/warehouse/{path} HTTP/1.1")));
                assert!(
                    request
                        .to_ascii_lowercase()
                        .contains("authorization: aws4-hmac-sha256 credential=test-key/")
                );
                write!(
                    socket,
                    "HTTP/1.1 {status}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                )
                .unwrap();
            }
        });
        assert!(
            fixture
                .object_exists("s3://owned/warehouse/present.avro")
                .unwrap()
        );
        assert!(
            !fixture
                .object_exists("s3://owned/warehouse/missing.avro")
                .unwrap()
        );
        server.join().unwrap();
    }
}

#[cfg(test)]
mod cleanup_confirmation_tests {
    use super::*;

    #[test]
    fn unavailable_final_listing_never_confirms_release() {
        for unavailable in 0..3 {
            let mut call = 0;
            let error = confirm_fixture_project_cleanup("nr-isolated-rest-test", |_| {
                let index = call;
                call += 1;
                if index == unavailable {
                    Err(anyhow::anyhow!("Docker enumeration unavailable"))
                } else {
                    Ok(Vec::new())
                }
            })
            .expect_err("failed final listing cannot confirm cleanup");
            assert!(format!("{error:#}").contains("Docker enumeration unavailable"));
        }
    }

    #[test]
    fn each_residual_family_refuses_release_including_networks() {
        for residual in 0..3 {
            let mut call = 0;
            let error = confirm_fixture_project_cleanup("nr-isolated-rest-test", |args| {
                let index = call;
                call += 1;
                assert!(args.contains(&"label=com.docker.compose.project=nr-isolated-rest-test"));
                Ok(if index == residual {
                    vec!["remaining-owned-resource".into()]
                } else {
                    Vec::new()
                })
            })
            .expect_err("a resource survived cleanup");
            assert_eq!(call, 3);
            assert!(format!("{error:#}").contains("remaining-owned-resource"));
        }
        let mut calls = Vec::new();
        confirm_fixture_project_cleanup("nr-isolated-rest-test", |args| {
            calls.push(args[0].to_string());
            Ok(Vec::new())
        })
        .expect("all three empty listings confirm release");
        assert_eq!(calls, ["ps", "network", "volume"]);
    }
}
