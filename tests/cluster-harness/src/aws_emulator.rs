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

//! One authenticated AWS Emulator process and one throwaway network per attempt.
//! Probes sign requests independently of the connector and never read host AWS configuration.

use crate::isolated_iceberg_rest::{
    aws_amz_timestamp, aws_v4_signing_key, hex_encode, hmac_sha256, run_docker_until, sha256_hex,
};
use crate::resource_registration::{Registration, register};
use anyhow::{Context, Result, ensure};
use novarocks_secret::SecretValue;
use reqwest::{Method, blocking::Client};
use serde::Deserialize;
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::fs;
use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};
use tempfile::TempDir;
use uuid::Uuid;

pub const RESULT_ENV: &str = "NOVA_AWS_EMULATOR_RESULT";
pub const REGION: &str = "us-east-1";

#[derive(Deserialize)]
struct Receipt {
    images: BTreeMap<String, Image>,
}

#[derive(Deserialize)]
struct Image {
    image_id: String,
    version: String,
    platform: String,
}

fn image(path: &Path) -> Result<Image> {
    let mut receipt: Receipt = serde_json::from_slice(&fs::read(path)?)?;
    let image = receipt
        .images
        .remove("aws-emulator")
        .context("missing AWS Emulator input")?;
    ensure!(
        image
            .image_id
            .strip_prefix("sha256:")
            .is_some_and(|s| { s.len() == 64 && s.bytes().all(|b| b.is_ascii_hexdigit()) }),
        "AWS Emulator requires an immutable local Docker ID"
    );
    Ok(image)
}

/// Only file references escape the fixture. The directory goes away with the emulator.
pub struct AwsEmulator {
    owner: Owner,
    pub endpoint: String,
    pub ca_bundle: PathBuf,
    pub credentials_file: PathBuf,
    pub bucket: String,
    pub prefix: String,
    observer: Observer,
    capabilities: BTreeMap<&'static str, u16>,
}

struct Owner {
    id: String,
    root: PathBuf,
    directory: Option<TempDir>,
    registration: Option<Registration>,
}

impl Owner {
    fn new(root: &Path) -> Result<Self> {
        let id = format!("nr-aws-{}", Uuid::now_v7().simple());
        let registration = register(
            root,
            "aws-emulator",
            &id,
            &format!(
                "AWS Emulator network, container, trust and credentials directory, Glue namespace, bucket and uploads {id}"
            ),
        )?;
        Ok(Self {
            id,
            root: root.to_owned(),
            directory: None,
            registration: Some(registration),
        })
    }

    fn docker(&self, args: &[&str], deadline: Option<Instant>) -> Result<String> {
        let out = run_docker_until(&self.root, args, deadline)?;
        ensure!(
            out.status.success(),
            "AWS Emulator docker {} exited with {}",
            args[0],
            out.status
        );
        Ok(String::from_utf8(out.stdout)?.trim().to_owned())
    }

    fn label(&self) -> String {
        format!("novarocks.aws-emulator={}", self.id)
    }

    fn launch(&mut self, image: &Image, deadline: Instant) -> Result<(String, PathBuf)> {
        let directory = tempfile::Builder::new()
            .prefix(&self.id)
            .tempdir_in(&self.root)?;
        let home = directory.path().canonicalize()?;
        self.directory = Some(directory);
        let mount = format!(
            "type=bind,src={},dst=/home/emulator/.aws/emulator",
            home.display()
        );
        let port = TcpListener::bind(("127.0.0.1", 0))?.local_addr()?.port();
        let publish = format!("127.0.0.1:{port}:{port}");
        let label = self.label();
        self.docker(
            &["network", "create", "--label", &label, &self.id],
            Some(deadline),
        )?;
        let mut args = vec![
            "run",
            "--detach",
            "--pull=never",
            "--name",
            &self.id,
            "--label",
            &label,
            "--network",
            &self.id,
            "--publish",
            &publish,
            "--mount",
            &mount,
            "--env",
            "HOME=/home/emulator",
            "--env",
            "EMULATOR_BIND_ADDRESS=0.0.0.0",
            "--platform",
            &image.platform,
        ];
        #[cfg(unix)]
        let user = {
            use std::os::unix::fs::MetadataExt;
            let metadata = home.metadata()?;
            format!("{}:{}", metadata.uid(), metadata.gid())
        };
        #[cfg(unix)]
        args.extend(["--user", &user]);
        let port = port.to_string();
        args.extend([
            image.image_id.as_str(),
            "--telemetry",
            "off",
            "--auth",
            "on",
            "-p",
            &port,
        ]);
        self.docker(&args, Some(deadline))?;
        Ok((format!("https://127.0.0.1:{port}"), home.join(port)))
    }

    fn remove(&self, kind: &str) -> Result<()> {
        // A dispatch may have lost its reply. Only remove objects with this attempt's label.
        let filter = format!("label={}", self.label());
        let list = [kind, "ls", "--quiet", "--no-trunc", "--filter", &filter];
        let mut args = list.to_vec();
        if kind == "container" {
            args.push("--all");
        }
        for id in self.docker(&args, None)?.lines() {
            if kind == "container" {
                self.docker(&[kind, "rm", "--force", "--volumes", id], None)?;
            } else {
                self.docker(&[kind, "rm", id], None)?;
            }
        }
        ensure!(
            self.docker(&args, None)?.is_empty(),
            "AWS Emulator {kind} remains"
        );
        Ok(())
    }

    fn close(&mut self) -> Result<()> {
        let Some(mut registration) = self.registration.take() else {
            return Ok(());
        };
        let containers = self.remove("container");
        let network = self.remove("network");
        let files = self.directory.take().map(TempDir::close).transpose();
        let result = containers
            .and(network)
            .and(files.map(|_| ()).context("remove private AWS files"));
        registration.settle(&result)?;
        result
    }
}

impl Drop for Owner {
    fn drop(&mut self) {
        let _ = self.close();
    }
}

impl AwsEmulator {
    /// Called by the selected scenario only, with the supplied provision result.
    pub fn start(root: &Path, result: &Path, timeout: Duration) -> Result<Self> {
        let image = image(result)?;
        let mut owner = Owner::new(root)?;
        let deadline = Instant::now() + timeout;
        let (endpoint, files) = owner.launch(&image, deadline)?;
        let ca_bundle = files.join("ca.pem");
        let credentials_file = files.join("emulator_credentials");
        let observer = loop {
            ensure!(
                Instant::now() < deadline,
                "AWS Emulator failed to become healthy"
            );
            if let Ok(observer) =
                Observer::connect(&endpoint, &ca_bundle, &credentials_file, timeout)
                && observer
                    .client
                    .get(format!("{endpoint}/__admin/health"))
                    .timeout(deadline.saturating_duration_since(Instant::now()))
                    .send()
                    .is_ok_and(|response| response.status().is_success())
            {
                break observer;
            }
            std::thread::sleep(Duration::from_millis(100));
        };
        let mut fixture = Self {
            bucket: owner.id.clone(),
            prefix: format!("{}/", owner.id),
            owner,
            endpoint,
            ca_bundle,
            credentials_file,
            observer,
            capabilities: BTreeMap::new(),
        };
        let sts = fixture.probe_sts();
        let glue = fixture.probe_glue();
        let s3 = fixture.probe_s3();
        let evidence = json!({
            "image_id": image.image_id, "version": image.version, "platform": image.platform,
            "account": fixture.owner.id, "api_status": fixture.capabilities,
            "sts_identity": sts.is_ok(), "glue_round_trip": glue.is_ok(), "s3_round_trip": s3.is_ok(),
        });
        fs::write(
            root.join(format!("{}-capabilities.json", fixture.owner.id)),
            serde_json::to_vec_pretty(&evidence)?,
        )?;
        sts.and(glue).and(s3)?;
        Ok(fixture)
    }

    pub fn account_alias(&self) -> &str {
        &self.owner.id
    }

    pub fn capabilities(&self) -> &BTreeMap<&'static str, u16> {
        &self.capabilities
    }

    fn probe(
        &mut self,
        operation: &'static str,
        method: Method,
        target: &str,
        body: Vec<u8>,
    ) -> Result<Vec<u8>> {
        let (service, glue_target) = match operation {
            "GetCallerIdentity" => ("sts", None),
            "CreateDatabase" | "GetDatabase" | "DeleteDatabase" | "CreateTable" | "GetTable"
            | "DeleteTable" => ("glue", Some(operation)),
            _ => ("s3", None),
        };
        let response = self
            .observer
            .send(service, method, target, body, glue_target)?;
        let status = response.status();
        self.capabilities.insert(operation, status.as_u16());
        ensure!(
            status.is_success(),
            "AWS Emulator {operation} returned HTTP {status}"
        );
        Ok(response.bytes()?.to_vec())
    }

    fn probe_sts(&mut self) -> Result<()> {
        let bytes = self.probe(
            "GetCallerIdentity",
            Method::POST,
            "/",
            b"Action=GetCallerIdentity&Version=2011-06-15".to_vec(),
        )?;
        let xml = std::str::from_utf8(&bytes)?;
        ensure!(
            xml.contains("<Account>") && xml.contains("<Arn>"),
            "STS identity missing"
        );
        Ok(())
    }

    fn glue(&mut self, operation: &'static str, body: Value) -> Result<Value> {
        let bytes = self.probe(operation, Method::POST, "/", serde_json::to_vec(&body)?)?;
        if bytes.is_empty() {
            return Ok(Value::Null);
        }
        Ok(serde_json::from_slice(&bytes)?)
    }

    fn probe_glue(&mut self) -> Result<()> {
        let db = self.owner.id.replace('-', "_");
        self.glue("CreateDatabase", json!({"DatabaseInput":{"Name":db}}))?;
        let database = self.glue("GetDatabase", json!({"Name":db}))?;
        ensure!(
            database["Database"]["Name"] == db,
            "Glue database readback mismatch"
        );
        self.glue(
            "CreateTable",
            json!({"DatabaseName":db,"TableInput":{
                "Name":"probe","TableType":"EXTERNAL_TABLE","StorageDescriptor":{
                    "Columns":[{"Name":"id","Type":"bigint"}],
                    "Location":format!("s3://{}/{}", self.bucket, self.prefix)
                }
            }}),
        )?;
        let target = json!({"DatabaseName":db,"Name":"probe"});
        let table = self.glue("GetTable", target.clone())?;
        ensure!(
            table["Table"]["Name"] == "probe",
            "Glue table readback mismatch"
        );
        self.glue("DeleteTable", target)?;
        self.glue("DeleteDatabase", json!({"Name":db}))?;
        Ok(())
    }

    fn probe_s3(&mut self) -> Result<()> {
        self.probe(
            "CreateBucket",
            Method::PUT,
            &format!("/{}", self.bucket),
            vec![],
        )?;
        let key = format!("/{}/{}probe", self.bucket, self.prefix);
        let content = self.bucket.as_bytes().to_vec();
        self.probe("PutObject", Method::PUT, &key, content.clone())?;
        let bytes = self.probe("GetObject", Method::GET, &key, vec![])?;
        ensure!(bytes == content, "S3 probe payload mismatch");
        self.probe("DeleteObject", Method::DELETE, &key, vec![])?;
        Ok(())
    }

    /// Record REST discovery independently from Native Glue. Unsupported
    /// operations are a service observation, never a Native fallback.
    pub fn probe_glue_rest(&mut self, root: &Path) -> Result<()> {
        let bytes = self.probe(
            "GetCallerIdentity",
            Method::POST,
            "/",
            b"Action=GetCallerIdentity&Version=2011-06-15".to_vec(),
        )?;
        let account = std::str::from_utf8(&bytes)?
            .split_once("<Account>")
            .and_then(|(_, xml)| xml.split_once("</Account>"))
            .map(|(id, _)| id)
            .filter(|id| !id.is_empty() && id.bytes().all(|c| c.is_ascii_digit()))
            .context("Missing emulator account")?;
        // The table deliberately does not exist. These are independent
        // route observations, never evidence of a successful file grant.
        let mut observations = Vec::new();
        for (kind, warehouse) in [
            ("ordinary", account.to_owned()),
            (
                "integrated",
                format!("{account}%3As3tablescatalog%2Forders-bucket"),
            ),
        ] {
            let table = format!("/iceberg/v1/catalogs/{warehouse}/namespaces/sales/tables/orders");
            for (operation, target) in [
                (
                    "config",
                    format!("/iceberg/v1/config?warehouse={warehouse}"),
                ),
                ("loadTable", table.clone()),
                ("loadCredentials", format!("{table}/credentials")),
            ] {
                let response = self
                    .observer
                    .send("glue", Method::GET, &target, vec![], None)?;
                let status = response.status().as_u16();
                let body = serde_json::from_slice::<Value>(&response.bytes()?).ok();
                let fields = body.as_ref().and_then(Value::as_object);
                observations.push(json!({
                    "operation": operation, "warehouse":kind,"status":status,
                    "configuration":fields.is_some_and(|v|v.contains_key("defaults") || v.contains_key("overrides")),
                    "metadata":fields.is_some_and(|v|v.contains_key("metadata")),
                    "credentials":fields.is_some_and(|v|v.contains_key("storage-credentials")),
                }));
            }
        }
        fs::write(
            root.join("rest-discovery.json"),
            serde_json::to_vec_pretty(&json!({"region":REGION,"probes":observations}))?,
        )?;
        Ok(())
    }

    /// Called after the scenario has settled its writes. Report leftovers, then
    /// destroy all in-memory state, even on a failed observation.
    pub fn finish(mut self) -> Result<()> {
        let mut result = Ok(());
        for (operation, query, marker) in [
            ("ListMultipartUploads", "uploads=", "<Upload>"),
            ("ListObjectsV2", "list-type=2", "<Contents>"),
        ] {
            let target = format!("/{}?{query}", self.bucket);
            let observed = self
                .probe(operation, Method::GET, &target, vec![])
                .and_then(|bytes| {
                    let xml = std::str::from_utf8(&bytes)?;
                    ensure!(
                        xml.contains("<IsTruncated>false</IsTruncated>") && !xml.contains(marker),
                        "private S3 namespace still has entries or an incomplete {operation}"
                    );
                    Ok(())
                });
            result = result.and(observed);
        }
        let cleanup = self.owner.close();
        cleanup.and(result)
    }
}

struct Observer {
    client: Client,
    endpoint: String,
    key: SecretValue,
    secret: SecretValue,
}

impl Observer {
    fn connect(endpoint: &str, ca: &Path, credentials: &Path, timeout: Duration) -> Result<Self> {
        let client = Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .retry(reqwest::retry::never())
            .timeout(timeout)
            .tls_built_in_root_certs(false)
            .add_root_certificate(reqwest::Certificate::from_pem(&fs::read(ca)?)?)
            .build()?;
        let credentials = fs::read_to_string(credentials)?;
        let field = |name: &str| {
            credentials
                .lines()
                .filter_map(|line| line.split_once('='))
                .find(|(key, _)| key.trim() == name)
                .map(|(_, value)| value.trim())
                .filter(|s| !s.is_empty())
                .map(SecretValue::new)
                .context("missing AWS Emulator key field")
        };
        Ok(Self {
            client,
            endpoint: endpoint.to_owned(),
            key: field("aws_access_key_id")?,
            secret: field("aws_secret_access_key")?,
        })
    }

    // Only generated ASCII paths and pre-sorted query fields enter this observer.
    fn send(
        &self,
        service: &str,
        method: Method,
        target: &str,
        body: Vec<u8>,
        glue_target: Option<&str>,
    ) -> Result<reqwest::blocking::Response> {
        let host = self
            .endpoint
            .strip_prefix("https://")
            .context("expected HTTPS")?;
        let (path, query) = target.split_once('?').unwrap_or((target, ""));
        let timestamp = aws_amz_timestamp()?;
        let date = &timestamp[..8];
        let digest = sha256_hex(&body);
        let mut fields = BTreeMap::from([
            ("host", host.to_owned()),
            ("x-amz-content-sha256", digest.clone()),
            ("x-amz-date", timestamp.clone()),
        ]);
        if let Some(action) = glue_target {
            fields.insert("content-type", "application/x-amz-json-1.1".into());
            fields.insert("x-amz-target", format!("AWSGlue.{action}"));
        } else if service == "sts" {
            fields.insert("content-type", "application/x-www-form-urlencoded".into());
        }
        if service == "glue" && path.starts_with("/iceberg/") {
            fields.insert("x-iceberg-access-delegation", "vended-credentials".into());
        }
        let headers = fields
            .iter()
            .map(|(name, value)| format!("{name}:{value}\n"))
            .collect::<String>();
        let signed = fields.keys().copied().collect::<Vec<_>>().join(";");
        // Glue signs the encoded path again. S3 signs it as transmitted.
        let path = if service == "glue" {
            path.replace('%', "%25")
        } else {
            path.to_owned()
        };
        let canonical = format!("{method}\n{path}\n{query}\n{headers}\n{signed}\n{digest}");
        let scope = format!("{date}/{REGION}/{service}/aws4_request");
        let to_sign = format!(
            "AWS4-HMAC-SHA256\n{timestamp}\n{scope}\n{}",
            sha256_hex(canonical.as_bytes())
        );
        let key = aws_v4_signing_key(self.secret.expose_secret(), date, REGION, service);
        let signature = hex_encode(&hmac_sha256(&key, to_sign.as_bytes()));
        let authorization = format!(
            "AWS4-HMAC-SHA256 Credential={}/{scope}, SignedHeaders={signed}, Signature={signature}",
            self.key.expose_secret()
        );
        let mut request = self
            .client
            .request(method, format!("{}{target}", self.endpoint))
            .body(body);
        for (name, value) in fields {
            request = request.header(name, value);
        }
        Ok(request.header("authorization", authorization).send()?)
    }
}
