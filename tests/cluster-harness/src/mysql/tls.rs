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

//! Local-only TLS input for explicit MySQL deployments and driver probes.
use super::{GtidMode, MySqlBatch, NativeRows, Resources, client};
use anyhow::{Result, ensure};
use novarocks_test_support::ManagedCommand;
use rcgen::{BasicConstraints, CertificateParams, DistinguishedName, DnType, IsCa, KeyPair};
use std::{
    fs,
    os::unix::fs::PermissionsExt,
    path::Path,
    sync::Arc,
    time::{Duration, Instant},
};

pub struct MySqlTestTls {
    pub ca: String,
    certificate: String,
    key: String,
}

impl MySqlTestTls {
    pub fn generate() -> Result<Self> {
        let mut root = CertificateParams::new(Vec::<String>::new())?;
        root.distinguished_name = DistinguishedName::new();
        root.distinguished_name
            .push(DnType::CommonName, "MySQL fixture root");
        root.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        let root_key = KeyPair::generate()?;
        let ca = root.self_signed(&root_key)?;
        let server_key = KeyPair::generate()?;
        let server = CertificateParams::new(vec!["127.0.0.1".to_string()])?.signed_by(
            &server_key,
            &ca,
            &root_key,
        )?;
        Ok(Self {
            ca: ca.pem(),
            certificate: server.pem(),
            key: server_key.serialize_pem(),
        })
    }

    pub(super) fn install(&self, directory: &Path, command: &mut ManagedCommand) -> Result<()> {
        for (name, text) in [
            ("ca", &self.ca),
            ("cert", &self.certificate),
            ("key", &self.key),
        ] {
            let path = directory.join(format!("{name}.pem"));
            fs::write(&path, text)?;
            // The host workspace is private. The container runs as mysql.
            fs::set_permissions(&path, fs::Permissions::from_mode(0o644))?;
            command.arg(format!("--ssl-{name}=/nr-mysql/{name}.pem"));
        }
        Ok(())
    }
}

impl MySqlBatch {
    /// Resolve only an already-installed G0 image, never provision a new one.
    pub fn start_with_tls(
        repo: &Path,
        root: &Path,
        line: u8,
        tls: &MySqlTestTls,
        timeout: Duration,
    ) -> Result<Self> {
        Self::start_fixture(repo, root, line, Some(tls), GtidMode::Off, timeout)
    }

    pub fn start_with_gtid(
        repo: &Path,
        root: &Path,
        line: u8,
        mode: GtidMode,
        timeout: Duration,
    ) -> Result<Self> {
        let deadline = Instant::now() + timeout;
        let mut batch = Self::start_fixture(repo, root, line, None, mode, timeout)?;
        // Observation and concurrent fixture writes share the scenario
        // deadline. Resource teardown has its own independent command budget.
        batch.client.run =
            Arc::new(move |cmd, end| client::capture(cmd, end.min(deadline), || false));
        Ok(batch)
    }

    fn start_fixture(
        repo: &Path,
        root: &Path,
        line: u8,
        tls: Option<&MySqlTestTls>,
        mode: GtidMode,
        timeout: Duration,
    ) -> Result<Self> {
        let image = crate::reference_inputs::mysql_image(repo, line)?;
        let resources = Resources::new(
            root,
            timeout,
            Arc::new(|cmd, end| client::capture(cmd, end, || false)),
        );
        let id = resources.docker(
            &["image", "inspect", "--format", "{{.Id}}", &image.alias],
            Instant::now() + timeout,
        )?;
        let shop = fs::read_to_string(repo.join("tests/sql/correctness/mysql/shop.sql"))?;
        let batch = Self::launch(repo, resources, &id, &shop, tls, mode)?;
        println!("{} {} server {}", image.alias, id, batch.server_version());
        Ok(batch)
    }

    pub fn check_driver_authentication(&self) -> Result<()> {
        let result = self.client.execute(
            "root",
            "mysql",
            "SELECT plugin FROM mysql.user WHERE User='novarocks' AND Host='%';",
            Instant::now() + self.client.timeout,
        )?;
        let rows = NativeRows::decode(&result)?.rows;
        ensure!(
            rows == [["caching_sha2_password"]],
            "unexpected authentication: {rows:?}"
        );
        println!("authentication {rows:?}");
        Ok(())
    }
}
