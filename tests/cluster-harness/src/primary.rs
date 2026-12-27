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

//! Explicit primary listener selection for role startup and restart probes.
use super::*;
use process_resources::RoleDirectoryLaunch;

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub enum PrimaryFixture {
    #[default]
    Http,
    RemoteHttp,
    NamedHttps {
        user: String,
    },
    NamedHttp {
        user: String,
    },
    PasswordHttps {
        user: String,
        password_file: PathBuf,
        dual: bool,
    },
    Dual,
    BearerHttps {
        token_file: PathBuf,
        dual: bool,
    },
    AutomaticHttps {
        password_file: Option<PathBuf>,
    },
}
impl PrimaryFixture {
    pub(crate) fn primary_https(&self) -> bool {
        matches!(
            self,
            Self::NamedHttps { .. }
                | Self::PasswordHttps { .. }
                | Self::AutomaticHttps { .. }
                | Self::BearerHttps { .. }
        )
    }
    pub(crate) fn external_clients(&self) -> bool {
        matches!(
            self,
            Self::RemoteHttp
                | Self::NamedHttp { .. }
                | Self::NamedHttps { .. }
                | Self::PasswordHttps { .. }
                | Self::AutomaticHttps { .. }
                | Self::BearerHttps { .. }
        )
    }
    pub(crate) fn matches(&self, ready: &RoleDirectoryLaunch, port: u16) -> bool {
        match self {
            Self::PasswordHttps { dual, .. } | Self::BearerHttps { dual, .. } => {
                ready.http_port.is_some() == *dual && ready.https_port == Some(port)
            }
            Self::NamedHttps { .. } | Self::AutomaticHttps { .. } => {
                ready.http_port.is_none() && ready.https_port == Some(port)
            }
            Self::Dual => ready.http_port == Some(port) && ready.https_port.is_some(),
            _ => ready.http_port == Some(port) && ready.https_port.is_none(),
        }
    }
}

impl RpcTrustFixture {
    pub fn with_primary(mut self, primary: PrimaryFixture) -> Self {
        self.primary = primary;
        self
    }
}

impl PreparedRpcTrustFixture {
    fn automatic_http_root(&self) -> Result<Vec<u8>> {
        let deployment = DeploymentId::from_node_environment(&self.fixture.deployment_id)
            .map_err(anyhow::Error::msg)?;
        let secret = ValidatedSharedSecret::new(SecretValue::new(&self.shared_secret))
            .map_err(anyhow::Error::msg)?;
        let host = novarocks_cluster_types::ReferenceHost::parse(self.fixture.advertise_host())
            .map_err(anyhow::Error::msg)?;
        let key = AutomaticTlsMaterial::http_certificate(&deployment, &secret, &host)
            .map_err(anyhow::Error::msg)?;
        Ok(key.cert[0].as_ref().to_vec())
    }
}
impl CrossProcessCluster {
    pub fn automatic_http_root(&self) -> Result<Vec<u8>> {
        self.rpc_trust_fixture.automatic_http_root()
    }
}

pub(super) fn management_request(
    trust: Option<&PreparedRpcTrustFixture>,
    host: &str,
    port: u16,
    path: &str,
    timeout: Duration,
) -> Result<reqwest::blocking::RequestBuilder> {
    let mut builder = reqwest::blocking::Client::builder()
        .no_proxy()
        .timeout(timeout)
        .redirect(reqwest::redirect::Policy::none());
    let mut basic = None;
    let mut user = "novarocks-test";
    let mut token = None;
    let scheme = if let Some(trust) = trust
        && trust.fixture.primary.primary_https()
    {
        builder = builder.tls_built_in_root_certs(false).add_root_certificate(
            reqwest::Certificate::from_der(&trust.automatic_http_root()?)?,
        );
        match &trust.fixture.primary {
            PrimaryFixture::NamedHttps { user: name } => user = name,
            PrimaryFixture::AutomaticHttps { password_file } => {
                if let Some(path) = password_file {
                    basic = Some(("alice", fs::read_to_string(path)?));
                }
            }
            PrimaryFixture::PasswordHttps {
                user,
                password_file,
                ..
            } => {
                basic = Some((user.as_str(), fs::read_to_string(password_file)?));
            }
            PrimaryFixture::BearerHttps { token_file, .. } => {
                token = Some(fs::read_to_string(token_file)?);
            }
            _ => unreachable!("HTTPS primary"),
        }
        "https"
    } else {
        if let Some(PrimaryFixture::NamedHttp { user: name }) = trust.map(|t| &t.fixture.primary) {
            user = name;
        }
        "http"
    };
    let request = builder
        .build()?
        .get(format!("{scheme}://{host}:{port}{path}"));
    if let Some(token) = token {
        return Ok(request.bearer_auth(token));
    }
    Ok(match basic {
        Some((identity, password)) => request.basic_auth(identity, Some(password)),
        None => request.header("X-Trino-User", user),
    })
}
