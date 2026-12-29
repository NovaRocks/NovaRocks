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

use super::*;
use reqwest::{
    Method,
    blocking::{Client, Response},
};
pub(super) const BASIC: &str = "Basic realm=\"Trino\"";
pub(super) const BEARER: &str = "Bearer realm=\"Trino\", token_type=\"JWT\"";

pub(super) fn basic(user: &str) -> String {
    format!("Basic {}", STANDARD.encode(format!("{user}:{PASSWORD}")))
}
pub(super) fn bearer(key: &SigningKey) -> Result<String> {
    Ok(format!("Bearer {}", key.token("alice@corp", None)?))
}

pub(super) struct Primary {
    pub client: Client,
    pub ports: Vec<u16>,
    pub plain: Option<u16>,
    pub root: reqwest::Certificate,
}

impl Primary {
    pub fn new(cluster: &CrossProcessCluster, deadline: Instant) -> Result<Self> {
        let (fe, be) = cluster.process_launch_identities();
        let ports = std::iter::once(fe)
            .chain(be)
            .map(|role| {
                role.ready
                    .as_ref()
                    .and_then(|r| r.https_port)
                    .context("missing primary HTTPS port")
            })
            .collect::<Result<Vec<_>>>()?;
        ensure!(ports.len() == 4 && ports[0] == cluster.runtime().fe_trino_port);
        let root = reqwest::Certificate::from_der(&cluster.automatic_http_root()?)?;
        let client = Client::builder()
            .no_proxy()
            .tls_built_in_root_certs(false)
            .add_root_certificate(root.clone())
            .timeout(deadline.saturating_duration_since(Instant::now()))
            .build()?;
        Ok(Self {
            client,
            ports,
            root,
            plain: fe.ready.as_ref().and_then(|r| r.http_port),
        })
    }
    pub fn url(&self, index: usize, path: &str) -> String {
        format!("https://127.0.0.1:{}{path}", self.ports[index])
    }
    pub fn check(&self, index: usize, auth: &str, status: u16, challenges: &[&str]) -> Result<()> {
        let mut request = self.client.get(self.url(index, "/metrics"));
        if !auth.is_empty() {
            request = request.header("authorization", auth);
        }
        verify(request.send()?, status, challenges)
            .with_context(|| format!("management access on {}", NAMES[index]))
    }
    pub fn live(&self, index: usize) -> Result<()> {
        verify(
            self.client.get(self.url(index, "/v1/info")).send()?,
            200,
            &[],
        )
    }
}

pub(super) fn verify(response: Response, status: u16, challenges: &[&str]) -> Result<()> {
    ensure!(
        response.status() == status,
        "expected HTTP {status}, observed {}",
        response.status()
    );
    check_headers(response.headers(), challenges)?;
    response.bytes()?;
    Ok(())
}

fn check_headers(headers: &reqwest::header::HeaderMap, expected: &[&str]) -> Result<()> {
    let actual = headers
        .get_all("www-authenticate")
        .iter()
        .map(|v| v.to_str())
        .collect::<Result<Vec<_>, _>>()?;
    ensure!(
        actual == expected,
        "unexpected authentication challenges {actual:?}, expected {expected:?}"
    );
    Ok(())
}

pub(super) fn actor(
    cx: &ScenarioContext,
    dir: &Path,
    auth: &str,
    user: &str,
    label: &str,
) -> Result<TrinoClient> {
    let port = cx.trino_port();
    Ok(TrinoClient::at_origin(
        &format!("https://auth.test:{port}"),
        user,
        cx.deadline(),
        &cx.scenario_root().join(label),
        Some((
            &fs::read(dir.join("ca.pem"))?,
            ([127, 0, 0, 1], port).into(),
        )),
    )?
    .with_session(&[("authorization", auth)]))
}

pub(super) fn identity(actor: &TrinoClient) -> Result<()> {
    let mut observed = false;
    for page in actor.execute("SELECT current_user, current_groups()")? {
        observed |= page.assert_success()?["data"] == json!([["alice", ["analysts"]]]);
    }
    ensure!(observed, "unexpected user or groups");
    Ok(())
}

pub(super) struct Original {
    next: String,
    detail: String,
}
impl Original {
    pub fn submit(client: &TrinoClient) -> Result<Self> {
        let first = client.submit(
            "SELECT current_user, current_groups(), rpad('',65536,'x') FROM TABLE(sequence(1,100))",
        )?;
        let detail = client.bind_query_details(&first)?.uri().to_owned();
        let next = first.next_uri()?.context("missing continuation")?;
        for suffix in ["", "?pruned=true"] {
            ensure!(client.get(&format!("{detail}{suffix}"))?.status == 200);
        }
        Ok(Self { next, detail })
    }
    pub fn revoked(self, client: &TrinoClient, challenge: &str) -> Result<()> {
        let statement = format!("{}/v1/statement", client.base());
        for response in [
            client.submit("SELECT 1")?,
            client.head(&statement)?,
            client.get(&self.detail)?,
            client.get(&format!("{}?pruned=true", self.detail))?,
            client.delete(&self.detail)?,
            client.request(
                Method::PUT,
                &format!("{}/killed", self.detail),
                Some("revoked"),
                &[],
            )?,
        ] {
            ensure!(
                response.status == 401,
                "revoked request returned {}",
                response.status
            );
            check_headers(&response.headers, &[challenge])?;
        }
        ensure!(client.head(&self.next)?.status == 200);
        let mut cursor = self.next;
        loop {
            let page = client.get(&cursor)?;
            let result = page.assert_success()?;
            cursor = page.next_uri()?.context("expected a live data cursor")?;
            if let Some(rows) = result["data"].as_array().filter(|rows| !rows.is_empty()) {
                ensure!(rows.iter().all(|row| row[0] == "alice"
                    && row[1] == json!(["analysts"])
                    && row[2].as_str().is_some_and(|s| s.len() == 65536)));
                break;
            }
        }
        ensure!(client.delete(&cursor)?.status == 204);
        Ok(())
    }
}

pub(super) fn controls(owner: &TrinoClient, other: &TrinoClient) -> Result<()> {
    for kill in [false, true] {
        let first = owner.submit("SELECT sleep(30)")?;
        let detail = owner.bind_query_details(&first)?;
        let active = owner.get(&first.next_uri()?.context("missing queued query")?)?;
        let cursor = active.next_uri()?.context("missing running query")?;
        crate::scenarios::trino_protocol::await_running(&detail)?;
        let info = other.get(detail.uri())?.json()?;
        ensure!(info["queryId"] == detail.id() && info["state"] == "RUNNING");
        let expected = if kill {
            ensure!(
                other
                    .request(
                        Method::PUT,
                        &format!("{}/killed", detail.uri()),
                        Some("operator"),
                        &[]
                    )?
                    .status
                    == 202
            );
            "ADMINISTRATIVELY_KILLED"
        } else {
            ensure!(other.delete(detail.uri())?.status == 204);
            "USER_CANCELED"
        };
        let terminal = owner.get(&cursor)?.json()?;
        ensure!(
            terminal["error"]["errorName"] == expected,
            "expected {expected}, got {}",
            terminal["error"]["errorName"]
        );
    }
    Ok(())
}

pub(super) fn peer(
    cx: &ScenarioContext,
    name: &str,
    launch: ScenarioLaunchConfig,
    run: impl FnOnce(&mut CrossProcessCluster) -> Result<()>,
) -> Result<()> {
    let mut cluster = cx.launch_peer_cluster(name, launch)?;
    let result = run(&mut cluster);
    let closed = cluster.shutdown();
    closed.context("peer cluster exit")?;
    result.with_context(|| format!("peer {name}"))
}
