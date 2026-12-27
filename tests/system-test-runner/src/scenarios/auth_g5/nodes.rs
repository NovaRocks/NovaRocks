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

//! AUTH-6 lifecycle checks on the published HTTPS deployment. Use the
//! worker's public address for the chart request, never a test-session grant.
use super::super::exchange_flow::metric;
use super::{clients, deployment::Deployment};
use crate::scenario::{ScenarioContext, ScenarioLaunchConfig};
use anyhow::{Context, Result, ensure};
use novarocks_cluster_harness::{
    CrossProcessCluster, RoleFile, RoleTarget, TestClusterOwner,
    process_resources::RoleDirectoryLaunch,
    rpc_fault_proxy::{ProxyDirection, ProxyMode},
};
use novarocks_observation_markers::ROLE_FINAL_TIMEOUT;
use reqwest::{
    Certificate,
    blocking::{Client, RequestBuilder},
};
use serde_json::{Value, json};
use std::{
    fs::{self, File},
    io::Write,
    sync::atomic::{AtomicBool, Ordering},
    thread,
    time::{Duration, Instant},
};

// Same queue size, payload and observation windows as membership/remote-shutdown.
const GRACE: Duration = Duration::from_secs(3);
const POLL: Duration = Duration::from_millis(50);
const ROWS: usize = 2048;
const STATE: &str = "/v1/info/state";
const DOWN: &str = "SHUTTING_DOWN";
const READ: &str = "SELECT SUM(id) FROM lake.sales.orders";

pub(super) fn configure(d: &Deployment, cfg: &mut ScenarioLaunchConfig) -> Result<()> {
    // Only this scenario's ETL user needs to query the coordinator's node list.
    let mut system: Value = serde_json::from_slice(&fs::read(d.private.join("system.json"))?)?;
    system["catalogs"]
        .as_array_mut()
        .context("missing catalog rules")?
        .insert(
            0,
            json!({"user":"etl","catalog":"system","allow":"read-only"}),
        );
    let nodes = json!({
        "user": "etl", "catalog": "system", "schema": "runtime",
        "table": "nodes", "privileges": ["SELECT"]
    });
    system["tables"]
        .as_array_mut()
        .context("missing table rules")?
        .insert(0, nodes);
    let rules = d.private.join("node-system.json");
    fs::write(&rules, serde_json::to_vec(&system)?)?;
    cfg.child_environment
        .fe
        .insert("NR_SYSTEM_RULES".into(), rules.display().to_string());
    for target in [RoleTarget::Fe, RoleTarget::AllBe] {
        cfg.config_overlay.set(
            target,
            RoleFile::Config,
            "shutdown.grace-period",
            format!("{}s", GRACE.as_secs()),
        );
    }
    cfg.config_overlay.set(
        RoleTarget::AllBe,
        RoleFile::Config,
        "sink.max-buffer-size",
        "1MB",
    );
    // The standard membership TCP fixture relays encrypted RPC bytes. Its
    // Control direction is paused only during a replacement's readiness probe.
    cfg.fault_proxies
        .backend_retained_byte_limits
        .insert(0, 4 * 1024 * 1024);
    Ok(())
}

struct Journal {
    file: File,
    start: Instant,
}

impl Journal {
    fn add(&mut self, event: Value) -> Result<()> {
        writeln!(
            self.file,
            "{}",
            json!({"elapsed_ms":self.start.elapsed().as_millis(),"observation":event})
        )?;
        Ok(())
    }
}

/// Never send Basic credentials to an address taken from a response.
struct Node {
    launch: RoleDirectoryLaunch,
    base: String,
    client: Client,
    deadline: Instant,
}

fn nodes(cluster: &CrossProcessCluster, deadline: Instant) -> Result<Vec<Node>> {
    let root = Certificate::from_der(&cluster.automatic_http_root()?)?;
    cluster
        .recheck_live_process_launch_identities()?
        .into_iter()
        .map(|role| {
            let launch = role.ready.context("missing READY facts")?;
            let port = launch.https_port.context("missing protected listener")?;
            let client = Client::builder()
                .no_proxy()
                .redirect(reqwest::redirect::Policy::none())
                .tls_built_in_root_certs(false)
                .add_root_certificate(root.clone())
                .build()?;
            Ok(Node {
                launch,
                base: format!("https://127.0.0.1:{port}"),
                client,
                deadline,
            })
        })
        .collect()
}

fn auth(d: &Deployment, request: RequestBuilder, user: &str) -> Result<RequestBuilder> {
    let password = fs::read_to_string(d.private.join(format!("{user}.password")))?;
    Ok(request.basic_auth(user, Some(password)))
}

impl Node {
    fn timeout(&self) -> Result<Duration> {
        Ok(self
            .deadline
            .checked_duration_since(Instant::now())
            .context("node observation deadline expired")?
            .min(Duration::from_secs(5)))
    }

    fn info(&self) -> Result<Value> {
        Ok(self
            .client
            .get(format!("{}/v1/info", self.base))
            .timeout(self.timeout()?)
            .send()?
            .error_for_status()?
            .json()?)
    }

    fn state(&self, expected: &str) -> Result<()> {
        let info = self.info()?;
        let actual: Value = self
            .client
            .get(format!("{}{STATE}", self.base))
            .timeout(self.timeout()?)
            .send()?
            .error_for_status()?
            .json()?;
        ensure!(
            info["starting"] == false
                && info["nodeId"] == self.launch.installation_node_id
                && info["state"] == actual
                && actual == expected,
            "inconsistent node state: {info} / {actual}"
        );
        Ok(())
    }

    fn metrics(
        &self,
        d: &Deployment,
        user: &str,
        expected: u16,
        journal: &mut Journal,
    ) -> Result<()> {
        let response = auth(d, self.client.get(format!("{}/metrics", self.base)), user)?
            .timeout(self.timeout()?)
            .send()?;
        let status = response.status().as_u16();
        journal.add(json!({"process":self.launch.process_id,"user":user,"read":status}))?;
        ensure!(
            status == expected,
            "{user} metrics read returned HTTP {status}"
        );
        if status == 200 {
            ensure!(!response.text()?.is_empty(), "empty metrics");
        }
        Ok(())
    }

    fn put(&self) -> RequestBuilder {
        self.client.put(format!("{}{STATE}", self.base))
    }

    fn plain_put(&self) -> Result<RequestBuilder> {
        let port = self.launch.http_port.context("missing HTTP listener")?;
        Ok(self.client.put(format!("http://127.0.0.1:{port}{STATE}")))
    }

    fn change(
        &self,
        journal: &mut Journal,
        identity: &str,
        request: RequestBuilder,
        target: &str,
        expected: u16,
    ) -> Result<()> {
        let response = request.timeout(self.timeout()?).json(target).send()?;
        let status = response.status().as_u16();
        journal.add(json!({"process":self.launch.process_id,"identity":identity,"requested":target,"status":status}))?;
        ensure!(
            status == expected,
            "{identity} requested {target} but got HTTP {status}, expected {expected}"
        );
        if status == 200 {
            ensure!(
                response.bytes()?.is_empty(),
                "unexpected shutdown response body"
            );
        }
        Ok(())
    }

    fn command(
        &self,
        d: &Deployment,
        journal: &mut Journal,
        user: &str,
        target: &str,
        status: u16,
    ) -> Result<()> {
        self.change(journal, user, auth(d, self.put(), user)?, target, status)
    }

    fn post(&self, d: &Deployment, sql: &str) -> Result<Value> {
        let request = self
            .client
            .post(format!("{}/v1/statement", self.base))
            .body(sql.to_owned());
        Ok(auth(d, request, "etl")?
            .timeout(self.timeout()?)
            .send()?
            .error_for_status()?
            .json()?)
    }

    fn next(&self, page: &Value) -> Result<Option<Value>> {
        ensure!(
            page.get("error").is_none(),
            "statement failed: {}",
            page["error"]["errorName"]
        );
        let Some(uri) = page["nextUri"].as_str() else {
            ensure!(page["stats"]["state"] == "FINISHED", "incomplete statement");
            return Ok(None);
        };
        ensure!(
            uri.strip_prefix(&self.base)
                .is_some_and(|suffix| suffix.starts_with('/')),
            "statement moved to a different address"
        );
        let next: Value = self
            .client
            .get(uri)
            .timeout(self.timeout()?)
            .send()
            .and_then(reqwest::blocking::Response::error_for_status)
            .and_then(reqwest::blocking::Response::json)
            .map_err(reqwest::Error::without_url)?;
        ensure!(next["id"] == page["id"], "statement changed identity");
        Ok(Some(next))
    }

    fn sql(&self, d: &Deployment, sql: &str) -> Result<Vec<Value>> {
        let mut page = self.post(d, sql)?;
        let mut rows = vec![];
        loop {
            rows.extend(page["data"].as_array().into_iter().flatten().cloned());
            let Some(next) = self.next(&page)? else {
                return Ok(rows);
            };
            page = next;
        }
    }
}

fn wait_exit(
    cluster: &mut CrossProcessCluster,
    idx: usize,
    worker: &Node,
    deadline: Instant,
    journal: &mut Journal,
) -> Result<()> {
    cluster.wait_be_exit_until(idx, deadline)?;
    let timeout = cluster
        .be_current_log_contents(idx)?
        .contains(ROLE_FINAL_TIMEOUT);
    journal.add(
        json!({"index":idx,"process":worker.launch.process_id,"exit":0,"final_timeout":timeout}),
    )?;
    ensure!(!timeout, "BE[{idx}] hit final stop timeout");
    Ok(())
}

// The previous process is already reaped. The only listener on its reused
// address is the successor whose Control TLS handshake cannot yet finish.
fn replace(
    cluster: &mut CrossProcessCluster,
    d: &Deployment,
    old: &Node,
    journal: &mut Journal,
) -> Result<()> {
    let proxy = cluster.rpc_control_fault_proxy(0)?;
    let put = auth(d, old.put(), "ops")?;
    let deadline = old.deadline;
    let finished = AtomicBool::new(false);
    proxy.set_mode(ProxyDirection::ClientToUpstream, ProxyMode::Paused);
    thread::scope(|scope| -> Result<()> {
        let held = scope.spawn(|| -> Result<()> {
            let observed = (|| -> Result<()> {
                loop {
                    ensure!(
                        !finished.load(Ordering::Acquire) && Instant::now() < deadline,
                        "successor did not expose a starting listener"
                    );
                    match old.info() {
                        Ok(info) => {
                            ensure!(
                                info["starting"] == true
                                    && info["nodeId"] == old.launch.installation_node_id,
                                "missed successor startup"
                            );
                            break;
                        }
                        Err(error)
                            if error
                                .downcast_ref::<reqwest::Error>()
                                .is_some_and(reqwest::Error::is_connect) =>
                        {
                            thread::sleep(POLL)
                        }
                        Err(error) => return Err(error),
                    }
                }
                let response = put.timeout(old.timeout()?).json(DOWN).send()?;
                ensure!(
                    response.status().as_u16() == 503 && response.text()? == "Node is not ready",
                    "authorized unready worker did not return 503"
                );
                Ok(())
            })();
            proxy.set_mode(ProxyDirection::ClientToUpstream, ProxyMode::Forward);
            observed
        });
        let restart = cluster.restart_be_until(0, deadline);
        finished.store(true, Ordering::Release);
        let result = held
            .join()
            .map_err(|_| anyhow::anyhow!("startup observer panicked"))?;
        restart?;
        result
    })?;
    let replacement = nodes(cluster, deadline)?;
    let new = &replacement[1];
    ensure!(
        new.base == old.base && new.launch.process_id != old.launch.process_id,
        "address was not reused by a distinct process"
    );
    new.state("ACTIVE")?;
    journal.add(json!({"reused":new.base,"retired":old.launch.process_id,"process":new.launch.process_id,"starting":true,"ops_status":503,"ready_after_release":true}))?;
    new.command(d, journal, "monitor", DOWN, 403)?;
    new.state("ACTIVE")
}

fn tasks(cluster: &CrossProcessCluster) -> Result<Vec<u64>> {
    (0..cluster.be_count())
        .map(|index| {
            metric(
                &cluster.worker_metrics_text(index)?,
                "novarocks_task_execution_tasks_created_total",
                None,
            )
        })
        .collect()
}

fn active(cluster: &CrossProcessCluster, index: usize) -> Result<u64> {
    metric(
        &cluster.worker_metrics_text(index)?,
        "novarocks_query_execution_resources",
        Some(("resource", "native_query_contexts_active")),
    )
}

fn placement(
    cluster: &CrossProcessCluster,
    d: &Deployment,
    roles: &[Node],
    draining: Option<usize>,
    journal: &mut Journal,
) -> Result<()> {
    let before = tasks(cluster)?;
    let rows = roles[0].sql(d, READ)?;
    let after = tasks(cluster)?;
    journal.add(json!({"draining":draining,"query":READ,"result":rows,"tasks_before":before,"tasks_after":after}))?;
    ensure!(rows == [json!([45])], "incorrect scan result");
    for (idx, node) in roles[1..].iter().enumerate() {
        ensure!(
            cluster.worker_process_id(idx)?.to_string() == node.launch.process_id,
            "worker changed during scan"
        );
        if Some(idx) == draining {
            ensure!(
                before[idx] == after[idx],
                "new task assigned to draining BE[{idx}]"
            );
        } else {
            ensure!(
                after[idx] > before[idx],
                "no task observed on eligible BE[{idx}]"
            );
        }
    }
    Ok(())
}

fn wait_observed(
    d: &Deployment,
    roles: &[Node],
    target: usize,
    journal: &mut Journal,
) -> Result<()> {
    let fe = &roles[0];
    let worker = &roles[target + 1];
    let query = format!(
        "SELECT state FROM system.runtime.nodes WHERE node_id = '{}'",
        worker.launch.installation_node_id
    );
    loop {
        let response = auth(
            d,
            fe.client.get(format!("{}/novarocks/v1/workers", fe.base)),
            "monitor",
        )?
        .timeout(fe.timeout()?)
        .send()?
        .error_for_status()?;
        let topology: Value = response.json()?;
        let workers = topology["workers"].as_array().context("missing workers")?;
        let observed = roles[1..].iter().enumerate().all(|(index, node)| {
            workers.iter().any(|row| {
                row["process_id"] == node.launch.process_id
                    && row["identity_verified"] == true
                    && row["eligible"] == (index != target)
            })
        });
        if observed && fe.sql(d, &query)? == [json!(["shutting_down"])] {
            journal.add(json!({"workers":workers,"node_id":worker.launch.installation_node_id,"sql_state":"shutting_down"}))?;
            return Ok(());
        }
        thread::sleep(POLL);
    }
}

fn count_page(page: &Value, count: &mut usize) -> Result<()> {
    ensure!(
        page.get("error").is_none(),
        "unread query failed: {}",
        page["error"]["errorName"]
    );
    for row in page["data"].as_array().into_iter().flatten() {
        *count += 1;
        let cell = row[0].as_str().context("missing VARCHAR")?;
        ensure!(
            cell.len() == 1024 + *count && cell.bytes().all(|c| c == b'q'),
            "payload mismatch at row {count}"
        );
    }
    Ok(())
}

fn graceful(cx: &mut ScenarioContext, d: &Deployment, journal: &mut Journal) -> Result<()> {
    let deadline = cx.deadline();
    let roles = nodes(cx.handle(), deadline)?;
    let fe = &roles[0];
    for node in &roles {
        node.state("ACTIVE")?;
        node.metrics(d, "monitor", 200, journal)?;
        node.metrics(d, "ops", 403, journal)?;
        node.command(d, journal, "monitor", DOWN, 403)?;
        node.state("ACTIVE")?;
    }
    fe.command(d, journal, "ops", DOWN, 500)?;
    fe.state("ACTIVE")?;

    // Distinct files allow all workers to take a split before the shutdown
    // and both survivors to take new work after the membership change.
    fe.sql(d, "CREATE SCHEMA lake.sales")?;
    fe.sql(d, "CREATE TABLE lake.sales.orders (id BIGINT)")?;
    for id in 1..=9 {
        fe.sql(d, &format!("INSERT INTO lake.sales.orders VALUES ({id})"))?;
    }
    cx.handle().launched_worker_topology()?;
    placement(cx.handle(), d, &roles, None, journal)?;

    let before = tasks(cx.handle())?;
    let query = format!(
        "SELECT rpad('', 1024 + sequential_number, 'q') AS payload \
         FROM TABLE(sequence(1, {ROWS})) ORDER BY sequential_number"
    );
    let mut page = fe.post(d, &query)?;
    let mut count = 0;
    loop {
        count_page(&page, &mut count)?;
        if count > 0 {
            break;
        }
        page = fe.next(&page)?.context("query ended without rows")?;
    }
    ensure!(count < ROWS, "expected an unread result");
    let after = tasks(cx.handle())?;
    let mut active_before = vec![0; before.len()];
    let target = loop {
        cx.remaining("find the worker holding the unread query")?;
        let now = (0..before.len())
            .map(|i| active(cx.handle(), i))
            .collect::<Result<Vec<_>>>()?;
        if let Some(index) =
            (0..now.len()).find(|&i| after[i] > before[i] && now[i] > 0 && active_before[i] > 0)
        {
            journal.add(json!({"query":page["id"],"read":count,"target":index,"active":now,"tasks_before":before,"tasks_after":after}))?;
            break index;
        }
        active_before = now;
        thread::sleep(Duration::from_secs(1));
    };
    let worker = &roles[target + 1];
    let start = Instant::now();
    worker.command(d, journal, "ops", DOWN, 200)?;
    worker.state(DOWN)?;
    worker.command(d, journal, "ops", DOWN, 200)?;
    for target in ["ACTIVE", "DRAINING"] {
        worker.command(d, journal, "ops", target, 400)?;
    }
    worker.state(DOWN)?;
    wait_observed(d, &roles, target, journal)?;
    placement(cx.handle(), d, &roles, Some(target), journal)?;

    let hold = (3 * GRACE).saturating_sub(start.elapsed());
    ensure!(
        hold < cx.remaining("hold unread result")?,
        "insufficient observation time"
    );
    thread::sleep(hold);
    let pending = active(cx.handle(), target)?;
    ensure!(pending > 0, "worker no longer held the original execution");
    journal.add(json!({"grace_ms":GRACE.as_millis(),"since_request_ms":start.elapsed().as_millis(),"pending":pending}))?;
    let draining = Instant::now();
    let mut idle = None;
    while let Some(next) = fe.next(&page)? {
        page = next;
        count_page(&page, &mut count)?;
        if idle.is_none() && active(cx.handle(), target)? == 0 {
            idle = Some(Instant::now());
        }
    }
    ensure!(count == ROWS, "terminal page after {count} rows");
    journal.add(json!({"query":page["id"],"rows":count,"state":page["stats"]["state"]}))?;
    let mut last = None;
    loop {
        cx.remaining("observe the final grace period")?;
        let now = Instant::now();
        let Ok(busy) = active(cx.handle(), target) else {
            break;
        };
        if busy == 0 {
            idle.get_or_insert(now);
            last = Some(now);
        }
        thread::sleep(POLL);
    }
    wait_exit(cx.handle(), target, worker, deadline, journal)?;
    let observed = last
        .context("missing idle sample")?
        .saturating_duration_since(idle.context("missing idle transition")?);
    journal.add(
        json!({"idle_ms":observed.as_millis(),"since_resume_ms":draining.elapsed().as_millis()}),
    )?;
    // The gauge drops after work ends. Match AUTH-6's sampling allowance.
    ensure!(
        draining.elapsed() >= GRACE && observed >= GRACE - Duration::from_secs(1),
        "missing final grace after work ended"
    );
    for (idx, node) in roles[1..]
        .iter()
        .enumerate()
        .filter(|(idx, _)| *idx != target)
    {
        node.state("ACTIVE")?;
        ensure!(
            cx.handle().worker_process_id(idx)?.to_string() == node.launch.process_id,
            "surviving worker was replaced"
        );
    }
    ensure!(
        fe.sql(d, READ)? == [json!([45])],
        "surviving cluster failed to read the table"
    );
    cx.action(format!("BE[{target}] finished the original {count} rows before exiting, both survivors served a new scan"));
    Ok(())
}

fn identity_launch(d: &Deployment) -> Result<ScenarioLaunchConfig> {
    let mut cfg = clients::dual(d, Some(false))?;
    let overlay = &mut cfg.config_overlay;
    // The built-in policy denies a password-authenticated operator.
    let default = d.private.join("default.properties");
    fs::write(&default, "access-control.name=default\n")?;
    overlay.set(
        RoleTarget::Be(0),
        RoleFile::Config,
        "access-control.config-files",
        default.display().to_string(),
    );
    overlay.set(
        RoleTarget::Be(1),
        RoleFile::Config,
        "http-server.authentication.allow-insecure-over-http",
        "true",
    );
    overlay.set(
        RoleTarget::Be(2),
        RoleFile::Config,
        "management.user",
        "ops",
    );
    overlay.set(
        RoleTarget::Be(2),
        RoleFile::Config,
        "management.user.https-enabled",
        "false",
    );
    // Use a separate fixed identity on the FE's protected listener. Giving
    // this user both privileges here keeps the startup monitor available.
    let fixed = d.private.join("fixed.json");
    fs::write(
        &fixed,
        serde_json::to_vec(
            &json!({"system_information":[{"user":"monitor","allow":["read","write"]}]}),
        )?,
    )?;
    cfg.child_environment
        .fe
        .insert("NR_SYSTEM_RULES".into(), fixed.display().to_string());
    overlay.set(
        RoleTarget::Fe,
        RoleFile::Config,
        "management.user",
        "monitor",
    );
    overlay.set(
        RoleTarget::Fe,
        RoleFile::Config,
        "management.user.https-enabled",
        "true",
    );
    overlay.set(
        RoleTarget::AllBe,
        RoleFile::Config,
        "shutdown.grace-period",
        "3s",
    );
    overlay.set(
        RoleTarget::Be(1),
        RoleFile::Config,
        "shutdown.grace-period",
        "5m",
    );
    Ok(cfg)
}

fn identities(
    cluster: &mut CrossProcessCluster,
    d: &Deployment,
    deadline: Instant,
    journal: &mut Journal,
) -> Result<()> {
    let roles = nodes(cluster, deadline)?;
    let [fe, disabled, plain, fixed] = roles.as_slice() else {
        anyhow::bail!("expected 1FE+3BE")
    };
    // A default-policy write alone cannot distinguish disabled self-report
    // from missing write permission. The same user may read over HTTPS.
    disabled.metrics(d, "ops", 200, journal)?;
    let http_port = disabled
        .launch
        .http_port
        .context("disabled worker omitted HTTP")?;
    let status = disabled
        .client
        .get(format!("http://127.0.0.1:{http_port}/metrics"))
        .header("X-Trino-User", "ops")
        .timeout(disabled.timeout()?)
        .send()?
        .status();
    journal.add(
        json!({"process":disabled.launch.process_id,"user":"ops","http_read":status.as_u16()}),
    )?;
    ensure!(
        status.as_u16() == 403,
        "disabled HTTP self-report accepted a metrics read"
    );
    disabled.command(d, journal, "ops", DOWN, 403)?;
    disabled.change(
        journal,
        "disabled self-report",
        disabled.plain_put()?.header("X-Trino-User", "ops"),
        DOWN,
        403,
    )?;
    disabled.state("ACTIVE")?;
    fe.change(journal, "fixed HTTPS monitor", fe.put(), DOWN, 500)?;
    fe.change(
        journal,
        "fixed HTTPS monitor as ops",
        fe.put().header("X-Trino-User", "ops"),
        DOWN,
        403,
    )?;
    fe.state("ACTIVE")?;
    fixed.change(
        journal,
        "fixed HTTP ops as monitor",
        fixed.plain_put()?.header("X-Trino-User", "monitor"),
        DOWN,
        403,
    )?;
    fixed.change(journal, "no fixed HTTPS user", fixed.put(), DOWN, 401)?;
    fixed.state("ACTIVE")?;

    plain.change(
        journal,
        "HTTP ops",
        plain.plain_put()?.header("X-Trino-User", "ops"),
        DOWN,
        200,
    )?;
    plain.state(DOWN)?;
    let signal = Instant::now();
    cluster.begin_be_drain(1)?;
    wait_exit(
        cluster,
        1,
        plain,
        deadline.min(signal + Duration::from_secs(90)),
        journal,
    )?;
    journal.add(json!({"case":"SIGTERM during five-minute grace","exit_after_signal_ms":signal.elapsed().as_millis()}))?;

    let first = Instant::now();
    fixed.change(journal, "fixed HTTP ops", fixed.plain_put()?, DOWN, 200)?;
    fixed.state(DOWN)?;
    thread::sleep(GRACE);
    let repeat = Instant::now();
    fixed.change(
        journal,
        "repeat fixed HTTP ops",
        fixed.plain_put()?,
        DOWN,
        200,
    )?;
    wait_exit(cluster, 2, fixed, deadline, journal)?;
    journal.add(json!({"since_first_ms":first.elapsed().as_millis(),"since_repeat_ms":repeat.elapsed().as_millis()}))?;
    ensure!(
        first.elapsed() >= 2 * GRACE && repeat.elapsed() < 2 * GRACE,
        "duplicate request changed the idle shutdown window"
    );
    disabled.state("ACTIVE")
}

pub(super) fn run(cx: &mut ScenarioContext, d: &Deployment) -> Result<()> {
    let mut journal = Journal {
        file: File::create(d.root.join("nodes.jsonl"))?,
        start: Instant::now(),
    };
    let deadline = cx.deadline();
    let roles = nodes(cx.handle(), deadline)?;
    let original = &roles[1];
    cx.handle().begin_be_drain(0)?;
    wait_exit(cx.handle(), 0, original, deadline, &mut journal)?;
    replace(cx.handle(), d, original, &mut journal)?;
    d.record(cx.handle(), "replacement")?;
    graceful(cx, d, &mut journal)?;
    clients::peer(cx, d, "identities", identity_launch(d)?, |cluster| {
        identities(cluster, d, deadline, &mut journal)
    })?;
    cx.action(
        "Checked default, self-reported and fixed management users and SIGTERM during remote grace",
    );
    Ok(())
}

#[test]
fn ordered_payload_is_checked_across_page_boundaries() {
    let mut count = 0;
    count_page(&json!({"data":[["q".repeat(1025)]]}), &mut count).unwrap();
    count_page(&json!({"data":[["q".repeat(1026)]]}), &mut count).unwrap();
    assert!(count_page(&json!({"data":[["q".repeat(1026)]]}), &mut count).is_err());
}
