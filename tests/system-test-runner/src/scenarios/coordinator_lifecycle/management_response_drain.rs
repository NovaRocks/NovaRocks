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

use crate::scenario::ScenarioHeavyReason;
use super::{
    CoordinatorStatementActor, require_completed_sleep, require_three_backends,
    wait_for_active_statement, wait_for_drain_observation,
};
use crate::actors::sql::SqlSession;
use crate::scenario::{Scenario, ScenarioContext, ScenarioFeatures, ScenarioLaunchConfig};
use crate::scenario::{ScenarioFixture, ScenarioObservation};
use crate::scenarios::role_startup::RoleRendezvous;
use anyhow::{Context, Result, ensure};
use novarocks_cluster_harness::{
    CrossProcessConfigOverlay, TestClusterOwner,
    process_resources::ProcessLaunchIdentity,
    test_sessions::{ClusterTestSessionPlan, RoleSlot},
};
use novarocks_cluster_harness::{RoleFile, RoleTarget};
use novarocks_dev_controls::{
    ROLE_AFTER_WORKER_DRAIN, ROLE_LIFECYCLE_DOMAIN, ROLE_METRICS_GATHER,
    ROLE_METRICS_GATHER_HEADER, session::DomainGrant, target_binding::RoleProcessReceipt,
};
use novarocks_observation_markers::MANAGEMENT_HTTP_WRITE_EXPIRED;
use serde_json::Value;
use serde_json::json;
use std::fs;
use std::io::{BufRead, BufReader, ErrorKind, Read, Write};
use std::net::{Ipv4Addr, TcpStream};
use std::os::fd::AsRawFd;
use std::path::Path;
use std::sync::Mutex;
use std::time::{Duration, Instant};

// The admitted two-second query must finish before the write cut. The
// cut must also precede the process deadline (actual drain + FE_CLEANUP)
// so a forced exit cannot win the race with the parked write.
const FE_DRAIN: Duration = Duration::from_secs(3);
const FE_CLEANUP: Duration = Duration::from_secs(2);
const BE_DRAIN: Duration = Duration::from_secs(1);
const EXIT_SLACK: Duration = Duration::from_secs(3);
const PADDED_BYTES: u64 = 32 * 1024 * 1024;

#[derive(Default)]
pub(super) struct ManagementResponseDrain {
    bearers: Mutex<Option<Bearers>>,
}

struct Bearers {
    coordinator: String,
    backend: String,
    fe_gather: String,
    be_gather: String,
    be_drain: String,
}

impl Scenario for ManagementResponseDrain {
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures::primary("coordinator.lifecycle")
    }

    fn declaration(&self) -> crate::scenario::ScenarioDeclaration {
        crate::scenario::ScenarioDeclaration::member(file!())
            .with_workers(super::REQUIRED_BACKENDS)
            .with_fixture(ScenarioFixture::None)
            .with_heavy(ScenarioHeavyReason {
                reason: "cost",
                detail: "Parks 32 MiB management responses through coordinator and worker drain deadlines.",
            })
            .with_observation(ScenarioObservation::Prelaunch(
                "coordinator and worker response-drain gates",
            ))
    }

    fn name(&self) -> &'static str {
        "coordinator-lifecycle/management-response-drain"
    }

    fn is_explicit_stage(&self) -> bool {
        true
    }

    fn launch_config(&self, _root: &Path) -> Result<ScenarioLaunchConfig> {
        Ok(ScenarioLaunchConfig {
            config_overlay: {
                let mut overlay = CrossProcessConfigOverlay::default();
                overlay.set(
                    RoleTarget::Fe,
                    RoleFile::Sidecar,
                    "novarocks.server.coordinator-drain-timeout-ms",
                    FE_DRAIN.as_millis().to_string(),
                );
                overlay.set(
                    RoleTarget::Fe,
                    RoleFile::Sidecar,
                    "novarocks.server.coordinator-cleanup-timeout-ms",
                    FE_CLEANUP.as_millis().to_string(),
                );
                overlay
            },
            ..Default::default()
        })
    }

    fn test_session_plan(
        &self,
        _launch: &ScenarioLaunchConfig,
        _root: &Path,
        cluster_size: usize,
        deadline: Instant,
    ) -> Result<Option<ClusterTestSessionPlan>> {
        ensure!(cluster_size == super::REQUIRED_BACKENDS, "expected 1FE+3BE");
        let mut plan = ClusterTestSessionPlan::new(deadline)?;
        let coordinator = plan.reserve_launch(RoleSlot::Coordinator)?;
        let backend = plan.reserve_launch(RoleSlot::Backend(0))?;
        let bearers = Bearers {
            coordinator: plan.fresh_domain_secret()?,
            backend: plan.fresh_domain_secret()?,
            fe_gather: plan.fresh_domain_secret()?,
            be_gather: plan.fresh_domain_secret()?,
            be_drain: plan.fresh_domain_secret()?,
        };
        for (launch, role_owner, bearer, gather, drain) in [
            (
                &coordinator,
                "novarocks-coordinator",
                &bearers.coordinator,
                &bearers.fe_gather,
                None,
            ),
            (
                &backend,
                "novarocks-worker-server",
                &bearers.backend,
                &bearers.be_gather,
                Some(&bearers.be_drain),
            ),
        ] {
            let mut grants = vec![
                DomainGrant {
                    domain: "management-response-write".into(),
                    grant_id: "hold-main-metrics-write".into(),
                    parameters: json!({"action": "pad-metrics", "token": bearer}),
                },
                lifecycle_grant(ROLE_METRICS_GATHER, gather),
            ];
            if let Some(drain) = drain {
                grants.push(lifecycle_grant(ROLE_AFTER_WORKER_DRAIN, drain));
            }
            plan.authorize_launch(
                launch,
                grants,
                vec![
                    ("novarocks-server".into(), "test-controls".into()),
                    (role_owner.into(), "test-controls".into()),
                ],
            )?;
        }
        for index in 1..cluster_size {
            let backend = plan.reserve_launch(RoleSlot::Backend(index))?;
            plan.authorize_ordinary_launch(&backend)?;
        }
        let mut slot = self
            .bearers
            .lock()
            .map_err(|_| anyhow::anyhow!("bearer lock poisoned"))?;
        ensure!(
            slot.is_none(),
            "management response observation already frozen"
        );
        *slot = Some(bearers);
        Ok(Some(plan))
    }

    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        require_three_backends(context)?;
        let bearers = self
            .bearers
            .lock()
            .map_err(|_| anyhow::anyhow!("bearer lock poisoned"))?
            .take()
            .context("management response observation grant is missing")?;
        let launches = context.handle().recheck_live_process_launch_identities()?;
        let coordinator = &launches[0];
        let backend = &launches[1];
        let fe_receipt = context
            .handle()
            .authenticated_role_process(RoleSlot::Coordinator)?;
        let be_receipt = context
            .handle()
            .authenticated_role_process(RoleSlot::Backend(0))?;
        ensure!(
            be_receipt.process_id == context.handle().worker_process_id(0)?.to_string(),
            "BE grant and live topology refer to different processes"
        );

        let fe_port = context.fe_http_port();
        let be_port = context.handle().runtime().be[0].http;
        let deadline = context.deadline();
        let fe_response = ParkedMetrics::start(fe_port, &bearers.coordinator, deadline)
            .context("park a response on the original FE primary listener")?;
        let be_response = ParkedMetrics::start(be_port, &bearers.backend, deadline)
            .context("park a response on the original BE primary listener")?;
        let fe_gather = CollectingMetrics::start(fe_port, &bearers.fe_gather, deadline)?;
        let be_gather = CollectingMetrics::start(be_port, &bearers.be_gather, deadline)?;
        let be_drain = RoleRendezvous::bind(&bearers.be_drain)?;
        let fe_before = main_probes(fe_port, true, false)?;
        let be_before = main_probes(be_port, false, false)?;

        let sql = SqlSession::new(context.sql_user(), context.trino_port(), deadline)?;
        let query = CoordinatorStatementActor::start(
            sql,
            "SELECT sleep(2)",
            deadline,
            "management-response-drain",
        )?;
        let coordinator_result = (|| {
            wait_for_active_statement(context)?;
            let signal = Instant::now();
            context.handle().begin_fe_drain()?;
            wait_for_drain_observation(context)?;
            let fe_during = main_probes(fe_port, true, true)?;
            let mut new_sql = SqlSession::new(context.sql_user(), context.trino_port(), deadline)?;
            super::assert_new_statement_is_rejected_during_drain(&mut new_sql)?;
            let fe_metrics = fe_gather.release_and_read(deadline)?;
            let result = query
                .result
                .recv_timeout(
                    context.remaining("wait for admitted SQL while FE metrics is parked")?,
                )
                .context("admitted SQL did not finish during FE drain")??;
            require_completed_sleep(&result, "SQL admitted before FE management drain")?;
            let observed_sql = signal.elapsed();
            let exit_deadline = deadline.min(signal + FE_DRAIN + FE_CLEANUP + EXIT_SLACK);
            let fe_cut = fe_response.wait_for_write_expiry(context, None, exit_deadline)?;
            context.handle().wait_fe_exit_until(exit_deadline)?;
            fs::write(
                context
                    .scenario_root()
                    .join("coordinator-management-observations.json"),
                serde_json::to_vec_pretty(&json!({
                    "before": fe_before, "during": fe_during, "write_expiry": fe_cut,
                    "finished_gather_bytes": fe_metrics,
                }))?,
            )?;
            let elapsed = signal.elapsed();
            fe_response.finish(
                context.scenario_root(),
                coordinator,
                &fe_receipt,
                "coordinator",
                FE_DRAIN,
                elapsed,
                deadline,
                Some(observed_sql),
            )?;
            context.action("observed successful FE process exit and truncated primary metrics after admitted SQL completed");
            Ok(())
        })();
        query.finish_after(context, coordinator_result)?;

        let signal = Instant::now();
        context.handle().begin_be_drain(0)?;
        let exit_deadline = deadline.min(signal + BE_DRAIN + EXIT_SLACK);
        let held_draining = be_drain.accept(exit_deadline)?;
        let be_during = main_probes(be_port, false, true)?;
        let be_metrics = be_gather.release_and_read(exit_deadline)?;
        let be_cut = be_response.wait_for_write_expiry(context, Some(0), exit_deadline)?;
        let be_after_cut = main_probes(be_port, false, true)?;
        drop(held_draining);
        context.handle().wait_be_exit_until(0, exit_deadline)?;
        fs::write(
            context
                .scenario_root()
                .join("backend-0-management-observations.json"),
            serde_json::to_vec_pretty(&json!({
                "before": be_before, "during": be_during, "after_expiry": be_after_cut,
                "write_expiry": be_cut, "finished_gather_bytes": be_metrics,
            }))?,
        )?;

        be_response.finish(
            context.scenario_root(),
            backend,
            &be_receipt,
            "backend-0",
            BE_DRAIN,
            signal.elapsed(),
            deadline,
            None,
        )?;
        context.action("observed successful BE0 process exit and truncated its original primary metrics response");
        Ok(())
    }
}

fn lifecycle_grant(point: &'static str, token: &str) -> DomainGrant {
    DomainGrant {
        domain: ROLE_LIFECYCLE_DOMAIN.into(),
        grant_id: point.into(),
        parameters: json!({"point": point, "token": token}),
    }
}

fn main_probes(port: u16, coordinator: bool, draining: bool) -> Result<Value> {
    let client = reqwest::blocking::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(1))
        .build()?;
    let url = format!("http://127.0.0.1:{port}");
    let info: Value = client
        .get(format!("{url}/v1/info"))
        .send()?
        .error_for_status()?
        .json()?;
    ensure!(info["starting"] == false && info["coordinator"] == coordinator);
    ensure!(info["state"] == if draining { "SHUTTING_DOWN" } else { "ACTIVE" });
    if !coordinator {
        return Ok(json!({"info": info}));
    }
    let live = client.get(format!("{url}/livez")).send()?.status().as_u16();
    let ready = client
        .get(format!("{url}/readyz"))
        .send()?
        .status()
        .as_u16();
    ensure!(live == 200 && ready == if draining { 503 } else { 200 });
    let detail: Value = client
        .get(format!("{url}/novarocks/v1/cluster"))
        .header("X-Trino-User", "observer")
        .send()?
        .error_for_status()?
        .json()?;
    ensure!(detail["serving_state"] == if draining { "draining" } else { "ready" });
    Ok(json!({"info": info, "live": live, "ready": ready, "detail": detail}))
}

struct CollectingMetrics {
    held: std::os::unix::net::UnixStream,
    http: TcpStream,
}

impl CollectingMetrics {
    fn start(port: u16, bearer: &str, deadline: Instant) -> Result<Self> {
        let rendezvous = RoleRendezvous::bind(bearer)?;
        let mut http =
            TcpStream::connect_timeout(&(Ipv4Addr::LOCALHOST, port).into(), remaining(deadline)?)?;
        http.set_write_timeout(Some(remaining(deadline)?))?;
        write!(
            http,
            "GET /metrics HTTP/1.1\r\nHost: localhost:{port}\r\nX-Trino-User: observer\r\n{ROLE_METRICS_GATHER_HEADER}: {bearer}\r\nConnection: close\r\n\r\n"
        )?;
        let held = rendezvous.accept(deadline)?;
        Ok(Self { held, http })
    }

    fn release_and_read(self, deadline: Instant) -> Result<usize> {
        let Self { held, mut http } = self;
        drop(held);
        http.set_read_timeout(Some(remaining(deadline)?))?;
        let mut body = String::new();
        http.read_to_string(&mut body)?;
        ensure!(body.starts_with("HTTP/1.1 200 ") && body.ends_with("# EOF\n"));
        Ok(body.len())
    }
}

struct ParkedMetrics {
    reader: BufReader<TcpStream>,
    port: u16,
    advertised_bytes: u64,
}

impl ParkedMetrics {
    fn start(port: u16, bearer: &str, deadline: Instant) -> Result<Self> {
        let socket =
            TcpStream::connect_timeout(&(Ipv4Addr::LOCALHOST, port).into(), remaining(deadline)?)?;
        socket.set_write_timeout(Some(remaining(deadline)?))?;
        // The supplied value is a valid native socket option for this live FD.
        let buffer: libc::c_int = 4096;
        let result = unsafe {
            libc::setsockopt(
                socket.as_raw_fd(),
                libc::SOL_SOCKET,
                libc::SO_RCVBUF,
                (&buffer as *const libc::c_int).cast(),
                std::mem::size_of_val(&buffer) as libc::socklen_t,
            )
        };
        if result != 0 {
            return Err(std::io::Error::last_os_error())
                .context("bound the metrics receive window");
        }
        let mut reader = BufReader::with_capacity(4096, socket);
        write!(
            reader.get_mut(),
            "GET /metrics HTTP/1.1\r\nHost: localhost:{port}\r\nAccept: text/plain; version=0.0.4\r\nX-Trino-User: observer\r\nX-NovaRocks-Management-Response: {bearer}\r\nConnection: close\r\n\r\n"
        )?;

        let mut header = String::new();
        let mut total = 0;
        let mut advertised_bytes = None;
        let mut prometheus = false;
        loop {
            reader
                .get_ref()
                .set_read_timeout(Some(remaining(deadline)?))?;
            let count = reader
                .by_ref()
                .take((8193 - total) as u64)
                .read_line(&mut header)?;
            ensure!(
                count > 0 && total + count <= 8192,
                "invalid metrics response header"
            );
            if total == 0 {
                ensure!(
                    header.starts_with("HTTP/1.1 200 "),
                    "metrics request was refused: {header:?}"
                );
            }
            if header == "\r\n" {
                break;
            }
            if let Some((name, value)) = header.split_once(':') {
                if name.eq_ignore_ascii_case("content-length") {
                    ensure!(advertised_bytes.is_none(), "duplicate metrics length");
                    advertised_bytes = Some(value.trim().parse::<u64>()?);
                }
                if name.eq_ignore_ascii_case("content-type") {
                    prometheus = value.trim().starts_with("text/plain;");
                }
            }
            total += count;
            header.clear();
        }
        let advertised_bytes =
            advertised_bytes.context("metrics response omitted content length")?;
        ensure!(
            prometheus && advertised_bytes > PADDED_BYTES,
            "expected metrics from the original renderer on a response larger than its receive window"
        );
        reader
            .get_ref()
            .set_read_timeout(Some(remaining(deadline)?))?;
        let mut first = [0u8; 1];
        reader.read_exact(&mut first)?;
        ensure!(
            !first[0].is_ascii_whitespace(),
            "metrics response did not start with renderer output"
        );
        Ok(Self {
            reader,
            port,
            advertised_bytes,
        })
    }

    fn wait_for_write_expiry(
        &self,
        context: &mut ScenarioContext,
        backend: Option<usize>,
        deadline: Instant,
    ) -> Result<String> {
        let peer_port = self.reader.get_ref().local_addr()?.port();
        let marker = format!("{MANAGEMENT_HTTP_WRITE_EXPIRED} peer_port={peer_port} ");
        loop {
            let log = match backend {
                Some(index) => context.handle().be_current_log_contents(index)?,
                None => context.handle().fe_log_contents()?,
            };
            if let Some(line) = log.lines().find(|line| line.contains(&marker)) {
                return Ok(line.to_owned());
            }
            std::thread::sleep(Duration::from_millis(10).min(remaining(deadline)?));
        }
    }

    fn finish(
        mut self,
        root: &Path,
        launch: &ProcessLaunchIdentity,
        receipt: &RoleProcessReceipt,
        role: &str,
        drain: Duration,
        exited: Duration,
        deadline: Instant,
        sql_completed: Option<Duration>,
    ) -> Result<()> {
        let mut received = 1;
        let mut buffer = [0u8; 4096];
        let termination = loop {
            self.reader
                .get_ref()
                .set_read_timeout(Some(remaining(deadline)?))?;
            match self.reader.read(&mut buffer) {
                Ok(0) => break "eof",
                Ok(bytes) => received += bytes as u64,
                Err(error) if error.kind() == ErrorKind::ConnectionReset => {
                    break "connection-reset";
                }
                Err(error) => return Err(error).context("read the closed management connection"),
            }
            ensure!(
                received < self.advertised_bytes,
                "parked metrics response unexpectedly completed"
            );
        };
        let evidence = json!({
            "role": role,
            "launch": launch,
            "native_process_id": receipt.process_id,
            "main_http_port": self.port,
            "configured_drain_ms": drain.as_millis(),
            "response_status": 200,
            "advertised_body_bytes": self.advertised_bytes,
            "received_body_bytes": received,
            "socket_termination": termination,
            "successful_process_exit_after_signal_ms": exited.as_millis(),
            "local_sql_completed_after_signal_ms": sql_completed.map(|d| d.as_millis()),
        });
        fs::write(
            root.join(format!("{role}-management-response-drain.json")),
            serde_json::to_vec_pretty(&evidence)?,
        )?;
        Ok(())
    }
}

fn remaining(deadline: Instant) -> Result<Duration> {
    deadline
        .checked_duration_since(Instant::now())
        .filter(|duration| !duration.is_zero())
        .context("management response observation exhausted its original deadline")
}
