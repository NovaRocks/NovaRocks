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

//! The UI on both real primary listeners, before, during and after the time in
//! which the role mounts its SQL routes.

use super::super::*;
use super::{
    open_serving_test_host,
    reconciliation::{management_config, products},
};
use axum::{Extension, Router, http::StatusCode, routing::get};
use futures::future::BoxFuture;
use novarocks_access_control::AccessError;
use novarocks_access_control_testkit::TestPolicy;
use novarocks_cluster_types::{NodeReader, NodeReading, WorkerProcessId};
use novarocks_coordination::cluster_memory::MemoryInfo;
use novarocks_execution_types::{RuntimeEndpoint, TaskIdentity, TaskInfo, TaskInfoUnavailable};
use novarocks_http_access::{AccessLevel, WebUiViewer};
use novarocks_http_security::{outbound::client_tls, tls::HttpTls};
use novarocks_node_management::role_stop::role_stop_channel;
use novarocks_web_ui::{AssetTable, FormKind, PreparedWebUi, QueryAccess};
use std::{
    fs,
    path::Path,
    sync::{Mutex, OnceLock},
};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt},
    net::TcpStream,
};

const INDEX: &str = "<html>entry</html>";
const TIMEOUT: Duration = Duration::from_secs(5);

struct Answer {
    status: u16,
    head: String,
    body: String,
}

impl Answer {
    fn cookie(&self) -> String {
        let (_, cookie) = self.head.split_once("set-cookie: ").expect("a new session");
        format!("Cookie: {}\r\n", cookie.split(';').next().unwrap())
    }
}

/// Plain and TLS clients of one role.
struct Client {
    ports: [u16; 2],
    tls: tokio_rustls::TlsConnector,
}

impl Client {
    fn new(server: &CoordinatorManagementServer, pem: &Path) -> Self {
        Self {
            ports: [false, true].map(|secure| server.metrics_http_server.advertised(secure).1),
            tls: Arc::new(client_tls(Some(pem)).unwrap()).into(),
        }
    }

    async fn connect(&self, secure: bool) -> std::io::Result<TcpStream> {
        TcpStream::connect(("127.0.0.1", self.ports[usize::from(secure)])).await
    }

    async fn send(&self, secure: bool, line: &str, headers: &str, body: &str) -> Answer {
        async fn exchange(
            mut stream: impl AsyncRead + AsyncWrite + Unpin,
            request: &str,
        ) -> String {
            stream.write_all(request.as_bytes()).await.unwrap();
            let mut response = String::new();
            stream.read_to_string(&mut response).await.unwrap();
            response
        }
        let request = format!(
            "{line} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nContent-Length: {}\r\n{headers}\r\n{body}",
            body.len()
        );
        let stream = self.connect(secure).await.unwrap();
        let response = if secure {
            let name = "localhost".try_into().unwrap();
            exchange(self.tls.connect(name, stream).await.unwrap(), &request).await
        } else {
            exchange(stream, &request).await
        };
        let (head, body) = response.split_once("\r\n\r\n").unwrap();
        Answer {
            status: head.split(' ').nth(1).unwrap().parse().unwrap(),
            head: head.to_owned(),
            body: body.to_owned(),
        }
    }

    async fn get(&self, secure: bool, path: &str, headers: &str) -> Answer {
        self.send(secure, &format!("GET {path}"), headers, "").await
    }

    async fn json(&self, secure: bool, path: &str, headers: &str) -> serde_json::Value {
        let answer = self.get(secure, path, headers).await;
        assert_eq!(answer.status, 200, "{path}");
        assert!(answer.head.contains("cache-control: no-store"), "{path}");
        serde_json::from_str(&answer.body).unwrap()
    }

    async fn login(&self, secure: bool, user: &str) -> Answer {
        let json = "Content-Type: application/json\r\n";
        let body = format!(r#"{{"username":"{user}"}}"#);
        self.send(secure, "POST /ui/auth/login", json, &body).await
    }
}

fn dual_listeners(dir: &Path, web_ui: bool) -> (CoordinatorManagementConfig, std::path::PathBuf) {
    let pem = dir.join("identity.pem");
    let cert = rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
    fs::write(&pem, cert.cert.pem() + &cert.key_pair.serialize_pem()).unwrap();
    let root = dir.join("web-ui");
    for tree in ["assets", "static"] {
        fs::create_dir_all(root.join(tree)).unwrap();
    }
    fs::write(root.join("index.html"), INDEX).unwrap();
    let mut config = management_config();
    config.primary_http.https_port = Some(0);
    config.primary_http.tls =
        Some(HttpTls::prepare(None, Some(pem.clone()), Duration::ZERO).unwrap());
    config.web_ui = web_ui.then(|| {
        Arc::new(PreparedWebUi::form(
            Arc::new(AssetTable::load(&root).unwrap()),
            FormKind::Insecure,
            Duration::from_secs(3600),
            None,
        ))
    });
    (config, pem)
}

pub(super) fn node_reader() -> NodeReader {
    Arc::new(|| READING)
}

/// This source could not tell how busy the machine is.
const READING: NodeReading = NodeReading {
    processors: 6,
    uptime: Duration::from_secs(90),
    process_cpu_load: Some(0.25),
    system_cpu_load: None,
    memory_limit_bytes: 64 << 20,
    allocator_bytes: Some(8 << 20),
    other_resident_bytes: Some(2 << 20),
};

/// Answers for every worker alike.
#[derive(Default)]
struct FixedReadings {
    reading: Mutex<Option<NodeReading>>,
    memory: Mutex<Option<Arc<MemoryInfo>>>,
    task: Mutex<Option<Result<TaskInfo, TaskInfoUnavailable>>>,
    /// Every Task read, at the address it was sent to.
    asked: Mutex<Vec<(TaskIdentity, RuntimeEndpoint)>>,
}

impl web_ui::node::ClusterReadings for FixedReadings {
    fn memory(&self, _: WorkerProcessId) -> Option<Arc<MemoryInfo>> {
        self.memory.lock().unwrap().clone()
    }

    fn read(&self, _: WorkerProcessId) -> BoxFuture<'static, Option<NodeReading>> {
        Box::pin(std::future::ready(*self.reading.lock().unwrap()))
    }

    fn task(
        &self,
        task: TaskIdentity,
        data_endpoint: &RuntimeEndpoint,
    ) -> BoxFuture<'static, Option<Result<TaskInfo, TaskInfoUnavailable>>> {
        let asked = (task, data_endpoint.clone());
        self.asked.lock().unwrap().push(asked);
        Box::pin(std::future::ready(self.task.lock().unwrap().clone()))
    }
}

fn own_cores() -> usize {
    std::thread::available_parallelism().map_or(1, |cores| cores.get())
}

/// Stands for a query service that the role creates after its listeners.
type LateReader = Arc<OnceLock<&'static str>>;

/// The product's handlers and two that observe the UI group itself.
fn observing_business(reader: LateReader) -> impl Fn(HttpAccess, web_ui::MonitorReaders) -> Router {
    move |access, readers| {
        let reader = Arc::clone(&reader);
        let router = access.route(
            web_ui::monitor_routes(access, readers),
            "/viewer",
            AccessLevel::WebUi,
            get(|Extension(viewer): Extension<WebUiViewer>| async move { viewer.user }),
        );
        access.route(
            router,
            "/query",
            AccessLevel::WebUi,
            get(move |QueryAccess(access): QueryAccess| async move {
                let service = reader.get().ok_or(StatusCode::SERVICE_UNAVAILABLE)?;
                Ok::<_, StatusCode>(format!("{service} {}", access.subject.user()))
            }),
        )
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn one_prepared_ui_serves_both_listeners_through_the_sql_lifecycle() {
    let dir = tempfile::tempdir().unwrap();
    let (mut config, pem) = dual_listeners(dir.path(), true);
    let policy = Arc::new(TestPolicy::default());
    let authentication = config.primary_http.authentication.clone();
    config.primary_http.authentication = authentication.with_access_control(policy.clone());
    let mut host = open_serving_test_host().await;
    let (request, stop) = role_stop_channel();
    let reader = LateReader::default();
    let mut management = start_management_with_web_ui_business(
        &config,
        &host,
        &stop,
        TIMEOUT,
        TIMEOUT,
        observing_business(reader.clone()),
    )
    .unwrap();
    let client = Client::new(&management, &pem);

    let plain = client.login(false, "alice").await;
    let secure = client.login(true, "bob").await;
    assert_eq!((plain.status, secure.status), (204, 204));
    assert!(!plain.head.contains("Secure") && secure.head.contains("Secure"));
    let alice = plain.cookie();
    for tls in [false, true] {
        assert_eq!(client.get(tls, "/ui/", "").await.body, INDEX);
        // The listeners share the key, so either accepts the plain login.
        assert_eq!(
            client.get(tls, "/ui/api/viewer", &alice).await.body,
            "alice"
        );
        let anonymous = client.get(tls, "/ui/api/viewer", "").await;
        assert_eq!(anonymous.status, 401);
        assert!(
            anonymous
                .head
                .contains("www-authenticate: Trino-Form-Login")
        );
        assert_eq!(client.get(tls, "/ui/api/query", "").await.status, 401);
        assert_eq!(client.get(tls, "/ui/api/query", &alice).await.status, 503);

        assert_eq!(client.get(tls, "/livez", "").await.status, 200);
        // SQL is not mounted yet.
        assert_eq!(client.get(tls, "/v1/statement/x", "").await.status, 404);
        let forwarded = client
            .get(tls, "/ui/", "X-Forwarded-Proto: https\r\n")
            .await;
        assert_eq!(forwarded.status, 406);
    }
    assert_eq!(
        client
            .get(true, "/ui/api/viewer", &secure.cookie())
            .await
            .body,
        "bob"
    );
    reader.set("ready").unwrap();
    for tls in [false, true] {
        let ready = client.get(tls, "/ui/api/query", &alice).await;
        assert_eq!((ready.status, ready.body.as_str()), (200, "ready alice"));
    }
    policy.decide(|_, _| Err(AccessError::Denied("no".into())));
    assert_eq!(client.get(true, "/ui/api/query", &alice).await.status, 403);
    // The monitor shows no query, so it takes no query decision.
    assert_eq!(
        client.get(true, "/ui/api/cluster", &alice).await.status,
        200
    );
    assert_eq!(client.get(true, "/ui/api/stats", &alice).await.status, 503);
    policy.decide(|_, _| Ok(()));

    management.install(&host).unwrap();
    // Membership is there before SQL, and the coordinator does not serve yet.
    assert_eq!(client.get(false, "/ui/api/worker", &alice).await.body, "[]");
    assert_eq!(client.get(false, "/ui/api/stats", &alice).await.status, 503);
    let mut products = products(&mut host).await;
    let factory =
        build_coordinator_query_session_factory_from_role_products(&host, &products, None).unwrap();
    let serving = host.serving_snapshot_reader();
    let service = run_client_listeners_with_supervision(
        #[cfg(novarocks_dev_controls)]
        super::test_rpc_trust(),
        ClientServiceInputs {
            trino_service: Default::default(),
            session_factory: factory,
            query_control: products.query_control.clone(),
            reconciliation: &mut products.reconciliation,
            interval: Duration::from_secs(3600),
        },
        &stop,
        &mut management,
        &host,
        TIMEOUT,
        TIMEOUT,
    );
    let exercise = async {
        while !serving.coordinator_base_ready() {
            tokio::task::yield_now().await;
        }
        for tls in [false, true] {
            // A browser session is not an SQL credential.
            let refused = client
                .send(tls, "POST /v1/statement", &alice, "SELECT 1")
                .await;
            assert_eq!(refused.status, 401);
            let queued = client
                .send(
                    tls,
                    "POST /v1/statement",
                    "X-Trino-User: alice\r\n",
                    "SELECT 1",
                )
                .await;
            assert_eq!(queued.status, 200, "{}", queued.body);
            assert!(queued.body.contains("nextUri"));
            assert_eq!(client.get(tls, "/ui/", "").await.body, INDEX);
        }
        for tls in [false, true] {
            let stats = client.json(tls, "/ui/api/stats", &alice).await;
            assert_eq!(stats["queuedQueries"], 2, "both protocols, one total");
            assert_eq!(stats["activeCoordinators"], 1);
            assert_eq!(stats["activeWorkers"], 0);
            assert_eq!(stats["totalAvailableProcessors"], own_cores());
            let nodes = client.json(tls, "/ui/api/worker", &alice).await;
            assert_eq!(nodes.as_array().unwrap().len(), 1);
            assert_eq!(nodes[0]["coordinator"], true);
        }
        request.request();
    };
    let (served, ()) = tokio::time::timeout(TIMEOUT * 3, async { tokio::join!(service, exercise) })
        .await
        .expect("the role drains");
    served.unwrap();

    // Withdrawing SQL leaves the UI on its listeners until they close.
    for tls in [false, true] {
        let sql = client
            .send(
                tls,
                "POST /v1/statement",
                "X-Trino-User: alice\r\n",
                "SELECT 1",
            )
            .await;
        assert_eq!(sql.status, 404);
        assert_eq!(client.get(tls, "/ui/", "").await.body, INDEX);
        let stats = client.json(tls, "/ui/api/stats", &alice).await;
        assert_eq!(stats["activeCoordinators"], 0);
        assert_eq!(stats["totalAvailableProcessors"], 0);
        assert_eq!(client.get(tls, "/ui/api/worker", &alice).await.body, "[]");
    }
    shutdown_coordinator_role_products_to_convergence(&mut products, Instant::now() + TIMEOUT)
        .await
        .unwrap();
    management.stop().unwrap();
    for tls in [false, true] {
        assert!(client.connect(tls).await.is_err());
    }
    host.shutdown().await.unwrap();
}

const MONITOR: [&str; 5] = [
    "/ui/api/cluster",
    "/ui/api/stats",
    "/ui/api/worker",
    "/ui/api/worker/worker-a/status",
    "/ui/api/worker/worker-a/thread",
];

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_product_entrypoint_serves_the_monitor_only_with_a_package() {
    for web_ui in [true, false] {
        let dir = tempfile::tempdir().unwrap();
        let (config, pem) = dual_listeners(dir.path(), web_ui);
        let mut host = open_serving_test_host().await;
        let (_request, stop) = role_stop_channel();
        let management =
            start_coordinator_management_server(&config, &host, &stop, TIMEOUT, TIMEOUT).unwrap();
        let client = Client::new(&management, &pem);
        for tls in [false, true] {
            let page = client.get(tls, "/ui/", "").await;
            assert_eq!(page.status, if web_ui { 200 } else { 404 });
            for path in MONITOR {
                let refused = client.get(tls, path, "").await;
                assert_eq!(refused.status, if web_ui { 401 } else { 404 }, "{path}");
                assert_eq!(
                    refused.head.contains("www-authenticate: Trino-Form-Login"),
                    web_ui
                );
                assert_eq!(refused.head.contains("no-store"), web_ui);
            }
            let unknown = client.get(tls, "/ui/api/viewer", "").await;
            assert_eq!(unknown.status, 404);
            assert_eq!(unknown.head.contains("no-store"), web_ui);
            assert_eq!(client.get(tls, "/livez", "").await.status, 200);
        }
        if web_ui {
            let alice = client.login(false, "alice").await.cookie();
            // Nothing is known about the nodes yet, so none is unknown.
            for (path, status) in MONITOR.into_iter().zip([200, 503, 503, 503, 503]) {
                let answer = client.get(true, path, &alice).await;
                assert_eq!(answer.status, status, "{path}");
                let posted = client.send(true, &format!("POST {path}"), &alice, "").await;
                assert_eq!(posted.status, 405, "{path}");
            }
        }
        management.stop().unwrap();
        host.shutdown().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_monitor_reports_the_original_statements_and_members() {
    use crate::fixtures::statement::OutputGraph;
    use novarocks_cluster_types::InstallationNodeId;
    use novarocks_coordination::{HeartbeatOutcome, topology::CoordinatorNodeManager};
    use novarocks_execution_types::{
        AttemptId, DriverStats, QueryExecutionId, QueryId, StageId, TaskId, TaskOutputFacts,
        TaskState, TaskStatus, TaskStatusVersion, UnixMillis, WorkerProcessDescriptor,
        WorkerReportedState,
    };
    use novarocks_query::{
        query_control::{
            ClientQueryConclusion, ClientQueryStart, ClientQueryTime, StatementDetailWorker,
            StatementExecutionWriter, StatementStagePlan,
        },
        session_control::SessionIdentity,
        statement_usage::UsageSums,
    };
    use serde_json::json;

    let dir = tempfile::tempdir().unwrap();
    let (mut config, pem) = dual_listeners(dir.path(), true);
    config.started_at = Instant::now()
        .checked_sub(Duration::from_secs(90))
        .expect("the clock has run for 90 seconds");
    let policy = Arc::new(TestPolicy::default());
    let authentication = config.primary_http.authentication.clone();
    config.primary_http.authentication = authentication.with_access_control(policy.clone());
    let mut host = open_serving_test_host().await;
    let (_request, stop) = role_stop_channel();
    let management =
        start_coordinator_management_server(&config, &host, &stop, TIMEOUT, TIMEOUT).unwrap();
    let client = Client::new(&management, &pem);
    let alice = client.login(false, "alice").await.cookie();

    // This topology reports only what the test tells it.
    let topology = Arc::new(CoordinatorNodeManager::new_transient_for_test(1));
    let now = Instant::now();
    let [a, b, c] =
        [("worker-a", 9010), ("worker-b", 9020), ("worker-c", 9030)].map(|(name, port)| {
            WorkerProcessDescriptor::try_new(
                novarocks_cluster_types::testkit::worker_process_id(),
                RuntimeEndpoint::new("::1", port).unwrap(),
                RuntimeEndpoint::new("::1", port + 1).unwrap(),
                "topology-test",
                "test-build",
                NodeVersion::try_new("novarocks-00000071").unwrap(),
                Some(InstallationNodeId::try_new(name).unwrap()),
            )
            .unwrap()
        });
    let report = |worker: &WorkerProcessDescriptor, reported_state| {
        let outcome = HeartbeatOutcome::Ok {
            descriptor: worker.clone(),
            reported_state,
            num_cores: 8,
            now_ms: 1,
        };
        topology.heartbeat_at_for_test(worker, outcome, now);
    };
    for worker in [&a, &b, &c] {
        topology.register_at_for_test(worker, now);
        report(worker, WorkerReportedState::Running);
    }
    management.cluster_reader.install(topology.clone()).unwrap();

    let control = novarocks_query::session_control::QueryControlService::new(Arc::new(
        novarocks_query::query_control::QueryApplicationControl::default(),
    ));
    assert_eq!(client.get(true, "/ui/api/stats", &alice).await.status, 503);
    assert!(management.query_reader.set(control.clone()).is_ok());
    let stats = client.json(true, "/ui/api/stats", &alice).await;
    assert_eq!(
        stats,
        json!({
            "runningQueries": 0, "blockedQueries": 0, "queuedQueries": 0,
            "activeCoordinators": 0, "activeWorkers": 3, "runningDrivers": 0,
            "totalAvailableProcessors": 24, "reservedMemory": 0.0,
            "totalInputRows": 0, "totalInputBytes": 0, "totalCpuTimeSecs": 0,
        })
    );
    host.install_statement_control_for_test();
    host.mark_ready().unwrap();

    let time = ClientQueryTime::now();
    let user = || novarocks_query::identity::StatementIdentity::declared("bob").unwrap();
    let workload = novarocks_query::cancellation::deadlines::StatementService::new(
        novarocks_query_admission::AdmissionConfig::default(),
        std::task::Waker::wake,
    )
    .unwrap();
    workload.admission.open();
    let mut statements = Vec::new();
    for _ in 0..2 {
        let query = control
            .register_client_query(
                control.mint_client_query_id(),
                user(),
                Default::default(),
                None,
                time,
            )
            .unwrap();
        let ClientQueryStart::Claimed(claim) = control.claim_client_query(&query, time) else {
            panic!("a new query has one claim");
        };
        let identity = SessionIdentity::client_statement(query.id().clone(), user());
        let session = control.register_claimed_session(identity, claim).unwrap();
        let statement = control
            .begin_queued_governed_query_statement(session.token(), &workload, None, None, None)
            .await
            .unwrap();
        statement.decision().begin_execution();
        statements.push((query, session, statement));
    }
    let queued = control
        .register_client_query(
            control.mint_client_query_id(),
            user(),
            Default::default(),
            None,
            time,
        )
        .unwrap();
    let running = UsageSums {
        processed_rows: 1_100_000,
        physical_input_bytes: 100 << 20,
        network_input_bytes: 20 << 20,
        cpu_time_nanos: 600_000_000,
        user_memory_bytes: 64 << 20,
        runnable_drivers: 3,
        unfinished_tasks: 1,
        ..Default::default()
    };
    let blocked = UsageSums {
        cpu_time_nanos: 600_000_000,
        user_memory_bytes: 32 << 20,
        blocked_drivers: 2,
        unfinished_tasks: 1,
        fully_blocked_tasks: 1,
        ..Default::default()
    };
    for ((_, _, statement), usage) in statements.iter().zip([running, blocked]) {
        statement.decision().usage_writer().apply(&usage, true);
    }
    let mut expected = json!({
        "runningQueries": 1, "blockedQueries": 1, "queuedQueries": 1,
        "activeCoordinators": 1, "activeWorkers": 3, "runningDrivers": 3,
        "totalAvailableProcessors": 24 + own_cores(), "reservedMemory": f64::from(96 << 20),
        "totalInputRows": 1_100_000, "totalInputBytes": 120 << 20, "totalCpuTimeSecs": 1,
    });
    for tls in [false, true] {
        let stats = client.json(tls, "/ui/api/stats", &alice).await;
        assert_eq!(stats, expected);
        assert!(stats["reservedMemory"].is_f64());
    }
    control
        .settle_client_query(&statements[0].0, ClientQueryConclusion::Finished, time)
        .unwrap();
    assert!(control.withdraw_client_query(&queued));
    report(&b, WorkerReportedState::Draining);
    topology.heartbeat_at_for_test(
        &c,
        HeartbeatOutcome::Failed {
            err: "network".into(),
        },
        now,
    );
    expected["runningQueries"] = 0.into();
    expected["queuedQueries"] = 0.into();
    expected["runningDrivers"] = 0.into();
    expected["reservedMemory"] = f64::from(32 << 20).into();
    expected["activeWorkers"] = 1.into();
    expected["totalAvailableProcessors"] = (16 + own_cores()).into();
    assert_eq!(
        client.json(true, "/ui/api/stats", &alice).await,
        expected,
        "the settled work stays"
    );

    let cluster = client.json(true, "/ui/api/cluster", &alice).await;
    assert_eq!(
        cluster,
        json!({
            "nodeVersion": {"version": "novarocks-test"},
            "environment": "test",
            "uptime": cluster["uptime"],
        })
    );
    let uptime = cluster["uptime"].as_str().unwrap();
    assert!(
        uptime.starts_with("1.") && uptime.ends_with('m'),
        "{uptime}"
    );
    let mut nodes = client.json(false, "/ui/api/worker", &alice).await;
    let node = |id: &str, ip: &str, version: &str, coordinator: bool, state: &str| {
        json!({
            "nodeId": id, "nodeIp": ip, "nodeVersion": version,
            "coordinator": coordinator, "state": state,
        })
    };
    nodes
        .as_array_mut()
        .unwrap()
        .sort_by_key(|node| node["nodeId"].as_str().unwrap().to_owned());
    assert_eq!(
        nodes,
        json!([
            node("mv-test", "127.0.0.1", "novarocks-test", true, "active"),
            node("worker-a", "::1", "novarocks-00000071", false, "active"),
            node("worker-c", "::1", "novarocks-00000071", false, "inactive"),
        ])
    );
    let readings = Arc::new(FixedReadings::default());
    assert!(management.node_readings.set(readings.clone()).is_ok());
    let worker_page = "/ui/api/worker/worker-a/status";
    // An unreachable worker is not a missing one.
    assert_eq!(client.get(true, worker_page, &alice).await.status, 503);
    *readings.reading.lock().unwrap() = Some(READING);
    for (id, page_status, threads) in [
        ("mv-test", 200, 501),
        ("worker-a", 200, 501),
        ("worker-b", 404, 404),
        ("worker-c", 404, 404),
        ("missing", 404, 404),
    ] {
        for (page, status) in [("status", page_status), ("thread", threads)] {
            let path = format!("/ui/api/worker/{id}/{page}");
            assert_eq!(client.get(true, &path, &alice).await.status, status, "{id}");
            // The refusal does not tell which nodes exist.
            assert_eq!(client.get(true, &path, "").await.status, 401);
        }
    }
    let page = |id: &str, version: &str, host: &str, coordinator: bool| {
        json!({
            "nodeId": id, "nodeVersion": {"version": version}, "environment": "test",
            "coordinator": coordinator, "uptime": "1.50m",
            "externalAddress": host, "internalAddress": host,
            "memoryInfo": {"availableProcessors": 6}, "processors": 6,
            "processCpuLoad": 0.25, "heapUsed": 8 << 20, "heapAvailable": 64 << 20,
            "nonHeapUsed": 2 << 20,
        })
    };
    assert_eq!(
        client
            .json(false, "/ui/api/worker/mv-test/status", &alice)
            .await,
        page("mv-test", "novarocks-test", "127.0.0.1", true)
    );
    let mut worker = page("worker-a", "novarocks-00000071", "::1", false);
    assert_eq!(client.json(false, worker_page, &alice).await, worker);

    // One statement ran twice. Nobody here submitted the third execution.
    let executions = [1, 2, 3].map(|low| QueryId::new(7, low));
    let (query, _, statement) = &mut statements[1];
    let writer = control
        .statement_execution_writer(statement.token())
        .unwrap();
    let window = statement
        .execution_owner_slot()
        .as_ref()
        .unwrap()
        .results()
        .preparation();
    for execution in &executions[..2] {
        let root = TaskIdentity::new(
            QueryExecutionId::new(*execution, AttemptId::new(1).unwrap()).unwrap(),
            StageId::new(1).unwrap(),
            TaskId::new(1).unwrap(),
            a.process_id(),
        );
        let bytes = StatementExecutionWriter::attempt_retention_bytes(1, [(1, 0)]).unwrap();
        writer
            .register_retained_attempt(
                root,
                vec![StatementStagePlan {
                    stage: root.stage_id(),
                    fragment: 1,
                    number: 0,
                    tasks: [root].into(),
                    upstream: Box::new([]),
                    table_scan: true,
                }],
                true,
                None,
                window.track_payload_bytes(bytes).unwrap(),
            )
            .unwrap();
    }
    *readings.memory.lock().unwrap() = Some(Arc::new(MemoryInfo {
        process_id: a.process_id(),
        capacity_bytes: 1000,
        accounted_bytes: 700,
        residual_bytes: 50,
        balances: executions.into_iter().zip([300, 200, 150]).collect(),
    }));
    worker["memoryInfo"]["pool"] = json!({
        "maxBytes": 1000, "freeBytes": 300, "reservedBytes": 700,
        "reservedRevocableBytes": 0,
        "queryMemoryReservations": {query.id().as_str(): 500},
        "queryMemoryRevocableReservations": {},
    });
    assert_eq!(client.json(true, worker_page, &alice).await, worker);

    // Only the worker process that ran a Task is asked about it.
    let workers = [&a, &c].map(|worker| StatementDetailWorker {
        process: worker.process_id(),
        node_id: worker.node_id().unwrap().as_str().into(),
        data_endpoint: worker.endpoint().clone(),
    });
    let graph = OutputGraph::register(&writer, &window, QueryId::new(7, 4), &workers);
    let query_page = format!("/ui/api/query/{}", query.id().as_str());
    let detail = client.json(true, &query_page, &alice).await;
    let leaf = detail["stages"]["stages"][1]["stageId"]
        .as_str()
        .unwrap()
        .to_owned();
    let page = |node: &str, task: &str| format!("/ui/api/worker/{node}/task/{task}");
    let shown = page("worker-a", &format!("{leaf}.0.0"));
    for (path, headers, status) in [
        (shown.clone(), "", 401),
        (page("worker-a", "nonsense"), &alice, 400),
        (page("worker-a", "unknown.1.0.0"), &alice, 410),
        (page("worker-a", &format!("{leaf}9.0.0")), &alice, 404),
        (page("worker-a", &format!("{leaf}.7.0")), &alice, 404),
        (page("worker-a", &format!("{leaf}.0.1")), &alice, 404),
        // It ran on the other worker, which no longer answers.
        (page("worker-a", &format!("{leaf}.1.0")), &alice, 404),
        (page("worker-c", &format!("{leaf}.1.0")), &alice, 404),
        (page("mv-test", &format!("{leaf}.0.0")), &alice, 404),
    ] {
        let answer = client.get(true, &path, headers).await;
        assert_eq!(answer.status, status, "{path}");
    }
    assert!(readings.asked.lock().unwrap().is_empty());

    let task = graph.leaves[0];
    let info = TaskInfo {
        status: TaskStatus::try_new(
            task,
            TaskStatusVersion::new(2).unwrap(),
            TaskState::Running,
            None,
            TaskOutputFacts::new(false),
        )
        .unwrap(),
        operators: Vec::new(),
        drivers: vec![DriverStats {
            pipeline_id: 5,
            started_at: Some(UnixMillis(1_000)),
            cpu: Duration::from_millis(1),
            scheduled: Duration::from_millis(105),
            blocked: Duration::from_millis(40),
            operators: Vec::new(),
        }],
    };
    for (answer, status) in [
        (None, 503),
        (Some(Err(TaskInfoUnavailable::NotFound)), 404),
        (Some(Err(TaskInfoUnavailable::NotReadable)), 503),
        (Some(Err(TaskInfoUnavailable::ReplyCapacityExceeded)), 503),
        (Some(Ok(info)), 200),
    ] {
        *readings.task.lock().unwrap() = answer;
        assert_eq!(client.get(true, &shown, &alice).await.status, status);
        let asked = std::mem::take(&mut *readings.asked.lock().unwrap());
        assert_eq!(asked, [(task, a.endpoint().clone())]);
    }
    let opened = client.json(false, &shown, &alice).await;
    assert_eq!(opened["taskStatus"]["taskId"], format!("{leaf}.0.0"));
    assert_eq!(opened["taskStatus"]["nodeId"], "worker-a");
    assert_eq!(
        opened["stats"]["pipelines"],
        json!([{
            "pipelineId": 5, "operatorSummaries": [],
            "drivers": [{
                "startTime": "1970-01-01T00:00:01.000Z", "totalCpuTime": "1.00ms",
                "totalScheduledTime": "105.00ms", "totalBlockedTime": "40.00ms",
                "operatorStats": [],
            }],
        }])
    );
    readings.asked.lock().unwrap().clear();

    // The total stays when the viewer may not see whose memory it is.
    policy.hide_query_owner("bob");
    for path in [&shown, &query_page] {
        assert_eq!(client.get(true, path, &alice).await.status, 403);
    }
    assert!(readings.asked.lock().unwrap().is_empty());
    worker["memoryInfo"]["pool"]["queryMemoryReservations"] = json!({});
    assert_eq!(client.json(true, worker_page, &alice).await, worker);
    drop(statements);
    management.stop().unwrap();
    host.shutdown().await.unwrap();
}
