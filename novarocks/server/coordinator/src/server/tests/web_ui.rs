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
use novarocks_access_control::AccessError;
use novarocks_access_control_testkit::TestPolicy;
use novarocks_http_access::{AccessLevel, WebUiViewer};
use novarocks_http_security::{outbound::client_tls, tls::HttpTls};
use novarocks_node_management::role_stop::role_stop_channel;
use novarocks_web_ui::{AssetTable, FormKind, PreparedWebUi, QueryAccess};
use std::{fs, path::Path, sync::OnceLock};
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
            tls: Arc::new(client_tls(Some(pem), None).unwrap()).into(),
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

/// Stands for a query service that the role creates after its listeners.
type LateReader = Arc<OnceLock<&'static str>>;

fn observing_business(reader: LateReader) -> impl Fn(HttpAccess) -> Router {
    move |access| {
        let reader = Arc::clone(&reader);
        let router = access.route(
            Router::new(),
            "/viewer",
            AccessLevel::WebUi,
            get(|Extension(viewer): Extension<WebUiViewer>| async move { viewer.0 }),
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
    policy.decide(|_, _| Ok(()));

    management.install(&host).unwrap();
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

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_product_entrypoint_adds_no_business_route_and_no_ui_without_a_package() {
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
            let business = client.get(tls, "/ui/api/viewer", "").await;
            assert_eq!(business.status, 404);
            assert_eq!(business.head.contains("no-store"), web_ui);
            assert_eq!(client.get(tls, "/livez", "").await.status, 200);
        }
        management.stop().unwrap();
        host.shutdown().await.unwrap();
    }
}
