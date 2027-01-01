// SPDX-License-Identifier: Apache-2.0

//! Two independent loopback proxies in front of the same native HMS.
//! Each listen socket belongs to this invocation. The prepared input owner
//! remains responsible for all persistent services and external data.

use super::{
    connector::require_three_backends,
    hive_hms::{self, Service},
};
use crate::scenario::{Scenario, ScenarioContext, ScenarioDeclaration, ScenarioFeatures};
use anyhow::{Context, Result, ensure};
use novarocks_connector_api::connector::ConnectorRequestContext;
use novarocks_connector_types::OperationIdentity;
use novarocks_hive_metastore::{Client, ErrorKind, Event, Method, Observation, Table};
use novarocks_resource_api::stop::StopSource;
use rustls::{ServerConfig, crypto::ring, pki_types::PrivatePkcs8KeyDer};
use serde_json::{Value, json};
use std::{
    fs, io,
    net::SocketAddr,
    sync::{Arc, Mutex},
    time::Instant,
};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt},
    net::{TcpListener, TcpSocket, TcpStream},
};
use tokio_rustls::TlsAcceptor;

#[derive(Default)]
pub(super) struct HiveHmsFailover {
    services: Mutex<Vec<Service>>,
}

impl Scenario for HiveHmsFailover {
    fn name(&self) -> &'static str {
        "connector/hive-hms-failover"
    }
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures::primary("hive.hms-interop")
    }
    fn is_explicit_stage(&self) -> bool {
        true
    }
    fn declaration(&self) -> ScenarioDeclaration {
        hive_hms::declaration(file!())
    }
    fn bind_run_inputs(
        &self,
        inspect: &mut dyn FnMut(&str) -> Result<(String, String)>,
    ) -> Result<Value> {
        let (services, binding) = hive_hms::bind_matrix(inspect)?;
        *self.services.lock().unwrap() = services;
        Ok(binding)
    }
    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        require_three_backends(context)?;
        let services = std::mem::take(&mut *self.services.lock().unwrap());
        ensure!(!services.is_empty(), "missing HMS input binding");
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?;
        let deadline = context.deadline();
        let mut failures = Vec::new();
        for service in services {
            let mut reports = Vec::new();
            let result = runtime.block_on(async {
                tokio::time::timeout_at(deadline.into(), exercise(&service, deadline, &mut reports))
                    .await?
            });
            if let Err(error) = result {
                failures.push(format!("HMS {}: {error:#}", service.version));
                reports.push(json!({"error":error.to_string()}));
            }
            let report = json!({"version":service.version,"image":service.image_id,"container":service.container,
                "run_id":service.prepared.run_id,"cases":reports});
            fs::write(
                context
                    .scenario_root()
                    .join(format!("failover-{}.json", service.version)),
                serde_json::to_vec_pretty(&report)?,
            )?;
        }
        ensure!(failures.is_empty(), "{}", failures.join(", "));
        Ok(())
    }
}

struct Pair {
    a: TcpSocket,
    b: TcpSocket,
    first: String,
    second: String,
}

impl Pair {
    fn new() -> Result<Self> {
        let bind = || -> Result<(TcpSocket, String)> {
            let socket = TcpSocket::new_v4()?;
            socket.bind(([127, 0, 0, 1], 0).into())?;
            let uri = format!("thrift://{}", socket.local_addr()?);
            Ok((socket, uri))
        };
        let (a, first) = bind()?;
        let (b, second) = bind()?;
        Ok(Self {
            a,
            b,
            first,
            second,
        })
    }

    fn install(&self, user: bool, trust: Option<&str>, delay: bool) -> Result<(Client, Trace)> {
        let uris = format!("{},{}", self.first, self.second);
        let trace = Trace::default();
        let seen = trace.0.clone();
        let client = Client::from_properties(|key| match key {
            "hive.metastore.uri" => Some(uris.as_str()),
            "hive.metastore.username" => user.then_some("hive"),
            "hive.metastore.thrift.client.max-retries" => Some("0"),
            "hive.metastore.thrift.client.read-timeout" => delay.then_some("1s"),
            "hive.metastore.thrift.client.ssl.enabled" => trust.map(|_| "true"),
            "hive.metastore.thrift.client.ssl.trust-certificate" => trust,
            _ => None,
        })?
        .with_observer(move |event| seen.lock().unwrap().push(event));
        Ok((client, trace))
    }
}

#[derive(Default)]
struct Trace(Arc<Mutex<Vec<Observation>>>);

impl Trace {
    fn check(
        &self,
        reports: &mut Vec<Value>,
        case: &str,
        candidates: &[&str],
        sends: &[(&str, Method)],
        tls: bool,
    ) -> Result<()> {
        let events = std::mem::take(&mut *self.0.lock().unwrap());
        reports.push(json!({"case":case,"events":events.iter().map(|e|json!({
            "round":e.round,"address":e.endpoint.as_str(),"method":format!("{:?}",e.method),
            "event":format!("{:?}",e.event)
        })).collect::<Vec<_>>()}));
        let addresses = |event| {
            events
                .iter()
                .filter(move |e| e.event == event)
                .map(|e| e.endpoint.as_str())
                .collect::<Vec<_>>()
        };
        ensure!(
            events.iter().all(|e| e.round == 1),
            "{case}: unexpected retry"
        );
        ensure!(
            addresses(Event::Candidate) == candidates,
            "{case}: wrong address order"
        );
        let handshakes = if tls { candidates } else { &[] };
        ensure!(
            addresses(Event::HandshakeStarted) == handshakes
                && addresses(Event::HandshakeCompleted) == handshakes,
            "{case}: TLS mismatch"
        );
        let actual = events
            .iter()
            .filter(|e| e.event == Event::Sent)
            .map(|e| (e.endpoint.as_str(), e.method))
            .collect::<Vec<_>>();
        ensure!(actual == sends, "{case}: unexpected Thrift sends");
        Ok(())
    }
}

enum Action<'a> {
    Forward,
    DropInitialization,
    Cancel(&'a StopSource),
    DelayLookup,
}

async fn relay(
    listener: &TcpListener,
    upstream: SocketAddr,
    tls: Option<&TlsAcceptor>,
    action: Action<'_>,
) -> Result<()> {
    let (socket, _) = listener.accept().await?;
    if let Some(acceptor) = tls {
        interact(acceptor.accept(socket).await?, upstream, action).await
    } else {
        interact(socket, upstream, action).await
    }
}

async fn interact(
    mut downstream: impl AsyncRead + AsyncWrite + Unpin,
    upstream: SocketAddr,
    action: Action<'_>,
) -> Result<()> {
    let mut hms = TcpStream::connect(upstream).await?;
    if matches!(action, Action::Forward) {
        // The binary client closes TCP after the last reply without a TLS
        // close_notify. The reader verifies the actual returned table.
        match tokio::io::copy_bidirectional(&mut downstream, &mut hms).await {
            Ok(_) => return Ok(()),
            Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => return Ok(()),
            Err(e) => return Err(e.into()),
        }
    }

    // Verify the binary method independently on the wire and wait for
    // evidence that HMS received the complete request before fault injection.
    let method = if matches!(action, Action::DelayLookup) {
        "get_table_req"
    } else {
        "set_ugi"
    };
    let mut expected = vec![0x80, 1, 0, 1];
    expected.extend(i32::try_from(method.len())?.to_be_bytes());
    expected.extend(method.as_bytes());
    let mut header = vec![0; expected.len()];
    downstream.read_exact(&mut header).await?;
    ensure!(header == expected, "unexpected binary request");
    hms.write_all(&header).await?;
    let (mut read, mut write) = hms.split();
    tokio::select! {
        byte = read.read_u8() => { byte.context("no HMS reply")?; },
        copied = tokio::io::copy(&mut downstream, &mut write) => {
            anyhow::bail!("client closed before HMS replied: {copied:?}");
        }
    }
    match action {
        Action::Forward => unreachable!(),
        Action::Cancel(stop) => {
            stop.request_stop();
        }
        Action::DropInitialization => return Ok(()),
        Action::DelayLookup => {}
    }
    ensure!(
        downstream.read(&mut [0]).await? == 0,
        "unexpected additional request"
    );
    Ok(())
}

fn server() -> Result<(TlsAcceptor, String)> {
    let identity = rcgen::generate_simple_self_signed(vec!["127.0.0.1".to_owned()])?;
    let config = ServerConfig::builder_with_provider(Arc::new(ring::default_provider()))
        .with_safe_default_protocol_versions()?
        .with_no_client_auth()
        .with_single_cert(
            vec![identity.cert.der().clone()],
            PrivatePkcs8KeyDer::from(identity.key_pair.serialize_der()).into(),
        )?;
    Ok((TlsAcceptor::from(Arc::new(config)), identity.cert.pem()))
}

fn check_table(result: Option<Table>, location: &str) -> Result<()> {
    let storage = result
        .context("missing flat_orders")?
        .storage
        .context("missing storage")?;
    ensure!(
        storage.location.as_deref() == Some(location),
        "incorrect Hive table location"
    );
    Ok(())
}

async fn exercise(service: &Service, deadline: Instant, reports: &mut Vec<Value>) -> Result<()> {
    let input = &service.prepared;
    let db = &input.schema;
    let upstream: SocketAddr = input
        .endpoints
        .hms_host
        .strip_prefix("thrift://")
        .context("expected HMS URI")?
        .parse()?;
    let location = &input.catalogs["hive"].flat_orders.location;
    let stop = StopSource::new();
    let ctx =
        ConnectorRequestContext::try_new(deadline, stop.view(), OperationIdentity::Background)?;
    let lookup = Method::GetTableRequest;
    let init = Method::SetUgi;

    // A bound, non-listening socket prevents another process from claiming
    // the refused address before we restore it.
    let pair = Pair::new()?;
    let (client, trace) = pair.install(false, None, false)?;
    let Pair {
        a,
        b,
        first,
        second,
    } = pair;
    let b = b.listen(1)?;
    let (result, proxy) = tokio::join!(
        client.table(&ctx, db, "flat_orders"),
        relay(&b, upstream, None, Action::Forward)
    );
    proxy?;
    trace.check(
        reports,
        "first refused",
        &[&first, &second],
        &[(&second, lookup)],
        false,
    )?;
    check_table(result?, location)?;
    drop(b);

    let a = a.listen(1)?;
    let (result, proxy) = tokio::join!(
        client.table(&ctx, db, "absent"),
        relay(&a, upstream, None, Action::Forward)
    );
    proxy?;
    trace.check(
        reports,
        "restored first",
        &[&second, &first],
        &[(&first, lookup)],
        false,
    )?;
    ensure!(result?.is_none(), "expected missing table");
    drop(a);
    let error = client.table(&ctx, db, "flat_orders").await.unwrap_err();
    ensure!(
        error.kind == ErrorKind::Connect,
        "unavailable service reported as {error}"
    );
    let events = std::mem::take(&mut *trace.0.lock().unwrap());
    let mut attempted = events
        .iter()
        .map(|e| e.endpoint.as_str())
        .collect::<Vec<_>>();
    attempted.sort_unstable();
    let mut endpoints = [first.as_str(), second.as_str()];
    endpoints.sort_unstable();
    ensure!(
        attempted == endpoints
            && events
                .iter()
                .all(|e| e.event == Event::Candidate && e.round == 1),
        "expected two refused connections"
    );
    reports.push(json!({"case":"all refused","attempted":attempted}));

    let (tls, cert) = server()?;
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("hms.pem");
    fs::write(&path, cert)?;
    let trust = path.to_str().context("non-UTF8 trust path")?;
    let pair = Pair::new()?;
    let (client, trace) = pair.install(true, Some(trust), false)?;
    let (both, both_trace) = pair.install(true, Some(trust), false)?;
    let (fresh, fresh_trace) = pair.install(true, Some(trust), false)?;
    let Pair {
        a,
        b,
        first,
        second,
    } = pair;
    let (a, b) = (a.listen(1)?, b.listen(1)?);
    let (result, x, y) = tokio::join!(
        client.table(&ctx, db, "flat_orders"),
        relay(&a, upstream, Some(&tls), Action::DropInitialization),
        relay(&b, upstream, Some(&tls), Action::Forward)
    );
    x?;
    y?;
    trace.check(
        reports,
        "first initialization failed",
        &[&first, &second],
        &[(&first, init), (&second, init), (&second, lookup)],
        true,
    )?;
    check_table(result?, location)?;

    let (left, right, x, y) = tokio::join!(
        client.table(&ctx, db, "flat_orders"),
        fresh.table(&ctx, db, "flat_orders"),
        relay(&a, upstream, Some(&tls), Action::Forward),
        relay(&b, upstream, Some(&tls), Action::Forward)
    );
    x?;
    y?;
    trace.check(
        reports,
        "retained installation",
        &[&second],
        &[(&second, init), (&second, lookup)],
        true,
    )?;
    fresh_trace.check(
        reports,
        "independent installation",
        &[&first],
        &[(&first, init), (&first, lookup)],
        true,
    )?;
    check_table(left?, location)?;
    check_table(right?, location)?;

    let (result, x, y) = tokio::join!(
        both.table(&ctx, db, "flat_orders"),
        relay(&a, upstream, Some(&tls), Action::DropInitialization),
        relay(&b, upstream, Some(&tls), Action::DropInitialization)
    );
    x?;
    y?;
    both_trace.check(
        reports,
        "both initializations failed",
        &[&first, &second],
        &[(&first, init), (&second, init)],
        true,
    )?;
    ensure!(
        result.unwrap_err().kind == ErrorKind::Connect,
        "expected failed initialization"
    );

    let pair = Pair::new()?;
    let (slow, slow_trace) = pair.install(false, None, true)?;
    let (cancelled, cancel_trace) = pair.install(true, None, false)?;
    let a = pair.a.listen(1)?;
    let (result, proxy) = tokio::join!(
        slow.table(&ctx, db, "flat_orders"),
        relay(&a, upstream, None, Action::DelayLookup)
    );
    proxy?;
    slow_trace.check(
        reports,
        "response held",
        &[&pair.first],
        &[(&pair.first, lookup)],
        false,
    )?;
    ensure!(
        result.unwrap_err().kind == ErrorKind::Timeout,
        "expected reply timeout"
    );
    let (result, proxy) = tokio::join!(
        cancelled.table(&ctx, db, "flat_orders"),
        relay(&a, upstream, None, Action::Cancel(&stop))
    );
    proxy?;
    cancel_trace.check(
        reports,
        "cancelled during initialization",
        &[&pair.first],
        &[(&pair.first, init)],
        false,
    )?;
    ensure!(
        result.unwrap_err().kind == ErrorKind::Cancelled,
        "expected cancellation"
    );
    Ok(())
}
