// SPDX-License-Identifier: Apache-2.0

//! Keep the generated synchronous client off the async executor. A request
//! owns its connection. Dropping that request interrupts even a blocked read.

// Design: ADR-0481 (docs/adr/ADR-0481-bind-read-only-hive-metastore-calls-to-the-selected-catalog.md)
// Design: ADR-0482 (docs/adr/ADR-0482-separate-hive-metastore-connection-failover-from-read-retries.md)
use novarocks_connector_api::connector::{ConnectorOperationControl, ConnectorRequestContext};
use novarocks_resource_api::{SharedDependency, ThriftServiceOrigin};
use std::io::{self, BufReader, BufWriter, Read, Write};
use thrift::protocol::{TBinaryInputProtocol, TBinaryOutputProtocol};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio_util::sync::CancellationToken;

use crate::wire::generated::{MetastoreSyncClient, TMetastoreSyncClient};
use crate::{ErrorKind, MetastoreError, Method, Result};

use crate::endpoints::{Endpoint, candidates};
use crate::settings::Settings;
use std::{sync::Arc, time::Duration};
use tokio_rustls::TlsConnector;

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum Event {
    Candidate,
    HandshakeStarted,
    HandshakeCompleted,
    /// The first nonempty write succeeded on this transport. This alone
    /// does not imply that the remote service received the entire message.
    Sent,
}

#[derive(Debug, Clone)]
pub struct Observation {
    pub endpoint: ThriftServiceOrigin,
    pub round: u32,
    pub method: Method,
    pub event: Event,
}

pub(crate) type Observer = Arc<dyn Fn(Observation) + Send + Sync>;

#[derive(Clone)]
struct Attempt {
    target: Arc<Endpoint>,
    round: u32,
    method: Method,
    observe: Option<Observer>,
}

impl Attempt {
    fn record(&self, method: Method, event: Event) {
        if let Some(callback) = &self.observe {
            callback(Observation {
                endpoint: self.target.origin.clone(),
                round: self.round,
                method,
                event,
            });
        }
    }
}

struct Input<S> {
    stream: S,
    timeout: Option<Duration>,
    stop: CancellationToken,
}

struct Output<S> {
    attempt: Attempt,
    pending: Option<Method>,
    stream: S,
    stop: CancellationToken,
}

fn wait<T>(stop: &CancellationToken, io: impl Future<Output = io::Result<T>>) -> io::Result<T> {
    tokio::runtime::Handle::current().block_on(async {
        tokio::select! {
            biased;
            _ = stop.cancelled() => Err(io::ErrorKind::ConnectionAborted.into()),
            result = io => result,
        }
    })
}

impl<S: AsyncRead + Unpin> Read for Input<S> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        wait(&self.stop, timed(self.timeout, self.stream.read(buf)))
    }
}

impl<S: AsyncWrite + Unpin> Write for Output<S> {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        let n = wait(&self.stop, self.stream.write(buf))?;
        if n > 0
            && let Some(method) = self.pending.take()
        {
            self.attempt.record(method, Event::Sent);
        }
        Ok(n)
    }
    fn flush(&mut self) -> io::Result<()> {
        // Generated binary RPCs flush once at each message boundary.
        wait(&self.stop, self.stream.flush())?;
        self.pending = Some(self.attempt.method);
        Ok(())
    }
}

fn stopped(
    ctx: &ConnectorRequestContext,
    endpoint: &ThriftServiceOrigin,
    method: Method,
) -> MetastoreError {
    if ctx.is_cancelled() {
        MetastoreError::new(
            endpoint,
            method,
            ErrorKind::Cancelled,
            "HMS request cancelled",
        )
    } else {
        MetastoreError::new(
            endpoint,
            method,
            ErrorKind::Deadline,
            "HMS request deadline elapsed",
        )
    }
}

/// Re-arm the timer when the original statement shortens its deadline. A
/// completed operation wins over an interruption observed in the same poll.
pub(crate) async fn controlled<T>(
    ctx: &ConnectorRequestContext,
    endpoint: &ThriftServiceOrigin,
    method: Method,
    work: impl Future<Output = Result<T>>,
) -> Result<T> {
    let control = ctx.original_operation_control();
    let mut work = std::pin::pin!(work);
    let mut stop = ctx.stop().stopped();
    if control.check_active().is_err() {
        return Err(stopped(ctx, endpoint, method));
    }
    loop {
        let deadline = control.deadline();
        tokio::select! {
            biased;
            result = &mut work => return result,
            _ = &mut stop => return Err(stopped(ctx,endpoint,method)),
            _ = tokio::time::sleep_until(deadline.into()) => return Err(stopped(ctx,endpoint,method)),
            _ = control.deadline_shortened_since(deadline) => {}
        }
    }
}

async fn timed<T>(
    duration: Option<Duration>,
    io: impl Future<Output = io::Result<T>>,
) -> io::Result<T> {
    match duration {
        Some(limit) => tokio::time::timeout(limit, io)
            .await
            .map_err(|_| io::ErrorKind::TimedOut)?,
        None => io.await,
    }
}

trait Socket: AsyncRead + AsyncWrite + Unpin + Send {}
impl<T: AsyncRead + AsyncWrite + Unpin + Send> Socket for T {}

async fn connect(settings: &Settings, attempt: &Attempt) -> io::Result<Box<dyn Socket>> {
    let socket = timed(
        settings.connect,
        TcpStream::connect(&attempt.target.address),
    )
    .await?;
    let Some(config) = &settings.tls else {
        return Ok(Box::new(socket));
    };
    let name = rustls::pki_types::ServerName::try_from(attempt.target.host.clone())
        .map_err(|_| io::ErrorKind::InvalidInput)?;
    attempt.record(attempt.method, Event::HandshakeStarted);
    let connector = TlsConnector::from(config.clone());
    let secure = timed(settings.read, connector.connect(name, socket)).await?;
    attempt.record(attempt.method, Event::HandshakeCompleted);
    Ok(Box::new(secure))
}

/// A setup failure is the only result which can advance to another candidate.
/// Every other result, including rejection by the original owner, ends the round.
pub(crate) async fn round<T: Send + 'static>(
    ctx: &ConnectorRequestContext,
    settings: &Settings,
    method: Method,
    round: u32,
    observe: Option<&Observer>,
    call: &(impl FnOnce(&mut dyn TMetastoreSyncClient) -> thrift::Result<T> + Clone + Send + 'static),
) -> Result<(ThriftServiceOrigin, T)> {
    let mut last = None;
    for target in candidates(&settings.endpoints) {
        let endpoint = &target.origin;
        let attempt = Attempt {
            target: target.clone(),
            round,
            method,
            observe: observe.cloned(),
        };
        let work = on_endpoint(ctx, settings, attempt, call);
        let result = controlled(ctx, endpoint, method, work).await;
        match result {
            Ok(value) => {
                target.success();
                return Ok((endpoint.clone(), value));
            }
            Err(error)
                if matches!(
                    error.kind,
                    ErrorKind::Cancelled
                        | ErrorKind::Deadline
                        | ErrorKind::Admission
                        | ErrorKind::PermissionDenied
                        | ErrorKind::Worker
                ) =>
            {
                return Err(error);
            }
            Err(error) => {
                target.failure();
                if error.method == Method::SetUgi {
                    // 484 observes both the failed RPC and factory failure.
                    target.failure();
                } else if error.kind != ErrorKind::Connect {
                    return Err(error);
                }
                last = Some(MetastoreError::new(
                    endpoint,
                    method,
                    ErrorKind::Connect,
                    error,
                ));
            }
        }
    }
    Err(last.expect("an installation contains at least one metastore URI"))
}

#[expect(
    clippy::disallowed_methods,
    reason = "The blocking job retains the I/O permit until exit. Dropping the request interrupts the socket."
)]
async fn on_endpoint<T: Send + 'static>(
    ctx: &ConnectorRequestContext,
    settings: &Settings,
    attempt: Attempt,
    call: &(impl FnOnce(&mut dyn TMetastoreSyncClient) -> thrift::Result<T> + Clone + Send + 'static),
) -> Result<T> {
    let method = attempt.method;
    let endpoint = &attempt.target.origin.clone();
    attempt.record(method, Event::Candidate);
    let permit = ctx
        .admit_selected_io(SharedDependency::Thrift(endpoint.clone()))
        .await
        .map_err(|e| MetastoreError::control(endpoint, method, e))?;
    let control = ctx.original_operation_control();
    control
        .check_active()
        .map_err(|e| MetastoreError::control(endpoint, method, e))?;
    let socket = connect(settings, &attempt)
        .await
        .map_err(|e| MetastoreError::new(endpoint, method, ErrorKind::Connect, e))?;

    let stop = CancellationToken::new();
    let _interrupt = stop.clone().drop_guard();
    let user = settings.user.clone();
    let timeout = settings.read;
    let invoke = call.clone();
    let work = tokio::task::spawn_blocking(move || {
        let _permit = permit;
        let (read, write) = tokio::io::split(socket);
        let input = BufReader::new(Input {
            stream: read,
            stop: stop.clone(),
            timeout,
        });
        let pending = Some(if user.is_some() {
            Method::SetUgi
        } else {
            method
        });
        let output = BufWriter::new(Output {
            stream: write,
            stop: stop.clone(),
            attempt: attempt.clone(),
            pending,
        });
        let mut client = MetastoreSyncClient::new(
            TBinaryInputProtocol::new(input, true),
            TBinaryOutputProtocol::new(output, true),
        );
        let selected = &attempt.target.origin;
        let check = |method| {
            control
                .check_active()
                .map_err(|e| MetastoreError::control(selected, method, e))
        };
        if let Some(name) = user {
            check(Method::SetUgi)?;
            client
                .set_ugi(name, vec![])
                .map_err(|e| MetastoreError::rpc(selected, Method::SetUgi, e))?;
            attempt.target.success();
        }
        check(method)?;
        invoke(&mut client).map_err(|e| MetastoreError::rpc(selected, method, e))
    });
    work.await
        .map_err(|e| MetastoreError::new(endpoint, method, ErrorKind::Worker, e))?
}

// Use the private timeout adapter to model a dial that never becomes ready.
// A real unroutable address may fail immediately depending on the host.
#[cfg(test)]
mod tests {
    use super::*;
    use tokio::time::Instant;

    #[tokio::test(start_paused = true)]
    async fn default_connection_and_read_timeouts_apply_separately() {
        let settings =
            Settings::parse(|k| (k == "hive.metastore.uri").then_some("thrift://hms:9083"))
                .unwrap();
        for limit in [settings.connect, settings.read] {
            let start = Instant::now();
            let error = timed::<()>(limit, std::future::pending())
                .await
                .unwrap_err();
            assert_eq!(error.kind(), io::ErrorKind::TimedOut);
            assert_eq!(start.elapsed(), Duration::from_secs(10));
        }
        let slow = async {
            tokio::time::sleep(Duration::from_secs(11)).await;
            Ok(())
        };
        timed(None, slow).await.unwrap();
    }
}
