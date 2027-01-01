// SPDX-License-Identifier: Apache-2.0

//! Keep the generated synchronous client off the async executor. A request
//! owns its connection. Dropping that request interrupts even a blocked read.

// Design: ADR-0481 (docs/adr/ADR-0481-bind-read-only-hive-metastore-calls-to-the-selected-catalog.md)
use novarocks_connector_api::connector::{ConnectorOperationControl, ConnectorRequestContext};
use novarocks_resource_api::{SharedDependency, ThriftServiceOrigin};
use std::io::{self, BufReader, BufWriter, Read, Write};
use thrift::protocol::{TBinaryInputProtocol, TBinaryOutputProtocol};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio_util::sync::CancellationToken;

use crate::wire::generated::{MetastoreSyncClient, TMetastoreSyncClient};
use crate::{ErrorKind, MetastoreError, Method, Result};

struct Transport<S> {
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

impl<S: AsyncRead + Unpin> Read for Transport<S> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        wait(&self.stop, self.stream.read(buf))
    }
}

impl<S: AsyncWrite + Unpin> Write for Transport<S> {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        wait(&self.stop, self.stream.write(buf))
    }
    fn flush(&mut self) -> io::Result<()> {
        wait(&self.stop, self.stream.flush())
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
async fn controlled<T>(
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

#[expect(
    clippy::disallowed_methods,
    reason = "The request joins its blocking Thrift call. On drop it interrupts transport I/O and the job keeps the original I/O permit until exit."
)]
pub(crate) async fn send<T: Send + 'static>(
    ctx: &ConnectorRequestContext,
    endpoint: &ThriftServiceOrigin,
    address: &str,
    user: Option<String>,
    method: Method,
    call: impl FnOnce(&mut dyn TMetastoreSyncClient) -> thrift::Result<T> + Send + 'static,
) -> Result<T> {
    controlled(ctx, endpoint, method, async {
        let permit = ctx
            .admit_selected_io(SharedDependency::Thrift(endpoint.clone()))
            .await
            .map_err(|e| MetastoreError::control(endpoint, method, e))?;
        let socket = TcpStream::connect(address)
            .await
            .map_err(|e| MetastoreError::new(endpoint, method, ErrorKind::Connect, e))?;
        let control = ctx.original_operation_control();
        let selected = endpoint.clone();
        let stop = CancellationToken::new();
        let _interrupt = stop.clone().drop_guard();
        tokio::task::spawn_blocking(move || {
            let _permit = permit;
            let (read, write) = socket.into_split();
            let input = BufReader::new(Transport {
                stream: read,
                stop: stop.clone(),
            });
            let output = BufWriter::new(Transport {
                stream: write,
                stop,
            });
            let mut client = MetastoreSyncClient::new(
                TBinaryInputProtocol::new(input, true),
                TBinaryOutputProtocol::new(output, true),
            );
            let check = |method| {
                control
                    .check_active()
                    .map_err(|e| MetastoreError::control(&selected, method, e))
            };
            if let Some(name) = user {
                check(Method::SetUgi)?;
                client
                    .set_ugi(name, vec![])
                    .map_err(|e| MetastoreError::rpc(&selected, Method::SetUgi, e))?;
            }
            check(method)?;
            call(&mut client).map_err(|e| MetastoreError::rpc(&selected, method, e))
        })
        .await
        .map_err(|e| MetastoreError::new(endpoint, method, ErrorKind::Worker, e))?
    })
    .await
}
