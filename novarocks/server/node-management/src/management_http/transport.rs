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

//! Both role listeners use one HTTP/1 transport. TLS and the HTTP service
//! share a socket idle timer, while individual responses own their deadlines.

use std::{
    io,
    net::SocketAddr,
    pin::Pin,
    sync::{
        Arc, OnceLock,
        atomic::{AtomicBool, Ordering},
    },
    task::{Context, Poll},
    time::{Duration, Instant},
};

use axum::{Router, body::Body, response::Response};
use hyper::{server::conn::http1, service::service_fn};
use hyper_util::rt::{TokioIo, TokioTimer};
use novarocks_http_access::ConnectionFacts;
use novarocks_http_security::transport::{
    AcceptedSocket, HttpStream, ListenerOptions, ResponsePolicy, ResponseWrites,
};
use tokio::{
    io::{AsyncRead, AsyncWrite, ReadBuf},
    sync::{Notify, watch},
    task::JoinSet,
};
use tower::ServiceExt;

#[derive(Clone, Copy, Default)]
pub(super) struct Stop {
    pub(super) write_deadline: Option<Instant>,
    pub(super) closing: bool,
}

// Match the RPC listener's response to transient resource pressure. A
// descriptor shortage doesn't invalidate an already bound listener.
const ACCEPT_ERROR_BACKOFF: Duration = Duration::from_millis(100);

fn retryable(error: &io::Error) -> bool {
    matches!(
        error.kind(),
        io::ErrorKind::ConnectionAborted
            | io::ErrorKind::ConnectionReset
            | io::ErrorKind::Interrupted
            | io::ErrorKind::WouldBlock
            | io::ErrorKind::TimedOut
            | io::ErrorKind::OutOfMemory
    ) || matches!(
        error.raw_os_error(),
        Some(libc::EMFILE | libc::ENFILE | libc::ENOBUFS | libc::EPROTO)
    )
}

async fn accept_with_backoff(
    retry_at: &mut Option<tokio::time::Instant>,
    listener: &mut novarocks_transport_io::accept::TcpAcceptor,
) -> io::Result<(tokio::net::TcpStream, SocketAddr)> {
    loop {
        // The listener may reap a completed connection while this sleep is
        // pending. Keep its original deadline across select! cancellation.
        if let Some(at) = *retry_at {
            tokio::time::sleep_until(at).await;
        }
        *retry_at = None;
        match listener.accept("Primary HTTP").await {
            Err(error) if retryable(&error) => {
                tracing::warn!(%error, "Transient HTTP accept error; retrying");
                *retry_at = Some(tokio::time::Instant::now() + ACCEPT_ERROR_BACKOFF);
            }
            result => return result,
        }
    }
}

#[cfg_attr(
    not(test),
    expect(
        clippy::disallowed_methods,
        reason = "The listener joins every accepted connection."
    )
)]
pub(super) async fn serve(
    listener: impl Into<novarocks_transport_io::accept::TcpAcceptor>,
    router: Router,
    mut stop: watch::Receiver<Stop>,
    options: ListenerOptions,
) -> io::Result<()> {
    let mut listener = listener.into();
    let mut connections = JoinSet::new();
    let mut result = Ok(());
    let mut retry_at = None;
    while !stop.borrow().closing {
        tokio::select! {
            biased;
            changed = stop.changed() => {
                if changed.is_err() { break; }
            }
            joined = connections.join_next(), if !connections.is_empty() => {
                if let Some(Err(error)) = joined {
                    result = Err(io::Error::other(error));
                    break;
                }
            }
            accepted = accept_with_backoff(&mut retry_at, &mut listener) => match accepted {
                Ok((socket, peer)) => {
                    let socket = AcceptedSocket::new(socket);
                    let accepted_after_deadline = stop.borrow().write_deadline
                        .is_some_and(|deadline| deadline <= Instant::now());
                    let connection = serve_connection(
                        socket, peer, router.clone(), stop.clone(), accepted_after_deadline, options.clone(),
                    );
                    connections.spawn(async move {
                        let _exit = connection.await;
                        #[cfg(novarocks_dev_controls)]
                        if _exit == Exit::WriteDeadline {
                            println!(
                                "{} peer_port={} pid={}",
                                novarocks_observation_markers::MANAGEMENT_HTTP_WRITE_EXPIRED,
                                peer.port(),
                                std::process::id(),
                            );
                        }
                    });
                }
                Err(error) => {
                    result = Err(error);
                    break;
                }
            }
        }
    }
    drop(listener);
    if result.is_err() {
        connections.abort_all();
    }
    while let Some(joined) = connections.join_next().await {
        if let Err(error) = joined
            && result.is_ok()
        {
            result = Err(io::Error::other(error));
        }
    }
    result
}

#[derive(Debug, Eq, PartialEq)]
enum Exit {
    Finished,
    HandshakeFailed,
    Shutdown,
    Idle,
    WriteDeadline,
    ResponseTimeout,
    Interrupted,
}

async fn serve_connection(
    socket: AcceptedSocket,
    peer: SocketAddr,
    router: Router,
    mut stop: watch::Receiver<Stop>,
    accepted_after_deadline: bool,
    options: ListenerOptions,
) -> Exit {
    let facts = ConnectionFacts {
        peer,
        tls: options.tls.is_some(),
    };
    let idle = socket.idle(options.max_idle_time);
    tokio::pin!(idle);
    let handshake = socket.clone().handshake(options.tls);
    tokio::pin!(handshake);
    let stream = loop {
        let state = *stop.borrow_and_update();
        if state.closing {
            return Exit::Shutdown;
        }
        tokio::select! {
            biased;
            _ = &mut idle => return Exit::Idle,
            _ = write_deadline(state, accepted_after_deadline) => return Exit::WriteDeadline,
            changed = stop.changed() => if changed.is_err() { return Exit::Shutdown; },
            result = &mut handshake => match result {
                Ok(stream) => break stream,
                Err(_) => return Exit::HandshakeFailed,
            }
        }
    };

    let writes = Arc::new(ConnectionWrites::default());
    writes
        .immediate_only
        .store(accepted_after_deadline, Ordering::Relaxed);
    let response_writes = writes.clone();
    let monitor = socket.clone();
    let service = service_fn(move |mut request: hyper::Request<hyper::body::Incoming>| {
        let router = router.clone();
        let writes = response_writes.clone();
        let monitor = monitor.clone();
        request.extensions_mut().insert(facts);
        request.extensions_mut().insert(writes.clone());
        async move {
            tokio::select! {
                biased;
                _ = monitor.disconnected() => Err(io::Error::from(io::ErrorKind::ConnectionAborted)),
                result = router.oneshot(request.map(Body::new)) => {
                    let response = result.expect("HTTP router is infallible");
                    if response.extensions().get::<InterruptedResultPoll>().is_some() {
                        return Err(io::Error::from(io::ErrorKind::ConnectionAborted));
                    }
                    Ok(writes.wrap(response))
                }
            }
        }
    });
    let socket = ManagedSocket {
        stream,
        writes: writes.clone(),
    };
    let mut connection = std::pin::pin!(
        http1::Builder::new()
            .timer(TokioTimer::new())
            .header_read_timeout(Duration::from_secs(30))
            .serve_connection(TokioIo::new(socket), service)
    );
    let mut closing = false;
    let exit = loop {
        let state = *stop.borrow_and_update();
        if state.closing && !closing {
            closing = true;
            connection.as_mut().graceful_shutdown();
        }
        tokio::select! {
            biased;
            _ = write_deadline(state, accepted_after_deadline || closing) => {
                // A pending result poll has no response to truncate. Cancellation
                // starts at this very deadline. Stop keep-alive, allow only an
                // immediate write, and still interrupt it on final listener close.
                if state.closing || !writes.result_poll.load(Ordering::Relaxed) {
                    break Exit::WriteDeadline;
                }
                writes.immediate_only.store(true, Ordering::Relaxed);
                closing = true;
                connection.as_mut().graceful_shutdown();
            },
            _ = &mut idle => break Exit::Idle,
            _ = writes.expired() => break Exit::ResponseTimeout,
            result = &mut connection => break if result.is_ok() { Exit::Finished } else { Exit::Interrupted },
            changed = stop.changed() => if changed.is_err() { break Exit::Shutdown; }
        }
    };
    if exit != Exit::ResponseTimeout
        && let Some(observer) = writes.observer.get()
    {
        observer.interrupted();
    }
    exit
}

async fn write_deadline(state: Stop, accepted_after_deadline: bool) {
    if (state.closing || !accepted_after_deadline)
        && let Some(deadline) = state.write_deadline
    {
        tokio::time::sleep_until(deadline.into()).await;
    } else {
        std::future::pending().await
    }
}

#[derive(Clone, Copy)]
struct InterruptedResultPoll;

/// Terminate a result poll without sending a synthetic status or page.
/// The HTTP service consumes this marker before any bytes reach Hyper.
pub fn interrupt_result_poll() -> Response {
    let mut response = Response::new(Body::empty());
    response.extensions_mut().insert(InterruptedResultPoll);
    response
}

/// Mark the current HTTP/1 request while the coordinator waits for a result.
/// A subsequent request on the same connection never inherits this state.
pub fn mark_result_poll(request: &axum::extract::Request) {
    if let Some(writes) = request.extensions().get::<Arc<ConnectionWrites>>() {
        writes.result_poll.store(true, Ordering::Relaxed);
    }
}

/// Only the responses bearing a policy are wrapped. Multiple responses on
/// the connection share one observer; a management GET never starts a SQL timer.
#[derive(Default)]
struct ConnectionWrites {
    result_poll: AtomicBool,
    immediate_only: AtomicBool,
    observer: OnceLock<Box<dyn ResponseWrites>>,
    installed: Notify,
}

impl ConnectionWrites {
    fn wrap(&self, mut response: Response) -> Response {
        self.result_poll.store(false, Ordering::Relaxed);
        let Some(policy) = response.extensions_mut().remove::<ResponsePolicy>() else {
            return response;
        };
        let writes = self.observer.get_or_init(|| {
            let observer = (policy.0)();
            self.installed.notify_one();
            observer
        });
        writes.wrap(response)
    }

    async fn expired(&self) {
        loop {
            if let Some(writes) = self.observer.get() {
                return writes.expired().await;
            }
            self.installed.notified().await;
        }
    }
}

/// After the write deadline new connections may still complete immediate
/// reads. A full socket does not grant another interval to finish a response.
struct ManagedSocket {
    stream: Box<dyn HttpStream>,
    writes: Arc<ConnectionWrites>,
}

impl ManagedSocket {
    fn check_write<T>(&self, result: Poll<io::Result<T>>) -> Poll<io::Result<T>> {
        if result.is_pending() && self.writes.immediate_only.load(Ordering::Relaxed) {
            return Poll::Ready(Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "management HTTP write deadline elapsed",
            )));
        }
        result
    }
}

impl AsyncRead for ManagedSocket {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buffer: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_read(cx, buffer)
    }
}

impl AsyncWrite for ManagedSocket {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bytes: &[u8],
    ) -> Poll<io::Result<usize>> {
        let result = Pin::new(&mut self.stream).poll_write(cx, bytes);
        self.check_write(result)
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bytes: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        let result = Pin::new(&mut self.stream).poll_write_vectored(cx, bytes);
        self.check_write(result)
    }

    fn is_write_vectored(&self) -> bool {
        self.stream.is_write_vectored()
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let result = Pin::new(&mut self.stream).poll_flush(cx);
        if matches!(result, Poll::Ready(Ok(())))
            && let Some(writes) = self.writes.observer.get()
        {
            writes.flushed();
        }
        self.check_write(result)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_shutdown(cx)
    }
}

#[cfg(test)]
mod tests;
