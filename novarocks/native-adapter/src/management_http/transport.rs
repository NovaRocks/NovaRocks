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

use std::convert::Infallible;
use std::io;
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Instant;

use axum::{Router, body::Body};
use hyper::{server::conn::http1, service::service_fn};
use hyper_util::rt::TokioIo;
use tokio::{
    io::{AsyncRead, AsyncWrite, ReadBuf},
    net::TcpStream,
    sync::watch,
    task::JoinSet,
};
use tower::ServiceExt;

#[derive(Clone, Copy, Default)]
pub(super) struct Stop {
    pub(super) write_deadline: Option<Instant>,
    pub(super) closing: bool,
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
) -> io::Result<()> {
    let mut listener = listener.into();
    let mut connections = JoinSet::new();
    let mut result = Ok(());
    while !stop.borrow().closing {
        tokio::select! {
            biased;
            _ = stop.changed() => {}
            joined = connections.join_next(), if !connections.is_empty() => {
                if let Some(Err(error)) = joined {
                    result = Err(io::Error::other(error));
                    break;
                }
            }
            accepted = listener.accept("Management HTTP") => match accepted {
                Ok((socket, _peer)) => {
                    let accepted_after_deadline = stop.borrow().write_deadline
                        .is_some_and(|deadline| deadline <= Instant::now());
                    let connection = serve_connection(
                        socket, router.clone(), stop.clone(), accepted_after_deadline,
                    );
                    connections.spawn(async move {
                        let _deadline_expired = connection.await;
                        #[cfg(novarocks_dev_controls)]
                        if _deadline_expired {
                            println!(
                                "{} peer_port={} pid={}",
                                novarocks_observation_markers::MANAGEMENT_HTTP_WRITE_EXPIRED,
                                _peer.port(),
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

async fn serve_connection(
    socket: TcpStream,
    router: Router,
    mut stop: watch::Receiver<Stop>,
    accepted_after_deadline: bool,
) -> bool {
    let service = service_fn(move |request: hyper::Request<hyper::body::Incoming>| {
        let router = router.clone();
        async move {
            let response = router
                .oneshot(request.map(Body::new))
                .await
                .expect("management router is infallible");
            Ok::<_, Infallible>(response)
        }
    });
    let socket = ManagedSocket {
        socket,
        accepted_after_deadline,
    };
    let mut connection =
        std::pin::pin!(http1::Builder::new().serve_connection(TokioIo::new(socket), service));
    let mut closing = false;
    loop {
        let state = *stop.borrow_and_update();
        if state.closing && !closing {
            closing = true;
            connection.as_mut().graceful_shutdown();
        }
        let deadline = if closing || !accepted_after_deadline {
            state.write_deadline
        } else {
            None
        };
        tokio::select! {
            biased;
            _ = async {
                match deadline {
                    Some(deadline) => tokio::time::sleep_until(deadline.into()).await,
                    None => std::future::pending().await,
                }
            } => return true,
            _ = &mut connection => return false,
            changed = stop.changed() => {
                if changed.is_err() {
                    return false;
                }
            }
        }
    }
}

/// After the write deadline, new connections may still complete immediate
/// reads. A full socket does not grant another interval to finish a response.
struct ManagedSocket {
    socket: TcpStream,
    accepted_after_deadline: bool,
}

impl AsyncRead for ManagedSocket {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buffer: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.socket).poll_read(cx, buffer)
    }
}

impl AsyncWrite for ManagedSocket {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bytes: &[u8],
    ) -> Poll<io::Result<usize>> {
        let result = Pin::new(&mut self.socket).poll_write(cx, bytes);
        if self.accepted_after_deadline && result.is_pending() {
            return Poll::Ready(Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "management HTTP write deadline elapsed",
            )));
        }
        result
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.socket).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.socket).poll_shutdown(cx)
    }
}
