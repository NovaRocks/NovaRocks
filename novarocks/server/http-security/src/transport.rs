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

//! Transport shared by the primary listeners. Only actual socket transfers
//! refresh idle time, including transfers below a TLS connection.

use crate::tls::HttpTls;
use axum::response::Response;
use futures::FutureExt;
use std::{
    future::poll_fn,
    io,
    pin::Pin,
    sync::{Arc, Mutex},
    task::{Context, Poll},
    time::Duration,
};
use tokio::{
    io::{AsyncRead, AsyncWrite, ReadBuf},
    net::TcpStream,
    time::Instant,
};
use tokio_rustls::TlsAcceptor;

/// Airlift 451's connector default.
pub const DEFAULT_MAX_IDLE_TIME: Duration = Duration::from_secs(200);

#[derive(Clone, Debug)]
pub struct ListenerOptions {
    pub tls: Option<HttpTls>,
    pub max_idle_time: Duration,
}

impl Default for ListenerOptions {
    fn default() -> Self {
        Self {
            tls: None,
            max_idle_time: DEFAULT_MAX_IDLE_TIME,
        }
    }
}

/// A protocol can attach its response custody policy without requiring the
/// shared transport or worker to depend on that protocol's application.
#[async_trait::async_trait]
pub trait ResponseWrites: Send + Sync {
    fn wrap(&self, response: Response) -> Response;
    fn flushed(&self);
    fn interrupted(&self);
    async fn expired(&self);
}

#[derive(Clone)]
pub struct ResponsePolicy(pub Arc<dyn Fn() -> Box<dyn ResponseWrites> + Send + Sync>);

pub trait HttpStream: AsyncRead + AsyncWrite + Unpin + Send {}
impl<T: AsyncRead + AsyncWrite + Unpin + Send> HttpStream for T {}

struct Socket {
    tcp: TcpStream,
    last_transfer: Instant,
}

#[derive(Clone)]
pub struct AcceptedSocket(Arc<Mutex<Socket>>);

impl AcceptedSocket {
    pub fn new(tcp: TcpStream) -> Self {
        Self(Arc::new(Mutex::new(Socket {
            tcp,
            last_transfer: Instant::now(),
        })))
    }

    pub async fn handshake(self, tls: Option<HttpTls>) -> io::Result<Box<dyn HttpStream>> {
        match tls {
            None => Ok(Box::new(self)),
            Some(tls) => {
                let stream = TlsAcceptor::from(tls.server_config()).accept(self).await?;
                Ok(Box::new(stream))
            }
        }
    }

    pub async fn idle(&self, timeout: Duration) {
        if timeout.is_zero() {
            return std::future::pending().await;
        }
        loop {
            let last = self.0.lock().expect("HTTP socket").last_transfer;
            let Some(deadline) = last.checked_add(timeout) else {
                // The configured interval is beyond the platform clock.
                return std::future::pending().await;
            };
            if deadline <= Instant::now() {
                return;
            }
            tokio::time::sleep_until(deadline).await;
        }
    }

    /// Hyper can stop reading a request body while its service waits for
    /// authentication. Observe EOF without taking any bytes from that body
    /// or changing the network idle timer. Like Hyper's default HTTP/1 server
    /// we do not support a peer half-closing mid-request.
    pub async fn disconnected(&self) {
        poll_fn(|cx| {
            let socket = self.0.lock().expect("HTTP socket");
            let mut byte = [0];
            match socket.tcp.poll_peek(cx, &mut ReadBuf::new(&mut byte)) {
                Poll::Ready(Ok(0) | Err(_)) => Poll::Ready(()),
                Poll::Pending => Poll::Pending,
                Poll::Ready(Ok(_)) => {
                    // Queued body bytes can hide EOF from MSG_PEEK. Recheck
                    // the kernel's close event before a woken request resumes;
                    // never drain input or spin on a readable socket.
                    let ready = socket
                        .tcp
                        .ready(tokio::io::Interest::READABLE)
                        .now_or_never();
                    if matches!(ready, Some(Ok(event)) if event.is_read_closed()) {
                        Poll::Ready(())
                    } else {
                        Poll::Pending
                    }
                }
            }
        })
        .await
    }

    fn write_with(
        &self,
        write: impl FnOnce(Pin<&mut TcpStream>) -> Poll<io::Result<usize>>,
    ) -> Poll<io::Result<usize>> {
        let mut socket = self.0.lock().expect("HTTP socket");
        let result = write(Pin::new(&mut socket.tcp));
        if matches!(result, Poll::Ready(Ok(n)) if n > 0) {
            socket.last_transfer = Instant::now();
        }
        result
    }
}

impl AsyncRead for AcceptedSocket {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let mut socket = self.0.lock().expect("HTTP socket");
        let before = buf.filled().len();
        let result = Pin::new(&mut socket.tcp).poll_read(cx, buf);
        if matches!(result, Poll::Ready(Ok(()))) && buf.filled().len() > before {
            socket.last_transfer = Instant::now();
        }
        result
    }
}

impl AsyncWrite for AcceptedSocket {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        self.write_with(|tcp| tcp.poll_write(cx, buf))
    }
    fn poll_write_vectored(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        self.write_with(|tcp| tcp.poll_write_vectored(cx, bufs))
    }
    fn is_write_vectored(&self) -> bool {
        self.0.lock().expect("HTTP socket").tcp.is_write_vectored()
    }
    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.0.lock().expect("HTTP socket").tcp).poll_flush(cx)
    }
    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.0.lock().expect("HTTP socket").tcp).poll_shutdown(cx)
    }
}
