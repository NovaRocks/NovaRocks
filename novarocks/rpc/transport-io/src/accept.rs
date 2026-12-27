// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

//! Retry only an accept that failed because the descriptor table was full.
//! Callers select this future alongside their own drain and shutdown events.
use std::{io, net::SocketAddr, time::Duration};
use tokio::{
    net::{TcpListener, TcpStream},
    time::{Instant, sleep_until},
};

/// Existing RPC listener retry interval.
pub const ACCEPT_ERROR_BACKOFF: Duration = Duration::from_millis(100);

/// The absolute deadline survives cancellation by another listener event.
pub struct TcpAcceptor {
    listener: TcpListener,
    retry_at: Option<Instant>,
    #[cfg(novarocks_dev_controls)]
    script: Option<testkit::Script>,
}

impl From<TcpListener> for TcpAcceptor {
    fn from(listener: TcpListener) -> Self {
        Self {
            listener,
            retry_at: None,
            #[cfg(novarocks_dev_controls)]
            script: None,
        }
    }
}

impl TcpAcceptor {
    pub async fn accept(&mut self, role: &'static str) -> io::Result<(TcpStream, SocketAddr)> {
        loop {
            if let Some(deadline) = self.retry_at {
                sleep_until(deadline).await;
            }
            let accepted = self.accept_once().await;
            match accepted {
                Err(ref error)
                    if matches!(error.raw_os_error(), Some(libc::EMFILE | libc::ENFILE)) =>
                {
                    if self.retry_at.is_none() {
                        tracing::warn!(role,%error,"File descriptors exhausted, pausing listener accepts");
                    }
                    self.retry_at = Some(Instant::now() + ACCEPT_ERROR_BACKOFF);
                }
                result => {
                    if self.retry_at.take().is_some() && result.is_ok() {
                        tracing::info!(
                            role,
                            "Listener accepted a connection after descriptor exhaustion"
                        );
                    }
                    return result;
                }
            }
        }
    }

    async fn accept_once(&mut self) -> io::Result<(TcpStream, SocketAddr)> {
        #[cfg(novarocks_dev_controls)]
        if let Some(script) = self.script.as_mut() {
            script.before_accept()?;
        }
        let accepted = self.listener.accept().await;
        // An HTTP/2 receiver answers a large body with small window updates.
        // Coalescing them waits for the sender's delayed acknowledgement each
        // time the window runs out. The connecting side disables it as well.
        if let Ok((stream, _)) = &accepted
            && let Err(error) = stream.set_nodelay(true)
        {
            tracing::warn!(%error, "Failed to disable write coalescing on an accepted connection");
        }
        #[cfg(novarocks_dev_controls)]
        if let Some(script) = self.script.as_mut() {
            script.first = false;
        }
        accepted
    }
}

#[cfg(novarocks_dev_controls)]
pub mod testkit {
    use super::*;
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };

    /// Keep the paused clock from advancing itself while kernel IO completes.
    pub async fn drive_io<F: Future>(future: F) -> F::Output {
        let started = std::time::Instant::now();
        let mut future = std::pin::pin!(future);
        std::future::poll_fn(|cx| {
            let poll = future.as_mut().poll(cx);
            if poll.is_pending() {
                assert!(
                    started.elapsed() < Duration::from_secs(10),
                    "listener IO watchdog elapsed"
                );
                cx.waker().wake_by_ref();
            }
            poll
        })
        .await
    }

    pub struct Script {
        pub(super) first: bool,
        remaining: usize,
        fault: Option<i32>,
        attempts: Arc<AtomicUsize>,
    }

    impl Script {
        pub(super) fn before_accept(&mut self) -> io::Result<()> {
            if self.first {
                return Ok(());
            }
            if self.remaining == 0 {
                return Ok(());
            }
            self.remaining -= 1;
            let index = self.attempts.fetch_add(1, Ordering::SeqCst);
            let error = self.fault.unwrap_or(if index.is_multiple_of(2) {
                libc::EMFILE
            } else {
                libc::ENFILE
            });
            Err(io::Error::from_raw_os_error(error))
        }
    }

    /// Pass a real first connection, inject failures, then use the same socket.
    pub fn exhausted(listener: TcpListener, failures: usize) -> (TcpAcceptor, Arc<AtomicUsize>) {
        scripted(listener, true, failures, None)
    }
    /// A persistent ordinary accept error, without a real first connection.
    pub fn broken(listener: TcpListener) -> TcpAcceptor {
        scripted(listener, false, usize::MAX, Some(libc::EINVAL)).0
    }
    fn scripted(
        listener: TcpListener,
        first: bool,
        remaining: usize,
        fault: Option<i32>,
    ) -> (TcpAcceptor, Arc<AtomicUsize>) {
        let attempts = Arc::new(AtomicUsize::new(0));
        let mut acceptor = TcpAcceptor::from(listener);
        acceptor.script = Some(Script {
            first,
            remaining,
            fault,
            attempts: attempts.clone(),
        });
        (acceptor, attempts)
    }
}
