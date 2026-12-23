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

use anyhow::{Context, Result, bail};
use std::collections::BTreeMap;
use std::io::{ErrorKind, Read, Write};
use std::net::{Shutdown, SocketAddr, TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};
use std::time::Duration;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProxyMode {
    Forward,
    Paused,
    Drop,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProxyDirection {
    ClientToUpstream,
    UpstreamToClient,
}

struct ProxyState {
    stopped: AtomicBool,
    upstream: Mutex<BTreeMap<SocketAddr, Arc<Traffic>>>,
    next_connection: AtomicU64,
    rejected_connections: AtomicU64,
    modes: Mutex<[ProxyMode; 2]>,
    connection_generation: AtomicU64,
    active_connections: AtomicU64,
    budget: Arc<ProxyBufferBudget>,
}

struct ProxyBufferBudget {
    retained_bytes: AtomicU64,
    peak_retained_bytes: AtomicU64,
    max_retained_bytes: u64,
}

/// A non-owning control handle; dropping it never stops the cluster's proxy.
#[derive(Clone)]
pub struct RpcFaultProxyControl {
    address: SocketAddr,
    state: Arc<ProxyState>,
    paired_state: Option<Arc<ProxyState>>,
}

/// Live upstream socket as seen by the authenticated server. The proxy
/// counts successful writes only and never inspects protocol bytes.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ProxyConnection {
    pub incarnation: u64,
    pub peer: SocketAddr,
    pub to_upstream: u64,
    pub to_client: u64,
}

struct Traffic {
    incarnation: u64,
    written: [AtomicU64; 2],
}

struct UpstreamGuard {
    state: Arc<ProxyState>,
    peer: SocketAddr,
    traffic: Arc<Traffic>,
}

impl UpstreamGuard {
    fn install(state: &Arc<ProxyState>, stream: &TcpStream) -> Result<Self> {
        let peer = stream.local_addr()?;
        let traffic = Arc::new(Traffic {
            incarnation: state.next_connection.fetch_add(1, Ordering::Relaxed),
            written: Default::default(),
        });
        let mut active = state.upstream.lock().expect("upstream socket registry");
        anyhow::ensure!(
            !active.contains_key(&peer),
            "duplicate live upstream socket {peer}"
        );
        active.insert(peer, traffic.clone());
        Ok(Self {
            state: state.clone(),
            peer,
            traffic,
        })
    }
}
impl Drop for UpstreamGuard {
    fn drop(&mut self) {
        self.state
            .upstream
            .lock()
            .expect("upstream socket registry")
            .remove(&self.peer);
    }
}

impl RpcFaultProxyControl {
    /// Snapshot the selected listener under the same fence as mode changes.
    /// A paused TCP socket stays observable even when its upstream has failed.
    pub fn connection(&self, peer: SocketAddr) -> Option<ProxyConnection> {
        let _modes = self.state.modes.lock().expect("proxy mode lock");
        let active = self
            .state
            .upstream
            .lock()
            .expect("upstream socket registry");
        let traffic = active.get(&peer)?;
        Some(ProxyConnection {
            incarnation: traffic.incarnation,
            peer,
            to_upstream: traffic.written[0].load(Ordering::Relaxed),
            to_client: traffic.written[1].load(Ordering::Relaxed),
        })
    }

    pub fn address(&self) -> SocketAddr {
        self.address
    }

    pub(crate) fn paired_with(mut self, other: Self) -> Self {
        assert!(Arc::ptr_eq(&self.state.budget, &other.state.budget));
        self.paired_state = Some(other.state);
        self
    }

    /// New connections rejected by Drop on this listener, excluding
    /// connections that had already started forwarding before the fault.
    pub fn rejected_connections(&self) -> u64 {
        self.state.rejected_connections.load(Ordering::Relaxed)
    }

    /// Pause/resume is serialized with nonblocking socket I/O. Drop rejects
    /// the selected direction by closing its connection, including new ones.
    pub fn set_mode(&self, direction: ProxyDirection, mode: ProxyMode) {
        let index = match direction {
            ProxyDirection::ClientToUpstream => 0,
            ProxyDirection::UpstreamToClient => 1,
        };
        self.state.modes.lock().expect("proxy mode lock")[index] = mode;
        if let Some(state) = &self.paired_state {
            state.modes.lock().expect("proxy mode lock")[index] = mode;
        }
    }

    /// Invalidate existing connections while preserving the listening port
    /// and fault modes. A restarted BE must never reuse the old TCP streams.
    pub fn disconnect_all(&self) {
        self.state
            .connection_generation
            .fetch_add(1, Ordering::AcqRel);
        if let Some(state) = &self.paired_state {
            state.connection_generation.fetch_add(1, Ordering::AcqRel);
        }
    }

    /// Shared per-BE forwarding capacity across both listeners, excluding kernel buffers.
    pub fn retained_bytes(&self) -> u64 {
        self.state.budget.retained_bytes.load(Ordering::Acquire)
    }

    pub fn peak_retained_bytes(&self) -> u64 {
        self.state
            .budget
            .peak_retained_bytes
            .load(Ordering::Acquire)
    }

    pub fn active_connections(&self) -> u64 {
        self.state.active_connections.load(Ordering::Acquire)
            + self
                .paired_state
                .as_ref()
                .map_or(0, |state| state.active_connections.load(Ordering::Acquire))
    }

    pub fn is_stopped(&self) -> bool {
        self.state.stopped.load(Ordering::Acquire)
            && self
                .paired_state
                .as_ref()
                .is_none_or(|state| state.stopped.load(Ordering::Acquire))
    }
}

/// A bounded TCP proxy for deterministic RPC transport partitions.
///
/// `Paused` stops reading from the selected direction so TCP backpressure, not
/// an unbounded userspace buffer, retains data. Already buffered bytes remain
/// charged until forwarded or the connection is closed. One bounded worker
/// owns both directions so an error cannot detach the opposite direction.
pub struct RpcFaultProxy {
    address: SocketAddr,
    state: Arc<ProxyState>,
    accept_thread: Option<JoinHandle<bool>>,
    shutdown_joined: bool,
}

impl RpcFaultProxy {
    pub fn start(upstream: SocketAddr, max_retained_bytes: u64) -> Result<Self> {
        if max_retained_bytes == 0 {
            bail!("fault proxy retained-byte limit must be positive");
        }
        Self::start_with_budget(
            upstream,
            Arc::new(ProxyBufferBudget {
                retained_bytes: AtomicU64::new(0),
                peak_retained_bytes: AtomicU64::new(0),
                max_retained_bytes,
            }),
        )
    }

    /// Two listeners with independent fault modes and one original per-BE buffer budget.
    pub(crate) fn start_pair(
        data: SocketAddr,
        control: SocketAddr,
        max_retained_bytes: u64,
    ) -> Result<(Self, Self)> {
        if max_retained_bytes == 0 {
            bail!("fault proxy retained-byte limit must be positive");
        }
        let budget = Arc::new(ProxyBufferBudget {
            retained_bytes: AtomicU64::new(0),
            peak_retained_bytes: AtomicU64::new(0),
            max_retained_bytes,
        });
        let data = Self::start_with_budget(data, Arc::clone(&budget))?;
        let control = Self::start_with_budget(control, budget)?;
        Ok((data, control))
    }

    fn start_with_budget(upstream: SocketAddr, budget: Arc<ProxyBufferBudget>) -> Result<Self> {
        let listener = TcpListener::bind("127.0.0.1:0").context("bind fault proxy")?;
        listener
            .set_nonblocking(true)
            .context("set fault proxy listener nonblocking")?;
        let address = listener.local_addr().context("read proxy address")?;
        let state = Arc::new(ProxyState {
            stopped: AtomicBool::new(false),
            upstream: Mutex::new(BTreeMap::new()),
            next_connection: AtomicU64::new(1),
            rejected_connections: AtomicU64::new(0),
            modes: Mutex::new([ProxyMode::Forward; 2]),
            connection_generation: AtomicU64::new(0),
            active_connections: AtomicU64::new(0),
            budget,
        });
        let thread_state = Arc::clone(&state);
        let accept_thread = thread::Builder::new()
            .name("rpc-fault-proxy".to_string())
            .spawn(move || accept_loop(listener, upstream, thread_state))
            .context("spawn fault proxy")?;
        Ok(Self {
            address,
            state,
            accept_thread: Some(accept_thread),
            shutdown_joined: false,
        })
    }

    pub fn address(&self) -> SocketAddr {
        self.address
    }

    pub fn control(&self) -> RpcFaultProxyControl {
        RpcFaultProxyControl {
            address: self.address,
            state: Arc::clone(&self.state),
            paired_state: None,
        }
    }

    pub fn set_mode(&self, direction: ProxyDirection, mode: ProxyMode) {
        self.control().set_mode(direction, mode);
    }

    pub fn retained_bytes(&self) -> u64 {
        self.state.budget.retained_bytes.load(Ordering::Acquire)
    }

    pub fn stop(&mut self) {
        self.state.stopped.store(true, Ordering::Release);
        if let Some(handle) = self.accept_thread.take() {
            self.shutdown_joined = matches!(handle.join(), Ok(true));
        }
    }

    pub(crate) fn writer_exit_observed(&self) -> bool {
        self.shutdown_joined
    }
}

impl Drop for RpcFaultProxy {
    fn drop(&mut self) {
        self.stop();
    }
}

fn accept_loop(listener: TcpListener, upstream: SocketAddr, state: Arc<ProxyState>) -> bool {
    const MAX_CONNECTIONS: usize = 256;
    let mut workers = Vec::<JoinHandle<()>>::new();
    let mut joined = true;
    while !state.stopped.load(Ordering::Acquire) {
        let mut index = 0;
        while index < workers.len() {
            if workers[index].is_finished() {
                joined &= workers.swap_remove(index).join().is_ok();
            } else {
                index += 1;
            }
        }
        match listener.accept() {
            Ok((client, _)) => {
                if workers.len() >= MAX_CONNECTIONS {
                    drop(client);
                    continue;
                }
                let generation = state.connection_generation.load(Ordering::Acquire);
                let state = Arc::clone(&state);
                if let Ok(worker) = thread::Builder::new()
                    .name("rpc-proxy-connection".to_string())
                    .spawn(move || {
                        let _connection = ActiveConnection::new(Arc::clone(&state));
                        if let Ok(server) =
                            TcpStream::connect_timeout(&upstream, Duration::from_secs(2))
                        {
                            let _ = proxy_connection(client, server, state, generation);
                        }
                    })
                {
                    workers.push(worker);
                }
            }
            Err(error) if error.kind() == ErrorKind::WouldBlock => {
                thread::sleep(Duration::from_millis(5));
            }
            Err(_) => break,
        }
    }
    // Every worker observes stopped, even while paused or waiting for bytes.
    // The only blocking operation is a bounded two-second upstream connect.
    state.stopped.store(true, Ordering::Release);
    for worker in workers {
        // Do not short-circuit: every owned worker must actually be joined.
        joined &= worker.join().is_ok();
    }
    joined
}

struct ActiveConnection(Arc<ProxyState>);

impl ActiveConnection {
    fn new(state: Arc<ProxyState>) -> Self {
        state.active_connections.fetch_add(1, Ordering::AcqRel);
        Self(state)
    }
}

impl Drop for ActiveConnection {
    fn drop(&mut self) {
        self.0.active_connections.fetch_sub(1, Ordering::AcqRel);
    }
}

struct BufferCredit {
    budget: Arc<ProxyBufferBudget>,
    bytes: u64,
}

impl BufferCredit {
    fn acquire(state: &Arc<ProxyState>) -> Option<Self> {
        let budget = &state.budget;
        let mut current = budget.retained_bytes.load(Ordering::Acquire);
        loop {
            let bytes = (budget.max_retained_bytes - current).min(16 * 1024);
            if bytes == 0 {
                return None;
            }
            match budget.retained_bytes.compare_exchange_weak(
                current,
                current + bytes,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => {
                    budget
                        .peak_retained_bytes
                        .fetch_max(current + bytes, Ordering::AcqRel);
                    return Some(Self {
                        budget: Arc::clone(budget),
                        bytes,
                    });
                }
                Err(observed) => current = observed,
            }
        }
    }
}

impl Drop for BufferCredit {
    fn drop(&mut self) {
        self.budget
            .retained_bytes
            .fetch_sub(self.bytes, Ordering::AcqRel);
    }
}

struct PendingBytes {
    buffer: Vec<u8>,
    length: usize,
    written: usize,
    _credit: BufferCredit,
}

#[derive(Default)]
struct DirectionPump {
    pending: Option<PendingBytes>,
    eof: bool,
}

impl DirectionPump {
    fn advance(
        &mut self,
        reader: &mut TcpStream,
        writer: &mut TcpStream,
        mode: ProxyMode,
        state: &Arc<ProxyState>,
        written: &AtomicU64,
    ) -> Result<bool> {
        match mode {
            ProxyMode::Drop => bail!("RPC proxy direction dropped"),
            ProxyMode::Paused => return Ok(false),
            ProxyMode::Forward => {}
        }
        if let Some(pending) = self.pending.as_mut() {
            match writer.write(&pending.buffer[pending.written..pending.length]) {
                Ok(0) => bail!("RPC proxy destination closed"),
                Ok(count) => {
                    written.fetch_add(count as u64, Ordering::Relaxed);
                    pending.written += count;
                    if pending.written == pending.length {
                        self.pending = None;
                    }
                    return Ok(true);
                }
                Err(error) if error.kind() == ErrorKind::WouldBlock => return Ok(false),
                Err(error) => return Err(error).context("write proxy direction"),
            }
        }
        if self.eof {
            return Ok(false);
        }
        // Readiness probing does not consume or retain stream bytes. Avoid
        // allocating a charged buffer for every idle connection on each poll.
        match reader.peek(&mut [0_u8; 1]) {
            Ok(0) => {
                self.eof = true;
                let _ = writer.shutdown(Shutdown::Write);
                return Ok(true);
            }
            Ok(_) => {}
            Err(error) if error.kind() == ErrorKind::WouldBlock => return Ok(false),
            Err(error) => return Err(error).context("probe proxy direction"),
        }
        let Some(credit) = BufferCredit::acquire(state) else {
            return Ok(false);
        };
        let mut buffer = vec![0; credit.bytes as usize];
        match reader.read(&mut buffer) {
            Ok(0) => {
                self.eof = true;
                let _ = writer.shutdown(Shutdown::Write);
                Ok(true)
            }
            Ok(length) => {
                self.pending = Some(PendingBytes {
                    buffer,
                    length,
                    written: 0,
                    _credit: credit,
                });
                Ok(true)
            }
            Err(error) if error.kind() == ErrorKind::WouldBlock => Ok(false),
            Err(error) => Err(error).context("read proxy direction"),
        }
    }
}

fn proxy_connection(
    mut client: TcpStream,
    mut server: TcpStream,
    state: Arc<ProxyState>,
    generation: u64,
) -> Result<()> {
    client
        .set_nonblocking(true)
        .context("set proxy client nonblocking")?;
    server
        .set_nonblocking(true)
        .context("set proxy upstream nonblocking")?;
    let socket = UpstreamGuard::install(&state, &server)?;
    let mut first_poll = true;
    let mut request = DirectionPump::default();
    let mut response = DirectionPump::default();
    while !state.stopped.load(Ordering::Acquire)
        && generation == state.connection_generation.load(Ordering::Acquire)
    {
        let progressed = {
            let modes = state.modes.lock().expect("proxy mode lock");
            if first_poll && modes.contains(&ProxyMode::Drop) {
                state.rejected_connections.fetch_add(1, Ordering::Relaxed);
            }
            first_poll = false;
            let request_progress = request.advance(
                &mut client,
                &mut server,
                modes[0],
                &state,
                &socket.traffic.written[0],
            )?;
            let response_progress = response.advance(
                &mut server,
                &mut client,
                modes[1],
                &state,
                &socket.traffic.written[1],
            )?;
            request_progress || response_progress
        };
        if request.eof && response.eof {
            break;
        }
        if !progressed {
            thread::sleep(Duration::from_millis(5));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests;
