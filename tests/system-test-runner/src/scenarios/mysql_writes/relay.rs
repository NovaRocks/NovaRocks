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

//! Gate one real MySQL command in the disposable, cleartext loopback
//! fixture. Only the operation and object name survive the connection.
//! Setup and observation sessions connect directly to the container.
use anyhow::{Result, ensure};
use std::{
    io,
    net::SocketAddr,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::watch,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Step {
    Create,
    Stage,
    Write,
    CreateIds,
    FillIds,
    Import,
    Drop,
    DropStage,
    DropIds,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum At {
    BeforePrepare,
    BeforeOk,
    LoseOk,
}

#[derive(Clone, Debug)]
pub(super) struct Event {
    pub step: Step,
    pub table: String,
    pub error: Option<u16>,
}

fn command(text: &[u8]) -> Option<Event> {
    use Step::*;
    let normalized = std::str::from_utf8(text)
        .ok()?
        .replace('`', "")
        .to_ascii_lowercase();
    let (statement, name) = ["create table ", "insert into ", "drop table "]
        .into_iter()
        .find_map(|p| normalized.strip_prefix(p).map(|s| (p, s)))?;
    let name = name.strip_prefix("if exists ").unwrap_or(name);
    let name = name.strip_prefix("if not exists ").unwrap_or(name);
    let table = name.split([' ', '(', '\n']).next()?.rsplit('.').next()?;
    let stage = table.starts_with("nr_stage_");
    let ids = table.starts_with("nr_sinks_");
    let step = match statement {
        "create table " if stage => Stage,
        "create table " if ids => CreateIds,
        "create table " => Create,
        "insert into " if stage => Write,
        "insert into " if ids => FillIds,
        "insert into " => Import,
        _ if stage => DropStage,
        _ if ids => DropIds,
        _ => Drop,
    };
    Some(Event {
        step,
        table: table.into(),
        error: None,
    })
}

#[derive(Default)]
struct State {
    events: Vec<Event>,
    gates: Vec<(Step, At, Arc<Gate>)>,
}

struct Gate {
    hit: Mutex<Option<String>>,
    resume: watch::Sender<bool>,
}

pub(super) struct Pause(Arc<Gate>);

impl Pause {
    pub fn wait(&self, deadline: Instant) -> Result<String> {
        loop {
            if let Some(table) = self.0.hit.lock().unwrap().clone() {
                return Ok(table);
            }
            ensure!(
                Instant::now() < deadline,
                "MySQL write checkpoint not reached"
            );
            std::thread::sleep(Duration::from_millis(20));
        }
    }
}

impl Drop for Pause {
    fn drop(&mut self) {
        self.0.resume.send_replace(true);
    }
}

#[derive(Clone, Default)]
struct Observer(Arc<Mutex<State>>);

impl Observer {
    async fn arrive(&self, event: &Event, point: At) -> bool {
        let gate = {
            let mut state = self.0.lock().unwrap();
            let Some(index) = state.gates.iter().position(|(s, p, _)| {
                *s == event.step && (*p == point || (point == At::BeforeOk && *p == At::LoseOk))
            }) else {
                return false;
            };
            state.gates.remove(index)
        };
        *gate.2.hit.lock().unwrap() = Some(event.table.clone());
        if gate.1 == At::LoseOk {
            return true;
        }
        let mut resume = gate.2.resume.subscribe();
        let _ = resume.wait_for(|ready| *ready).await;
        false
    }
}

pub(super) struct Relay {
    pub port: u16,
    observer: Observer,
    _runtime: tokio::runtime::Runtime,
}

impl Relay {
    pub fn start(server: SocketAddr) -> Result<Self> {
        let runtime = tokio::runtime::Runtime::new()?;
        let listener = runtime.block_on(TcpListener::bind(("127.0.0.1", 0)))?;
        let port = listener.local_addr()?.port();
        let observer = Observer::default();
        let shared = observer.clone();
        runtime.spawn(async move {
            while let Ok((client, _)) = listener.accept().await {
                tokio::spawn(forward(client, server, shared.clone()));
            }
        });
        Ok(Self {
            port,
            observer,
            _runtime: runtime,
        })
    }
    pub fn pause(&self, step: Step, point: At) -> Pause {
        let gate = Arc::new(Gate {
            hit: Mutex::default(),
            resume: watch::channel(false).0,
        });
        self.observer
            .0
            .lock()
            .unwrap()
            .gates
            .push((step, point, gate.clone()));
        Pause(gate)
    }
    pub fn mark(&self) -> usize {
        self.observer.0.lock().unwrap().events.len()
    }
    pub fn events(&self, since: usize) -> Vec<Event> {
        self.observer.0.lock().unwrap().events[since..].to_vec()
    }
}

// MySQL packet length occupies the low three bytes. Sequence IDs reset
// to zero for each client command and start at one for its first reply.
async fn packet(reader: &mut (impl AsyncRead + Unpin)) -> io::Result<Vec<u8>> {
    let header = reader.read_u32_le().await?;
    let mut data = header.to_le_bytes().to_vec();
    data.resize(4 + (header & 0x00ff_ffff) as usize, 0);
    reader.read_exact(&mut data[4..]).await?;
    Ok(data)
}

async fn forward(mut client: TcpStream, server: SocketAddr, observer: Observer) -> io::Result<()> {
    let mut upstream = TcpStream::connect(server).await?;
    upstream.set_nodelay(true)?;
    client.set_nodelay(true)?;
    let (mut from_client, mut to_client) = client.split();
    let (mut from_server, mut to_server) = upstream.split();
    // Each application connection owns one prepared statement at a time.
    let pending = Mutex::new(None::<(Event, bool)>);
    let upload = async {
        let mut prepared = None;
        loop {
            let data = packet(&mut from_client).await?;
            if data[3] == 0 {
                match data.get(4) {
                    Some(0x16) => {
                        prepared = command(&data[5..]);
                        if let Some(event) = &prepared {
                            observer.arrive(event, At::BeforePrepare).await;
                            *pending.lock().unwrap() = Some((event.clone(), true));
                        }
                    }
                    Some(0x17) => *pending.lock().unwrap() = prepared.clone().map(|e| (e, false)),
                    Some(0x19) => prepared = None,
                    _ => {}
                }
            }
            to_server.write_all(&data).await?;
            if data[3] == 0 && data.get(4) == Some(&1) {
                return Ok(());
            }
        }
    };
    let download = async {
        loop {
            let data = packet(&mut from_server).await?;
            if data[3] == 1 {
                let next = pending.lock().unwrap().take();
                if let Some((mut event, preparing)) = next {
                    if let [0xff, lo, hi, ..] = &data[4..] {
                        event.error = Some(u16::from_le_bytes([*lo, *hi]));
                    }
                    if event.error.is_some() || (!preparing && data.get(4) == Some(&0)) {
                        observer.0.lock().unwrap().events.push(event.clone());
                        if event.error.is_none() && observer.arrive(&event, At::BeforeOk).await {
                            return Ok(());
                        }
                    }
                }
            }
            to_client.write_all(&data).await?;
        }
    };
    tokio::select! {
        r=upload=>r,
        r=download=>r,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn commands_are_selected_by_destination_not_by_source_subqueries() {
        let event =
            command(b"INSERT INTO `cases`.`orders` (`id`) SELECT id FROM `cases`.`nr_stage_1`")
                .unwrap();
        assert_eq!(event.step, Step::Import);
        assert_eq!(event.table, "orders");
        assert_eq!(
            command(b"DROP TABLE IF EXISTS `d`.`nr_sinks_2`")
                .unwrap()
                .step,
            Step::DropIds
        );
        assert_eq!(
            command(b"CREATE TABLE `d`.`nr_stage_1` LIKE `d`.`t`")
                .unwrap()
                .step,
            Step::Stage
        );
        assert!(command(b"SELECT * FROM information_schema.tables").is_none());
    }
}
