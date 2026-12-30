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
    collections::HashMap,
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
    Insert,
    Update,
    Delete,
    Truncate,
    Rename,
    Commit,
    Rollback,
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
    let sql = normalized.trim().trim_end_matches(';');
    if matches!(sql, "commit" | "rollback") {
        return Some(Event {
            step: if sql == "commit" { Commit } else { Rollback },
            table: String::new(),
            error: None,
        });
    }
    let (statement, name) = [
        "create table ",
        "insert into ",
        "drop table ",
        "update ",
        "delete from ",
        "truncate table ",
        "truncate ",
        "rename table ",
        "alter table ",
    ]
    .into_iter()
    .find_map(|p| sql.strip_prefix(p).map(|s| (p, s)))?;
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
        "insert into " if name.contains("select ") => Import,
        "insert into " => Insert,
        "update " => Update,
        "delete from " => Delete,
        "truncate table " | "truncate " => Truncate,
        "rename table " => Rename,
        "alter table " if name.contains(" rename ") => Rename,
        "alter table " => return None,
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
    dispatches: Vec<Step>,
    events: Vec<Event>,
    gates: Vec<(Step, At, usize, Arc<Gate>)>,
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
            let Some(index) = state.gates.iter().position(|(s, p, _, _)| {
                *s == event.step && (*p == point || (point == At::BeforeOk && *p == At::LoseOk))
            }) else {
                return false;
            };
            if state.gates[index].2 > 0 {
                state.gates[index].2 -= 1;
                return false;
            }
            state.gates.remove(index)
        };
        *gate.3.hit.lock().unwrap() = Some(event.table.clone());
        if gate.1 == At::LoseOk {
            return true;
        }
        let mut resume = gate.3.resume.subscribe();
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
        self.pause_after(step, point, 0)
    }
    pub fn pause_after(&self, step: Step, point: At, skip: usize) -> Pause {
        let gate = Arc::new(Gate {
            hit: Mutex::default(),
            resume: watch::channel(false).0,
        });
        self.observer
            .0
            .lock()
            .unwrap()
            .gates
            .push((step, point, skip, gate.clone()));
        Pause(gate)
    }
    pub fn dispatch_mark(&self) -> usize {
        self.observer.0.lock().unwrap().dispatches.len()
    }
    pub fn dispatched(&self, since: usize) -> Vec<Step> {
        self.observer.0.lock().unwrap().dispatches[since..].to_vec()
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
    // A MERGE writer can prepare different assignments on one connection.
    // Associate only the server-issued ID with the destination and action.
    let prepared = Mutex::new(HashMap::<[u8; 4], Event>::new());
    let pending = Mutex::new(None::<(Event, bool)>);
    let upload = async {
        loop {
            let data = packet(&mut from_client).await?;
            if data[3] == 0 {
                let execution = match data.get(4) {
                    Some(0x16) => {
                        if let Some(event) = command(&data[5..]) {
                            observer.arrive(&event, At::BeforePrepare).await;
                            *pending.lock().unwrap() = Some((event, true));
                        }
                        None
                    }
                    Some(0x17) => data
                        .get(5..9)
                        .and_then(|id| prepared.lock().unwrap().get(id).cloned()),
                    Some(0x19) => {
                        if let Some(id) = data.get(5..9) {
                            prepared.lock().unwrap().remove(id);
                        }
                        None
                    }
                    Some(0x03) => command(&data[5..]),
                    _ => None,
                };
                if let Some(event) = execution {
                    observer.0.lock().unwrap().dispatches.push(event.step);
                    *pending.lock().unwrap() = Some((event, false));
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
                    if preparing && data.get(4) == Some(&0) {
                        let id = data.get(5..9).ok_or(io::ErrorKind::InvalidData)?;
                        prepared
                            .lock()
                            .unwrap()
                            .insert(id.try_into().unwrap(), event.clone());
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

    #[test]
    fn distinguishes_transactions_and_direct_changes_from_staging() {
        for (sql, step) in [
            ("INSERT INTO d.t (id) VALUES (?)", Step::Insert),
            ("UPDATE d.t SET qty=? WHERE id=?", Step::Update),
            ("DELETE FROM d.t WHERE id=?", Step::Delete),
            ("TRUNCATE TABLE d.t", Step::Truncate),
            ("RENAME TABLE d.nr_stage_x TO d.t", Step::Rename),
            ("ALTER TABLE d.nr_stage_x RENAME TO d.t", Step::Rename),
            ("COMMIT", Step::Commit),
            ("ROLLBACK", Step::Rollback),
        ] {
            assert_eq!(command(sql.as_bytes()).unwrap().step, step);
        }
        assert!(command(b"ALTER TABLE d.nr_stage_x ADD COLUMN nr_sink_id BIGINT").is_none());
    }
}
