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

//! The exclusive asynchronous loop. Only the wake selection can suspend a turn.

use super::super::jobs::scopes::Scopes;
use super::*;
use futures::task::AtomicWaker;
use novarocks_query::api::logical_runtime::{InstalledLogicalExecution, LogicalSourceKind};
use std::future::{pending, poll_fn};
use tokio::sync::watch;

#[derive(Clone, Copy, Default)]
pub(in crate::coordination) struct Registry {
    pub(in crate::coordination) committed: bool,
    pub(in crate::coordination) close: Option<RegistryClose>,
}

pub(in crate::coordination) struct Execution {
    pub(in crate::coordination) writer: Writer,
    pub(in crate::coordination) scopes: Scopes,
    pub(in crate::coordination) commands: watch::Receiver<Registry>,
    pub(in crate::coordination) progress: Arc<AtomicWaker>,
    pub(in crate::coordination) installed: Arc<dyn InstalledLogicalExecution>,
    pub(in crate::coordination) ready: bool,
    pub(in crate::coordination) close: Option<RegistryClose>,
}

pub(in crate::coordination) async fn run(task: &mut Execution) -> Result {
    let committed = task
        .commands
        .wait_for(|c| c.committed || c.close.is_some())
        .await
        .map_err(|_| logical::infrastructure("registry command source exited"))?
        .committed;
    if !committed {
        return Err(logical::infrastructure(
            "installation closed before registry commit",
        ));
    }
    let source = |kind| {
        task.installed.source(kind).map_err(|error| {
            logical::infrastructure(format!(
                "original statement source is unavailable: {error:?}"
            ))
        })
    };
    let current = task.writer.activation;
    let owners = task.writer.executors.clone();
    owners
        .consumer
        .attach_source(source(LogicalSourceKind::Consumer)?)
        .await?;
    owners
        .relay
        .attach_source(current, source(LogicalSourceKind::AttemptData(current))?)?;
    let mut cancellation = source(LogicalSourceKind::Cancellation)?;
    let mut cancel = Some(owners.cancel.observe(&mut *cancellation));
    let mut client = Some(owners.consumer.observe_client_closed());
    task.writer.logical_input(LogicalInput::Started)?;
    loop {
        task.scopes.collect(&mut task.writer.jobs.exits);
        let now = task.writer.clock.now();
        let close = task.commands.borrow_and_update().close;
        let changed = close.filter(|_| close != task.close);
        task.close = close;
        task.writer.step(now, changed)?;
        task.flush();
        if task.finished() {
            task.writer.inbox.sender.close();
            task.writer.inbox.mark_batch();
            while let Some(message) = task.writer.inbox.next_in_batch() {
                match message {
                    Message::Statement(_, reply) => {
                        let _ = reply.send(Err(
                            novarocks_query::api::logical_runtime::LogicalSourceClosed,
                        ));
                    }
                    Message::Registry(_, reply) => {
                        let _ = reply.send(Ok(LogicalJoinReadiness::Ready));
                    }
                    _ => {}
                }
            }
            let cores = (task.writer.logical.take(), task.writer.active.take());
            task.writer.dispose(move || drop(cores));
            task.launch();
            let (JobKey::Dispose, exit) = task.scopes.next().await else {
                unreachable!("all earlier work was joined before disposal");
            };
            task.writer.jobs.disposals -= 1;
            return exit.map_err(|_| logical::infrastructure("execution disposal failed"));
        }
        let deadline = task.writer.next_deadline().map(|time| {
            tokio::time::Instant::now() + time.saturating_duration_since(task.writer.clock.now())
        });
        let writer = &mut task.writer;
        let wait_snapshot = writer.waiting_for_snapshot();
        tokio::select! {
            () = writer.inbox.ready() => {}
            exit = task.scopes.next() => writer.jobs.exits.push_back(exit),
            () = async { match deadline {
                Some(at) => tokio::time::sleep_until(at).await,
                None => pending().await,
            }} => {}
            view = async {match &mut writer.active {
                Some(active) => active.members.changed().await,
                None => pending().await,
            }}, if !writer.retiring => writer.inbox.sender.emit(Message::Membership(view)),
            changed = task.commands.changed() => {
                changed.map_err(|_|logical::infrastructure("registry command source exited"))?;
            }
            () = async { writer.counter.as_mut().unwrap().await }, if writer.counter.is_some() => {
                writer.counter = None;
                writer.inbox.sender.emit(Message::CounterClosed);
            }
            original = poll_fn(|cx| owners.backend.poll_tail_work(cx)) => {
                writer.tails.claimed.push_back(original);
                #[cfg(test)]
                if writer.tails.claimed.back().unwrap().kind()==novarocks_query::coordination::executor::OriginalTailKind::RootAck{
                    assert!(!owners.backend.tails_exited(writer.activation));
                    writer.slot.probe.stop_at(Fault::RootAckClaimed);
                }
            }
            () = writer.reception.changed(), if wait_snapshot => {}
            _ = async {cancel.as_mut().unwrap().await}, if cancel.is_some() => cancel=None,
            _ = async {client.as_mut().unwrap().await}, if client.is_some() => client=None,
        }
    }
}

impl Execution {
    pub(in crate::coordination) fn launch(&mut self) {
        let writer = &mut self.writer;
        writer.tails.launch(&mut writer.output.jobs);
        while let Some(job) = writer.output.jobs.pop_front() {
            let client = match &job.work {
                Work::Reader(reader) => Some(
                    writer.active().clients[&reader.key().node_execution]
                        .client
                        .clone(),
                ),
                _ => None,
            };
            #[cfg(test)]
            let job = super::super::supervision::tests::interrupt_job(writer, job);
            self.scopes.spawn(job, client);
        }
        if writer.stopped {
            self.scopes.stop_business();
        }
    }

    fn flush(&mut self) {
        self.launch();
        let writer = &mut self.writer;
        for permit in writer.output.permits.drain(..) {
            permit.release();
        }
        let ready = writer
            .logical
            .as_ref()
            .unwrap()
            .facts()
            .protocol_join_ready();
        notify_ready(&mut self.ready, ready, &self.progress);
        for reply in writer.output.applied.drain(..) {
            let _ = reply.send(Ok(()));
        }
        if let Some((reply, Some(result))) = writer.output.registry.take() {
            let _ = reply.send(Ok(result));
        }
    }

    fn finished(&self) -> bool {
        let writer = &self.writer;
        writer.retiring
            && self.scopes.empty()
            && writer.jobs.exits.is_empty()
            && writer.tails.empty()
            && writer.executors.backend.tails_exited(writer.activation)
            && writer.output.registry.is_none()
    }
}

pub(super) fn notify_ready(last: &mut bool, ready: bool, progress: &AtomicWaker) {
    if ready && !*last {
        progress.wake();
    }
    *last = ready;
}
