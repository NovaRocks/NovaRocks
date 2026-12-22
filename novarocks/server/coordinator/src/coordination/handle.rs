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

//! One registered ingress per statement source. Exit and readiness are separate observations.

use super::running::Join;
use super::{
    message::{Message, Sender},
    writer::Registry,
};
use futures::{FutureExt, task::AtomicWaker};
use novarocks_coordination_types::AttemptActivationIdentity;
use novarocks_logical_execution::{LogicalRequestToken, LogicalSourceId, input::RegistryClose};
use novarocks_query::api::logical_runtime::{
    InstalledLogicalExecution, LogicalExit, LogicalFactSource, LogicalFuture, LogicalHostFact,
    LogicalJoinReadiness, LogicalRegistryCommit, LogicalSourceClosed, LogicalSourceKind,
    LogicalSourceRefusal,
};
use parking_lot::Mutex;
use std::{
    num::NonZeroU64,
    sync::{Arc, Weak},
    task::{Context, Poll},
};
use tokio::sync::{oneshot, watch};

struct Source {
    id: LogicalSourceId,
    kind: LogicalSourceKind,
    ingress: Weak<Sender>,
}

impl LogicalFactSource for Source {
    fn id(&self) -> LogicalSourceId {
        self.id
    }
    fn send(
        &mut self,
        fact: LogicalHostFact,
    ) -> LogicalFuture<'_, Result<(), LogicalSourceClosed>> {
        Box::pin(async move {
            if !fact.belongs_to(self.kind) {
                return Err(LogicalSourceClosed);
            }
            let (tx, rx) = oneshot::channel();
            self.ingress
                .upgrade()
                .ok_or(LogicalSourceClosed)?
                .enqueue(Message::Statement(fact.into_input(self.id), tx))?;
            rx.await.map_err(|_| LogicalSourceClosed)?
        })
    }
}

type Readiness = Result<LogicalJoinReadiness, LogicalSourceClosed>;
struct Probe {
    next: Option<NonZeroU64>,
    // Keep the original receiver across cancellation of a registry waiter.
    pending: Option<oneshot::Receiver<Readiness>>,
}

pub(super) struct Handle {
    activation: AttemptActivationIdentity,
    sender: Weak<Sender>,
    taken: Mutex<Vec<LogicalSourceKind>>,
    commands: watch::Sender<Registry>,
    probe: tokio::sync::Mutex<Probe>,
    pub(super) progress: Arc<AtomicWaker>,
    exit: Mutex<Option<Join>>,
    result: Mutex<Option<LogicalExit>>,
}

impl Handle {
    pub(super) fn new(
        activation: AttemptActivationIdentity,
        sender: &Arc<Sender>,
    ) -> (Arc<Self>, watch::Receiver<Registry>) {
        let (commands, rx) = watch::channel(Registry::default());
        (
            Arc::new(Self {
                activation,
                sender: Arc::downgrade(sender),
                taken: Mutex::default(),
                commands,
                probe: tokio::sync::Mutex::new(Probe {
                    next: Some(NonZeroU64::MIN),
                    pending: None,
                }),
                progress: Arc::default(),
                result: Mutex::default(),
                exit: Mutex::default(),
            }),
            rx,
        )
    }

    pub(super) fn bind(&self, join: Join) {
        *self.exit.lock() = Some(join);
    }

    pub(super) fn join(&self) -> Join {
        self.exit
            .lock()
            .as_ref()
            .expect("installed execution")
            .clone()
    }

    fn source_id(kind: LogicalSourceKind) -> LogicalSourceId {
        LogicalSourceId::new(
            NonZeroU64::new(match kind {
                LogicalSourceKind::AttemptData(_) => 1,
                LogicalSourceKind::Cancellation => 2,
                LogicalSourceKind::Consumer => 3,
                LogicalSourceKind::Registry => 4,
                LogicalSourceKind::Snapshot => 5,
            })
            .unwrap(),
        )
    }
}

impl InstalledLogicalExecution for Handle {
    fn registry_committed(&self, original: LogicalRegistryCommit) {
        assert!(
            original.matches(self),
            "registry committed a foreign execution"
        );
        self.commands.send_modify(|state| {
            assert!(!state.committed, "duplicate registry commit");
            state.committed = true;
        });
    }

    fn source(
        &self,
        kind: LogicalSourceKind,
    ) -> Result<Box<dyn LogicalFactSource>, LogicalSourceRefusal> {
        if matches!(kind,LogicalSourceKind::AttemptData(a) if a!=self.activation) {
            return Err(LogicalSourceRefusal::ForeignActivation);
        }
        let mut taken = self.taken.lock();
        if !self.sender.upgrade().is_some_and(|s| s.accepting_sources()) {
            return Err(LogicalSourceRefusal::Closed);
        }
        if taken.contains(&kind) {
            return Err(LogicalSourceRefusal::AlreadyTaken);
        }
        taken.push(kind);
        Ok(Box::new(Source {
            id: Self::source_id(kind),
            kind,
            ingress: self.sender.clone(),
        }))
    }

    fn request_close(&self, close: RegistryClose) {
        self.commands.send_if_modified(|state| {
            if state.close == Some(close) || state.close == Some(RegistryClose::Shutdown) {
                return false;
            }
            state.close = Some(close);
            true
        });
    }

    fn join_readiness(&self, close_ingress: bool) -> LogicalFuture<'_, Readiness> {
        Box::pin(async move {
            let mut flight = self.probe.lock().await;
            if let Some(previous) = &mut flight.pending {
                let _ = previous.await;
                flight.pending = None;
            }
            let n = flight.next.ok_or(LogicalSourceClosed)?;
            flight.next = n.checked_add(1);
            let (tx, rx) = oneshot::channel();
            let fact = LogicalHostFact::RegistryJoinReadiness {
                token: LogicalRequestToken::new(n),
                close_ingress,
            };
            self.sender
                .upgrade()
                .ok_or(LogicalSourceClosed)?
                .enqueue(Message::Registry(
                    fact.into_input(Self::source_id(LogicalSourceKind::Registry)),
                    tx,
                ))?;
            let result = flight.pending.insert(rx).await;
            flight.pending = None;
            result.map_err(|_| LogicalSourceClosed)?
        })
    }

    fn begin_owner_failed_registry_close(&self) -> Result<(), LogicalSourceClosed> {
        if let Some(sender) = self.sender.upgrade() {
            sender.stop_sources();
        }
        Ok(())
    }

    fn poll_owner_failed_registry_closed(
        &self,
        _: &mut Context<'_>,
    ) -> Poll<Result<(), LogicalSourceClosed>> {
        Poll::Ready(Ok(()))
    }

    fn poll_exit(&self, cx: &mut Context<'_>) -> Poll<LogicalExit> {
        self.progress.register(cx.waker());
        let mut state = self.exit.lock();
        let join = state.as_mut().expect("installed execution");
        let mut result = self.result.lock();
        if let Some(exit) = result.as_ref() {
            return Poll::Ready(exit.clone());
        }
        let exit = std::task::ready!(join.poll_unpin(cx));
        *result = Some(exit.clone());
        Poll::Ready(exit)
    }
}
