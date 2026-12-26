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

//! Process-pair observation of receiver-authored cumulative Exchange facts.
//!
//! Changes carry complete facts so retiring a live receiver cannot lose its
//! last update between publication and lookup. The pending map coalesces facts
//! by exact stream, never becoming a second receiver ledger or event history.

use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::num::{NonZeroU16, NonZeroU64};
use std::ops::Bound::{Excluded, Unbounded};
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::task::{Context, Poll};
use std::time::Duration;

use bytes::Bytes;
use novarocks_cluster_types::WorkerProcessId;
use novarocks_execution::runtime::endpoint::RuntimeEndpoint;
use novarocks_execution::runtime::exchange::ExchangeEndpointFactory;
use novarocks_execution::runtime::task::io::exchange_unit::{
    ExchangeGrantNotice, ExchangeGrantRegistration, ExchangeGrantWake, ExchangeStreamObservation,
    ExchangeUnitStateListener,
};
use novarocks_execution_types::ExchangeStreamIdentity;
use novarocks_execution_types::failure::{
    FailureClass, FailureFact, FailureProjection, FailureReason, domain,
};
use novarocks_execution_types::ordered_retained_stream::exchange::{
    ExchangeStreamFacts, ExchangeUnitCloseDisposition,
};
use novarocks_memory::attribution::future::AttributedFuture;
use novarocks_memory::lane::LaneShards;
use novarocks_proto::novarocks as wire;
use novarocks_resource_api::stop::StopSource;
use novarocks_rpc_codec::FieldPath;
use novarocks_rpc_codec::exchange_unit_codec::{self as codec, ExchangeProcessPair};
use novarocks_worker::ExchangeEndpoints;
use prost::Message;
use tokio::sync::Notify;
use tonic::{Code, Status};

use crate::WorkerDataRuntime;
use crate::rpc_client::RpcClient;

mod supervisor;
pub use supervisor::{ExchangeGrantLauncher, ExchangeGrantSupervisor};

// A publication work quantum, not a protocol limit on legal batch length.
const PAGE: usize = 256;
const RECONNECT_BACKOFF: Duration = Duration::from_millis(25);

pub(crate) fn exchange_failure(class: FailureClass, code: u16) -> FailureFact {
    FailureFact::new(
        class,
        FailureReason::new(domain::EXCHANGE, NonZeroU16::new(code).unwrap()),
    )
}

pub(crate) fn subscription_contract_failure() -> FailureFact {
    exchange_failure(FailureClass::Invariant, 450)
}

/// Older publications may fill missing observations but cannot roll back a watermark.
fn merge_facts(
    old: ExchangeStreamFacts,
    new: ExchangeStreamFacts,
) -> Result<ExchangeStreamFacts, FailureFact> {
    if old
        .receiver_closed
        .zip(new.receiver_closed)
        .is_some_and(|(old, new)| old != new)
        || old
            .observed_end_sequence
            .zip(new.observed_end_sequence)
            .is_some_and(|(old, new)| old != new)
    {
        return Err(subscription_contract_failure());
    }
    let merged = ExchangeStreamFacts {
        custody_through: old.custody_through.max(new.custody_through),
        credit_end_offset: old.credit_end_offset.max(new.credit_end_offset),
        observed_end_sequence: old.observed_end_sequence.or(new.observed_end_sequence),
        receiver_closed: old.receiver_closed.or(new.receiver_closed),
    };
    if merged
        .observed_end_sequence
        .is_some_and(|end| merged.custody_through > end.get())
        || matches!(merged.receiver_closed, Some(ExchangeUnitCloseDisposition::Consumed { final_sequence })
            if final_sequence.get() != merged.custody_through
                || merged.observed_end_sequence != Some(final_sequence))
    {
        return Err(subscription_contract_failure());
    }
    Ok(merged)
}

pub(crate) fn failure_status(fact: FailureFact) -> Status {
    let bytes = novarocks_rpc_codec::status::encode_failure_fact(fact).encode_to_vec();
    Status::with_details(
        Code::DataLoss,
        "exchange subscription contract failure",
        Bytes::from(bytes),
    )
}

fn status_failure(status: &Status) -> Option<FailureFact> {
    if crate::rpc_client::transient_status(status) {
        return None;
    }
    if status.code() == Code::DataLoss
        && let Ok(value) = wire::FailureFact::decode(status.details())
        && let Ok(fact) = novarocks_rpc_codec::status::decode_failure_fact(
            &value,
            FieldPath::root("exchange_subscription_failure"),
        )
    {
        return Some(fact);
    }
    Some(match status.code() {
        Code::OutOfRange | Code::ResourceExhausted => exchange_failure(FailureClass::Resource, 463),
        _ => subscription_contract_failure(),
    })
}

#[derive(Default)]
struct Pending {
    facts: BTreeMap<ExchangeStreamIdentity, ExchangeStreamFacts>,
    delta_after: Option<ExchangeStreamIdentity>,
    closed: Option<Status>,
}

struct Feed {
    generation: NonZeroU64,
    pending: Mutex<Pending>,
    changed: Arc<Notify>,
}

impl Feed {
    fn push(&self, observation: ExchangeStreamObservation) {
        let mut pending = self.pending.lock().expect("exchange grant feed");
        if pending.closed.is_some() {
            return;
        }
        let merged = match pending.facts.get(&observation.stream) {
            Some(old) => merge_facts(*old, observation.facts),
            None => merge_facts(ExchangeStreamFacts::default(), observation.facts),
        };
        match merged {
            Ok(facts) => {
                pending.facts.insert(observation.stream, facts);
            }
            Err(fact) => pending.closed = Some(failure_status(fact)),
        }
        drop(pending);
        self.changed.notify_one();
    }
}

struct PeerFeed {
    high_generation: NonZeroU64,
    active: Weak<Feed>,
}

pub(crate) struct ExchangeGrantPublisher {
    endpoints: Arc<dyn ExchangeEndpoints>,
    peers: Mutex<BTreeMap<WorkerProcessId, PeerFeed>>,
    observation: Option<LaneShards>,
}

struct PublisherListener(Weak<ExchangeGrantPublisher>);

impl ExchangeUnitStateListener for PublisherListener {
    fn changed(&self, observation: ExchangeStreamObservation) {
        let Some(publisher) = self.0.upgrade() else {
            return;
        };
        let feed = publisher
            .peers
            .lock()
            .expect("exchange grant publishers")
            .get(&observation.stream.source().task().worker_process_id())
            .and_then(|peer| peer.active.upgrade());
        if let Some(feed) = feed {
            // The caller can be a query's decode or consumption turn. The
            // per-peer feed holds changes from any of that peer's queries.
            match &publisher.observation {
                Some(owner) => owner.run_service(|| feed.push(observation)),
                None => feed.push(observation),
            }
        }
    }
}

impl ExchangeGrantPublisher {
    /// The factory's endpoints report every change from here on, so the first
    /// page a subscription reads cannot miss one.
    pub(crate) fn install(
        endpoints: Arc<dyn ExchangeEndpoints>,
        factory: &ExchangeEndpointFactory,
        observation: Option<&LaneShards>,
    ) -> Result<Arc<Self>, FailureFact> {
        let install = || {
            let publisher = Arc::new(Self {
                endpoints,
                peers: Mutex::default(),
                observation: observation.cloned(),
            });
            factory
                .set_listener(Arc::new(PublisherListener(Arc::downgrade(&publisher))))
                .map_err(|error| error.failure_fact())?;
            Ok(publisher)
        };
        match observation {
            Some(owner) => owner.run(install),
            None => install(),
        }
    }

    fn reclaim_inactive_peers(&self) {
        let candidates = self
            .peers
            .lock()
            .expect("exchange grant publishers")
            .iter()
            .filter(|(_, peer)| peer.active.upgrade().is_none())
            .map(|(sender, peer)| (*sender, peer.high_generation))
            .collect::<Vec<_>>();
        for (sender, generation) in candidates {
            // Empty observation only retires unused publisher metadata. It
            // never concludes that a Task failed or that any flow was closed.
            if !self.endpoints.open_streams(sender, None, 1).is_empty() {
                continue;
            }
            let mut peers = self.peers.lock().expect("exchange grant publishers");
            if peers.get(&sender).is_some_and(|peer| {
                peer.high_generation == generation && peer.active.upgrade().is_none()
            }) {
                peers.remove(&sender);
            }
        }
    }

    pub(crate) fn subscribe(
        self: &Arc<Self>,
        subscription: codec::DecodedExchangeGrantSubscription,
        response_max_bytes: usize,
    ) -> Result<ExchangeGrantStream, Status> {
        self.reclaim_inactive_peers();
        let mut peers = self.peers.lock().expect("exchange grant publishers");
        if let Some(peer) = peers.get(&subscription.pair.sender)
            && subscription.generation <= peer.high_generation
        {
            return Err(Status::already_exists(
                "exchange subscription generation is not newer",
            ));
        }
        let feed = Arc::new(Feed {
            generation: subscription.generation,
            pending: Mutex::default(),
            changed: Arc::new(Notify::new()),
        });
        let replaced = peers
            .insert(
                subscription.pair.sender,
                PeerFeed {
                    high_generation: subscription.generation,
                    active: Arc::downgrade(&feed),
                },
            )
            .and_then(|old| old.active.upgrade());
        if let Some(old) = &replaced {
            old.pending
                .lock()
                .expect("exchange grant feed")
                .closed
                .get_or_insert_with(|| {
                    Status::cancelled("exchange subscription superseded by a newer generation")
                });
        }
        drop(peers);
        if let Some(old) = replaced {
            old.changed.notify_one();
        }
        crate::metrics::exchange_grant_event("opened");
        Ok(ExchangeGrantStream {
            publisher: Arc::clone(self),
            subscription,
            feed,
            response_max_bytes,
            after: None,
            snapshot_done: false,
            finished: false,
            notified: None,
        })
    }
}

pub(crate) struct ExchangeGrantStream {
    publisher: Arc<ExchangeGrantPublisher>,
    subscription: codec::DecodedExchangeGrantSubscription,
    feed: Arc<Feed>,
    response_max_bytes: usize,
    after: Option<ExchangeStreamIdentity>,
    snapshot_done: bool,
    finished: bool,
    notified: Option<Pin<Box<tokio::sync::futures::OwnedNotified>>>,
}

impl ExchangeGrantStream {
    fn delta_page(&self) -> Vec<codec::DecodedExchangeStreamState> {
        let pending = self.feed.pending.lock().expect("exchange grant feed");
        let item = |(&stream, &facts)| codec::DecodedExchangeStreamState { stream, facts };
        match pending.delta_after {
            Some(after) => pending
                .facts
                .range((Excluded(after), Unbounded))
                .chain(pending.facts.range(..=after))
                .take(PAGE)
                .map(item)
                .collect(),
            None => pending.facts.iter().take(PAGE).map(item).collect(),
        }
    }

    fn encode_prefix(
        &self,
        snapshot: bool,
        states: &[codec::DecodedExchangeStreamState],
    ) -> Result<wire::ExchangeGrantBatch, Status> {
        let mut batch = wire::ExchangeGrantBatch {
            generation: self.feed.generation.get(),
            snapshot,
            snapshot_complete: snapshot && states.is_empty(),
            states: Vec::new(),
        };
        let mut bytes = batch.encoded_len();
        for state in states {
            let encoded = codec::encode_stream_state(*state);
            // ExchangeGrantBatch.states is repeated field 4. Count its tag
            // and length delimiter as well as the actual encoded message.
            let item = prost::encoding::message::encoded_len(4, &encoded);
            let Some(next) = bytes
                .checked_add(item)
                .filter(|n| *n <= self.response_max_bytes)
            else {
                break;
            };
            batch.states.push(encoded);
            bytes = next;
        }
        if bytes > self.response_max_bytes || (!states.is_empty() && batch.states.is_empty()) {
            return Err(Status::out_of_range(
                "exchange grant frame exceeds the control response limit",
            ));
        }
        codec::decode_grant_batch(
            &batch,
            self.subscription,
            FieldPath::root("exchange_grant_publication"),
        )
        .map_err(|_| failure_status(subscription_contract_failure()))?;
        Ok(batch)
    }

    fn publish(
        &mut self,
        snapshot: bool,
        states: &[codec::DecodedExchangeStreamState],
    ) -> Result<wire::ExchangeGrantBatch, Status> {
        let encoded = self.encode_prefix(snapshot, states);
        // Only commit the actual prefix, linearized with replacement. A
        // newer value of a selected key remains owed after this publication.
        let mut pending = self.feed.pending.lock().expect("exchange grant feed");
        if let Some(status) = pending.closed.clone() {
            self.finished = true;
            return Err(status);
        }
        let batch = encoded.inspect_err(|_| self.finished = true)?;
        let delivered = &states[..batch.states.len()];
        if snapshot {
            self.snapshot_done = batch.snapshot_complete;
            if let Some(last) = delivered.last() {
                self.after = Some(last.stream);
            }
        } else {
            for state in delivered {
                if pending.facts.get(&state.stream) == Some(&state.facts) {
                    pending.facts.remove(&state.stream);
                }
                pending.delta_after = Some(state.stream);
            }
        }
        drop(pending);
        crate::metrics::exchange_grant_event(if snapshot { "snapshot" } else { "delta" });
        Ok(batch)
    }
}

impl tokio_stream::Stream for ExchangeGrantStream {
    type Item = Result<wire::ExchangeGrantBatch, Status>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        if this.finished {
            return Poll::Ready(None);
        }
        loop {
            let closed = this
                .feed
                .pending
                .lock()
                .expect("exchange grant feed")
                .closed
                .clone();
            if let Some(status) = closed {
                this.finished = true;
                return Poll::Ready(Some(Err(status)));
            }
            if !this.snapshot_done {
                let page = this.publisher.endpoints.open_streams(
                    this.subscription.pair.sender,
                    this.after,
                    PAGE,
                );
                if page.len() > PAGE
                    || page.windows(2).any(|pair| pair[0].stream >= pair[1].stream)
                    || page
                        .first()
                        .is_some_and(|state| this.after.is_some_and(|after| state.stream <= after))
                {
                    this.finished = true;
                    return Poll::Ready(Some(Err(failure_status(subscription_contract_failure()))));
                }
                let states = page
                    .into_iter()
                    .map(|state| codec::DecodedExchangeStreamState {
                        stream: state.stream,
                        facts: state.facts,
                    })
                    .collect::<Vec<_>>();
                return Poll::Ready(Some(this.publish(true, &states)));
            }
            let states = this.delta_page();
            if !states.is_empty() {
                return Poll::Ready(Some(this.publish(false, &states)));
            }
            if this.notified.is_none() {
                this.notified = Some(Box::pin(Arc::clone(&this.feed.changed).notified_owned()));
            }
            match this
                .notified
                .as_mut()
                .expect("installed feed notification")
                .as_mut()
                .poll(cx)
            {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(()) => this.notified = None,
            }
        }
    }
}

fn corrupted_watch_table() -> ! {
    novarocks_process_stop::stop(
        novarocks_process_stop::Category::SharedCorruption,
        "exchange_grant_subscription",
        "shared exchange watch table poisoned",
    )
}

struct Watcher {
    wake: Arc<ExchangeGrantWake>,
    last: Option<ExchangeStreamFacts>,
    refused: Option<FailureFact>,
}

#[derive(Default)]
struct ClientWatches {
    entries: BTreeMap<ExchangeStreamIdentity, Watcher>,
    refused: Option<FailureFact>,
}

struct ClientPeer {
    #[cfg(test)]
    interrupt: Notify,
    destination: RuntimeEndpoint,
    pair: ExchangeProcessPair,
    watches: Mutex<ClientWatches>,
    generation: AtomicU64,
    stop: StopSource,
}

impl ClientPeer {
    fn apply(&self, generation: NonZeroU64, states: Vec<codec::DecodedExchangeStreamState>) {
        if self.stop.is_stopped() || self.generation.load(Ordering::Acquire) != generation.get() {
            return;
        }
        let mut wakes = Vec::new();
        {
            let mut watches = self
                .watches
                .lock()
                .unwrap_or_else(|_| corrupted_watch_table());
            for state in states {
                let Some(watcher) = watches.entries.get_mut(&state.stream) else {
                    continue;
                };
                if watcher.refused.is_some() {
                    continue;
                }
                let merged = merge_facts(watcher.last.unwrap_or_default(), state.facts);
                let notice = match merged {
                    Ok(facts) => {
                        watcher.last = Some(facts);
                        ExchangeGrantNotice::Facts(facts)
                    }
                    Err(fact) => {
                        watcher.refused = Some(fact);
                        ExchangeGrantNotice::Refused(fact)
                    }
                };
                wakes.push((Arc::clone(&watcher.wake), notice));
            }
        }
        for (wake, notice) in wakes {
            if self.stop.is_stopped() || self.generation.load(Ordering::Acquire) != generation.get()
            {
                break;
            }
            wake.deliver(notice);
        }
    }

    fn resynchronize_missing(
        &self,
        generation: NonZeroU64,
        seen: &BTreeSet<ExchangeStreamIdentity>,
    ) {
        let wakes = self
            .watches
            .lock()
            .unwrap_or_else(|_| corrupted_watch_table())
            .entries
            .iter()
            .filter(|(stream, watcher)| !seen.contains(stream) && watcher.refused.is_none())
            .map(|(_, watcher)| Arc::clone(&watcher.wake))
            .collect::<Vec<_>>();
        for wake in wakes {
            if self.stop.is_stopped() || self.generation.load(Ordering::Acquire) != generation.get()
            {
                break;
            }
            wake.deliver(ExchangeGrantNotice::Resynchronize);
        }
    }

    fn refuse_all(&self, fact: FailureFact) {
        let wakes = {
            let mut watches = self
                .watches
                .lock()
                .unwrap_or_else(|_| corrupted_watch_table());
            watches.refused = Some(fact);
            watches
                .entries
                .values_mut()
                .filter_map(|watcher| {
                    if watcher.refused.replace(fact).is_some() {
                        None
                    } else {
                        Some(Arc::clone(&watcher.wake))
                    }
                })
                .collect::<Vec<_>>()
        };
        for wake in wakes {
            if self.stop.is_stopped() {
                break;
            }
            wake.deliver(ExchangeGrantNotice::Refused(fact));
        }
    }
}

/// The generation counter belongs to this process-level client owner, rather
/// than a peer entry: removing the last watch never resets a reconnect to 1.
pub(crate) struct ExchangeGrantClients {
    launcher: ExchangeGrantLauncher,
    runtime: WorkerDataRuntime,
    timeout: Duration,
    generations: Arc<AtomicU64>,
    peers: Mutex<BTreeMap<WorkerProcessId, Arc<ClientPeer>>>,
}

impl ExchangeGrantClients {
    pub(crate) fn new(
        runtime: WorkerDataRuntime,
        timeout: Duration,
        launcher: ExchangeGrantLauncher,
    ) -> Arc<Self> {
        Arc::new(Self {
            launcher,
            runtime,
            timeout,
            generations: Arc::new(AtomicU64::new(0)),
            peers: Mutex::default(),
        })
    }

    pub(crate) fn watch(
        self: &Arc<Self>,
        destination: RuntimeEndpoint,
        stream: ExchangeStreamIdentity,
        wake: ExchangeGrantWake,
    ) -> Result<ExchangeGrantRegistration, FailureFact> {
        let watch = || self.watch_peer(destination, stream, wake);
        match self.runtime.transport_memory_observation() {
            Some(owner) => owner.run_service(watch),
            None => watch(),
        }
    }

    fn watch_peer(
        self: &Arc<Self>,
        destination: RuntimeEndpoint,
        stream: ExchangeStreamIdentity,
        wake: ExchangeGrantWake,
    ) -> Result<ExchangeGrantRegistration, FailureFact> {
        let sender = match self.runtime.rpc_trust().local_process_identity() {
            Some(novarocks_rpc_trust::RpcProcessIdentity::Worker(sender)) => sender,
            _ => return Err(exchange_failure(FailureClass::Data, 451)),
        };
        let pair = ExchangeProcessPair::for_stream(stream);
        if pair.sender != sender {
            return Err(exchange_failure(FailureClass::Data, 451));
        }
        let mut peers = self
            .peers
            .lock()
            .unwrap_or_else(|_| corrupted_watch_table());
        let stop = self.launcher.admission()?;
        let mut start = false;
        let peer = match peers.get(&pair.receiver) {
            Some(peer) if peer.destination != destination => {
                return Err(exchange_failure(FailureClass::Invariant, 452));
            }
            Some(peer) => Arc::clone(peer),
            None => {
                start = true;
                let peer = Arc::new(ClientPeer {
                    #[cfg(test)]
                    interrupt: Notify::new(),
                    destination,
                    pair,
                    watches: Mutex::default(),
                    generation: AtomicU64::new(0),
                    stop,
                });
                peers.insert(pair.receiver, Arc::clone(&peer));
                peer
            }
        };
        // Even when a stream is reinstalled on the same peer, its old
        // withdrawal may only remove the original registration.
        let wake = Arc::new(wake);
        let registration = Arc::downgrade(&wake);
        let replaced = {
            let mut watches = peer
                .watches
                .lock()
                .unwrap_or_else(|_| corrupted_watch_table());
            if let Some(fact) = watches.refused {
                return Err(fact);
            }
            if let Some(existing) = watches.entries.get_mut(&stream) {
                if let Some(fact) = existing.refused {
                    return Err(fact);
                }
                Some(std::mem::replace(&mut existing.wake, wake))
            } else {
                watches.entries.insert(
                    stream,
                    Watcher {
                        wake,
                        last: None,
                        refused: None,
                    },
                );
                None
            }
        };
        drop(peers);
        drop(replaced);
        let owner = Arc::downgrade(self);
        let installed = Arc::downgrade(&peer);
        let revoke = ExchangeGrantRegistration::new(move || {
            if let Some(clients) = owner.upgrade() {
                let forget = || clients.forget_peer_watch(stream, &installed, &registration);
                match clients.runtime.transport_memory_observation() {
                    Some(memory) => memory.run_service(forget),
                    None => forget(),
                }
            }
        });
        if start {
            self.launcher.submit(self, peer)?;
        }
        Ok(revoke)
    }

    fn forget_peer_watch(
        &self,
        stream: ExchangeStreamIdentity,
        installed: &Weak<ClientPeer>,
        registration: &Weak<ExchangeGrantWake>,
    ) {
        let receiver = stream.destination().worker_process_id();
        let mut peers = self
            .peers
            .lock()
            .unwrap_or_else(|_| corrupted_watch_table());
        let Some(peer) = peers.get(&receiver).cloned() else {
            return;
        };
        if !Weak::ptr_eq(&Arc::downgrade(&peer), installed) {
            return;
        }
        let (removed, empty) = {
            let mut watches = peer
                .watches
                .lock()
                .unwrap_or_else(|_| corrupted_watch_table());
            if !watches
                .entries
                .get(&stream)
                .is_some_and(|entry| Weak::ptr_eq(&Arc::downgrade(&entry.wake), registration))
            {
                return;
            }
            let removed = watches.entries.remove(&stream);
            (removed, watches.entries.is_empty())
        };
        if empty {
            peers.remove(&receiver);
        }
        drop(peers);
        drop(removed);
        if empty {
            peer.stop.request_stop();
        }
    }
}

impl Drop for ExchangeGrantClients {
    fn drop(&mut self) {
        for peer in self
            .peers
            .lock()
            .unwrap_or_else(|_| corrupted_watch_table())
            .values()
        {
            peer.stop.request_stop();
        }
    }
}

async fn reconnect_delay(peer: &ClientPeer) -> bool {
    tokio::select! {
        biased;
        _ = peer.stop.view().stopped() => false,
        _ = tokio::time::sleep(RECONNECT_BACKOFF) => true,
    }
}

/// Keeps one subscription to one peer until its last watch is gone. A watch
/// that joins or leaves only changes the table that incoming states are matched
/// against, so it never interrupts another query's grants. Only a lost
/// connection starts a new generation.
async fn run_client(
    runtime: WorkerDataRuntime,
    timeout: Duration,
    generations: Arc<AtomicU64>,
    peer: Arc<ClientPeer>,
) {
    #[cfg(test)]
    tokio::select! {
        biased;
        _ = peer.interrupt.notified() => panic!("injected subscription exit"),
        () = observe_peer(runtime, timeout, generations, peer.clone()) => {}
    }
    #[cfg(not(test))]
    observe_peer(runtime, timeout, generations, peer).await;
}

async fn observe_peer(
    runtime: WorkerDataRuntime,
    timeout: Duration,
    generations: Arc<AtomicU64>,
    peer: Arc<ClientPeer>,
) {
    while !peer.stop.is_stopped() {
        crate::metrics::exchange_grant_event("rebuild");
        let generation = match generations.try_update(Ordering::AcqRel, Ordering::Acquire, |old| {
            old.checked_add(1)
        }) {
            Ok(old) => NonZeroU64::new(old + 1).expect("checked nonzero generation"),
            Err(_) => {
                peer.refuse_all(exchange_failure(FailureClass::Resource, 454));
                return;
            }
        };
        peer.generation.store(generation.get(), Ordering::Release);
        let subscription = codec::DecodedExchangeGrantSubscription {
            pair: peer.pair,
            generation,
        };
        let client = RpcClient::new_backend_endpoint(
            runtime.clone(),
            peer.destination.rpc_endpoint().clone(),
            peer.pair.receiver,
        );
        let request = codec::encode_grant_subscription(subscription);
        let mut stream = match client
            .subscribe_exchange_grants_async(request, timeout, peer.stop.view())
            .await
        {
            Ok(stream) => stream,
            Err(status) => {
                if let Some(fact) = status_failure(&status) {
                    peer.refuse_all(fact);
                    return;
                }
                if !reconnect_delay(&peer).await {
                    return;
                }
                continue;
            }
        };
        let mut snapshot = true;
        let mut seen = BTreeSet::new();
        loop {
            let message = tokio::select! {
                biased;
                _ = peer.stop.view().stopped() => return,
                message = stream.message() => message,
            };
            let message = match message {
                Ok(Some(message)) => message,
                Ok(None) => break,
                Err(status) => {
                    if let Some(fact) = status_failure(&status) {
                        peer.refuse_all(fact);
                        return;
                    }
                    break;
                }
            };
            if message.generation < generation.get() {
                continue;
            }
            let batch = match codec::decode_grant_batch(
                &message,
                subscription,
                FieldPath::root("exchange_grant_batch"),
            ) {
                Ok(batch) => batch,
                Err(_) => {
                    peer.refuse_all(subscription_contract_failure());
                    return;
                }
            };
            if batch.snapshot != snapshot {
                peer.refuse_all(subscription_contract_failure());
                return;
            }
            if snapshot {
                let watches = peer
                    .watches
                    .lock()
                    .unwrap_or_else(|_| corrupted_watch_table());
                seen.extend(
                    batch
                        .states
                        .iter()
                        .filter(|state| watches.entries.contains_key(&state.stream))
                        .map(|state| state.stream),
                );
            }
            peer.apply(generation, batch.states);
            if batch.snapshot_complete {
                snapshot = false;
                peer.resynchronize_missing(generation, &seen);
                seen.clear();
            }
        }
        if !reconnect_delay(&peer).await {
            return;
        }
    }
}

#[cfg(test)]
pub(crate) mod tests;
