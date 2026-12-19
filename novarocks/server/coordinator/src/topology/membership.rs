// SPDX-License-Identifier: Apache-2.0

//! The only writer. Each turn expires old registrations before accepting an
//! event, then publishes one complete view before acknowledging the caller.

use super::supervision::Service;
use super::*;

pub(super) enum Event {
    Register {
        endpoint: RpcEndpoint,
        announcer: WorkerProcessId,
        reply: oneshot::Sender<Result<(), String>>,
    },
    Started(Service, u64),
    Heartbeat(Probe, Box<HeartbeatReply>),
    Manifest {
        instance: u64,
        source: ManifestSource,
        result: Result<VerifiedCatalogManifest, String>,
    },
}

// Design: ADR-0355 (docs/adr/ADR-0355-supervise-role-coordination-separately-from-query-execution.md)
pub(super) struct Membership<'a> {
    owner: &'a CoordinatorNodeManager,
    pub(super) state: TopologyState,
    heartbeat: u64,
    manifest: u64,
}

impl<'a> Membership<'a> {
    pub(super) fn new(owner: &'a CoordinatorNodeManager) -> Self {
        Self {
            owner,
            state: (**owner.published.borrow()).clone(),
            heartbeat: 0,
            manifest: 0,
        }
    }

    pub(super) async fn run(mut self, mut incoming: mpsc::UnboundedReceiver<Event>) {
        self.publish(false, false);
        loop {
            let expiry = self
                .state
                .registrations
                .values()
                .map(Registration::expires_at)
                .min();
            let event = tokio::select! {
                _ = super::supervision::sleep_until(expiry) => None,
                event = incoming.recv() => Some(event.expect("membership retains the sender")),
            };
            let now = Clock::now().into_std();
            self.expire(now);
            if let Some(event) = event {
                self.accept(event, now);
            }
        }
    }

    fn accept(&mut self, event: Event, now: Instant) {
        match event {
            Event::Register {
                endpoint,
                announcer,
                reply,
            } => {
                let _ = reply.send(self.register(endpoint, announcer, now));
            }
            Event::Started(Service::Heartbeat, instance) => self.heartbeat = instance,
            Event::Started(Service::Manifest, instance) => self.manifest = instance,
            Event::Started(Service::Membership, _) => {
                unreachable!("membership cannot be restarted")
            }
            Event::Heartbeat(probe, reply) => self.complete_probe(&probe, *reply),
            Event::Manifest {
                instance,
                source,
                result,
            } => {
                if instance != self.manifest {
                    return;
                }
                match result {
                    Ok(manifest) => self.publish_catalog_manifest(&source, manifest),
                    Err(error) => tracing::debug!(process_id=%source.process_id, %error,
                        "Worker catalog manifest pull did not complete"),
                }
            }
        }
    }

    pub(super) fn register(
        &mut self,
        endpoint: RpcEndpoint,
        announcer: WorkerProcessId,
        now: Instant,
    ) -> Result<(), String> {
        if self.owner.stop.borrow().is_some() {
            return Err("coordinator topology is stopping".into());
        }
        let state = &mut self.state;
        if let Some(message) = &state.terminal_error {
            return Err(message.clone());
        }
        if let Some(row) = state.registrations.get_mut(&endpoint) {
            row.last_announce = now;
            row.last_announcer = announcer;
            row.publish_process_observation();
        } else {
            let id = state.next_registration_id;
            state.next_registration_id = id
                .checked_add(1)
                .ok_or("coordinator registration identity space is exhausted")?;
            let channel = HeartbeatChannelGeneration::new();
            if let Some(channels) = &self.owner.rpc_channels {
                channels.register_heartbeat_channel(&endpoint, &channel);
            }
            state.registrations.insert(
                endpoint,
                Registration {
                    id,
                    last_announce: now,
                    last_announcer: announcer,
                    retired: BTreeSet::new(),
                    last_retired_responder: None,
                    channel,
                    sequence: 0,
                    completed: None,
                    process: None,
                    heartbeat_ms: None,
                    heartbeat_result: None,
                    failures: 0,
                    last_error: None,
                },
            );
        }
        self.publish(false, false);
        Ok(())
    }

    pub(super) fn expire(&mut self, now: Instant) {
        let state = &mut self.state;
        let expired = state
            .registrations
            .iter()
            .filter(|(_, row)| now >= row.expires_at())
            .map(|(endpoint, _)| endpoint.clone())
            .collect::<Vec<_>>();
        if expired.is_empty() {
            return;
        }
        let before = revision_members(state);
        for endpoint in expired {
            let mut row = state.registrations.remove(&endpoint).unwrap();
            if let Some(mut process) = row.process.take() {
                release_endpoint(&mut state.endpoint_owners, &endpoint, &mut process);
                process
                    .observation
                    .publish(row.expires_at(), WorkerProcessObservation::Unobservable);
            }
            row.channel.retire();
            if let Some(channels) = &self.owner.rpc_channels {
                channels.invalidate_heartbeat_channel(row.channel, false);
            }
        }
        let _ = advance_if_membership_changed(state, before);
        self.publish(false, true);
    }

    pub(super) fn complete_probe(&mut self, probe: &Probe, reply: HeartbeatReply) {
        let state = &mut self.state;
        if state.terminal_error.is_some() || probe.instance != self.heartbeat {
            return;
        }
        let Some(row) = state.registrations.get_mut(&probe.endpoint) else {
            return;
        };
        let receipt = (probe.instance, probe.sequence);
        if row.id != probe.registration_id
            || row.channel != probe.channel
            || row.completed >= Some(receipt)
        {
            return;
        }
        row.completed = Some(receipt);
        row.sequence = row
            .sequence
            .checked_add(1)
            .expect("registration heartbeat sequence space");
        let HeartbeatReply { outcome, channel } = reply;
        let outcome = match outcome {
            Ok(outcome) => outcome,
            Err(error) => {
                // The scheduler has already cleared its pending read. No
                // remote evidence or memory membership has changed.
                tracing::error!(endpoint=?probe.endpoint, error=%error.0, "Local heartbeat driver failed");
                self.publish(false, false);
                return;
            }
        };
        let prior_memory = row.memory_member();
        let before = revision_members(state);
        let mut row = state.registrations.remove(&probe.endpoint).unwrap();
        let effect = self.owner.apply_heartbeat(state, probe, &mut row, outcome);
        if let Some(channels) = &self.owner.rpc_channels {
            match effect {
                ProbeEffect::RetiredResponder => {
                    if let Some(acquired) = &channel {
                        channels.discard_heartbeat_response_channel(acquired);
                    }
                }
                ProbeEffect::Replaced(old) => channels.invalidate_peer(old),
                ProbeEffect::None => {}
            }
        }
        row.publish_process_observation();
        row.refresh_memory_membership();
        let memory_changed = prior_memory != row.memory_member();
        state.registrations.insert(probe.endpoint.clone(), row);
        let _ = advance_if_membership_changed(state, before);
        self.publish(matches!(effect, ProbeEffect::Replaced(_)), memory_changed);
    }

    pub(super) fn publish(&self, replaced: bool, memory_changed: bool) {
        let state = &self.state;
        let service = self.owner;
        let previous = service.published.send_replace(Arc::new(state.clone()));
        let changed = state.revision != previous.revision;
        publish_worker_topology_metrics(metrics_snapshot(state));
        if changed {
            service.placement_revision.send_replace(state.revision);
        }
        if changed || replaced {
            service
                .process_epoch
                .send_modify(|epoch| *epoch = epoch.saturating_add(1));
        }
        if memory_changed {
            service.memory_changes.send_replace(());
        }
        let heartbeats = state
            .registrations
            .iter()
            .map(|(endpoint, row)| (endpoint.clone(), Target::from(row)))
            .collect();
        let manifests = state
            .registrations
            .iter()
            .filter_map(|(endpoint, row)| {
                Some((endpoint.clone(), ManifestSource::from_registration(row)?))
            })
            .collect();
        publish_targets(&service.heartbeat_targets, heartbeats);
        publish_targets(&service.manifest_targets, manifests);
    }
}

fn publish_targets<T: Eq>(target: &watch::Sender<Arc<T>>, next: T) {
    if **target.borrow() != next {
        target.send_replace(Arc::new(next));
    }
}
