// SPDX-License-Identifier: Apache-2.0

//! Per-registration scheduling belongs to this loop, never to the published table.

use super::*;
use futures::future::{AbortHandle, Abortable};
use futures::stream::{FuturesUnordered, StreamExt};

#[derive(Clone, Eq, PartialEq)]
pub(super) struct Target {
    id: u64,
    channel: HeartbeatChannelGeneration,
}
impl From<&Registration> for Target {
    fn from(row: &Registration) -> Self {
        Self {
            id: row.id,
            channel: row.channel.clone(),
        }
    }
}

struct Schedule {
    target: Target,
    next: Instant,
    pending: Option<(u64, AbortHandle)>,
}

impl CoordinatorNodeManager {
    pub(super) async fn run_heartbeats(&self, instance: u64) {
        let mut targets = self.heartbeat_targets.subscribe();
        let mut schedules = BTreeMap::<RpcEndpoint, Schedule>::new();
        let mut pulls = FuturesUnordered::new();
        let mut sequence = 0u64;
        let mut refresh = true;
        loop {
            let now = Clock::now().into_std();
            if refresh {
                let current = targets.borrow_and_update().clone();
                schedules.retain(|endpoint, schedule| {
                    let keep = current.get(endpoint) == Some(&schedule.target);
                    if !keep && let Some((_, abort)) = schedule.pending.take() {
                        abort.abort();
                    }
                    keep
                });
                for (endpoint, target) in current.iter() {
                    schedules
                        .entry(endpoint.clone())
                        .or_insert_with(|| Schedule {
                            target: target.clone(),
                            next: now,
                            pending: None,
                        });
                }
                refresh = false;
            }
            let mut wake = None;
            for (endpoint, schedule) in &mut schedules {
                if schedule.pending.is_some() {
                    continue;
                }
                if schedule.next > now {
                    wake =
                        Some(wake.map_or(schedule.next, |other: Instant| other.min(schedule.next)));
                    continue;
                }
                sequence = sequence
                    .checked_add(1)
                    .expect("heartbeat request identity space");
                let probe = Probe {
                    endpoint: endpoint.clone(),
                    registration_id: schedule.target.id,
                    channel: schedule.target.channel.clone(),
                    instance,
                    sequence,
                };
                let (abort, registration) = AbortHandle::new_pair();
                schedule.pending = Some((sequence, abort));
                schedule.next = now + self.heartbeat_interval;
                let read = (self.heartbeat_probe)(endpoint.clone(), probe.channel.clone());
                pulls.push(async move { (probe, Abortable::new(read, registration).await) });
            }
            tokio::select! {
                _ = targets.changed() => refresh = true,
                _ = super::supervision::sleep_until(wake) => {},
                Some((probe, result)) = pulls.next(), if !pulls.is_empty() => {
                    if let Some(schedule) = schedules.get_mut(&probe.endpoint)
                        && schedule.pending.as_ref().is_some_and(|(seq, _)| *seq == probe.sequence) {
                        schedule.pending = None;
                        if let Ok(reply) = result && !self.report(Event::Heartbeat(probe, Box::new(reply))) {
                            return;
                        }
                    }
                }
            }
        }
    }
}
