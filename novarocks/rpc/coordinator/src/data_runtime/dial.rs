// SPDX-License-Identifier: Apache-2.0

//! One role-owned job per cold slot. Dropping a waiter releases only that
//! caller's interest. Closing the row wakes all waiters after the pool lock.

use super::*;
use novarocks_rpc_transport::rpc_lane::CONNECT_DEADLINE_MS;
use std::time::Duration;
use tokio::sync::{Notify, watch};

pub(super) struct PendingDial {
    pub(super) generation: Arc<DialGeneration>,
    // The only sender lives in the row. Closing it after the transition
    // carries no Channel, so a slow waiter cannot pin retired IO.
    done: watch::Sender<()>,
}

pub(crate) enum ChannelRoute {
    Ready(CachedRpcChannel),
    Dial(Box<DialSelection>),
}

pub(crate) struct DialSelection {
    pub(crate) wait: DialWait,
    pub(crate) job: Option<DialJob>,
}

pub(crate) struct DialWait {
    slot: RpcChannelSlot,
    generation: Arc<DialGeneration>,
    done: watch::Receiver<()>,
}

pub(crate) struct DialJob {
    pub(crate) slot: RpcChannelSlot,
    pub(crate) deadline: Instant,
    channels: Arc<Mutex<ChannelPools>>,
    ready: Arc<Notify>,
    generation: Arc<DialGeneration>,
    #[cfg(novarocks_dev_controls)]
    probe: Option<novarocks_dev_controls::scope::ControlCancellation>,
    finished: bool,
}

impl WorkerCalls {
    pub(crate) fn channel_route(&self, key: &RpcChannelKey) -> Result<ChannelRoute, String> {
        let mut channels = self.channels.lock();
        let pool = channels.pool(key)?;
        let slot = pool.select_slot(key);
        if let Some(RpcChannelCacheRow::Ready(channel)) = &pool.rows[slot.index] {
            return Ok(ChannelRoute::Ready(channel.clone()));
        }
        Ok(ChannelRoute::Dial(Box::new(self.reserve_dial(pool, slot))))
    }

    #[cfg(test)]
    pub(crate) fn reserve_test_dial(&self, slot: RpcChannelSlot) -> Result<DialSelection, String> {
        let mut channels = self.channels.lock();
        let pool = channels.pool(&slot.key)?;
        Ok(self.reserve_dial(pool, slot))
    }

    // Design: ADR-0360 (docs/adr/ADR-0360-own-rpc-dials-in-the-pool-and-clean-up-dispatched-nodes.md)
    pub(super) fn reserve_dial(&self, pool: &mut LanePool, slot: RpcChannelSlot) -> DialSelection {
        let row = &mut pool.rows[slot.index];
        let (generation, done, job) = match row {
            Some(RpcChannelCacheRow::Ready(_)) => unreachable!("ready slot returned directly"),
            Some(RpcChannelCacheRow::Dialing(pending)) => {
                (pending.generation.clone(), pending.done.subscribe(), None)
            }
            None => {
                let deadline = Instant::now() + Duration::from_millis(CONNECT_DEADLINE_MS);
                let generation = Arc::new(DialGeneration {
                    retired: AtomicBool::new(false),
                    failure: OnceLock::new(),
                });
                let (sender, done) = watch::channel(());
                *row = Some(RpcChannelCacheRow::Dialing(PendingDial {
                    generation: generation.clone(),
                    done: sender,
                }));
                let job = DialJob {
                    slot: slot.clone(),
                    deadline,
                    channels: self.channels.clone(),
                    ready: self.rpc_ready.clone(),
                    generation: generation.clone(),
                    #[cfg(novarocks_dev_controls)]
                    probe: self.subscription_scope.clone(),
                    finished: false,
                };
                (generation, done, Some(job))
            }
        };
        DialSelection {
            wait: DialWait {
                slot,
                generation,
                done,
            },
            job,
        }
    }
}

impl DialWait {
    pub(crate) async fn acquire(
        mut self,
        runtime: &WorkerCalls,
    ) -> Result<CachedRpcChannel, ChannelAcquisitionError> {
        let _ = self.done.changed().await;
        self.result(runtime)
    }

    pub(crate) fn result(
        &self,
        runtime: &WorkerCalls,
    ) -> Result<CachedRpcChannel, ChannelAcquisitionError> {
        if let Some(error) = self.generation.failure.get() {
            return Err(error.clone());
        }
        runtime
            .cached_channel(&self.slot)
            .filter(|channel| Arc::ptr_eq(channel.generation(), &self.generation))
            .ok_or_else(|| {
                ChannelAcquisitionError::retryable_network(
                    "RPC dial generation retired before ready",
                )
            })
    }

    #[cfg(test)]
    pub(crate) fn slot(&self) -> &RpcChannelSlot {
        &self.slot
    }

    #[cfg(test)]
    pub(crate) fn is_retired(&self) -> bool {
        self.generation.retired.load(Ordering::Acquire)
    }
}

impl DialJob {
    pub(crate) fn is_retired(&self) -> bool {
        self.slot.key.peer_retired() || self.generation.retired.load(Ordering::Acquire)
    }

    pub(crate) async fn retired(&self) {
        loop {
            let changed = self.ready.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            if self.is_retired() {
                return;
            }
            changed.await;
        }
    }

    pub(crate) fn expired() -> ChannelAcquisitionError {
        ChannelAcquisitionError::retryable_network("RPC connection deadline expired")
    }

    pub(crate) fn finish(mut self, result: Result<RpcLaneChannel, ChannelAcquisitionError>) {
        self.settle(result);
    }

    fn settle(&mut self, result: Result<RpcLaneChannel, ChannelAcquisitionError>) {
        // Construct and destroy all transport objects outside the pool lock.
        let candidate = result.map(|channel| CachedRpcChannel {
            original: Arc::new(CachedRpcChannelBody {
                #[cfg(novarocks_dev_controls)]
                probe: self.probe.clone(),
                channel,
                slot: self.slot.clone(),
                generation: self.generation.clone(),
            }),
        });
        let mut channels = self.channels.lock();
        self.finished = true;
        let key = &self.slot.key;
        let admitted = !channels.closed && channels.admits_key(key) && !self.is_retired();
        let Some(pool) = channels.pools.get_mut(key) else {
            return;
        };
        let Some(row) = pool.rows.get_mut(self.slot.index) else {
            return;
        };
        let Some(RpcChannelCacheRow::Dialing(pending)) = row else {
            return;
        };
        if !Arc::ptr_eq(&pending.generation, &self.generation) {
            return;
        }
        // Selection, last-waiter departure and retirement race at this
        // receiver count. A later caller can join only after this transition.
        let wanted = pending.done.receiver_count() != 0;
        let completed = row.take();
        let base = coordinator_lane_connections(key.lane);
        let extension = key.is_subscription() && self.slot.index >= base;
        let mut retired = None;
        if !admitted {
            self.generation.retired.store(true, Ordering::Release);
        } else if let Err(error) = &candidate {
            self.fail(error.clone());
        } else if Instant::now() >= self.deadline {
            self.fail(Self::expired());
        } else if !wanted {
            self.generation.retired.store(true, Ordering::Release);
        } else if let Ok(channel) = &candidate {
            *row = Some(RpcChannelCacheRow::Ready(channel.clone()));
            if extension {
                retired = pool.retire_idle(self.slot.index);
            }
        }
        if extension {
            pool.trim_idle_slots(base);
        }
        #[cfg(novarocks_dev_controls)]
        let published = extension && (retired.is_some() || !self.is_retired());
        drop(channels);
        #[cfg(novarocks_dev_controls)]
        if published && let Ok(channel) = &candidate {
            channel.record_pool_event("expanded");
            if retired.is_some() {
                channel.record_pool_event("contracted");
            }
        }
        drop(completed);
        self.ready.notify_waiters();
        drop(retired);
    }

    fn fail(&self, error: ChannelAcquisitionError) {
        self.generation
            .failure
            .set(error)
            .expect("single dial result");
        self.generation.retired.store(true, Ordering::Release);
    }
}

impl Drop for DialJob {
    fn drop(&mut self) {
        if !self.finished {
            self.settle(Err(ChannelAcquisitionError::LocalInternal(
                "RPC connection job exited before publication".into(),
            )));
        }
    }
}

#[cfg(test)]
impl DialSelection {
    pub(crate) fn publish(
        self,
        runtime: &WorkerCalls,
        channel: RpcLaneChannel,
    ) -> Result<CachedRpcChannel, ChannelAcquisitionError> {
        self.job.expect("cold position").finish(Ok(channel));
        self.wait.result(runtime)
    }
}
