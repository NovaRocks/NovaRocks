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

//! Single-flight expansion for the long observation pool.
use super::*;
use novarocks_native_adapter::rpc_lane::ReservedRpcCall;

#[cfg(novarocks_dev_controls)]
impl CachedRpcChannel {
    pub(in crate::rpc) fn record_pool_event(&self, event: &str) {
        let slot = self.slot();
        if let RpcChannelPeer::Process(backend) = &slot.key.peer
            && self
                .original
                .probe
                .as_ref()
                .is_some_and(|scope| scope.is_active())
        {
            eprintln!(
                "{} backend={backend} event={event} slot={}",
                novarocks_observation_markers::SUBSCRIPTION_POOL_EVENT,
                slot.index
            );
        }
    }
}

pub(in crate::rpc) enum SubscriptionRoute {
    Ready(CachedRpcChannel),
    Dial(Box<RpcDialReservation>, Vec<CachedRpcChannel>),
}

/// Keep idle extensions while a caller is choosing a slot or qualifying a call.
pub(in crate::rpc) struct SubscriptionOpening<'a> {
    runtime: &'a CoordinatorDataRuntime,
    key: RpcChannelKey,
    pool: Arc<()>,
}

impl CoordinatorDataRuntime {
    pub(in crate::rpc) fn open_subscription(
        &self,
        key: RpcChannelKey,
    ) -> Result<SubscriptionOpening<'_>, ChannelAcquisitionError> {
        debug_assert!(key.lane == CoordinatorRpcLane::Observation && !key.short_read);
        let mut channels = self
            .channels
            .lock()
            .expect("coordinator RPC channel cache lock");
        let pool = channels
            .pool(&key)
            .map_err(ChannelAcquisitionError::retryable_network)?;
        pool.opening += 1;
        Ok(SubscriptionOpening {
            runtime: self,
            key,
            pool: pool.identity.clone(),
        })
    }
}

impl SubscriptionOpening<'_> {
    pub(in crate::rpc) fn route(&self) -> Result<SubscriptionRoute, ChannelAcquisitionError> {
        let mut channels = self
            .runtime
            .channels
            .lock()
            .expect("coordinator RPC channel cache lock");
        let pool = channels
            .pools
            .get_mut(&self.key)
            .filter(|p| Arc::ptr_eq(&p.identity, &self.pool))
            .ok_or_else(|| {
                ChannelAcquisitionError::retryable_network("subscription pool retired")
            })?;
        let base = coordinator_lane_connections(self.key.lane);
        let mut cold = None;
        let mut dialing = None;
        for offset in 0..pool.rows.len() {
            let i = (offset + pool.next) % pool.rows.len();
            match &pool.rows[i] {
                Some(RpcChannelCacheRow::Ready(c)) if c.channel().available_streams() > 0 => {
                    pool.next = (i + 1) % pool.rows.len();
                    return Ok(SubscriptionRoute::Ready(c.clone()));
                }
                Some(RpcChannelCacheRow::Dialing(_)) => dialing = Some(i),
                None if cold.is_none_or(|old| old >= base && i < base) => cold = Some(i),
                _ => {}
            }
        }
        let index = dialing.or(cold).unwrap_or_else(|| {
            pool.rows.push(None);
            pool.rows.len() - 1
        });
        let slot = RpcChannelSlot {
            key: self.key.clone(),
            index,
        };
        let dial = self
            .runtime
            .reserve_dial(pool, slot)
            .map_err(ChannelAcquisitionError::retryable_network)?;
        let siblings = pool
            .rows
            .iter()
            .filter_map(|row| match row {
                Some(RpcChannelCacheRow::Ready(c)) => Some(c.clone()),
                _ => None,
            })
            .collect();
        Ok(SubscriptionRoute::Dial(Box::new(dial), siblings))
    }

    pub(in crate::rpc) fn bind(
        &self,
        channel: &CachedRpcChannel,
        call: &mut ReservedRpcCall,
    ) -> Result<(), ChannelAcquisitionError> {
        let channels = self
            .runtime
            .channels
            .lock()
            .expect("coordinator RPC channel cache lock");
        if !matches!(channels.row(channel.slot()),Some(RpcChannelCacheRow::Ready(c)) if Arc::ptr_eq(c.generation(),channel.generation()))
        {
            return Err(ChannelAcquisitionError::retryable_network(
                "subscription generation retired before submission",
            ));
        }
        drop(channels);
        if channel.slot().index >= coordinator_lane_connections(self.key.lane) {
            call.retain_until_stream_exit(ExtensionExit {
                channels: Arc::downgrade(&self.runtime.channels),
                slot: channel.slot().clone(),
                generation: channel.generation().clone(),
            });
        }
        Ok(())
    }
}

impl LanePool {
    fn trim_idle_slots(&mut self, base: usize) {
        while self.rows.len() > base && self.rows.last().is_some_and(Option::is_none) {
            self.rows.pop();
        }
        self.next %= self.rows.len();
    }

    fn retire_idle(&mut self, index: usize) -> Option<RpcChannelCacheRow> {
        if self.opening != 0 {
            return None;
        }
        let row = self.rows.get_mut(index)?;
        let RpcChannelCacheRow::Ready(c) = row.as_ref()? else {
            return None;
        };
        if c.channel().available_streams() != c.channel().stream_limit() {
            return None;
        }
        c.generation().retired.store(true, Ordering::Release);
        row.take()
    }
}

struct ExtensionExit {
    channels: std::sync::Weak<Mutex<ChannelPools>>,
    slot: RpcChannelSlot,
    generation: Arc<DialGeneration>,
}
impl Drop for ExtensionExit {
    fn drop(&mut self) {
        let Some(channels) = self.channels.upgrade() else {
            return;
        };
        let mut cache = channels.lock().expect("coordinator RPC channel cache lock");
        let Some(pool) = cache.pools.get_mut(&self.slot.key) else {
            return;
        };
        if !matches!(pool.rows.get(self.slot.index),Some(Some(row)) if Arc::ptr_eq(row.generation(),&self.generation))
        {
            return;
        }
        let retired = pool.retire_idle(self.slot.index);
        if retired.is_some() {
            pool.trim_idle_slots(coordinator_lane_connections(self.slot.key.lane));
        }
        drop(cache);
        #[cfg(novarocks_dev_controls)]
        if let Some(RpcChannelCacheRow::Ready(channel)) = &retired {
            channel.record_pool_event("contracted");
        }
        drop(retired);
    }
}
impl Drop for SubscriptionOpening<'_> {
    fn drop(&mut self) {
        let mut cache = self
            .runtime
            .channels
            .lock()
            .expect("coordinator RPC channel cache lock");
        let Some(pool) = cache.pools.get_mut(&self.key) else {
            return;
        };
        if !Arc::ptr_eq(&pool.identity, &self.pool) {
            return;
        }
        pool.opening -= 1;
        if pool.opening != 0 {
            return;
        }
        let base = coordinator_lane_connections(self.key.lane);
        let retired = (base..pool.rows.len())
            .filter_map(|i| pool.retire_idle(i))
            .collect::<Vec<_>>();
        pool.trim_idle_slots(base);
        drop(cache);
        #[cfg(novarocks_dev_controls)]
        for row in &retired {
            if let RpcChannelCacheRow::Ready(channel) = row {
                channel.record_pool_event("contracted");
            }
        }
        drop(retired);
    }
}
