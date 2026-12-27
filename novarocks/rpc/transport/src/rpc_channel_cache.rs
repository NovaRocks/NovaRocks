// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information regarding
// copyright ownership. The ASF licenses this file to you under the
// Apache License, Version 2.0 (the "License"); you may not use this
// file except in compliance with the License. You may obtain a copy at
// http://www.apache.org/licenses/LICENSE-2.0
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! A single dial per active peer, endpoint and traffic group. A published
//! channel survives through its users and any notified but unpolled waiters.
use std::collections::{BTreeMap, HashMap};
use std::future::Future;
use std::io;
use std::pin::Pin;
use std::sync::{Arc, Mutex, Weak};
use std::task::{Context, Poll, Waker};

use crate::rpc_channel_identity::InlineRpcChannelIdentity as Key;
use crate::rpc_lane::RpcLaneChannel;

#[derive(Default)]
struct State {
    generation: u64,
    entries: HashMap<Key, Entry>,
}

#[expect(
    clippy::large_enum_variant,
    reason = "Ready is the persistent state. Keep the channel inline to publish into the existing entry without another allocation."
)]
enum Phase {
    Connecting,
    Ready(RpcLaneChannel),
    Failed,
}
struct Entry {
    generation: u64,
    phase: Phase,
    waiters: BTreeMap<u64, Option<Waker>>,
    users: Weak<ChannelUse>,
}
impl Entry {
    fn notifications(&mut self) -> Vec<Waker> {
        self.waiters.values_mut().filter_map(Option::take).collect()
    }
    fn channel(&mut self, core: &Arc<Core>, key: Key) -> RpcLaneChannel {
        let Phase::Ready(channel) = &self.phase else {
            unreachable!()
        };
        let mut result = channel.clone();
        result.cache_use = Some(self.users.upgrade().unwrap_or_else(|| {
            let active = Arc::new(ChannelUse {
                core: Arc::downgrade(core),
                key,
                generation: self.generation,
            });
            self.users = Arc::downgrade(&active);
            active
        }));
        result
    }
}
impl State {
    fn take_idle(&mut self, key: Key, generation: u64) -> Option<Entry> {
        let entry = self.entries.get(&key)?;
        if entry.generation == generation
            && entry.waiters.is_empty()
            && entry.users.strong_count() == 0
            && !matches!(entry.phase, Phase::Connecting)
        {
            self.entries.remove(&key)
        } else {
            None
        }
    }
}

#[derive(Default)]
struct Core {
    state: Mutex<State>,
}

// Only escaped aliases and their original response holders carry this marker.
// The cache's own channel has no marker and cannot keep its row alive.
pub(crate) struct ChannelUse {
    core: Weak<Core>,
    key: Key,
    generation: u64,
}
impl Drop for ChannelUse {
    fn drop(&mut self) {
        if let Some(core) = self.core.upgrade() {
            let retired = core
                .state
                .lock()
                .expect("channel-cache lock")
                .take_idle(self.key, self.generation);
            drop(retired);
        }
    }
}

#[derive(Clone, Default)]
pub struct RpcChannelCache {
    core: Arc<Core>,
}
impl RpcChannelCache {
    #[cfg(any(test, novarocks_dev_controls))]
    pub fn same_cache(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.core, &other.core)
    }

    #[cfg(any(test, novarocks_dev_controls))]
    pub fn remove(&self, key: Key) -> Option<RpcLaneChannel> {
        let entry = self.core.state.lock().unwrap().entries.remove(&key)?;
        assert!(entry.waiters.is_empty());
        match entry.phase {
            Phase::Ready(channel) => Some(channel),
            _ => unreachable!(),
        }
    }

    pub fn acquire(&self, identity: Key) -> Acquire {
        Acquire {
            cache: self.clone(),
            identity,
            registration: None,
        }
    }
}

pub enum Election {
    Ready(RpcLaneChannel),
    Leader(Leader),
}
pub struct Acquire {
    cache: RpcChannelCache,
    identity: Key,
    registration: Option<(u64, u64)>,
}
impl Acquire {
    fn unregister(&mut self) {
        let Some((generation, waiter)) = self.registration.take() else {
            return;
        };
        let retired = {
            let mut state = self.cache.core.state.lock().expect("channel-cache lock");
            let Some(entry) = state.entries.get_mut(&self.identity) else {
                return;
            };
            if entry.generation != generation {
                return;
            }
            let waker = entry.waiters.remove(&waiter);
            (waker, state.take_idle(self.identity, generation))
        };
        drop(retired);
    }
}
impl Drop for Acquire {
    fn drop(&mut self) {
        self.unregister();
    }
}
impl Future for Acquire {
    type Output = io::Result<Election>;
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let me = self.get_mut();
        // RawWaker callbacks may reenter the cache.
        let mut incoming = Some(cx.waker().clone());
        let mut retired = None;
        let key = me.identity;
        let outcome = {
            let mut state = me.cache.core.state.lock().expect("channel-cache lock");
            if let Some(entry) = state.entries.get_mut(&key) {
                if me.registration.is_some_and(|(g, _)| g != entry.generation) {
                    Poll::Ready(Err(io::ErrorKind::ConnectionAborted.into()))
                } else {
                    match entry.phase {
                        Phase::Ready(_) => {
                            Poll::Ready(Ok(Election::Ready(entry.channel(&me.cache.core, key))))
                        }
                        Phase::Failed => Poll::Ready(Err(io::ErrorKind::ConnectionAborted.into())),
                        Phase::Connecting => {
                            let waiter = match me.registration {
                                Some((_, waiter)) => waiter,
                                None => {
                                    let id = match entry.waiters.last_key_value() {
                                        Some((&last, _)) => last
                                            .checked_add(1)
                                            .ok_or(io::ErrorKind::InvalidInput)?,
                                        None => 0,
                                    };
                                    me.registration = Some((entry.generation, id));
                                    id
                                }
                            };
                            retired = entry.waiters.insert(waiter, incoming.take());
                            Poll::Pending
                        }
                    }
                }
            } else if me.registration.is_some() {
                Poll::Ready(Err(io::ErrorKind::ConnectionAborted.into()))
            } else {
                let generation = state
                    .generation
                    .checked_add(1)
                    .ok_or(io::ErrorKind::InvalidInput)?;
                state
                    .entries
                    .try_reserve(1)
                    .map_err(|_| io::ErrorKind::OutOfMemory)?;
                state.generation = generation;
                state.entries.insert(
                    key,
                    Entry {
                        generation,
                        phase: Phase::Connecting,
                        waiters: BTreeMap::new(),
                        users: Weak::new(),
                    },
                );
                Poll::Ready(Ok(Election::Leader(Leader {
                    cache: me.cache.clone(),
                    entry: key,
                    generation,
                    completed: false,
                })))
            }
        };
        drop(retired);
        drop(incoming);
        if outcome.is_ready() {
            me.unregister();
        }
        outcome
    }
}

#[cfg(test)]
mod tests;

pub struct Leader {
    cache: RpcChannelCache,
    entry: Key,
    generation: u64,
    completed: bool,
}
impl Leader {
    pub fn publish(mut self, channel: RpcLaneChannel) -> io::Result<RpcLaneChannel> {
        let (notifications, user) = {
            let mut state = self.cache.core.state.lock().expect("channel-cache lock");
            let entry = state
                .entries
                .get_mut(&self.entry)
                .ok_or(io::ErrorKind::InvalidInput)?;
            if entry.generation != self.generation || !matches!(entry.phase, Phase::Connecting) {
                return Err(io::ErrorKind::InvalidInput.into());
            }
            entry.phase = Phase::Ready(channel);
            self.completed = true;
            (
                entry.notifications(),
                entry.channel(&self.cache.core, self.entry),
            )
        };
        notify(notifications);
        Ok(user)
    }
}
impl Drop for Leader {
    fn drop(&mut self) {
        if self.completed {
            return;
        }
        let notifications = {
            let mut state = self.cache.core.state.lock().expect("channel-cache lock");
            let Some(entry) = state.entries.get_mut(&self.entry) else {
                return;
            };
            if entry.generation != self.generation || !matches!(entry.phase, Phase::Connecting) {
                return;
            }
            entry.phase = Phase::Failed;
            let notifications = entry.notifications();
            state.take_idle(self.entry, self.generation);
            notifications
        };
        notify(notifications);
    }
}

fn notify(notifications: Vec<Waker>) {
    let unwinding = std::thread::panicking();
    let mut first_panic = None;
    for waker in notifications {
        if let Err(payload) =
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| waker.wake()))
            && first_panic.is_none()
        {
            first_panic = Some(payload);
        }
    }
    if !unwinding && let Some(payload) = first_panic {
        std::panic::resume_unwind(payload);
    }
}
