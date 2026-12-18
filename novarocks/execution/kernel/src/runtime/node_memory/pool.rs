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

//! Converts the pool's nonblocking signal into execution readiness.

use super::{MemoryNotification, MemoryWake, Observable, VersionSignal};
use novarocks_memory::{MemoryPool, PoolDecreaseWait};
use novarocks_memory::{MemoryTrackingContext, MemoryTrackingObservation};
use std::sync::atomic::{AtomicU64, Ordering};
use std::{collections::BTreeMap, sync::Mutex};
use std::{future::Future, io, os::unix::net::UnixDatagram, sync::Arc};

pub(super) struct PoolAvailability {
    pool: Arc<MemoryPool>,
    signal: Arc<VersionSignal>,
    tasks: TaskSignals,
}

impl PoolAvailability {
    pub(super) fn prepare(pool: Arc<MemoryPool>) -> io::Result<(Self, PoolNotificationPump)> {
        let receiver = pool.take_decrease_receiver().ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::AlreadyExists,
                "memory pool receiver already taken",
            )
        })?;
        receiver.set_nonblocking(true)?;
        let signal = Arc::new(VersionSignal::new(pool.decrease_version()));
        let tasks = TaskSignals::default();
        let pump = PoolNotificationPump {
            dispatch: Dispatch {
                pool: pool.clone(),
                signal: signal.clone(),
                tasks: tasks.clone(),
            },
            receiver,
        };
        Ok((
            Self {
                pool,
                signal,
                tasks,
            },
            pump,
        ))
    }

    pub(super) fn watch_task(&self, context: &MemoryTrackingContext) -> TaskPoolWait {
        assert!(self.owns(context.query().pool()));
        let ticket = self.pool.register_decrease_wait();
        let key = context.task_key();
        let mut tasks = self.tasks.lock().expect("memory Task waits");
        let entry = tasks.entry(key).or_insert_with(|| TaskSignal {
            observation: context.task_observation(),
            source: Arc::default(),
            holders: 0,
        });
        entry.holders += 1;
        TaskPoolWait {
            tasks: self.tasks.clone(),
            source: entry.source.clone(),
            key,
            _ticket: ticket,
        }
    }

    pub(super) fn owns(&self, pool: &MemoryPool) -> bool {
        std::ptr::eq(&*self.pool, pool)
    }

    pub(super) fn watch(&self) -> PoolMemoryWait {
        let ticket = self.pool.register_decrease_wait();
        let notification = self.signal.bookmark();
        let version = self.pool.decrease_version();
        PoolMemoryWait {
            pool: self.pool.clone(),
            notification,
            version,
            _ticket: ticket,
        }
    }
}

/// One original request's registration. An abandoned or cancelled request
/// drops it; observing readiness does not consume another request's signal.
#[must_use]
pub struct PoolMemoryWait {
    pool: Arc<MemoryPool>,
    notification: MemoryNotification,
    version: u64,
    _ticket: PoolDecreaseWait,
}

impl PoolMemoryWait {
    pub fn decrease_version(&self) -> u64 {
        self.version
    }

    pub fn notification(&self) -> MemoryNotification {
        self.notification.clone()
    }

    pub fn has_decreased(&self) -> bool {
        self.pool.decrease_version() != self.version || self.notification.is_ready()
    }
}

// Only Tasks with outstanding operations need a scheduling endpoint.
// The passive observation pins the key, never the Task's resources.
type TaskSignals = Arc<Mutex<BTreeMap<usize, TaskSignal>>>;
struct TaskSignal {
    observation: MemoryTrackingObservation,
    source: Arc<TaskWakeSource>,
    holders: usize,
}

#[must_use]
pub(crate) struct TaskPoolWait {
    tasks: TaskSignals,
    source: Arc<TaskWakeSource>,
    key: usize,
    _ticket: PoolDecreaseWait,
}

impl TaskPoolWait {
    pub(crate) fn source(&self) -> &Arc<TaskWakeSource> {
        &self.source
    }

    pub(crate) fn notification(&self) -> MemoryNotification {
        MemoryNotification::new(&self.source.observable)
    }
}

// One pump publishes this Task's notifications. Remember the last generation
// of each cause, so neither a previous registration nor a later notification
// can supply a stale guarantee flag to a driver waking up now.
#[derive(Default)]
pub(crate) struct TaskWakeSource {
    observable: Arc<Observable>,
    capacity: AtomicU64,
    guarantee: AtomicU64,
}

impl TaskWakeSource {
    fn record(&self, available: bool, restored: bool) {
        let next = self.observable.generation().wrapping_add(1);
        if available {
            self.capacity.store(next, Ordering::Release);
        }
        if restored {
            self.guarantee.store(next, Ordering::Release);
        }
    }

    pub(crate) fn reason(
        &self,
        source: &Arc<Observable>,
        observed: u64,
        current: u64,
    ) -> MemoryWake {
        if !Arc::ptr_eq(source, &self.observable) || current <= observed {
            return MemoryWake::Other;
        }
        let capacity = self.capacity.load(Ordering::Acquire);
        let guarantee = self.guarantee.load(Ordering::Acquire);
        if capacity == current && guarantee <= observed {
            MemoryWake::Capacity
        } else if guarantee == current && capacity <= observed {
            MemoryWake::Guarantee
        } else {
            MemoryWake::Other
        }
    }
}

impl Drop for TaskPoolWait {
    fn drop(&mut self) {
        let mut tasks = self.tasks.lock().expect("memory Task waits");
        let entry = tasks.get_mut(&self.key).expect("registered memory wait");
        entry.holders -= 1;
        if entry.holders == 0 {
            tasks.remove(&self.key);
        }
    }
}

struct Dispatch {
    pool: Arc<MemoryPool>,
    signal: Arc<VersionSignal>,
    tasks: TaskSignals,
}

impl Dispatch {
    fn publish(&self) {
        let version = self.pool.decrease_version();
        let hints = self.pool.take_task_guarantee_hints();
        let available = !self.pool.is_full()
            && version
                != self
                    .signal
                    .version
                    .load(std::sync::atomic::Ordering::Acquire);
        if !hints && !available {
            return;
        }
        // A hint can precede publication of its version. Consume it even
        // when an earlier datagram already covered the global watermark.
        let wakes: Vec<_> = self
            .tasks
            .lock()
            .expect("memory Task waits")
            .values()
            .filter(|entry| {
                let restored = hints
                    && entry.observation.take_guarantee_hint()
                    && entry.observation.accounted_bytes()
                        < MemoryTrackingContext::TASK_GUARANTEE_BYTES;
                if available || restored {
                    entry.source.record(available, restored);
                }
                available || restored
            })
            .map(|entry| entry.source.observable.clone())
            .collect();
        if available {
            self.signal.publish(version);
        }
        for observable in wakes {
            observable.notify_observers();
        }
    }
}

/// The worker supervisor owns this single receiver and its actual exit.
#[must_use]
pub struct PoolNotificationPump {
    dispatch: Dispatch,
    receiver: UnixDatagram,
}

impl PoolNotificationPump {
    #[cfg(test)]
    pub(crate) fn dispatch(&self) {
        self.dispatch.publish();
    }

    pub async fn run_until(self, shutdown: impl Future<Output = ()>) -> io::Result<()> {
        let socket = tokio::net::UnixDatagram::from_std(self.receiver)?;
        let mut message = [0; 1];
        tokio::pin!(shutdown);
        loop {
            tokio::select! {
                biased;
                _ = &mut shutdown => return Ok(()),
                received = socket.recv(&mut message) => {
                    received?;
                    self.dispatch.publish();
                }
            }
        }
    }
}
