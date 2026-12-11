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

use super::{MemoryNotification, VersionSignal};
use novarocks_memory::{MemoryPool, PoolDecreaseWait};
use std::{future::Future, io, os::unix::net::UnixDatagram, sync::Arc};

pub(super) struct PoolAvailability {
    pool: Arc<MemoryPool>,
    signal: Arc<VersionSignal>,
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
        let pump = PoolNotificationPump {
            pool: pool.clone(),
            signal: signal.clone(),
            receiver,
        };
        Ok((Self { pool, signal }, pump))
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

/// The worker supervisor owns this single receiver and its actual exit.
#[must_use]
pub struct PoolNotificationPump {
    pool: Arc<MemoryPool>,
    signal: Arc<VersionSignal>,
    receiver: UnixDatagram,
}

impl PoolNotificationPump {
    pub async fn run_until(self, shutdown: impl Future<Output = ()>) -> io::Result<()> {
        self.run_until_with(shutdown, || {}).await
    }

    pub async fn run_until_with(
        self,
        shutdown: impl Future<Output = ()>,
        after_decrease: impl Fn(),
    ) -> io::Result<()> {
        let socket = tokio::net::UnixDatagram::from_std(self.receiver)?;
        let mut message = [0; 1];
        tokio::pin!(shutdown);
        loop {
            tokio::select! {
                biased;
                _ = &mut shutdown => return Ok(()),
                received = socket.recv(&mut message) => {
                    received?;
                    self.signal.publish(self.pool.decrease_version());
                    after_decrease();
                }
            }
        }
    }
}
