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

//! A role's password computations run on dedicated threads. A request owns its
//! inputs until it can transfer them together with one physical worker slot.

use std::{
    panic::{AssertUnwindSafe, catch_unwind},
    sync::{Arc, Mutex, mpsc},
    thread::{self, JoinHandle},
};

use novarocks_http_access::AuthenticationError;
use tokio::sync::{Semaphore, oneshot};
use tokio_util::task::TaskTracker;

type Work = Box<dyn FnOnce() + Send>;

pub struct ComputePool {
    slots: Arc<Semaphore>,
    sender: Mutex<Option<mpsc::SyncSender<Work>>>,
    workers: Mutex<Vec<JoinHandle<()>>>,
    live: TaskTracker,
}

impl ComputePool {
    pub fn new(threads: usize) -> Result<Self, String> {
        Self::with_observation(threads, None)
    }

    #[expect(
        clippy::disallowed_methods,
        reason = "The role owns and joins these fixed authentication threads on shutdown and failed startup."
    )]
    pub(crate) fn with_observation(
        threads: usize,
        observation: Option<novarocks_memory::LaneShards>,
    ) -> Result<Self, String> {
        if threads == 0 || threads > Semaphore::MAX_PERMITS {
            return Err("CPU supply cannot be represented by the authentication semaphore".into());
        }
        let (sender, receiver) = mpsc::sync_channel::<Work>(threads);
        let receiver = Arc::new(Mutex::new(receiver));
        let mut pool = Self {
            slots: Arc::new(Semaphore::new(threads)),
            sender: Mutex::new(Some(sender)),
            workers: Mutex::new(Vec::new()),
            live: TaskTracker::new(),
        };
        for index in 0..threads {
            let receiver = receiver.clone();
            let live = pool.live.token();
            let observation = observation.clone();
            let worker = thread::Builder::new()
                .name(format!("http-auth-{index}"))
                .spawn(move || {
                    let _live = live;
                    novarocks_memory::attribution::roles::enter_registered_thread_role(
                        "management_http",
                    );
                    loop {
                        // Only the handoff is serial. Do not hold the receiver
                        // mutex during computation, including a job's Drop.
                        let work = receiver.lock().expect("authentication receiver").recv();
                        let Ok(work) = work else { break };
                        let run = || match &observation {
                            Some(owner) => owner.run_service(work),
                            None => work(),
                        };
                        if catch_unwind(AssertUnwindSafe(run)).is_err() {
                            tracing::error!("HTTP authentication computation panicked");
                        }
                    }
                })
                .map_err(|error| format!("start authentication worker: {error}"))?;
            pool.workers
                .get_mut()
                .expect("authentication workers")
                .push(worker);
        }
        Ok(pool)
    }

    pub async fn run<T: Send + 'static>(
        &self,
        compute: impl FnOnce() -> T + Send + 'static,
    ) -> Result<T, AuthenticationError> {
        let slots = self.slots.clone();
        let slot = slots
            .clone()
            .acquire_owned()
            .await
            .map_err(|_| AuthenticationError::Unavailable)?;
        let (reply, result) = oneshot::channel();
        let work = Box::new(move || {
            let _slot = slot;
            if !reply.is_closed() && !slots.is_closed() {
                // A caller going away after this point cannot return the slot
                // early. Sending to a dropped receiver discards the result.
                let _ = reply.send(compute());
            }
        });
        self.sender
            .lock()
            .expect("authentication submission")
            .as_ref()
            .ok_or(AuthenticationError::Unavailable)?
            .try_send(work)
            .map_err(|_| AuthenticationError::Unavailable)?;
        result.await.map_err(|_| AuthenticationError::Unavailable)
    }

    fn close(&self) {
        self.slots.close();
        self.sender
            .lock()
            .expect("authentication submission")
            .take();
        self.live.close();
    }

    fn join(&self) {
        for worker in self
            .workers
            .lock()
            .expect("authentication workers")
            .drain(..)
        {
            if worker.join().is_err() {
                tracing::error!("HTTP authentication worker panicked");
            }
        }
    }

    pub async fn shutdown(&self) {
        self.close();
        self.live.wait().await;
        self.join();
    }
}

impl Drop for ComputePool {
    fn drop(&mut self) {
        self.close();
        self.join();
    }
}

#[cfg(test)]
mod tests;
