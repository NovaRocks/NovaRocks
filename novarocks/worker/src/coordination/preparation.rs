// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

//! Admission order is process-wide. Taking an entry for compilation and
//! withdrawing it are mutually exclusive operations on the same queue.
use super::ports::{PreparationFailure, PreparationRollback, PreparedTask};
use crate::TaskPreparationLimits;
use novarocks_execution_types::TaskIdentity;
use std::{
    collections::VecDeque,
    panic::{AssertUnwindSafe, catch_unwind},
    sync::{Arc, Condvar, Mutex},
    task::{Context, Poll},
    thread,
    time::{Duration, Instant},
};
use tokio::sync::oneshot;

type Compile = Box<dyn FnOnce() -> Result<Arc<dyn PreparedTask>, PreparationFailure> + Send>;
pub(super) enum Preparation {
    Ready(Arc<dyn PreparedTask>),
    Failed(Box<PreparationFailure>),
    Withdrawn(Compile),
    Closed(Compile),
    Panicked,
}
struct Entry {
    task: TaskIdentity,
    queued: Instant,
    bytes: u64,
    compile: Compile,
    reply: oneshot::Sender<Preparation>,
}

#[derive(Default)]
struct State {
    closed: bool,
    waiting: VecDeque<Entry>,
    waiting_bytes: u64,
    running: usize,
    retained_bytes: u64,
    disposing: usize,
    withdrawn: u64,
    exited: u64,
    #[cfg(novarocks_dev_controls)]
    paused: bool,
}

#[derive(Default)]
pub(crate) struct Queue {
    state: Mutex<State>,
    changed: Condvar,
}
#[derive(Default, Debug, Clone, Copy)]
pub(crate) struct Usage {
    pub waiting: usize,
    pub waiting_bytes: u64,
    pub running: usize,
    pub retained_bytes: u64,
    pub disposing: usize,
    pub withdrawn: u64,
    pub exited: u64,
    pub oldest: Duration,
}

// Failed installation can still own a kernel. Count it until the job
// finishes rollback, independently of the thread available for another Task.
struct PendingRollback {
    queue: Arc<Queue>,
    bytes: u64,
}
impl Drop for PendingRollback {
    fn drop(&mut self) {
        let mut state = self.queue.state.lock().expect("preparation queue");
        state.disposing -= 1;
        state.retained_bytes -= self.bytes;
        state.exited += 1;
    }
}

/// The bytes return after the rolled-back resources are gone.
struct HeldRollback {
    rollback: Box<dyn PreparationRollback>,
    _held: PendingRollback,
}
impl PreparationRollback for HeldRollback {
    fn poll_rollback(&mut self, cx: &mut Context<'_>) -> Poll<()> {
        self.rollback.poll_rollback(cx)
    }
}

impl Queue {
    pub(super) fn enqueue(
        &self,
        task: TaskIdentity,
        bytes: u64,
        compile: Compile,
        reply: oneshot::Sender<Preparation>,
    ) {
        let mut state = self.state.lock().expect("preparation queue");
        if state.closed {
            drop(state);
            let _ = reply.send(Preparation::Closed(compile));
            return;
        }
        state.waiting.push_back(Entry {
            task,
            queued: Instant::now(),
            bytes,
            compile,
            reply,
        });
        state.waiting_bytes += bytes;
        drop(state);
        self.changed.notify_one();
    }
    pub(super) fn withdraw(&self, task: TaskIdentity) {
        let mut state = self.state.lock().expect("preparation queue");
        if let Some(i) = state.waiting.iter().position(|e| e.task == task) {
            let Entry {
                bytes,
                compile,
                reply,
                ..
            } = state.waiting.remove(i).expect("waiting task");
            state.waiting_bytes -= bytes;
            state.withdrawn += 1;
            drop(state);
            let _ = reply.send(Preparation::Withdrawn(compile));
        }
    }
    pub fn usage(&self) -> Usage {
        let state = self.state.lock().expect("preparation queue");
        Usage {
            waiting: state.waiting.len(),
            waiting_bytes: state.waiting_bytes,
            running: state.running,
            withdrawn: state.withdrawn,
            exited: state.exited,
            retained_bytes: state.retained_bytes,
            disposing: state.disposing,
            oldest: state
                .waiting
                .front()
                .map_or(Duration::ZERO, |e| e.queued.elapsed()),
        }
    }
    #[cfg(novarocks_dev_controls)]
    pub(crate) fn pause(&self, paused: bool) {
        self.state.lock().expect("preparation queue").paused = paused;
        self.changed.notify_all();
    }
    fn take(&self) -> Option<Entry> {
        let mut state = self.state.lock().expect("preparation queue");
        loop {
            #[cfg(novarocks_dev_controls)]
            let paused = state.paused && !state.closed;
            #[cfg(not(novarocks_dev_controls))]
            let paused = false;
            if !paused && let Some(entry) = state.waiting.pop_front() {
                state.waiting_bytes -= entry.bytes;
                state.running += 1;
                state.retained_bytes += entry.bytes;
                return Some(entry);
            }
            if state.closed {
                return None;
            }
            state = self.changed.wait(state).expect("preparation queue");
        }
    }
    fn serve(self: Arc<Self>) {
        while let Some(Entry {
            compile,
            reply,
            bytes,
            ..
        }) = self.take()
        {
            let mut result = match catch_unwind(AssertUnwindSafe(compile)) {
                Ok(Ok(prepared)) => Preparation::Ready(prepared),
                Ok(Err(error)) => Preparation::Failed(Box::new(error)),
                Err(_) => Preparation::Panicked,
            };
            let mut state = self.state.lock().expect("preparation queue");
            state.running -= 1;
            if let Preparation::Failed(failure) = &mut result
                && let Some(rollback) = failure.rollback.take()
            {
                state.disposing += 1;
                let held = PendingRollback {
                    queue: self.clone(),
                    bytes,
                };
                failure.rollback = Some(Box::new(HeldRollback {
                    rollback,
                    _held: held,
                }));
            } else {
                state.exited += 1;
                state.retained_bytes -= bytes;
            }
            drop(state);
            let _ = reply.send(result);
        }
    }
    fn close(&self) {
        self.state.lock().expect("preparation queue").closed = true;
        self.changed.notify_all();
    }
}
pub(crate) struct Pool {
    pub queue: Arc<Queue>,
    threads: Vec<thread::JoinHandle<()>>,
}
impl Pool {
    pub fn start(limits: TaskPreparationLimits) -> std::io::Result<Self> {
        let mut pool = Self {
            queue: Arc::default(),
            threads: vec![],
        };
        for index in 0..limits.workers() {
            let queue = pool.queue.clone();
            #[expect(
                clippy::disallowed_methods,
                reason = "Worker service threads are owned by Pool and joined at shutdown after Task jobs exit."
            )]
            let handle = thread::Builder::new()
                .name(format!("task-preparation-{index}"))
                .spawn(move || queue.serve())?;
            pool.threads.push(handle);
        }
        Ok(pool)
    }
    /// Called off the coordination runtime after the last executing Task.
    pub fn join(mut self) {
        self.queue.close();
        for thread in self.threads.drain(..) {
            if thread.join().is_err() {
                tracing::error!("Task preparation thread panicked");
            }
        }
    }
}
impl Drop for Pool {
    fn drop(&mut self) {
        self.queue.close();
    }
}

#[cfg(test)]
mod tests;
