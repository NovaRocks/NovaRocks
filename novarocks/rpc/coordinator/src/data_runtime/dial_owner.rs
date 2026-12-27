// SPDX-License-Identifier: Apache-2.0

//! The original role owns the set. Callers may register but cannot keep it alive.

use std::sync::{Arc, Weak};

use novarocks_coordination_runtime::{JobExit, JobScope, TransportExecutor, WaitStatus};
use novarocks_rpc_codec::rpc::CoordinatorRpcLane;
use parking_lot::Mutex;
use tokio::time::Instant;

type Dials = JobScope<CoordinatorRpcLane, ()>;
type Open = Mutex<Option<Dials>>;

pub struct DialOwner {
    open: Arc<Open>,
    draining: Open,
}

#[derive(Clone)]
pub(crate) struct DialRegistration(Weak<Open>);

fn observe((lane, result): JobExit<CoordinatorRpcLane, ()>) {
    // The generation settles locally even on an unpolled drop. Do not turn
    // a job failure into another connection attempt or a peer failure.
    if let Err(error) = result {
        tracing::warn!(?lane, %error, "RPC connection job exited abnormally");
    }
}

impl DialOwner {
    pub(super) fn new() -> (Self, DialRegistration) {
        let jobs = JobScope::new(|mut original| {
            // On exceptional role teardown, reap available results and retain
            // unjoined work with the process, never abort it via JoinSet drop.
            while let Some(exit) = original.try_next() {
                observe(exit);
            }
            if !original.is_empty() {
                std::mem::forget(original);
            }
        });
        let open = Arc::new(Mutex::new(Some(jobs)));
        let registration = DialRegistration(Arc::downgrade(&open));
        (
            Self {
                open,
                draining: Mutex::new(None),
            },
            registration,
        )
    }

    pub async fn drain_until(&mut self, deadline: Instant) -> Result<(), String> {
        let jobs = self.draining.get_mut().get_or_insert_with(|| {
            self.open
                .lock()
                .take()
                .expect("only the role closes dial registration")
        });
        match jobs.wait_until(deadline, observe).await {
            WaitStatus::Drained => Ok(()),
            WaitStatus::Pending(count) => Err(format!(
                "{count} Coordinator RPC connection jobs still active at shutdown deadline"
            )),
        }
    }
}

impl DialRegistration {
    /// A rejected future is returned after releasing the registry lock so
    /// its generation can settle under the unrelated pool lock.
    pub(crate) fn register<F>(
        &self,
        executor: &TransportExecutor,
        lane: CoordinatorRpcLane,
        dial: F,
    ) -> Result<(), F>
    where
        F: Future<Output = ()> + Send + 'static,
    {
        let Some(open) = self.0.upgrade() else {
            return Err(dial);
        };
        let mut failures = Vec::new();
        let registered = {
            let mut guard = open.lock();
            let Some(jobs) = guard.as_mut() else {
                return Err(dial);
            };
            while let Some(exit) = jobs.try_next() {
                if exit.1.is_err() {
                    failures.push(exit);
                }
            }
            jobs.spawn(executor.jobs(), lane, dial)
        };
        failures.into_iter().for_each(observe);
        registered.map_err(|(_, dial)| dial)
    }
}

#[cfg(test)]
mod tests;
