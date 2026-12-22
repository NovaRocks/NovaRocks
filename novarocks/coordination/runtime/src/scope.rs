// SPDX-License-Identifier: Apache-2.0

// Design: ADR-0355 (docs/adr/ADR-0355-supervise-role-coordination-separately-from-query-execution.md)
use std::collections::HashMap;

use novarocks_resource_api::stop::{StopSource, StopToken};
use tokio::task::{AbortHandle, Id, JoinError, JoinSet};
use tokio::time::{Instant, timeout_at};

use crate::JobExecutor;

/// An exit includes the original identity even if the job never ran.
pub type JobExit<K, T> = (K, Result<T, JoinError>);

#[derive(Debug, PartialEq, Eq)]
pub enum WaitStatus {
    Drained,
    Pending(usize),
}

/// Withdrawal is restricted to work the owner has classified as disposable.
/// The scope still has to collect the job's exit.
pub struct ReadAbort(AbortHandle);

impl ReadAbort {
    pub fn abort(&self) {
        self.0.abort();
    }
}

/// Original jobs, including completed but uncollected results. A receiving
/// owner can continue waiting but cannot add jobs or reset the deadline.
#[must_use = "The receiver must retain or drain the original jobs"]
pub struct OutstandingJobs<K, T> {
    jobs: JoinSet<T>,
    keys: HashMap<Id, K>,
    stop: StopSource,
    deadline: Option<Instant>,
}

impl<K, T: 'static> OutstandingJobs<K, T> {
    pub fn len(&self) -> usize {
        self.keys.len()
    }

    pub fn is_empty(&self) -> bool {
        self.keys.is_empty()
    }

    pub fn deadline(&self) -> Option<Instant> {
        self.deadline
    }

    pub fn stop_token(&self) -> StopToken {
        self.stop.view()
    }

    /// The deadline is fixed before notifying any observer, even a reentrant one.
    pub fn close(&mut self, deadline: Instant) {
        self.deadline = Some(self.deadline.map_or(deadline, |old| old.min(deadline)));
        self.stop.request_stop();
    }

    /// Cancellation safe. No await separates removing the job and its identity.
    pub async fn next(&mut self) -> Option<JobExit<K, T>> {
        let exit = self.jobs.join_next_with_id().await?;
        Some(self.remove(exit))
    }

    pub fn try_next(&mut self) -> Option<JobExit<K, T>> {
        let exit = self.jobs.try_join_next_with_id()?;
        Some(self.remove(exit))
    }

    fn remove(&mut self, exit: Result<(Id, T), JoinError>) -> JobExit<K, T> {
        let (id, result) = match exit {
            Ok((id, output)) => (id, Ok(output)),
            Err(error) => (error.id(), Err(error)),
        };
        let key = self
            .keys
            .remove(&id)
            .expect("every collected job was registered");
        (key, result)
    }

    /// Deliver each result before awaiting the next one. Dropping this wait
    /// cannot lose a batch of exits already removed from the set.
    pub async fn wait_until(
        &mut self,
        deadline: Instant,
        mut observe: impl FnMut(JobExit<K, T>),
    ) -> WaitStatus {
        self.close(deadline);
        let until = self.deadline.expect("closed scope has a deadline");
        while !self.is_empty() {
            match timeout_at(until, self.next()).await {
                Ok(Some(exit)) => observe(exit),
                Ok(None) => unreachable!("registered job missing from the join set"),
                Err(_) => return WaitStatus::Pending(self.len()),
            }
        }
        WaitStatus::Drained
    }
}

type Handoff<K, T> = Box<dyn FnOnce(OutstandingJobs<K, T>) + Send>;

/// Single-writer launch and collection authority. The handoff must synchronously
/// keep the complete original set on unwind, without starting another observer.
pub struct JobScope<K, T> {
    original: OutstandingJobs<K, T>,
    handoff: Option<Handoff<K, T>>,
}

impl<K, T> Default for OutstandingJobs<K, T> {
    fn default() -> Self {
        Self {
            jobs: JoinSet::new(),
            keys: HashMap::new(),
            stop: StopSource::new(),
            deadline: None,
        }
    }
}

impl<K, T: Send + 'static> JobScope<K, T> {
    pub fn new(handoff: impl FnOnce(OutstandingJobs<K, T>) + Send + 'static) -> Self {
        Self {
            original: OutstandingJobs::default(),
            handoff: Some(Box::new(handoff)),
        }
    }

    pub fn stop_token(&self) -> StopToken {
        self.original.stop_token()
    }

    pub fn is_empty(&self) -> bool {
        self.original.is_empty()
    }

    pub fn len(&self) -> usize {
        self.original.len()
    }

    pub fn deadline(&self) -> Option<Instant> {
        self.original.deadline()
    }

    pub fn close(&mut self, deadline: Instant) {
        self.original.close(deadline);
    }

    /// Collect an already finished job without parking the registering caller.
    pub fn try_next(&mut self) -> Option<JobExit<K, T>> {
        self.original.try_next()
    }

    pub async fn next(&mut self) -> Option<JobExit<K, T>> {
        self.original.next().await
    }

    pub async fn wait_until(
        &mut self,
        deadline: Instant,
        observe: impl FnMut(JobExit<K, T>),
    ) -> WaitStatus {
        self.original.wait_until(deadline, observe).await
    }

    /// Transfer the sole waiting authority without running the emergency handoff.
    pub fn into_jobs(mut self) -> OutstandingJobs<K, T> {
        std::mem::take(&mut self.original)
    }

    pub fn spawn<F>(&mut self, executor: &JobExecutor, key: K, future: F) -> Result<(), (K, F)>
    where
        F: Future<Output = T> + Send + 'static,
    {
        self.register(executor, key, future).map(drop)
    }

    pub fn spawn_read<F>(
        &mut self,
        executor: &JobExecutor,
        key: K,
        future: F,
    ) -> Result<ReadAbort, (K, F)>
    where
        F: Future<Output = T> + Send + 'static,
    {
        self.register(executor, key, future).map(ReadAbort)
    }

    #[expect(
        clippy::disallowed_methods,
        reason = "Only the exclusive scope can register and collect this job under the caller's original authority."
    )]
    fn register<F>(
        &mut self,
        executor: &JobExecutor,
        key: K,
        future: F,
    ) -> Result<AbortHandle, (K, F)>
    where
        F: Future<Output = T> + Send + 'static,
    {
        if self.original.deadline.is_some() {
            return Err((key, future));
        }
        let job = self.original.jobs.spawn_on(future, &executor.0);
        assert!(self.original.keys.insert(job.id(), key).is_none());
        Ok(job)
    }

    /// The caller must have obtained its original blocking admission first.
    #[expect(
        clippy::disallowed_methods,
        reason = "Retain the admitted blocking job and its identity until actual exit."
    )]
    pub fn spawn_blocking<F>(
        &mut self,
        executor: &JobExecutor,
        key: K,
        job: F,
    ) -> Result<(), (K, F)>
    where
        F: FnOnce() -> T + Send + 'static,
    {
        if self.original.deadline.is_some() {
            return Err((key, job));
        }
        let job = self.original.jobs.spawn_blocking_on(job, &executor.0);
        assert!(self.original.keys.insert(job.id(), key).is_none());
        Ok(())
    }
}

impl<K, T> Drop for JobScope<K, T> {
    fn drop(&mut self) {
        if !self.original.keys.is_empty() {
            let handoff = self.handoff.take().expect("scope hands off only once");
            handoff(std::mem::take(&mut self.original));
        }
    }
}

#[cfg(test)]
mod tests;
