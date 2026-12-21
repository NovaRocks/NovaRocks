// SPDX-License-Identifier: Apache-2.0

use std::num::NonZeroUsize;
use std::time::Duration;

use tokio::runtime::{Builder, Handle, Runtime};
use tokio::task::JoinHandle;

/// Owned by the synchronous server entry point, separately for each role.
pub struct CoordinationRuntime(Runtime);

impl CoordinationRuntime {
    pub fn new(
        threads: NonZeroUsize,
        stack_bytes: usize,
        initialize_thread: impl Fn() + Send + Sync + 'static,
    ) -> std::io::Result<Self> {
        Builder::new_multi_thread()
            .worker_threads(threads.get())
            .thread_name("novarocks-coordination")
            .thread_stack_size(stack_bytes)
            .on_thread_start(initialize_thread)
            .enable_all()
            .build()
            .map(Self)
    }

    pub fn executor(&self) -> CoordinationExecutor {
        CoordinationExecutor(JobExecutor(self.0.handle().clone()))
    }

    pub fn shutdown_timeout(self, remaining: Duration) {
        self.0.shutdown_timeout(remaining);
    }
}

/// Execution resource for registration through a JobScope. Provides neither
/// direct spawning nor access to the underlying runtime.
#[derive(Clone)]
pub struct JobExecutor(pub(crate) Handle);

impl JobExecutor {
    pub fn data(runtime: Handle) -> Self {
        Self(runtime)
    }
}

/// The role owns each root's join and supervises the root outside its own set.
#[derive(Clone)]
pub struct CoordinationExecutor(JobExecutor);

impl CoordinationExecutor {
    /// Bind a fixture to the test's controlled clock and executor.
    #[cfg(feature = "test-support")]
    pub fn for_test(handle: Handle) -> Self {
        Self(JobExecutor(handle))
    }

    pub fn worker_threads(&self) -> usize {
        self.jobs().0.metrics().num_workers()
    }

    pub fn jobs(&self) -> &JobExecutor {
        &self.0
    }

    pub fn transport(&self) -> TransportExecutor {
        TransportExecutor(self.0.clone())
    }

    #[expect(
        clippy::disallowed_methods,
        reason = "The role owns the service supervisor and receives its only join."
    )]
    pub fn spawn_supervisor<F>(&self, supervisor: F) -> JoinHandle<F::Output>
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static,
    {
        self.0.0.spawn(supervisor)
    }
}

/// One role-selected executor for a physical connection group and its RPC jobs.
#[derive(Clone)]
pub struct TransportExecutor(JobExecutor);

impl TransportExecutor {
    pub fn data(runtime: Handle) -> Self {
        Self(JobExecutor::data(runtime))
    }

    pub fn jobs(&self) -> &JobExecutor {
        &self.0
    }

    /// Only the transport host can install the returned join in its original custody.
    #[expect(
        clippy::disallowed_methods,
        reason = "The transport host installs and retires the original join for this job."
    )]
    pub fn spawn_owned<F>(&self, job: F) -> JoinHandle<F::Output>
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static,
    {
        self.0.0.spawn(job)
    }

    #[expect(
        clippy::disallowed_methods,
        reason = "The connection reservation owns the initial dial and returns its join to the caller."
    )]
    pub fn spawn_dial<F>(&self, dial: F) -> JoinHandle<F::Output>
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static,
    {
        self.0.0.spawn(dial)
    }

    #[expect(
        clippy::disallowed_methods,
        reason = "The transport library owns the driver lifetime through its channel."
    )]
    pub fn drive(&self, driver: impl Future<Output = ()> + Send + 'static) {
        drop(self.0.0.spawn(driver));
    }
}
