// SPDX-License-Identifier: Apache-2.0

// Design: ADR-0340 (docs/adr/ADR-0340-query-failure-isolation-and-bounded-waits.md)
//! The process supervisor never drives a role shutdown or waits on a
//! Tokio timer. A blocked listener, executor, or the entire blocking pool
//! cannot prevent receipt of the original absolute stop deadline.
use novarocks_coordination_runtime::{CoordinationExecutor, CoordinationRuntime};
use novarocks_node_management::role_stop::{FinalStop, RoleStop};
use std::{sync::mpsc, time::Instant};
use tokio::runtime::Runtime;

use novarocks_execution::runtime::termination::Termination;
use novarocks_worker::WorkerLocalActivity;

enum Update {
    CoordinatorBound(FinalStop, Termination),
    WorkerBound(FinalStop, WorkerLocalActivity),
    CoordinatorFinished(bool),
    WorkerFinished(bool),
    Done(ProcessRuntimes, anyhow::Result<()>),
}

#[derive(Clone)]
pub(crate) struct RoleEvents(mpsc::Sender<Update>);

impl RoleEvents {
    pub(crate) fn observe_coordinator(&self, stop: &mut RoleStop, termination: Termination) {
        let events = self.0.clone();
        stop.report_to(move |window| {
            let _ = events.send(Update::CoordinatorBound(window, termination.clone()));
        });
    }
    pub(crate) fn observe_worker(&self, stop: &mut RoleStop, activity: WorkerLocalActivity) {
        let events = self.0.clone();
        stop.report_to(move |window| {
            let _ = events.send(Update::WorkerBound(window, activity.clone()));
        });
    }

    pub(crate) fn worker_finished(&self, failed: bool) {
        let _ = self.0.send(Update::WorkerFinished(failed));
    }
    pub(crate) fn coordinator_finished(&self, failed: bool) {
        let _ = self.0.send(Update::CoordinatorFinished(failed));
    }
}

#[derive(Default)]
struct ShutdownWindows {
    coordinator: Option<(FinalStop, Termination)>,
    worker: Option<(FinalStop, WorkerLocalActivity)>,
    failed: bool,
}

impl ShutdownWindows {
    fn coordinator(&mut self, stop: FinalStop, termination: Termination) {
        self.failed |= stop.failure;
        if self
            .coordinator
            .as_ref()
            .is_none_or(|(old, _)| stop.deadline <= old.deadline)
        {
            self.coordinator = Some((stop, termination));
        }
    }

    fn worker(&mut self, stop: FinalStop, activity: WorkerLocalActivity) {
        self.failed |= stop.failure;
        if self
            .worker
            .as_ref()
            .is_none_or(|(old, _)| stop.deadline <= old.deadline)
        {
            self.worker = Some((stop, activity));
        }
    }

    fn deadline(&self) -> Option<Instant> {
        self.coordinator
            .iter()
            .map(|(window, _)| window.deadline)
            .chain(self.worker.iter().map(|(window, _)| window.deadline))
            .min()
    }

    fn has_detached_work(&self) -> bool {
        self.coordinator
            .as_ref()
            .is_some_and(|(_, termination)| termination.has_detached_work())
            || self
                .worker
                .as_ref()
                .is_some_and(|(_, activity)| activity.termination().has_detached_work())
    }
}

struct ProcessRuntimes {
    coordination: Vec<CoordinationRuntime>,
    data: Runtime,
}

impl ProcessRuntimes {
    fn shutdown_until(self, deadline: Instant) {
        for runtime in self.coordination {
            runtime.shutdown_timeout(deadline.saturating_duration_since(Instant::now()));
        }
        self.data
            .shutdown_timeout(deadline.saturating_duration_since(Instant::now()));
    }
}

pub(crate) struct ProcessOwner {
    runtime: ProcessRuntimes,
    receiver: mpsc::Receiver<Update>,
}

impl ProcessOwner {
    pub(crate) fn new(runtime: Runtime) -> (Self, RoleEvents) {
        let (tx, receiver) = mpsc::channel();
        let runtime = ProcessRuntimes {
            coordination: Vec::new(),
            data: runtime,
        };
        (Self { runtime, receiver }, RoleEvents(tx))
    }

    pub(crate) fn install_coordination(
        &mut self,
        runtime: CoordinationRuntime,
    ) -> CoordinationExecutor {
        let executor = runtime.executor();
        self.runtime.coordination.push(runtime);
        executor
    }

    /// Hosts borrow non-Sync resources during open and shutdown. Keep the
    /// role on its original thread and move only the deadline receiver.
    #[cfg_attr(
        not(test),
        expect(
            clippy::disallowed_methods,
            reason = "The Server owns and joins the process supervisor outside every role executor."
        )
    )]
    pub(crate) fn supervise(
        self,
        events: RoleEvents,
        job: impl Future<Output = anyhow::Result<()>>,
    ) -> anyhow::Result<()> {
        let Self { runtime, receiver } = self;
        let supervisor = std::thread::Builder::new()
            .name("novarocks-final-stop".into())
            .spawn(move || Self::watch(receiver))?;
        let result =
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| runtime.data.block_on(job)))
                .unwrap_or_else(|_| Err(anyhow::anyhow!("role runner panicked")));
        if let Err(unsent) = events.0.send(Update::Done(runtime, result)) {
            // Loss of supervision cannot prove that it is safe to drop
            // the runtime with its live role-owned tasks.
            std::mem::forget(unsent);
        }
        supervisor
            .join()
            .map_err(|_| anyhow::anyhow!("process supervisor panicked"))?
    }

    fn watch(receiver: mpsc::Receiver<Update>) -> anyhow::Result<()> {
        let mut roles = ShutdownWindows::default();
        let mut previous = None;

        let mut keep = false;
        loop {
            let until = roles.deadline();
            let next = match until {
                Some(deadline) => receiver
                    .recv_timeout(deadline.saturating_duration_since(Instant::now()))
                    .ok(),
                None => receiver.recv().ok(),
            };
            match next {
                Some(Update::CoordinatorBound(window, termination)) => {
                    roles.coordinator(window, termination);
                }
                Some(Update::WorkerBound(window, activity)) => {
                    roles.worker(window, activity);
                }
                Some(Update::CoordinatorFinished(error)) => {
                    roles.failed |= error;
                    if let Some((window, termination)) = roles.coordinator.take() {
                        previous = Some(window.deadline);
                        keep |= termination.has_detached_work();
                    }
                }
                Some(Update::WorkerFinished(error)) => {
                    roles.failed |= error;
                    if let Some((window, activity)) = roles.worker.take() {
                        previous = Some(window.deadline);
                        keep |= activity.termination().has_detached_work();
                    }
                }
                Some(Update::Done(runtime, result)) => {
                    // Done can already be queued when the last window closes.
                    // A zero-timeout runtime shutdown would still cancel jobs.
                    let deadline = until.or(previous);
                    if keep
                        || roles.has_detached_work()
                        || deadline.is_some_and(|at| at <= Instant::now())
                    {
                        std::mem::forget(runtime);
                    } else if let Some(deadline) = deadline {
                        runtime.shutdown_until(deadline);
                    } else {
                        drop(runtime);
                    }
                    return result;
                }
                None => {
                    if let Some((_, activity)) = &roles.worker {
                        activity.detach_for_shutdown();
                    }
                    // Never drop or abort live owners. A blocked logger or a
                    // second runtime join cannot supply a new cleanup window.
                    let status = i32::from(roles.failed || until.is_none());
                    eprintln!(
                        "{} status={status} Final role shutdown did not complete before process exit",
                        novarocks_observation_markers::ROLE_FINAL_TIMEOUT
                    );
                    std::process::exit(status);
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use novarocks_execution::runtime::termination::Termination;
    use novarocks_node_management::role_stop::role_stop_channel;
    use std::time::Duration;

    fn coordination(workers: usize) -> CoordinationRuntime {
        CoordinationRuntime::new(
            std::num::NonZeroUsize::new(workers).unwrap(),
            crate::WORKER_STACK_SIZE_BYTES,
            || {},
        )
        .unwrap()
    }

    #[test]
    fn distinct_role_executors_are_closed_on_partial_startup_failure() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let data = runtime.handle().clone();
        let (mut process, events) = ProcessOwner::new(runtime);
        let fe = process.install_coordination(coordination(1));
        let be = process.install_coordination(coordination(2));
        assert_eq!((fe.worker_threads(), be.worker_threads()), (1, 2));
        let (_, mut stop) = role_stop_channel();
        events.observe_coordinator(&mut stop, Termination::coordinator(Duration::from_secs(60)));
        let result = process.supervise(events, async {
            let fe_id = fe
                .spawn_supervisor(async { tokio::runtime::Handle::current().id() })
                .await?;
            let be_id = be
                .spawn_supervisor(async { tokio::runtime::Handle::current().id() })
                .await?;
            assert_ne!(fe_id, be_id);
            assert_ne!(data.id(), fe_id);
            assert_ne!(data.id(), be_id);
            stop.begin_final(FinalStop {
                deadline: Instant::now() + Duration::from_secs(1),
                failure: true,
            });
            anyhow::bail!("worker startup failed")
        });
        assert_eq!(result.unwrap_err().to_string(), "worker startup failed");
        assert!(fe.spawn_supervisor(async {}).is_finished());
        assert!(be.spawn_supervisor(async {}).is_finished());
    }

    #[test]
    fn either_role_can_fail_first_and_keep_its_own_deadline() {
        let now = Instant::now();
        for coordinator_first in [true, false] {
            let mut windows = ShutdownWindows::default();
            let fe = FinalStop {
                deadline: now + Duration::from_secs(2),
                failure: coordinator_first,
            };
            let be = FinalStop {
                deadline: now + Duration::from_secs(1),
                failure: !coordinator_first,
            };
            let termination = Termination::coordinator(Duration::from_secs(60));
            let activity = WorkerLocalActivity::with_clock(
                novarocks_worker_execution::task_execution_observation::WorkerTerminationObserver(
                    Termination::worker(Duration::from_secs(60)),
                ),
                std::sync::Arc::new(novarocks_worker::ProcessMonotonicClock::new()),
            );
            if coordinator_first {
                windows.coordinator(fe, termination);
                windows.worker(be, activity);
            } else {
                windows.worker(be, activity);
                windows.coordinator(fe, termination);
            }
            assert!(windows.failed);
            assert_eq!(windows.deadline(), Some(be.deadline));
            assert_eq!(windows.worker.take().unwrap().0, be);
            assert_eq!(windows.deadline(), Some(fe.deadline));
            assert_eq!(windows.coordinator.take().unwrap().0, fe);
        }
    }

    #[test]
    fn earlier_role_finish_shortens_the_original_window_and_never_renews_it() {
        let (_, role) = role_stop_channel();
        let now = Instant::now();
        let deadline = |delay, failure| {
            role.begin_final(FinalStop {
                deadline: now + Duration::from_secs(delay),
                failure,
            })
        };
        assert_eq!(deadline(330, false), now + Duration::from_secs(330));
        assert_eq!(deadline(31, false), now + Duration::from_secs(31));
        assert_eq!(deadline(60, true), now + Duration::from_secs(31));
        assert_eq!(deadline(0, false), now);
        assert_eq!(deadline(30, false), now);
    }

    #[test]
    fn final_stop_bounds_scan_physical_join_and_pool_saturation_with_the_original_status() {
        const CHILD: &str = "NOVAROCKS_TEST_FINAL_STOP";
        if let Ok(code) = std::env::var(CHILD) {
            let runtime = tokio::runtime::Builder::new_multi_thread()
                .worker_threads(1)
                .max_blocking_threads(1)
                .enable_all()
                .build()
                .unwrap();
            let (mut process, events) = ProcessOwner::new(runtime);
            let coordination = process.install_coordination(coordination(1));
            let (_, mut stop) = role_stop_channel();
            events
                .observe_coordinator(&mut stop, Termination::coordinator(Duration::from_secs(60)));
            let _ = process.supervise(events, async move {
                struct MustSurvive;
                impl Drop for MustSurvive {
                    fn drop(&mut self) {
                        eprintln!("premature drop of original");
                    }
                }
                let (ready, entered) = tokio::sync::oneshot::channel();
                let bound = || {
                    stop.begin_final(FinalStop {
                        deadline: Instant::now() + Duration::from_millis(50),
                        failure: code.ends_with('1'),
                    })
                };
                let block = move || {
                    let _original = MustSurvive;
                    let _ = ready.send(());
                    loop {
                        std::thread::park();
                    }
                };
                if code.starts_with("coordination") {
                    let join = coordination.spawn_supervisor(async move { block() });
                    entered.await?;
                    bound();
                    join.await?;
                } else if code.starts_with("scan") {
                    let scan = crate::scan_io::ScanIoRuntime::start(
                        &crate::app_config::RuntimeConfig::default(),
                    )?;
                    let _job = scan
                        .services()
                        .file_io_spawner()
                        .spawn(Box::pin(async move {
                            block();
                        }))
                        .expect("start file I/O");
                    entered.await?;
                    bound();
                    scan.shutdown_at(Some((&stop, None))).await?;
                } else if code.starts_with("join") {
                    let thread = std::thread::Builder::new()
                        .name("node-worker".into())
                        .spawn(block)?;
                    entered.await?;
                    let (started, original) = tokio::sync::oneshot::channel();
                    let joining = tokio::task::spawn_blocking(move || {
                        let _ = started.send(());
                        thread.join().unwrap();
                    });
                    original.await?;
                    bound();
                    joining.await?;
                } else {
                    let _held = tokio::task::spawn_blocking(block);
                    entered.await?;
                    bound();
                    tokio::task::spawn_blocking(|| {
                        panic!("saturated pool cannot run another join")
                    })
                    .await?;
                }
                Ok(())
            });
            panic!("the independent supervisor must own final exit");
        }
        for step in ["scan", "join", "pool", "coordination"] {
            for code in [0, 1] {
                let output=std::process::Command::new(std::env::current_exe().unwrap())
                .arg("final_stop_bounds_scan_physical_join_and_pool_saturation_with_the_original_status")
                .arg("--nocapture").env(CHILD,format!("{step}{code}")).output().unwrap();
                let stderr = String::from_utf8_lossy(&output.stderr);
                assert_eq!(output.status.code(), Some(code), "{stderr}");
                assert!(stderr.contains("Final role shutdown"), "{stderr}");
                assert!(!stderr.contains("premature drop"), "{step}: {stderr}");
            }
        }
    }
}
