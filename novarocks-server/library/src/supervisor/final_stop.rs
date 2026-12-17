// SPDX-License-Identifier: Apache-2.0

// Design: ADR-0339 (docs/adr/ADR-0339-query-failure-isolation-and-bounded-waits.md)
//! The process supervisor never drives a role shutdown or waits on a
//! Tokio timer. A blocked listener, executor, or the entire blocking pool
//! cannot prevent receipt of the original absolute stop deadline.
use novarocks_native_adapter::role_stop::{FinalStop, RoleStop};
use std::{sync::mpsc, time::Instant};
use tokio::runtime::Runtime;

enum Update {
    Bound(FinalStop),
    CoordinatorFinished(bool),
    WorkerFinished(bool),
    Done(Runtime, anyhow::Result<()>),
}

#[derive(Clone)]
pub(crate) struct RoleEvents(mpsc::Sender<Update>);

impl RoleEvents {
    pub(crate) fn observe(&self, stop: &mut RoleStop) {
        let events = self.0.clone();
        stop.report_to(move |window| {
            let _ = events.send(Update::Bound(window));
        });
    }
    pub(crate) fn worker_finished(&self, failed: bool) {
        let _ = self.0.send(Update::WorkerFinished(failed));
    }
    pub(crate) fn coordinator_finished(&self, failed: bool) {
        let _ = self.0.send(Update::CoordinatorFinished(failed));
    }
}

pub(crate) struct ProcessOwner {
    runtime: Runtime,
    receiver: mpsc::Receiver<Update>,
}

impl ProcessOwner {
    pub(crate) fn new(runtime: Runtime) -> (Self, RoleEvents) {
        let (tx, receiver) = mpsc::channel();
        (Self { runtime, receiver }, RoleEvents(tx))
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
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| runtime.block_on(job)))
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
        let mut coordinator: Option<FinalStop> = None;
        let mut worker: Option<FinalStop> = None;
        let mut previous = None;
        let mut failed = false;
        let mut keep = false;
        loop {
            let until = coordinator.iter().chain(&worker).map(|w| w.deadline).min();
            let next = match until {
                Some(deadline) => receiver
                    .recv_timeout(deadline.saturating_duration_since(Instant::now()))
                    .ok(),
                None => receiver.recv().ok(),
            };
            match next {
                Some(Update::Bound(window)) => {
                    failed |= window.failure;
                    let slot = if window.activity.is_some() {
                        &mut worker
                    } else {
                        &mut coordinator
                    };
                    if slot
                        .as_ref()
                        .is_none_or(|old| window.deadline <= old.deadline)
                    {
                        *slot = Some(window);
                    }
                }
                Some(Update::CoordinatorFinished(error)) => {
                    failed |= error;
                    if let Some(window) = coordinator.take() {
                        previous = Some(window.deadline);
                        keep |= window.termination.has_detached_work();
                    }
                }
                Some(Update::WorkerFinished(error)) => {
                    failed |= error;
                    if let Some(window) = worker.take() {
                        previous = Some(window.deadline);
                        keep |= window.termination.has_detached_work();
                    }
                }
                Some(Update::Done(runtime, result)) => {
                    if keep
                        || coordinator
                            .iter()
                            .chain(&worker)
                            .any(|w| w.termination.has_detached_work())
                    {
                        tracing::info!("retaining process runtime for detached work until exit");
                        std::mem::forget(runtime);
                    } else if let Some(deadline) = until.or(previous) {
                        runtime
                            .shutdown_timeout(deadline.saturating_duration_since(Instant::now()));
                    } else {
                        drop(runtime);
                    }
                    return result;
                }
                None => {
                    if let Some(activity) = worker.as_ref().and_then(|w| w.activity.as_ref()) {
                        activity.detach_for_shutdown();
                    }
                    // Never drop or abort live owners. A blocked logger or a
                    // second runtime join cannot supply a new cleanup window.
                    let status = i32::from(failed || until.is_none());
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
    use novarocks_native_adapter::role_stop::role_stop_channel;
    use std::time::Duration;

    #[test]
    fn earlier_role_finish_shortens_the_original_window_and_never_renews_it() {
        let (_, role) = role_stop_channel();
        let now = Instant::now();
        let deadline = |delay, failure| {
            role.begin_final(FinalStop {
                deadline: now + Duration::from_secs(delay),
                failure,
                termination: Termination::coordinator(Duration::from_secs(60)),
                activity: None,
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
            let (process, events) = ProcessOwner::new(runtime);
            let (_, mut stop) = role_stop_channel();
            events.observe(&mut stop);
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
                        termination: Termination::coordinator(Duration::from_secs(60)),
                        activity: None,
                    })
                };
                let block = move || {
                    let _original = MustSurvive;
                    let _ = ready.send(());
                    loop {
                        std::thread::park();
                    }
                };
                if code.starts_with("scan") {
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
                    scan.shutdown_at(Some(&stop)).await?;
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
        for step in ["scan", "join", "pool"] {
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
