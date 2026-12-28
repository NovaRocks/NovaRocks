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

//! Finite Worker-local, non-Task allocations. Nothing in this module can
//! replace an allocator reading, change a decision or block the sampler.
use super::{
    Arc, Duration, Instant, LocalMemoryManager, RoleStop, RoleStopRequest, WorkerApplicationError,
    WorkerApplicationErrorKind, WorkerMemoryLayout, WorkerTaskControl, role_stop_channel,
};
use novarocks_dev_controls::{
    QueryLifecycleFaultKind,
    memory::{PAGE_DOMAIN, PagePlan, PageWindow, Signal, TaskSignals},
    rpc_binding::fault_binding_path,
    scope::{GrantHandle, ProcessBinding, SessionScope},
    target_binding::StatementExecutionBinding,
};
use novarocks_execution_types::QueryExecutionId;
use serde_json::{Value, json};
use std::{
    io,
    sync::{
        atomic::{AtomicU64, Ordering},
        mpsc::{self, Receiver, Sender},
    },
};
use tokio::task::JoinHandle;

mod allocation;
type Submission = (QueryExecutionId, Instant);
/// What the original sampler tells the page monitor. It never waits for it.
pub(super) struct SamplerReport {
    submissions: Sender<Submission>,
    cycles: Arc<AtomicU64>,
}

impl SamplerReport {
    pub(super) fn submitted(&self, target: QueryExecutionId, at: Instant) {
        let _ = self.submissions.send((target, at));
    }

    pub(super) fn completed_cycle(&self) {
        self.cycles.fetch_add(1, Ordering::Release);
    }
}

type ReleaseBackings = Arc<dyn Fn(&std::path::Path) -> io::Result<()> + Send + Sync>;

pub(super) struct Owner {
    request: RoleStopRequest,
    join: JoinHandle<super::Result>,
}

impl Owner {
    pub(super) fn stop(&self) {
        self.request.request()
    }

    pub(super) async fn finish_before(&mut self, deadline: Instant) -> Option<super::Result> {
        let result = tokio::time::timeout_at(deadline.into(), &mut self.join)
            .await
            .ok()?;
        Some(result.unwrap_or_else(|error| {
            Err(WorkerApplicationError::new(
                WorkerApplicationErrorKind::Shutdown,
                format!("join Worker page action: {error}"),
            ))
        }))
    }
}

// The monitor checks for a runner request or cancellation with the existing
// development transport cadence. A submission wakes it directly.
const POLL: Duration = Duration::from_millis(20);

#[expect(
    clippy::disallowed_methods,
    reason = "The Worker pressure supervisor retains the page monitor and joins it before the same role deadline"
)]
pub(super) fn install(
    role: &RoleStop,
    host: &super::super::WorkerApplicationHost,
    layout: WorkerMemoryLayout,
    origin: Instant,
    memory: &Arc<LocalMemoryManager>,
) -> (Option<Owner>, Option<SamplerReport>) {
    let Some((scope, release_backings)) = host.memory_page_scope() else {
        return (None, None);
    };
    let grants = scope.grants_for(PAGE_DOMAIN);
    if grants.is_empty() {
        return (None, None);
    }
    let (request, local) = role_stop_channel();
    let (submissions, submitted) = mpsc::channel();
    let cycles = Arc::new(AtomicU64::new(0));
    let monitor = Monitor {
        scope,
        release_backings,
        layout,
        origin,
        submitted,
        cycles: cycles.clone(),
        tasks: host.memory_task_control(),
        memory: memory.clone(),
        stop: super::Stop {
            role: role.clone(),
            local,
        },
    };
    let join = tokio::task::spawn_blocking(move || {
        monitor.run(grants).map_err(|error| {
            WorkerApplicationError::new(
                WorkerApplicationErrorKind::Shutdown,
                format!("Worker page action: {error}"),
            )
        })
    });
    (
        Some(Owner { request, join }),
        Some(SamplerReport {
            submissions,
            cycles,
        }),
    )
}

struct Monitor {
    scope: SessionScope,
    release_backings: ReleaseBackings,
    layout: WorkerMemoryLayout,
    origin: Instant,
    submitted: Receiver<Submission>,
    cycles: Arc<AtomicU64>,
    tasks: WorkerTaskControl,
    memory: Arc<LocalMemoryManager>,
    stop: super::Stop,
}

fn write(window: &PageWindow, name: &str, value: &Value) -> io::Result<()> {
    let pending = window.directory.join(format!("{name}.pending"));
    std::fs::write(&pending, serde_json::to_vec(value)?)?;
    std::fs::rename(pending, window.directory.join(format!("{name}.json")))
}

// Publish the fence before releasing the live references. A transport
// error must never skip the original in-process release.
fn release_backings(directory: &std::path::Path, release: &ReleaseBackings) -> io::Result<()> {
    let fence = std::fs::create_dir(directory.join("release-backing"));
    let cleanup = release(directory);
    match (fence, cleanup) {
        (Err(error), Err(cleanup)) => Err(io::Error::other(format!(
            "publish Root release: {error}, drop retained backings: {cleanup}"
        ))),
        (fence, cleanup) => fence.and(cleanup),
    }
}

struct Backings<'a> {
    directory: &'a std::path::Path,
    release: Option<&'a ReleaseBackings>,
}

impl Backings<'_> {
    fn finish(&mut self) -> io::Result<()> {
        match self.release.take() {
            Some(release) => release_backings(self.directory, release),
            None => Ok(()),
        }
    }
}

impl Drop for Backings<'_> {
    fn drop(&mut self) {
        if let Err(error) = self.finish() {
            tracing::error!(%error,"release retained Root buffers while unwinding page action");
        }
    }
}

struct Participants {
    ids: Vec<QueryExecutionId>,
    actions: Vec<TaskSignals>,
}

impl Participants {
    fn bind(window: &PageWindow, scope: &SessionScope) -> io::Result<Self> {
        let count = match window.plan {
            PagePlan::Correction => 1,
            PagePlan::Normal | PagePlan::Competition | PagePlan::Overlap => 2,
            PagePlan::SlowExit | PagePlan::Escalation => 3,
        };
        if window.participants.len() != count {
            return Err(io::Error::other("wrong page action participant count"));
        }
        let mut actions = vec![];
        let mut ids = vec![];
        let grants = scope.grants_for("native");
        let root = window
            .root
            .to_str()
            .ok_or_else(|| io::Error::other("invalid page action root"))?;
        for token in &window.participants {
            let action = TaskSignals::new(&window.root, token, window.backend_index)
                .map_err(io::Error::other)?;
            let kind = QueryLifecycleFaultKind::TaskMemoryHold;
            if !grants.iter().any(|grant| {
                let p = grant.parameters();
                p["action"] == kind.as_str()
                    && p["root"] == root
                    && p["backend_index"] == window.backend_index
                    && p["statement_run_token"] == token.as_str()
            }) || !action.received(Signal::Arrived)?
                || action.received(Signal::Released)?
            {
                return Err(io::Error::other(
                    "no matching held Task for page participant",
                ));
            }
            let path = fault_binding_path(&window.root, kind, window.backend_index, token);
            let binding = StatementExecutionBinding::read_private(&path)?;
            let id = binding.execution()?;
            if binding.target_session_id != scope.session_id()
                || binding.statement_run_token != *token
                || binding.backend_index != window.backend_index
                || scope.process() != ProcessBinding::Worker(binding.process()?)
                || ids.contains(&id)
            {
                return Err(io::Error::other("foreign or duplicate page participant"));
            }
            actions.push(action);
            ids.push(id);
        }
        Ok(Self { actions, ids })
    }

    // Snapshot the real posted and outstanding balances before the first
    // allocation. This reading cannot change the frozen page list.
    fn initial(&self, memory: &LocalMemoryManager) -> io::Result<Value> {
        let balances = memory
            .query_growth_balances()
            .ok_or_else(|| io::Error::other("missing Worker pool"))?;
        let mut rows = vec![];
        for id in &self.ids {
            let query = id.query_id();
            let (_, q, f) = balances
                .iter()
                .find(|(key, ..)| {
                    key.high() as i64 == query.high() && key.low() as i64 == query.low()
                })
                .ok_or_else(|| io::Error::other("missing original Worker query balance"))?;
            rows.push(json!({"query":[query.high(),query.low()],"attempt":id.attempt_id().get(),"q":q,"f":f}));
        }
        Ok(Value::Array(rows))
    }

    fn verify_live(&self, tasks: &WorkerTaskControl) -> io::Result<()> {
        let live = tasks.active_memory_participants();
        if live.len() != self.ids.len() || !self.ids.iter().all(|id| live.contains(id)) {
            return Err(io::Error::other(
                "Worker activity changed during page preparation",
            ));
        }
        Ok(())
    }
}

impl Monitor {
    fn open(&self) -> bool {
        self.stop.open() && self.scope.is_active()
    }

    fn time(&self, instant: Instant) -> u128 {
        instant.saturating_duration_since(self.origin).as_nanos()
    }

    fn run(&self, grants: Vec<GrantHandle>) -> io::Result<()> {
        for grant in grants {
            let window: PageWindow = serde_json::from_value(grant.parameters().clone())?;
            if !window.directory.is_absolute()
                || !window.directory.is_dir()
                || !window.root.is_absolute()
                || !window.root.is_dir()
            {
                if matches!(window.plan, PagePlan::SlowExit | PagePlan::Escalation) {
                    (self.release_backings)(&window.directory)?;
                }
                return Err(io::Error::other("missing launch-private page transport"));
            }
            let mut backings = Backings {
                directory: &window.directory,
                release: matches!(window.plan, PagePlan::SlowExit | PagePlan::Escalation)
                    .then_some(&self.release_backings),
            };
            let mut details = json!({"plan":window.plan,"process":self.scope.process().process_id(),
                "participants":window.participants, "submissions":[],
                "process_bytes":window.process_bytes,"budget_bytes":window.budget_bytes,
                "other_bytes":window.other_bytes});
            let result = self.execute(&window, &grant, &mut details);
            details["released_ns"] = json!(self.time(Instant::now()));
            // Drop the actual pages first, then release any retained Root
            // alias, including on a premature submission or failed preflight.
            let release = backings.finish();
            if matches!(window.plan, PagePlan::SlowExit | PagePlan::Escalation) && release.is_ok() {
                details["backings_released_ns"] = json!(self.time(Instant::now()));
            }
            let outcome = match (result, release) {
                (Err(error), Err(cleanup)) => Err(io::Error::other(format!(
                    "page action: {error}, release retained backings: {cleanup}"
                ))),
                (result, release) => result.and(release),
            };
            if let Err(error) = &outcome {
                details["error"] = json!(error.to_string());
            }
            if details["started_ns"].is_null() && outcome.is_ok() {
                return Ok(());
            }
            write(&window, "result", &details)?;
            outcome?;
        }
        Ok(())
    }

    fn execute(
        &self,
        window: &PageWindow,
        grant: &GrantHandle,
        details: &mut Value,
    ) -> io::Result<()> {
        let start = window.directory.join("start");
        let release = window.directory.join("release");
        while !start.try_exists()? {
            if !self.open() || release.try_exists()? {
                return Ok(());
            }
            match self.submitted.recv_timeout(POLL) {
                Ok((_, at)) => {
                    return Err(io::Error::other(format!(
                        "protection at {} ns preceded the requested page action",
                        self.time(at)
                    )));
                }
                Err(mpsc::RecvTimeoutError::Disconnected) if !self.open() => return Ok(()),
                Err(mpsc::RecvTimeoutError::Disconnected) => {
                    return Err(io::Error::other("page monitor lost Worker protection"));
                }
                Err(mpsc::RecvTimeoutError::Timeout) => {}
            }
        }
        details["started_ns"] = json!(self.time(Instant::now()));
        let participants = Participants::bind(window, &self.scope)?;
        let layout = allocation::Layout::inspect(window, self.layout)?;
        details["allocation"] = layout.evidence();
        let current = || -> io::Result<()> {
            if !self.open() {
                return Err(io::Error::other("Worker or page action stopped"));
            }
            match self.submitted.try_recv() {
                Ok((_, at)) => Err(io::Error::other(format!(
                    "protection at {} ns preceded page readiness",
                    self.time(at)
                ))),
                Err(mpsc::TryRecvError::Disconnected) => {
                    Err(io::Error::other("page monitor lost Worker protection"))
                }
                Err(mpsc::TryRecvError::Empty) => Ok(()),
            }
        };
        let preparing = || -> io::Result<()> {
            current()?;
            if release.try_exists()? {
                return Err(io::Error::other(
                    "page action stopped before all requests completed",
                ));
            }
            for signal in &participants.actions {
                if signal.received(Signal::Released)? {
                    return Err(io::Error::other(
                        "original Task released before page readiness",
                    ));
                }
            }
            participants.verify_live(&self.tasks)
        };
        preparing()?;
        let mut claim = grant.claim_once(self.scope.process())?;
        details["initial"] = participants.initial(&self.memory)?;
        // jemalloc counts a whole extent as resident before its pages are
        // written. Write the extent that crosses the limit between two
        // samples. A purge can fill most of the first interval, so take the
        // second.
        let between_samples = || -> io::Result<()> {
            if matches!(window.plan, PagePlan::Correction | PagePlan::Overlap) {
                return Ok(());
            }
            let first = self.cycles.load(Ordering::Acquire);
            while self.cycles.load(Ordering::Acquire) < first + 2 {
                preparing()?;
                std::thread::sleep(Duration::from_millis(1));
            }
            Ok(())
        };
        let _backing = layout.allocate(preparing, current, between_samples)?;
        let ready = Instant::now();
        claim.record_hit()?;
        details["ready_ns"] = json!(self.time(ready));
        if window.plan == PagePlan::Overlap {
            // The independent FE may observe a full pool immediately. Never
            // fill it while we are still faulting in the physical pages.
            for signal in &participants.actions {
                signal.publish(Signal::Reserve)?;
            }
            for signal in &participants.actions {
                while !signal.received(Signal::Reserved)? {
                    preparing()?;
                    std::thread::yield_now();
                }
            }
            details["reserved"] = participants.initial(&self.memory)?;
            for signal in &participants.actions {
                signal.publish(Signal::Advance)?;
            }
        }
        write(window, "ready", details)?;
        let mut count = 0;
        loop {
            if !self.open() {
                return Err(io::Error::other("Worker or page action stopped"));
            }
            if release.try_exists()? {
                return if window.plan == PagePlan::Correction {
                    Ok(())
                } else {
                    Err(io::Error::other("early release of physical pressure"))
                };
            }
            match self.submitted.recv_timeout(POLL) {
                Ok((target, at)) => {
                    let index = participants
                        .ids
                        .iter()
                        .position(|id| *id == target)
                        .ok_or_else(|| io::Error::other("foreign protection submission"))?;
                    details["submissions"]
                        .as_array_mut()
                        .expect("page evidence")
                        .push(json!({"index":index,"at_ns":self.time(at)}));
                    if at < ready {
                        return Err(io::Error::other("protection preceded page readiness"));
                    }
                    count += 1;
                    match window.plan {
                        PagePlan::Normal | PagePlan::Competition => return Ok(()),
                        PagePlan::Escalation | PagePlan::SlowExit if count == 2 => return Ok(()),
                        PagePlan::Escalation => {
                            let issued = self.time(Instant::now());
                            participants.actions[2].publish(Signal::Advance)?;
                            details["advance_bounds_ns"] =
                                json!([issued, self.time(Instant::now())]);
                        }
                        PagePlan::SlowExit => {}
                        PagePlan::Correction | PagePlan::Overlap => {
                            return Err(io::Error::other(
                                "unexpected process protection during a sub-limit page action",
                            ));
                        }
                    }
                }
                Err(mpsc::RecvTimeoutError::Disconnected) => {
                    return Err(io::Error::other("page monitor lost Worker protection"));
                }
                Err(mpsc::RecvTimeoutError::Timeout) => {}
            }
            if matches!(window.plan, PagePlan::Competition | PagePlan::Overlap) {
                for (index, action) in participants.actions.iter().enumerate() {
                    if action.received(Signal::Released)? {
                        details["ended_action"] =
                            json!({"index":index,"observed_ns":self.time(Instant::now())});
                        return Ok(());
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[test]
    fn release_runs_once_even_if_the_transport_disappears() {
        for missing in [false, true] {
            let root = tempfile::tempdir().unwrap();
            let directory = root.path().join("pages");
            if !missing {
                std::fs::create_dir(&directory).unwrap();
            }
            let calls = Arc::new(AtomicUsize::new(0));
            let observed = calls.clone();
            let release: ReleaseBackings = Arc::new(move |path| {
                assert_eq!(path.join("release-backing").is_dir(), !missing);
                observed.fetch_add(1, Ordering::SeqCst);
                Ok(())
            });
            let mut guard = Backings {
                directory: &directory,
                release: Some(&release),
            };
            assert_eq!(guard.finish().is_err(), missing);
            drop(guard);
            assert_eq!(calls.load(Ordering::SeqCst), 1);
        }
    }

    #[test]
    fn unwinding_releases_retained_root_buffers() {
        let root = tempfile::tempdir().unwrap();
        let calls = Arc::new(AtomicUsize::new(0));
        let observed = calls.clone();
        let release: ReleaseBackings = Arc::new(move |_| {
            observed.fetch_add(1, Ordering::SeqCst);
            Ok(())
        });
        let failure = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _guard = Backings {
                directory: root.path(),
                release: Some(&release),
            };
            panic!("page action interruption");
        }));
        assert!(failure.is_err());
        assert!(root.path().join("release-backing").is_dir());
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }
}
