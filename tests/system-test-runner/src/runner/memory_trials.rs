// SPDX-License-Identifier: Apache-2.0
//! Each ready event has its own one-shot reply. A dropped reply wakes
//! the child, including when the other invocation has already exited.
use super::*;
pub(crate) mod resources;
use anyhow::ensure;
use serde_json::{Value, json};
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
    mpsc::{self, Receiver, Sender},
};
use std::thread;
use std::time::Duration;

#[derive(Clone, Debug)]
pub(crate) struct Peer {
    side: usize,
    stopped: Arc<AtomicBool>,
    tx: Sender<Event>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Phase {
    Bound,
    Enter,
    Active,
    Confirm,
    /// Both Workers still owe the same physical allocation. Neither may
    /// start until the parent has checked the sum against current headroom.
    Pages(u64),
}
struct Ready {
    side: usize,
    phase: Phase,
    step: String,
    at: Instant,
    deadline: Instant,
    reply: Sender<()>,
}
enum Event {
    Ready(Ready),
    End(usize, bool),
}

impl Peer {
    pub(crate) fn check(&self) -> Result<()> {
        ensure!(
            !self.stopped.load(Ordering::Acquire),
            "paired memory run stopped"
        );
        Ok(())
    }
    fn request(&self, step: &str, phase: Phase, deadline: Instant) -> Result<()> {
        self.check()?;
        let (reply, rx) = mpsc::channel();
        let ready = Ready {
            side: self.side,
            phase,
            step: step.into(),
            at: Instant::now(),
            deadline,
            reply,
        };
        self.tx
            .send(Event::Ready(ready))
            .map_err(|_| anyhow::anyhow!("memory parent disconnected"))?;
        rx.recv_timeout(deadline.saturating_duration_since(Instant::now()))
            .context("memory pair release lost")?;
        self.check()
    }
    pub(super) fn bound(&self, timeout: Duration) -> Result<()> {
        self.request(
            "bindings",
            Phase::Bound,
            Instant::now()
                .checked_add(timeout)
                .context("invalid pair deadline")?,
        )
    }
    pub(crate) fn enter(&self, step: &str, deadline: Instant) -> Result<()> {
        self.request(step, Phase::Enter, deadline)
    }
    pub(crate) fn before_pages(&self, step: &str, bytes: u64, deadline: Instant) -> Result<()> {
        self.request(step, Phase::Pages(bytes), deadline)
    }
    pub(crate) fn overlap(
        &self,
        step: &str,
        deadline: Instant,
        mut live: impl FnMut() -> Result<()>,
    ) -> Result<()> {
        live()?;
        self.request(step, Phase::Active, deadline)?;
        live()?;
        self.request(step, Phase::Confirm, deadline)
    }
}

pub(crate) fn observe_execution(
    peer: Option<Peer>,
    step: &str,
    detail: Option<novarocks_test_trino_client::StatementDetailHandle>,
    deadline: Instant,
    run: impl FnOnce() -> Result<()>,
) -> Result<()> {
    let Some(peer) = peer else { return run() };
    let detail = detail.context("paired workload missing original infoUri")?;
    peer.enter(step, deadline)?;
    thread::scope(|scope| {
        let (finished, done) = mpsc::channel::<()>();
        let observation = scope.spawn(move || {
            let state = || -> Result<Value> {
                let bytes = detail
                    .get(
                        novarocks_test_trino_client::StatementDetailView::Full,
                        deadline,
                    )
                    .map_err(|e| anyhow::anyhow!("observe paired JOIN: {e:?}"))?;
                Ok(serde_json::from_slice(&bytes)?)
            };
            loop {
                peer.check()?;
                let snapshot = state()?;
                if snapshot["state"] == "RUNNING" {
                    break;
                }
                ensure!(
                    matches!(done.try_recv(), Err(mpsc::TryRecvError::Empty))
                        && Instant::now() < deadline,
                    "no live observation for {step}"
                );
                thread::yield_now();
            }
            peer.overlap(step, deadline, || {
                ensure!(
                    state()?["state"] == "RUNNING",
                    "no confirmed overlap for {step}"
                );
                Ok(())
            })
        });
        let result = run();
        drop(finished);
        let observed = observation
            .join()
            .unwrap_or_else(|_| Err(anyhow::anyhow!("paired observation panicked")));
        match (result, observed) {
            (Ok(()), check) => check,
            (Err(primary), Ok(())) => Err(primary),
            (Err(primary), Err(other)) => {
                Err(primary.context(format!("paired observation also failed: {other:#}")))
            }
        }
    })
}

#[derive(Default)]
struct Order {
    bound: bool,
    pending: Option<String>,
    confirming: bool,
    complete: BTreeSet<String>,
    just_confirmed: Option<String>,
}
impl Order {
    fn advance(&mut self, phase: Phase, step: &str) -> Result<()> {
        let previous = self.just_confirmed.take();
        if !matches!(phase, Phase::Pages(_)) {
            ensure!(!self.complete.contains(step), "repeated paired step {step}");
        }
        match phase {
            Phase::Bound => {
                ensure!(!self.bound, "second binding");
                self.bound = true;
            }
            Phase::Enter => {
                ensure!(
                    self.bound && self.pending.is_none(),
                    "unexpected workload entry {step}"
                );
                self.pending = Some(step.to_owned());
            }
            Phase::Active => {
                ensure!(
                    self.bound
                        && !self.confirming
                        && self.pending.as_ref().is_none_or(|s| s == step),
                    "unexpected paired work {step}"
                );
                self.pending = Some(step.to_owned());
                self.confirming = true;
            }
            Phase::Confirm => {
                ensure!(
                    self.confirming && self.pending.as_deref() == Some(step),
                    "missing joint activity {step}"
                );
                self.complete.insert(step.to_owned());
                self.confirming = false;
                self.just_confirmed = self.pending.take();
            }
            Phase::Pages(_) => ensure!(
                previous.as_deref() == Some(step),
                "page allocation without a fresh paired confirmation for {step}"
            ),
        }
        Ok(())
    }
}

fn coordinate(
    rx: Receiver<Event>,
    history: &mut Vec<Value>,
    origin: Instant,
    mut page_headroom: impl FnMut(u64, u64) -> Result<Value>,
) -> Result<()> {
    let mut order = Order::default();
    loop {
        let a = match rx.recv().context("memory children disconnected")? {
            Event::End(side, ok) => {
                ensure!(ok, "memory run {side} failed");
                let Event::End(other, ok) = rx.recv().context("missing second result")? else {
                    bail!("paired workload ended early")
                };
                ensure!(ok && other != side, "invalid second memory result");
                ensure!(
                    order.pending.is_none() && !order.complete.is_empty(),
                    "missing original work overlap"
                );
                return Ok(());
            }
            Event::Ready(a) => a,
        };
        let Event::Ready(b) = rx
            .recv_timeout(a.deadline.saturating_duration_since(Instant::now()))
            .context("waiting for peer")?
        else {
            bail!("peer ended before {:?} {}", a.phase, a.step)
        };
        ensure!(
            a.side != b.side && a.step == b.step && a.phase == b.phase,
            "different paired phases: {:?} {} and {:?} {}",
            a.phase,
            a.step,
            b.phase,
            b.step
        );
        order.advance(a.phase, &a.step)?;
        if let Phase::Pages(bytes) = a.phase {
            ensure!(
                Instant::now() < a.deadline.min(b.deadline),
                "paired page deadline"
            );
            let host = page_headroom(bytes, 2)?;
            history.push(json!({"step":a.step,"page_headroom":host}));
        }
        let now = Instant::now();
        ensure!(now < a.deadline.min(b.deadline), "paired memory deadline");
        history.push(json!({"phase":format!("{:?}",a.phase),"step":a.step,"first":a.side,
           "first_ns":a.at.duration_since(origin).as_nanos(),"second_ns":b.at.duration_since(origin).as_nanos(),
           "release_ns":now.duration_since(origin).as_nanos()}));
        for child in [a, b] {
            child.reply.send(()).context("memory child disconnected")?;
        }
    }
}

fn paired(run: impl Fn(Peer) -> Result<()> + Sync, history: &mut Vec<Value>) -> Result<()> {
    paired_with_headroom(run, history, resources::pending_pages)
}

fn paired_with_headroom(
    run: impl Fn(Peer) -> Result<()> + Sync,
    history: &mut Vec<Value>,
    page_headroom: impl FnMut(u64, u64) -> Result<Value>,
) -> Result<()> {
    let origin = Instant::now();
    let stop = Arc::new(AtomicBool::new(false));
    let (tx, rx) = mpsc::channel();
    thread::scope(|scope| {
        let run = &run;
        let children = [0, 1].map(|side| {
            let peer = Peer {
                side,
                tx: tx.clone(),
                stopped: stop.clone(),
            };
            scope.spawn(move || {
                let result =
                    std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| run(peer.clone())))
                        .map_err(|_| anyhow::anyhow!("child panicked"))
                        .and_then(|r| r);
                if result.is_err() {
                    peer.stopped.store(true, Ordering::Release);
                }
                let _ = peer.tx.send(Event::End(side, result.is_ok()));
                result
            })
        });
        drop(tx);
        let parent = coordinate(rx, history, origin, page_headroom);
        if parent.is_err() {
            stop.store(true, Ordering::Release);
        }
        let results = children.map(|child| {
            child
                .join()
                .unwrap_or_else(|_| Err(anyhow::anyhow!("child join failed")))
        });
        history.push(json!({"child_success":results.each_ref().map(Result::is_ok),"parent_success":parent.is_ok()}));
        let mut errors = vec![];
        for (side, result) in results.into_iter().enumerate() {
            if let Err(error) = result {
                errors.push(format!("run {side}: {error:#}"));
            }
        }
        if let Err(error) = parent {
            errors.push(format!("parent: {error:#}"));
        }
        ensure!(errors.is_empty(), "{}", errors.join("\n"));
        Ok(())
    })
}

pub(super) fn run(cli: Cli, build: crate::build_information::BuildInformation) -> Result<()> {
    let root = cli
        .artifact_root
        .as_ref()
        .context("paired run needs --artifact-root")?;
    fs::create_dir_all(root)?;
    let mut history = vec![];
    let result = paired(
        |peer| {
            let mut child = cli.clone();
            child.artifact_root = Some(root.join(["left", "right"][peer.side]));
            let registry = scenarios::for_memory(child.memory);
            run_registry(
                child,
                build,
                &registry,
                reference_inputs::resolve,
                Some(peer),
            )
        },
        &mut history,
    );
    let path = root.join("memory-pair.json");
    let record = fs::write(&path, serde_json::to_vec_pretty(&history)?);
    if let Err(error) = record {
        return Err(anyhow::anyhow!(
            "pair evidence: {error}, result: {result:?}"
        ));
    }
    result
}

#[cfg(test)]
mod tests;
