//! Real split assignment and a real protocol core, joined as the writer joins
//! them. The bench plays the Workers and decides when each of them answers.

use super::fixtures::*;
use super::*;
use crate::coordination::writer::splits::SplitSupply;
use crate::task_execution::profile_diagnostics::ProfileSplitDiagnostic;
use crate::{
    coordination::jobs::{SplitJob, SplitJobKind},
    fixtures::splits::{ScriptedSource, Sent, Splits, owned_source},
    query_execution::split_assignment_round::RoundSplitAssignmentPlan,
    rpc::data_runtime::CoordinatorDataRuntime,
    task_execution::tests::start,
};
use futures::FutureExt;
use novarocks_attempt::{
    effect::{DispatchBatch, EffectBody, OperationIntent, TaskDomainIntent},
    failure::AttemptFailure,
    input::{
        AckPayload, MembershipObservation, OperationObservation, OperationReply,
        OperationReplyResult,
    },
    start::{
        AttemptStart, FrozenCreation, FrozenExchangeEdge, FrozenTask, OperationSize, PayloadRef,
    },
};
use novarocks_cluster_types::WorkerProcessId;
use novarocks_connector_api::connector::read_stack::SplitSourceProfile;
use novarocks_coordination::send::FrozenSendRequests;
use novarocks_coordination::split::observation::{ScanObservation, ScanSnapshot};
use novarocks_coordination::split::{AssignmentTarget, ScanNodeKey};
use novarocks_execution_types::{
    ExchangeDeliveryRequirement, ExchangeEdgeId, NodeExecutionRef, OperationOutcome, PlanNodeId,
    PlanNodeSplitReceipt, SplitOffer, SplitProgress, SplitWatermark, StageId, TaskDomainReceipt,
    TaskId, TaskIdentity, TaskState, UpdateTaskReceipt, descriptor::FragmentNodeId,
    operation::OperationResult,
};
use std::{cell::RefCell, num::NonZeroU64, time::Duration};
use tokio::{
    sync::oneshot::{self, error::TryRecvError},
    task::JoinHandle,
};

/// How many Tasks a stage has, and the scans each of them reads.
pub(crate) type StageLayout<'a> = (usize, &'a [i32]);

/// Scan stages that all feed one root.
pub(crate) struct Layout {
    pub(super) start: AttemptStart,
    pub(crate) stages: Vec<Vec<TaskIdentity>>,
    scans: Vec<Vec<i32>>,
    /// The Worker of this Task does not answer its creation by itself.
    pub(super) uncreated: Option<TaskIdentity>,
}

impl Layout {
    /// Each stage has this many Tasks, and each of its Tasks reads all scans.
    pub(crate) fn new(stages: &[StageLayout<'_>]) -> Self {
        let mut start = start();
        let old = start.plan.graph.tasks.values().next().unwrap();
        let (execution, coordinator) = (
            old.identity.query_execution_id(),
            old.node_execution.coordinator_process_id(),
        );
        let mut next = 0;
        let mut task = |stage: usize| {
            next += 1;
            TaskIdentity::new(
                execution,
                StageId::new(u32::try_from(stage).unwrap()).unwrap(),
                TaskId::new(next).unwrap(),
                novarocks_cluster_types::testkit::worker_process_id(),
            )
        };
        let tasks: Vec<Vec<_>> = (1..)
            .zip(stages)
            .map(|(stage, (count, _))| (0..*count).map(|_| task(stage)).collect())
            .collect();
        let root = task(stages.len() + 1);
        let scans: Vec<Vec<i32>> = stages.iter().map(|(_, scans)| scans.to_vec()).collect();
        let frozen = |identity: TaskIdentity, scans: &[i32]| {
            let task = FrozenTask {
                identity,
                node_execution: NodeExecutionRef::new(
                    execution,
                    coordinator,
                    identity.worker_process_id(),
                ),
                fragment_id: identity.stage_id().get(),
                split_plan_nodes: scans
                    .iter()
                    .map(|node| PlanNodeId::new(*node).unwrap())
                    .collect(),
                creation: FrozenCreation {
                    resource: PayloadRef(NonZeroU64::new(identity.task_id().get().into()).unwrap()),
                    size: OperationSize {
                        request: 256,
                        reply: 256,
                    },
                },
            };
            (identity.task_id(), task)
        };
        let graph = &mut start.plan.graph;
        graph.root = root;
        graph.tasks = tasks
            .iter()
            .zip(&scans)
            .flat_map(|(tasks, scans)| tasks.iter().map(|task| frozen(*task, scans)))
            .chain([frozen(root, &[])])
            .collect();
        graph.stages = tasks
            .iter()
            .chain([&vec![root]])
            .map(|tasks| (tasks[0].stage_id(), tasks.clone().into_boxed_slice()))
            .collect();
        // The root never reports itself installed, so these edges stay closed.
        graph.edges = (1..)
            .zip(&tasks)
            .map(|(number, tasks)| {
                let edge = ExchangeEdgeId::new(number).unwrap();
                let frozen = FrozenExchangeEdge {
                    edge,
                    producer_stage: tasks[0].stage_id(),
                    consumer_stage: root.stage_id(),
                    destination_node: FragmentNodeId::new(number as i32),
                    delivery: ExchangeDeliveryRequirement::DemandDriven,
                    producers: tasks.clone().into(),
                    destinations: [root].into(),
                };
                (edge, frozen)
            })
            .collect();
        Self {
            start,
            stages: tasks,
            scans,
            uncreated: None,
        }
    }

    pub(crate) fn execution(&self) -> novarocks_execution_types::QueryExecutionId {
        self.start.plan.graph.root.query_execution_id()
    }

    pub(crate) fn scan(&self, stage: usize, node: i32) -> ScanNodeKey {
        ScanNodeKey::new(self.stages[stage][0].stage_id().get(), node)
    }

    fn key(&self, task: TaskIdentity) -> novarocks_cluster_types::UniqueId {
        self.execution().task_key(task.stage_id(), task.task_id())
    }

    pub(crate) fn plan(
        &self,
        sources: Vec<OwnedSource>,
        data: &CoordinatorDataRuntime,
    ) -> RoundSplitAssignmentPlan {
        let mut worker_index = 0;
        let mut targets = BTreeMap::new();
        for (stage, scans) in self.scans.iter().enumerate() {
            let stage_targets: Vec<_> = self.stages[stage]
                .iter()
                .map(|task| {
                    worker_index += 1;
                    AssignmentTarget {
                        worker_index: worker_index - 1,
                        task_key: self.key(*task),
                    }
                })
                .collect();
            for node in scans {
                targets.insert(self.scan(stage, *node), stage_targets.clone());
            }
        }
        RoundSplitAssignmentPlan::new(targets, sources, data.connector_blocking_io().clone())
    }
}

type PickJob = fn(&SplitJob) -> bool;

/// The counters can be received only once, but a test may ask again.
struct PublishedProfile {
    reader: oneshot::Receiver<ProfileSplitDiagnostic>,
    seen: Option<Option<SplitSourceProfile>>,
}

/// An update the core sent and no Worker answered yet.
pub(super) struct Outstanding {
    pub(super) task: TaskIdentity,
    pub(super) id: AttemptActionId,
    pub(super) batch: DispatchBatch,
}

pub(crate) struct Bench {
    pub(super) script: Script,
    pub(super) stages: Vec<Vec<TaskIdentity>>,
    pub(super) data: CoordinatorDataRuntime,
    pub(super) splits: SplitSupply,
    pub(super) requests: FrozenSendRequests,
    pub(crate) causes: BTreeMap<HostFailureRef, ExecutionFailureInput>,
    /// Every job that was started, in order.
    pub(super) started: Vec<(ScanNodeKey, SplitJob)>,
    pub(crate) sent: Vec<(TaskIdentity, Sent)>,
    pub(super) outstanding: Vec<Outstanding>,
    /// These Tasks receive updates but do not answer.
    pub(super) silent: BTreeSet<TaskIdentity>,
    /// Leaves new jobs where a stop still finds them.
    pub(super) hold_launch: bool,
    /// The same for this one scan.
    pub(crate) held_scan: Option<ScanNodeKey>,
    /// The writer is gone. Its supervisor collects the sources without
    /// asking the core anything.
    writer_lost: bool,
    /// The first matching job panics instead of running.
    pub(super) panics: Option<(ScanNodeKey, PickJob)>,
    pub(super) inbox: Inbox,
    pub(super) jobs: Jobs,
    output: VecDeque<Request>,
    running: Vec<(JobKey, JoinHandle<()>)>,
    next_payload: NonZeroU64,
    core_moved: bool,
    seen: usize,
    versions: BTreeMap<TaskIdentity, u64>,
    profile: RefCell<PublishedProfile>,
    pub(super) observation: Arc<ScanObservation>,
}

impl Bench {
    /// Opens the sources in the first stage's scans, one after another.
    pub(super) fn open(
        stages: &[StageLayout<'_>],
        splits: &Splits,
        sources: Vec<(usize, i32, ScriptedSource)>,
    ) -> Self {
        Self::open_layout(Layout::new(stages), splits, sources)
    }

    pub(super) fn open_layout(
        layout: Layout,
        splits: &Splits,
        sources: Vec<(usize, i32, ScriptedSource)>,
    ) -> Self {
        let data = CoordinatorDataRuntime::new(tokio::runtime::Handle::current());
        let sources = sources
            .into_iter()
            .map(|(stage, node, source)| {
                owned_source(
                    layout.execution(),
                    layout.scan(stage, node),
                    Box::new(source),
                    splits.encoder(),
                )
            })
            .collect();
        let plan = layout.plan(sources, &data);
        Self::new(layout, data, plan)
    }

    pub(crate) fn new(
        layout: Layout,
        data: CoordinatorDataRuntime,
        plan: RoundSplitAssignmentPlan,
    ) -> Self {
        let tasks = layout.stages.iter().flatten().copied();
        let by_key = tasks
            .map(|task| {
                let node_id = novarocks_cluster_types::InstallationNodeId::try_new(
                    &task.worker_process_id().to_string(),
                )
                .unwrap();
                (
                    layout.key(task),
                    novarocks_coordination::split::SplitDestination { task, node_id },
                )
            })
            .collect();
        let (publish, profile) = oneshot::channel();
        let clock = Arc::new(crate::task_execution::clock::ManualClock::new());
        let observation = Arc::new(ScanObservation::new(clock));
        let splits = crate::coordination::writer::splits::prepare(
            layout.execution(),
            plan,
            by_key,
            Default::default(),
            &data,
            Some(publish),
            Some(observation.clone()),
        );
        let mut script = Script::with_silent_worker(
            layout.start,
            NonZeroU64::new(100).unwrap(),
            layout.uncreated.map(|task| task.worker_process_id()),
        );
        script.manual_updates = true;
        Self {
            script,
            stages: layout.stages,
            data,
            splits,
            requests: FrozenSendRequests::default(),
            causes: BTreeMap::new(),
            started: Vec::new(),
            sent: Vec::new(),
            outstanding: Vec::new(),
            silent: BTreeSet::new(),
            hold_launch: false,
            held_scan: None,
            writer_lost: false,
            panics: None,
            inbox: Inbox::default(),
            jobs: Jobs::default(),
            output: VecDeque::new(),
            running: Vec::new(),
            next_payload: NonZeroU64::new(1000).unwrap(),
            core_moved: false,
            seen: 0,
            versions: BTreeMap::new(),
            profile: RefCell::new(PublishedProfile {
                reader: profile,
                seen: None,
            }),
            observation,
        }
    }

    /// What a reader of the statement's details sees of this scan now.
    pub(super) fn observed(&self, scan: ScanNodeKey) -> ScanSnapshot {
        let scans = self.observation.snapshot_at(self.script.now);
        let found = scans.into_iter().find(|observed| observed.scan == scan);
        found.expect("an observed scan")
    }

    pub(super) fn turn<T>(&mut self, act: impl FnOnce(&mut split_turn::SplitTurn<'_>) -> T) -> T {
        act(&mut split_turn::SplitTurn {
            splits: &mut self.splits,
            now: self.script.now,
            core: &mut self.script.core,
            core_moved: &mut self.core_moved,
            requests: &mut self.requests,
            next_payload: &mut self.next_payload,
            causes: &mut self.causes,
            jobs: &mut self.jobs,
            output: &mut self.output,
            sender: &self.inbox.sender,
        })
    }

    /// Every scan Task reports itself running with empty queues.
    pub(crate) fn install_all(&mut self) {
        for task in self.stages.clone().into_iter().flatten() {
            self.install(task);
        }
    }

    pub(super) fn install(&mut self, task: TaskIdentity) {
        self.versions.insert(task, 2);
        let running = self.script.status(task, TaskState::Running, 2);
        self.script.frame(running);
        self.core_moved = true;
    }

    /// The latest creation sent to this Task's Worker ends with `result`.
    pub(super) fn end_creation(
        &mut self,
        task: TaskIdentity,
        result: impl Fn(&OperationIntent) -> OperationReplyResult,
    ) {
        let (generation, operations) = self
            .script
            .effects
            .iter()
            .rev()
            .find_map(|effect| match &effect.body {
                EffectBody::SendBatch { batch } if batch.backend == task.worker_process_id() => {
                    Some((effect.id, batch.operations.clone()))
                }
                _ => None,
            })
            .unwrap();
        self.script.fact(ExecutorFact::SendStarted {
            effect: generation,
            started_at: self.script.now,
        });
        for op in &operations {
            self.script
                .fact(ExecutorFact::Operation(OperationObservation {
                    generation,
                    reply_contract_violation: false,
                    reply: OperationReply {
                        operation_id: op.operation_id(),
                        kind: op.kind(),
                        result: result(op),
                    },
                }));
        }
        self.core_moved = true;
        self.settle();
    }

    /// The process the core asked about turns out to be another one.
    pub(super) fn replace_process(&mut self, task: TaskIdentity, by: WorkerProcessId) {
        let (request, node_execution) = self
            .script
            .effects
            .iter()
            .find_map(|effect| match effect.body {
                EffectBody::ObserveProcess {
                    request,
                    node_execution,
                } if node_execution.worker_process_id() == task.worker_process_id() => {
                    Some((request, node_execution))
                }
                _ => None,
            })
            .unwrap();
        self.script.fact(ExecutorFact::ProcessSnapshot {
            request,
            node_execution,
            sampled_at: self.script.now,
            observation: MembershipObservation::ExactReplacement(by),
        });
        self.core_moved = true;
        self.settle();
    }

    /// The Task reports its queues after `change` to each of them.
    pub(super) fn report(&mut self, task: TaskIdentity, change: impl Fn(&mut SplitProgress)) {
        let version = self.versions.get_mut(&task).unwrap();
        *version += 1;
        let frame = self
            .script
            .status_with_queues(task, TaskState::Running, *version, |queues| {
                queues.iter_mut().for_each(&change)
            });
        self.script.frame(frame);
        self.core_moved = true;
    }

    /// One pass of the writer's loop.
    pub(crate) fn step(&mut self) {
        let mut exits = Vec::new();
        self.running.retain_mut(|(key, job)| {
            if !job.is_finished() {
                return true;
            }
            exits.push((*key, job.now_or_never().unwrap()));
            false
        });
        self.inbox.mark_batch();
        while let Some(message) = self.inbox.next_in_batch() {
            match message {
                Message::Split(id, result) if self.writer_lost => {
                    let job = self.jobs.split.get_mut(&id).unwrap();
                    job.reported = true;
                    let _ = self.splits.finish(id, job.kind, *result);
                }
                Message::Split(id, result) => self.turn(|turn| turn.finish(id, *result)).unwrap(),
                Message::SplitWake(scan, job) => self.turn(|turn| turn.wake(scan, job)),
                _ => unreachable!("only split jobs run here"),
            }
        }
        for (key, exit) in exits {
            match key {
                JobKey::Split(id) => {
                    let job = self.jobs.split.remove(&id).unwrap();
                    if !job.reported {
                        let cause = job_failure(exit.is_err_and(|error| error.is_panic()));
                        self.turn(|turn| turn.lost(job.kind, cause)).unwrap();
                    }
                }
                JobKey::Dispose => {
                    self.jobs.disposals -= 1;
                    exit.unwrap();
                }
                _ => unreachable!("only split jobs run here"),
            }
        }
        if self.writer_lost {
            self.collect();
        } else {
            self.settle();
        }
    }

    fn collect(&mut self) {
        crate::coordination::writer::splits::start_jobs(
            &mut self.splits,
            self.script.now,
            &mut self.jobs.split,
            &mut self.output,
            &self.inbox.sender,
        );
        drop(self.splits.take_discarded());
        self.launch();
    }

    /// Lets core and assignment move each other until both rest.
    pub(super) fn settle(&mut self) {
        loop {
            self.script.drive();
            self.receive();
            for update in std::mem::take(&mut self.outstanding) {
                if self.silent.contains(&update.task) {
                    self.outstanding.push(update);
                } else {
                    self.accept(&update);
                }
            }
            self.script.drive();
            self.turn(|turn| turn.step()).unwrap();
            if !std::mem::take(&mut self.core_moved) {
                break;
            }
        }
        if !self.hold_launch {
            self.launch();
        }
    }

    fn receive(&mut self) {
        for effect in &self.script.effects[self.seen..] {
            let EffectBody::SendBatch { batch } = &effect.body else {
                continue;
            };
            let [
                OperationIntent::UpdateTask {
                    identity, domain, ..
                },
            ] = &*batch.operations
            else {
                continue;
            };
            let TaskDomainIntent::SplitAssignment { payload, .. } = domain.as_ref() else {
                panic!("unexpected task update: {domain:?}")
            };
            let update = self.requests.take_split_payload(*payload).unwrap();
            self.sent.push((*identity, Sent::of(&update)));
            self.requests
                .install_split_payload(*payload, update)
                .unwrap();
            self.outstanding.push(Outstanding {
                task: *identity,
                id: effect.id,
                batch: batch.clone(),
            });
        }
        self.seen = self.script.effects.len();
    }

    /// The Worker took everything this update offered.
    pub(super) fn accept(&mut self, update: &Outstanding) {
        let [op] = &*update.batch.operations else {
            unreachable!()
        };
        let OperationIntent::UpdateTask {
            identity, domain, ..
        } = op
        else {
            unreachable!()
        };
        let TaskDomainIntent::SplitAssignment { node, offer, .. } = domain.as_ref() else {
            unreachable!()
        };
        let mark = self.received_through(*identity, node.get());
        let mark = match offer {
            SplitOffer::Seal => mark.apply_no_more(),
            SplitOffer::Batch { last, no_more, .. } => mark.apply_batch(*last, *no_more),
        };
        let receipt =
            TaskDomainReceipt::SplitAssignment(PlanNodeSplitReceipt::new(*node, mark, false));
        self.script.fact(ExecutorFact::SendStarted {
            effect: update.id,
            started_at: self.script.now,
        });
        self.script
            .fact(ExecutorFact::Operation(OperationObservation {
                generation: update.id,
                reply_contract_violation: false,
                reply: OperationReply {
                    operation_id: op.operation_id(),
                    kind: op.kind(),
                    result: OperationReplyResult::Worker(OperationResult::Verdict {
                        outcome: OperationOutcome::Accepted,
                        detail: None,
                        acknowledgement: Some(AckPayload::Update(UpdateTaskReceipt::new(
                            *identity, receipt,
                        ))),
                    }),
                },
            }));
        self.core_moved = true;
    }

    /// Everything this queue was sent before its latest update.
    fn received_through(&self, task: TaskIdentity, node: i32) -> SplitWatermark {
        let mut earlier: Vec<_> = self
            .sent
            .iter()
            .filter(|(to, sent)| *to == task && sent.node == node)
            .flat_map(|(_, sent)| sent.sequences.clone())
            .collect();
        let latest = self
            .sent
            .iter()
            .rfind(|(to, sent)| *to == task && sent.node == node)
            .map_or(0, |(_, sent)| sent.sequences.len());
        earlier.truncate(earlier.len() - latest);
        let mark = SplitWatermark::empty();
        match earlier.last() {
            None => mark,
            Some(last) => mark.apply_batch(
                novarocks_execution_types::SplitSequence::new(*last).unwrap(),
                false,
            ),
        }
    }

    pub(super) fn launch(&mut self) {
        for request in std::mem::take(&mut self.output) {
            let mut interrupted = None;
            if let JobKey::Split(id) = request.key {
                let SplitJobKind { scan, job } = self.jobs.split[&id].kind;
                if self.held_scan == Some(scan) {
                    self.output.push_back(request);
                    continue;
                }
                self.started.push((scan, job));
                interrupted = self
                    .panics
                    .take_if(|(of, matches)| *of == scan && matches(&job));
            }
            let Request { key, work, .. } = request;
            let job = match work {
                work if interrupted.is_some() => tokio::spawn(async move {
                    let _work = work;
                    panic!("the split job failed")
                }),
                Work::Future(work) => tokio::spawn(work),
                Work::Blocking(work) => tokio::task::spawn_blocking(work),
                _ => unreachable!("split assignment sends nothing itself"),
            };
            self.running.push((key, job));
        }
    }

    /// What the writer does once the statement stops the attempt.
    pub(crate) fn cancel(&mut self) {
        self.script.cancel();
        self.splits.stop();
        split_turn::withdraw_queued(&mut self.output);
        self.settle();
    }

    /// What supervision does with the assignment of a failed writer.
    pub(crate) fn lose_writer(&mut self) {
        self.writer_lost = true;
        self.splits.stop();
        split_turn::withdraw_queued(&mut self.output);
        self.collect();
    }

    /// The job that admitted a feedback reports what it resolved.
    pub(crate) fn answer(&mut self) {
        let inquiries = self.splits.open_inquiries();
        let answers = inquiries.iter().map(|asked| asked.answer()).collect();
        self.turn(|turn| turn.answer(answers)).unwrap();
    }

    /// The open job of this scan panics instead of running.
    pub(crate) fn panic_open(&mut self, scan: ScanNodeKey) {
        self.panics = Some((scan, |job| matches!(job, SplitJob::Open)));
    }

    pub(crate) fn opens(&self, scan: ScanNodeKey) -> usize {
        self.count(scan, |job| matches!(job, SplitJob::Open))
    }

    pub(crate) async fn until(&mut self, reached: impl Fn(&Self) -> bool) {
        let moved = tokio::time::timeout(Duration::from_secs(20), async {
            loop {
                self.step();
                if reached(self) {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await;
        assert!(
            moved.is_ok(),
            "split assignment stopped moving: jobs={} sent={:?} terminal={:?}",
            self.jobs.split.len(),
            self.sent,
            self.script.terminal(),
        );
    }

    /// Until every source is closed and nothing runs.
    pub(crate) async fn until_closed(&mut self) {
        self.until(|bench| bench.rests() && bench.published().is_some())
            .await;
    }

    /// No split job or slow destructor is left.
    pub(crate) fn rests(&self) -> bool {
        self.jobs.split.is_empty() && self.jobs.disposals == 0 && self.running.is_empty()
    }

    /// What was published once the assignment gave its sender away.
    /// `Some(None)` means the counters were lost.
    pub(super) fn published(&self) -> Option<Option<SplitSourceProfile>> {
        let mut profile = self.profile.borrow_mut();
        if profile.seen.is_none() {
            profile.seen = match profile.reader.try_recv() {
                Ok(ProfileSplitDiagnostic::Available(counters)) => Some(Some(counters)),
                Ok(ProfileSplitDiagnostic::Missing(_)) | Err(TryRecvError::Closed) => Some(None),
                Err(TryRecvError::Empty) => None,
            };
        }
        profile.seen
    }

    pub(crate) fn is_published(&self) -> bool {
        self.published().is_some()
    }

    pub(super) fn scan(&self, stage: usize, node: i32) -> ScanNodeKey {
        ScanNodeKey::new(self.stages[stage][0].stage_id().get(), node)
    }

    pub(super) fn sent_to(&self, task: TaskIdentity) -> Vec<Sent> {
        self.sent
            .iter()
            .filter(|(to, _)| *to == task)
            .map(|(_, sent)| sent.clone())
            .collect()
    }

    pub(super) fn fetches(&self, scan: ScanNodeKey) -> usize {
        self.count(scan, |job| matches!(job, SplitJob::Fetch))
    }

    pub(super) fn close_jobs(&self, scan: ScanNodeKey) -> usize {
        self.count(scan, |job| matches!(job, SplitJob::Close(_)))
    }

    fn count(&self, scan: ScanNodeKey, kind: impl Fn(&SplitJob) -> bool) -> usize {
        self.started
            .iter()
            .filter(|(of, job)| *of == scan && kind(job))
            .count()
    }

    pub(crate) fn failure(&self) -> Option<&AttemptFailure> {
        self.script.terminal().map(|terminal| match terminal {
            Terminal::Failed(failure) | Terminal::Stopped { failure, .. } => failure,
            Terminal::Completed => panic!("completed without its root"),
        })
    }

    pub(crate) async fn shutdown(mut self) {
        // The last round may have handed a value to a destructor job.
        self.until(Self::rests).await;
        let until = std::time::Instant::now() + Duration::from_secs(5);
        self.data.drain_original_apply_until(until).await.unwrap();
        self.data.drain_original_rpc_until(until).await.unwrap();
        self.data.shutdown_connector_io_until(until).await.unwrap();
    }
}

use novarocks_query::preparation::scan_source::OwnedSource;
