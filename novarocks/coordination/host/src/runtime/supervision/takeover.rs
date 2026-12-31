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

//! Drain the original queue and join sets without calling a failed core.

use super::*;
use crate::diagnostics::collector::CollectorInput;
use crate::runtime::ports::*;
use crate::send::report::SendFailures;
use crate::{runtime::activation::ActivatedMaterial, runtime::writer::splits::SplitSupply};
use novarocks_coordination_runtime::JobExit;
use tokio::task::JoinError;

#[derive(Default)]
struct Recovery<A: Bindings> {
    failures: SendFailures,
    closes: BTreeMap<NodeExecutionRef, (CleanupRequest, oneshot::Receiver<NodeResult>)>,
    unconfirmed: BTreeMap<NodeExecutionRef, CleanupRequest>,
    remote: Option<oneshot::Sender<bool>>,
    settle: Option<oneshot::Receiver<bool>>,
    application: Option<oneshot::Receiver<Result>>,
    /// Only collects sources from the jobs that still have one, and closes them.
    splits: Option<SplitSupply<A>>,
    started: bool,
    finalizing: bool,
    error: Option<QueryExecutionError>,
}

pub async fn run<A: Bindings>(
    task: &mut Execution<A>,
    cut: MonotonicInstant,
    end: MonotonicInstant,
    error: QueryExecutionError,
) -> Result {
    let mut state = Recovery::default();
    let writer = &mut task.writer;
    #[cfg(feature = "test-support")]
    writer.slot.probe.stop_at(super::probe::Fault::Supervisor);
    reject_pending(writer);
    writer.counter = None;
    // The reads handed over so far keep running within the same cleanup.
    writer.collect(CollectorInput::Until(end));
    writer.collector = None;
    if let Some(active) = &mut writer.active {
        active.roster.tighten(end);
        stop(active);
        state.splits = active.split.take();
        state.close_splits(writer);
    }
    writer.reception.close_all();
    for (id, send) in &writer.jobs.sends {
        if matches!(
            writer.jobs.attempt[id].kind,
            AttemptJob::Send { closing: false }
        ) {
            send.withdraw();
        }
    }
    // A send body still in the output queue has not been launched. Its
    // original reporter supplies the single unlaunched result on disposal.
    for request in &mut writer.output.jobs {
        request.closing = true;
        if matches!(request.work, Work::Send(_)) {
            let body = std::mem::replace(&mut request.work, Work::Blocking(Box::new(|| {})));
            request.work = Work::Blocking(Box::new(move || drop(body)));
            request.control = false;
        }
    }
    writer.stopped = true;
    task.launch();
    let owners = task.writer.executors.clone();
    loop {
        task.scopes.collect(&mut task.writer.jobs.exits);
        let writer = &mut task.writer;
        writer.inbox.mark_batch();
        while let Some(message) = writer.inbox.next_in_batch() {
            state.message(writer, message);
        }
        while let Some(exit) = writer.jobs.exits.pop_front() {
            if let Err(cause) = state.exit(writer, exit) {
                state.error.get_or_insert(cause);
            }
        }
        application::drain_requests(&owners);
        if !state.started
            && !writer
                .jobs
                .statement
                .values()
                .any(|job| matches!(job.kind, StatementJob::Activate))
        {
            state.start(writer, end, &error);
        }
        if state.started
            && state.closes.is_empty()
            && let Some(remote) = state.remote.take()
        {
            if !state.unconfirmed.is_empty() {
                let unconfirmed = state.unconfirmed.keys().copied().collect::<Vec<_>>();
                tracing::warn!(
                    ?unconfirmed,
                    "Worker closure tracking ended without confirmation"
                );
            }
            writer.release.nodes_settled(&writer.slot.exit);
            let _ = remote.send(state.unconfirmed.is_empty());
        }
        if state.started
            && writer.jobs.attempt_exited()
            && let Err(cause) = writer.schedule_release(None)
        {
            state.error.get_or_insert(cause);
        }
        // An in-flight resource or preparation return still owns the
        // original. Inspect the application inventory after that job joins.
        if !writer
            .jobs
            .statement
            .values()
            .any(|job| matches!(job.kind, StatementJob::Backend))
            && let Some(rx) = state.settle.take()
        {
            state.application_job(writer, application::recover(owners.clone(), cut, end, rx));
        }
        task.launch();
        let writer = &mut task.writer;
        if task.scopes.empty() && writer.jobs.exits.is_empty() && writer.tails.empty() {
            if let Some(error) = state.error.take() {
                return Err(error);
            }
            if state.finalizing {
                writer.inbox.sender.close();
                return Ok(());
            }
            if owners.backend.tails_exited(writer.activation) {
                state.finalizing = true;
                state.application_job(writer, application::finish(owners.clone()));
                task.launch();
                continue;
            }
        }
        tokio::select! {
            ()=writer.inbox.ready()=>{},
            exit=task.scopes.next()=>writer.jobs.exits.push_back(exit),
            tail=poll_fn(|cx|owners.backend.poll_tail_work(cx)),if !state.finalizing=>writer.tails.claimed.push_back(tail),
        }
    }
}

pub fn stop<A: Bindings>(active: &mut ActivatedMaterial<A>) {
    if let Some(splits) = &mut active.split {
        splits.stop();
    }
    if let Some(filters) = &active.filters {
        filters.close();
    }
}

impl<A: Bindings> Recovery<A> {
    fn start(
        &mut self,
        writer: &mut Writer<A>,
        end: MonotonicInstant,
        error: &QueryExecutionError,
    ) {
        self.started = true;
        let _ = writer.slot.take_result();
        let active = writer
            .active
            .take()
            .or_else(|| writer.slot.take_material().map(Box::new));
        let mut branches = Vec::new();
        if let Some(mut active) = active {
            stop(&mut active);
            if let Some(splits) = active.split.take() {
                self.splits = Some(splits);
                self.close_splits(writer);
            }
            active.roster.tighten(end);
            let ActivatedMaterial {
                core,
                roster,
                mut clients,
                requests,
                payloads,
                members,
                initial_membership,
                filters,
                collection,
                publications,
                statement,
                ..
            } = *active;
            for node in roster.transfer() {
                let request = node.request;
                let key = request.node_execution();
                let client = clients.remove(&key).expect("original client");
                branches.push(request);
                let (tx, rx) = oneshot::channel();
                self.closes.insert(key, (request, rx));
                writer.output.jobs.push_back(Request {
                    key: JobKey::Close(key),
                    control: true,
                    closing: true,
                    work: Work::Future(Box::pin(async move {
                        let _ = tx.send(resend::run(node, client).await);
                    })),
                });
            }
            writer.dispose(move || {
                drop((
                    core,
                    clients,
                    requests,
                    payloads,
                    members,
                    initial_membership,
                    filters,
                    collection,
                    publications,
                    statement,
                ))
            });
        }
        tracing::error!(execution=?writer.activation.execution(),conclusion=?writer.conclusion,?branches,%error,"Execution writer failed");
        let logical = writer.logical.take();
        writer.dispose(move || drop(logical));
        let (tx, rx) = oneshot::channel();
        self.remote = Some(tx);
        self.settle = Some(rx);
    }

    fn close_splits(&mut self, writer: &mut Writer<A>) {
        if let Some(splits) = &mut self.splits {
            crate::runtime::writer::splits::start_jobs(
                splits,
                writer.now,
                &mut writer.jobs.split,
                &mut writer.output.jobs,
                &writer.inbox.sender,
            );
            if let Some(discarded) = splits.take_discarded() {
                writer.dispose(move || drop(discarded));
            }
        }
    }

    fn application_job(
        &mut self,
        writer: &mut Writer<A>,
        job: impl Future<Output = Result> + Send + 'static,
    ) {
        let (tx, rx) = oneshot::channel();
        self.application = Some(rx);
        writer.output.jobs.push_back(Request {
            key: JobKey::RecoverApplication,
            control: false,
            closing: true,
            work: Work::Future(Box::pin(async move {
                let _ = tx.send(job.await);
            })),
        });
    }

    fn message(&mut self, writer: &mut Writer<A>, message: Message<A>) {
        match message {
            Message::Statement(_, tx) => {
                let _ = tx.send(Err(LogicalSourceClosed));
            }
            Message::Registry(_, tx) => {
                let _ = tx.send(Err(LogicalSourceClosed));
            }
            Message::Send(report) => {
                if let Some(state) = writer.jobs.sends.get_mut(&report.generation) {
                    state.settle(report, &mut self.failures);
                }
            }
            Message::Subscription(SubscriptionEvent::Content(frame)) => release_frame(*frame),
            Message::Released(report) => writer.jobs.release = Some(report),
            Message::Split(id, result) => {
                let job = writer.jobs.split.get_mut(&id).unwrap();
                job.reported = true;
                if let Some(splits) = &mut self.splits {
                    // A stopped assignment has no failure left to report.
                    let _ = splits.finish(id, job.kind, *result);
                }
                self.close_splits(writer);
            }
            _ => {}
        }
    }

    fn exit(&mut self, writer: &mut Writer<A>, (key, result): JobExit<JobKey, ()>) -> Result {
        match key {
            JobKey::Attempt(id) => {
                let job = writer.jobs.attempt.remove(&id).unwrap();
                match job.kind {
                    AttemptJob::Send { .. } => {
                        let mut state = writer.jobs.sends.remove(&id).unwrap();
                        let panicked = result.as_ref().is_err_and(JoinError::is_panic);
                        let _ = state.missing(&mut self.failures, writer::job_failure(panicked));
                    }
                    AttemptJob::Reader(key) => writer.reception.retire(key),
                    _ => {}
                }
            }
            JobKey::Split(id) => {
                let job = writer.jobs.split.remove(&id).unwrap();
                if !job.reported
                    && let Some(splits) = &mut self.splits
                {
                    splits.lost(job.kind);
                }
            }
            JobKey::Statement(action) => {
                let job = writer.jobs.statement.remove(&action).unwrap();
                if matches!(job.kind, StatementJob::StartRelay) {
                    writer.relay_joined();
                }
            }
            JobKey::Release => writer.release_exit(result)?,
            JobKey::Tail(_) | JobKey::RetireProducer => writer.tail_exit((key, result))?,
            JobKey::Dispose => {
                writer.jobs.disposals -= 1;
                result.map_err(|_| infrastructure("attempt disposal failed"))?;
            }
            JobKey::Diagnostics => writer.collector_exit(result),
            JobKey::Close(node) => {
                let (request, mut reply) = self.closes.remove(&node).unwrap();
                match (result, reply.try_recv()) {
                    (Ok(()), Ok(NodeResult::Confirmed(closure))) => {
                        tracing::debug!(
                            ?node,
                            ?closure,
                            "Worker closure confirmed during recovery"
                        );
                    }
                    (Ok(()), Ok(NodeResult::Unconfirmed(request))) => {
                        tracing::warn!(?request, "Last unconfirmed worker closure send");
                        self.unconfirmed.insert(node, request);
                    }
                    (error, _) => {
                        tracing::warn!(?error, ?request, "Worker closure send failed");
                        self.unconfirmed.insert(node, request);
                    }
                }
            }
            JobKey::RecoverApplication => {
                result.map_err(|_| infrastructure("application cleanup job failed"))?;
                self.application.take().unwrap().try_recv().map_err(|_| {
                    infrastructure("application cleanup returned without a result")
                })??;
            }
        }
        Ok(())
    }
}
