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

//! The execution task retains the originals while the writer borrows them.
//! No recovery path consults either failed core.

mod application;
#[cfg(feature = "test-support")]
pub mod probe;
mod takeover;
#[cfg(feature = "test-support")]
pub(super) mod tests {
    use super::probe::Fault;
    use crate::runtime::ports::Bindings;
    pub fn interrupt_job<A: Bindings>(
        writer: &super::Writer<A>,
        mut job: super::Request<A>,
    ) -> super::Request<A> {
        use super::{AttemptJob, JobKey, Work};
        let fault = match job.key {
            JobKey::Diagnostics => Fault::Diagnostic,
            JobKey::Split(_) => Fault::Split,
            JobKey::Attempt(id) => match writer.jobs.attempt[&id].kind {
                AttemptJob::Reader(_) => Fault::Reader,
                _ => return job,
            },
            _ => return job,
        };
        if writer.slot.probe.take(fault) {
            let work = job.work;
            let wait = if fault == Fault::Split {
                writer.slot.probe.before_split_panic.lock().take()
            } else {
                None
            };
            job.work = Work::Future(Box::pin(async move {
                if let Some(wait) = wait {
                    wait.await.expect("test released the Split job");
                }
                drop(work);
                panic!("attempt job failed at {fault:?}")
            }));
        }
        job
    }
}

use super::{
    handle::Handle,
    jobs::{AttemptJob, JobKey, Request, StatementJob, Work},
    message::{Message, release_frame},
    writer::{self, Execution, Result, Writer, infrastructure},
};
use crate::closing::CleanupRequest;
use crate::closing::resend;
use crate::closing::resend::NodeResult;
use crate::logical_source::LogicalSourceClosed;
use crate::runtime::ports::*;
use crate::subscription::read_record::SubscriptionEvent;
use crate::{delivery::StatementBackendHealthFailure, execution::logical_runtime::LogicalExit};
use futures::FutureExt;
use novarocks_attempt::port_projection;
use novarocks_coordination_types::{MonotonicInstant, QueryExecutionError};
use novarocks_execution_types::{NodeExecutionRef, failure::FailureClass};
use std::{collections::BTreeMap, future::poll_fn, panic::AssertUnwindSafe, sync::Arc};
use tokio::sync::oneshot;

fn failed() -> QueryExecutionError {
    infrastructure("logical execution infrastructure failed")
}

fn unproven(detail: &'static str) -> StatementBackendHealthFailure {
    StatementBackendHealthFailure::actual_exit_unproven(
        detail,
        Arc::new(std::io::Error::other(detail)),
    )
}

// The guard also covers cancellation of the outer future. The two scopes
// independently hand their remaining joins to the reaper.
struct Guard<A: Bindings>(Option<Box<Execution<A>>>, Arc<Handle<A>>, Arc<A::Reaper>);

impl<A: Bindings> Drop for Guard<A> {
    fn drop(&mut self) {
        let Some(task) = self.0.take() else {
            return;
        };
        let Execution {
            mut writer, scopes, ..
        } = *task;
        let observer = writer.executors.backend.owner_failure_observer();
        writer.inbox.sender.close();
        let _ = std::panic::catch_unwind(AssertUnwindSafe(|| {
            application::fail(&writer.executors, failed());
        }));
        reject_pending(&mut writer);
        writer.inbox.mark_batch();
        while let Some(message) = writer.inbox.next_in_batch() {
            match message {
                Message::Statement(_, tx) => {
                    let _ = tx.send(Err(LogicalSourceClosed));
                }
                Message::Registry(_, tx) => {
                    let _ = tx.send(Err(LogicalSourceClosed));
                }
                Message::Subscription(SubscriptionEvent::Content(frame)) => release_frame(*frame),
                _ => {}
            }
        }
        if let Some(active) = &mut writer.active {
            takeover::stop(active);
        }
        writer
            .slot
            .exit
            .unproven(unproven("execution supervision ended before local release"));
        writer.reception.close_all();
        drop(scopes);
        // Removal of an unproven registration also removes its join
        // waiter. Keep polling the same physical join outside the registry.
        let joined = self.1.join();
        self.2.monitor_cleanup(
            Arc::from(format!("{:?}", writer.activation.execution().query_id())),
            async move {
                let _ = joined.await;
            },
        );
        observer.retain_unproven(Box::new(writer));
    }
}

fn reject_pending<A: Bindings>(writer: &mut Writer<A>) {
    for reply in writer.output.applied.drain(..) {
        let _ = reply.send(Err(LogicalSourceClosed));
    }
    if let Some((reply, _)) = writer.output.registry.take() {
        let _ = reply.send(Err(LogicalSourceClosed));
    }
    for permit in writer.output.permits.drain(..) {
        permit.release();
    }
    writer.inbox.discard_positions();
}

pub async fn run<A: Bindings>(
    task: Box<Execution<A>>,
    handle: Arc<Handle<A>>,
    reaper: Arc<A::Reaper>,
) -> LogicalExit {
    let mut guard = Guard(Some(task), handle.clone(), reaper);
    let task = guard.0.as_deref_mut().unwrap();
    let result = AssertUnwindSafe(writer::run(task)).catch_unwind().await;
    if matches!(result, Ok(Ok(()))) {
        drop(guard.0.take());
        return LogicalExit::Completed;
    }
    if !task.commands.borrow().committed {
        task.writer.inbox.sender.close();
        task.writer.executors.cancel.stop();
        let release = task.writer.executors.governance.close_uninstalled();
        if release.is_ok() {
            drop(guard.0.take());
        }
        return LogicalExit::OwnerFailed(release.err().unwrap_or_else(failed));
    }
    let error = if task.writer.in_attempt {
        QueryExecutionError::from_execution(port_projection::owner_failure())
    } else {
        match result {
            Ok(Err(error))
                if error
                    .execution_failure()
                    .is_some_and(|failure| failure.fact().class() == FailureClass::Invariant) =>
            {
                error
            }
            _ => failed(),
        }
    };
    // End woke the reader on this runtime. Let it run while the original
    // supervisor still owns the failed writer and has not reported its failure.
    #[cfg(all(feature = "test-support", novarocks_dev_controls))]
    {
        let release = task.writer.slot.probe.after_end.lock().take();
        if let Some(release) = release {
            let _ = release.await;
        }
    }
    let recovery = AssertUnwindSafe(recover(task, handle, error.clone()))
        .catch_unwind()
        .await;
    match recovery {
        Ok(Ok(())) => drop(guard.0.take()),
        Ok(Err(cause)) => {
            tracing::error!(%cause,"Execution cleanup could not prove physical exit")
        }
        Err(_) => tracing::error!("Execution supervisor panicked"),
    }
    LogicalExit::OwnerFailed(error)
}

async fn recover<A: Bindings>(
    task: &mut Execution<A>,
    handle: Arc<Handle<A>>,
    error: QueryExecutionError,
) -> Result {
    let writer = &mut task.writer;
    let cut = writer.clock.now();
    let mut end = cut.saturating_add(writer.slot.request.max_error_duration);
    if let Some(earlier) = writer.cutoff {
        end = end.min(earlier);
    }
    if let Some(cut) = writer
        .executors
        .consumer
        .original_ready_promise(writer.activation)?
    {
        end = end.min(cut.convergence_deadline());
    }
    writer.inbox.sender.stop_sources();
    application::fail(&writer.executors, error.clone());
    let observer = writer.executors.backend.owner_failure_observer();
    let (_, until) = observer.cleanup_deadline(end);
    #[cfg(feature = "test-support")]
    let probe = writer.slot.clone();
    #[cfg(feature = "test-support")]
    let until = probe
        .probe
        .statement_until
        .get()
        .copied()
        .map_or(until, |earlier| until.min(earlier));
    let cleanup = takeover::run(task, cut, end, error);
    tokio::pin!(cleanup);
    tokio::select! {
        biased;
        ()=observer.wait_cleanup_deadline(until)=>{
            let join=handle.join();
            let (send,exit)=oneshot::channel();
            observer.register_cleanup_wait(async move{
                let signalled=exit.await.is_ok();
                join.await;
                signalled
            });
            #[cfg(feature="test-support")]
            probe.probe.detached.notify_one();
            let result=cleanup.await;
            if result.is_ok(){let _=send.send(());}
            result
        }
        result=&mut cleanup=>result
    }
}
