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

//! Development session output for Worker-authored Participation facts.

use super::{Action, Authorized, WorkerObservationControls};
use novarocks_cluster_types::WorkerProcessId;
use novarocks_dev_controls::scope::ProcessBinding;
use novarocks_dev_controls::target_binding::ParticipationObservationRecord;
use novarocks_worker::{
    ParticipationAbortOrigin, ParticipationLifecycleEvent, ParticipationLifecycleFact,
    ParticipationLifecycleObserver,
};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, mpsc};
use std::thread;

#[derive(Default)]
struct OutputState {
    closed: AtomicBool,
    finish: AtomicBool,
    overflow: AtomicBool,
}

struct Ingress {
    process: WorkerProcessId,
    state: Arc<OutputState>,
    sender: mpsc::SyncSender<ParticipationLifecycleEvent>,
    worker: thread::Thread,
}

impl ParticipationLifecycleObserver for Ingress {
    fn try_observe(&self, event: ParticipationLifecycleEvent) {
        if event.participation.worker_process_id() != self.process
            || self.state.closed.load(Ordering::Acquire)
        {
            return;
        }
        if let Err(mpsc::TrySendError::Full(_)) = self.sender.try_send(event) {
            self.state.overflow.store(true, Ordering::Release);
        }
        self.worker.unpark();
    }
}

// Design: ADR-0291 (docs/adr/ADR-0291-participation-observations-follow-original-close-facts.md)
pub(crate) struct ParticipationObservationOutput {
    ingress: Arc<Ingress>,
    worker: Option<thread::JoinHandle<Result<(), String>>>,
}

impl ParticipationObservationOutput {
    #[expect(
        clippy::disallowed_methods,
        reason = "The development role session closes and joins its independent observation output."
    )]
    pub(crate) fn start(controls: Arc<WorkerObservationControls>) -> Result<Option<Self>, String> {
        let ProcessBinding::Worker(process) = controls.process else {
            return Err("Participation output requires a BE role".into());
        };
        let grants = controls
            .actions
            .iter()
            .filter(|action| action.action == Action::ParticipationLifecycle && !action.bind)
            .count();
        if grants == 0 {
            return Ok(None);
        }
        // Every declared grant pays for one close and one completion fact.
        let capacity = grants
            .checked_mul(2)
            .ok_or("Participation observation capacity overflow")?;
        let (sender, receiver) = mpsc::sync_channel(capacity);
        let state = Arc::new(OutputState::default());
        let worker_state = Arc::clone(&state);
        let worker = thread::Builder::new()
            .name("backend-participation-observation".into())
            .spawn(move || run_output(controls, receiver, &worker_state))
            .map_err(|error| error.to_string())?;
        let ingress = Arc::new(Ingress {
            process,
            state,
            sender,
            worker: worker.thread().clone(),
        });
        Ok(Some(Self {
            ingress,
            worker: Some(worker),
        }))
    }

    pub(crate) fn observer(&self) -> Arc<dyn ParticipationLifecycleObserver> {
        self.ingress.clone()
    }

    pub(crate) fn close_ingress(&self) {
        self.ingress.state.closed.store(true, Ordering::Release);
    }

    pub(crate) fn join(&mut self) -> Result<(), String> {
        self.close_ingress();
        let Some(worker) = self.worker.take() else {
            return Ok(());
        };
        self.ingress.state.finish.store(true, Ordering::Release);
        self.ingress.worker.unpark();
        worker
            .join()
            .map_err(|_| "Participation observation output panicked".to_string())?
    }
}

impl Drop for ParticipationObservationOutput {
    fn drop(&mut self) {
        if let Err(error) = self.join() {
            tracing::error!(%error, "Participation observation output cleanup failed");
        }
    }
}

fn run_output(
    controls: Arc<WorkerObservationControls>,
    receiver: mpsc::Receiver<ParticipationLifecycleEvent>,
    state: &OutputState,
) -> Result<(), String> {
    let mut grants: Vec<_> = controls
        .actions
        .iter()
        .filter(|action| action.action == Action::ParticipationLifecycle && !action.bind)
        .map(|authorized| OutputGrant {
            authorized,
            publication: Publication::Empty,
        })
        .collect();
    loop {
        for event in receiver.try_iter() {
            publish_selected(&mut grants, controls.process, event)?;
        }
        if state.finish.load(Ordering::Acquire) {
            // Worker producers have joined. Include input enqueued between the
            // first drain and the finish signal.
            for event in receiver.try_iter() {
                publish_selected(&mut grants, controls.process, event)?;
            }
            break;
        }
        thread::park();
    }
    if state.overflow.load(Ordering::Acquire) {
        return Err("Participation observation output overflowed".into());
    }
    Ok(())
}

fn publish_selected(
    grants: &mut [OutputGrant<'_>],
    process: ProcessBinding,
    event: ParticipationLifecycleEvent,
) -> Result<(), String> {
    let mut selected = None;
    for grant in grants {
        if grant
            .authorized
            .matches(process, event.participation.query_execution_id())?
            && selected.replace(grant).is_some()
        {
            return Err("Participation observation matched multiple grants".into());
        }
    }
    if let Some(grant) = selected {
        grant.publish(process, event)?;
    }
    Ok(())
}

struct OutputGrant<'a> {
    authorized: &'a Authorized,
    publication: Publication,
}

enum Publication {
    Empty,
    Expired(ParticipationLifecycleEvent),
    Completed,
}

impl OutputGrant<'_> {
    fn publish(
        &mut self,
        process: ProcessBinding,
        event: ParticipationLifecycleEvent,
    ) -> Result<(), String> {
        use ParticipationAbortOrigin::{LocalLeaseExpiry, RequestOrPolicy};
        use ParticipationLifecycleFact::{AbortConverged, LocalLeaseExpired};

        let kind = match (&self.publication, event.fact) {
            (Publication::Empty, LocalLeaseExpired) => ParticipationObservationRecord::LeaseExpired,
            (Publication::Expired(expiry), AbortConverged(LocalLeaseExpiry))
                if expiry.participation == event.participation
                    && expiry.close_epoch == event.close_epoch =>
            {
                ParticipationObservationRecord::TerminationCompleted
            }
            (Publication::Empty, AbortConverged(RequestOrPolicy { .. })) => {
                ParticipationObservationRecord::TerminationCompleted
            }
            _ => return Err("Unexpected Participation observation order or close epoch".into()),
        };

        let claim = if matches!(self.publication, Publication::Empty) {
            Some(
                self.authorized
                    .grant
                    .claim_once(process)
                    .map_err(|error| error.to_string())?,
            )
        } else {
            None
        };
        kind.write_private(&self.authorized.binding_path(), &marker_line(kind, event))
            .map_err(|error| format!("publish Participation observation: {error}"))?;
        if let Some(mut claim) = claim {
            claim.record_hit().map_err(|error| error.to_string())?;
        }
        self.publication = match kind {
            ParticipationObservationRecord::LeaseExpired => Publication::Expired(event),
            ParticipationObservationRecord::TerminationCompleted => Publication::Completed,
        };
        Ok(())
    }
}

fn marker_line(kind: ParticipationObservationRecord, event: ParticipationLifecycleEvent) -> String {
    use std::fmt::Write;

    let participation = event.participation;
    let execution = participation.query_execution_id();
    let mut line = format!(
        "{} execution_id={}:{}:{} coordinator={} backend={} close_epoch={}",
        kind.marker(),
        execution.query_id().high(),
        execution.query_id().low(),
        execution.attempt_id().get(),
        participation.coordinator_process_id(),
        participation.worker_process_id(),
        event.close_epoch,
    );
    if let ParticipationLifecycleFact::AbortConverged(origin) = event.fact {
        write!(line, " cause={}", origin.cause().as_str()).expect("write to String");
    }
    line.push('\n');
    line
}

#[cfg(test)]
mod tests {
    use super::*;
    use novarocks_execution_types::task_execution::identity::ParticipationRef;
    use novarocks_execution_types::{AttemptId, QueryExecutionId, QueryId};

    #[test]
    fn full_participation_observation_queue_does_not_wait_for_the_reader() {
        let process = novarocks_cluster_types::testkit::worker_process_id();
        let state = Arc::new(OutputState::default());
        let (sender, receiver) = mpsc::sync_channel(2);
        let event = ParticipationLifecycleEvent {
            participation: ParticipationRef::new(
                QueryExecutionId::new(QueryId::new(7, 9), AttemptId::new(1).unwrap()).unwrap(),
                novarocks_cluster_types::testkit::coordinator_process_id(),
                process,
            ),
            close_epoch: 2,
            fact: ParticipationLifecycleFact::LocalLeaseExpired,
        };
        let ingress = Ingress {
            process,
            state: Arc::clone(&state),
            sender,
            worker: thread::current(),
        };
        ingress.try_observe(event);
        ingress.try_observe(event);
        ingress.try_observe(event);
        assert!(state.overflow.load(Ordering::Acquire));
        assert_eq!(receiver.try_iter().collect::<Vec<_>>(), vec![event; 2]);
        state.closed.store(true, Ordering::Release);
        ingress.try_observe(event);
        assert!(matches!(
            receiver.try_recv(),
            Err(mpsc::TryRecvError::Empty)
        ));
    }
}
