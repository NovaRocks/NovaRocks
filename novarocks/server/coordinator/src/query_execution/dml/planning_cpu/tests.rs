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

//! Observe dispatch and completion on the original worker. Installation is
//! scoped to one statement, including in a shared test process.

use super::*;
use novarocks_query::cancellation::{QueryCancellationReason, QueryCancellationSource};
use novarocks_query::cpu::{
    DispatchExecutorOwner, ElasticPublishRefusal, ExecutorJobFailure, WorkerClaimError,
};
use std::{
    collections::BTreeMap,
    sync::{Mutex, mpsc},
    time::{Duration, Instant},
};
use tokio::sync::oneshot;

static PAUSES: Mutex<BTreeMap<String, Pause>> = Mutex::new(BTreeMap::new());

struct Pause {
    stage: &'static str,
    started: oneshot::Sender<(String, QueryCancellationView)>,
    release: mpsc::Receiver<()>,
    exited: oneshot::Sender<()>,
}

pub(crate) struct HeldJob {
    id: String,
    pub(crate) started: oneshot::Receiver<(String, QueryCancellationView)>,
    release: Option<mpsc::Sender<()>>,
    pub(crate) exited: oneshot::Receiver<()>,
}

impl HeldJob {
    pub(crate) fn new(id: &str, stage: &'static str) -> Self {
        let (entered, started) = oneshot::channel();
        let (release, wait) = mpsc::channel();
        let (finished, exited) = oneshot::channel();
        PAUSES.lock().unwrap().insert(
            id.to_owned(),
            Pause {
                stage,
                started: entered,
                release: wait,
                exited: finished,
            },
        );
        Self {
            id: id.into(),
            started,
            release: Some(release),
            exited,
        }
    }

    pub(crate) async fn resume(&mut self) {
        self.release.take();
        (&mut self.exited).await.unwrap();
    }
}
impl Drop for HeldJob {
    fn drop(&mut self) {
        self.release.take();
        PAUSES.lock().unwrap().remove(&self.id);
    }
}

pub(super) struct Exit(Option<oneshot::Sender<()>>);
impl Drop for Exit {
    fn drop(&mut self) {
        if let Some(done) = self.0.take() {
            let _ = done.send(());
        }
    }
}

pub(super) fn enter(cancellation: &QueryCancellationView, stage: &str) -> Option<Exit> {
    let id = cancellation
        .decision()
        .map_or("controlled", |decision| decision.query_id().as_ref());
    let pause = {
        let mut gates = PAUSES.lock().unwrap();
        if gates.get(id)?.stage != stage {
            return None;
        }
        gates.remove(id)?
    };
    let _ = pause.started.send((
        std::thread::current()
            .name()
            .unwrap_or_default()
            .to_string(),
        cancellation.clone(),
    ));
    let _ = pause.release.recv();
    Some(Exit(Some(pause.exited)))
}

fn controlled(owner: &DispatchExecutorOwner, source: &QueryCancellationSource) -> WritePlanningCpu {
    let cancellation = source.view();
    WritePlanningCpu {
        dispatcher: owner.executor(),
        control: SqlCompileControl::new(
            None,
            novarocks_query::preparation::planning::sql_cancellation_observation(
                cancellation.clone(),
            ),
        ),
        cancellation,
    }
}

#[tokio::test]
async fn cancelled_before_claim_or_after_publication_does_not_start_the_computation() {
    let mut owner = DispatchExecutorOwner::new();
    let stopped = QueryCancellationSource::new();
    stopped.request(QueryCancellationReason::ClientCancelRequested);
    let pending = controlled(&owner, &stopped)
        .run("before", |_| -> Result<(), SqlCompileError> {
            panic!("already cancelled")
        })
        .await;
    let source = QueryCancellationSource::new();
    let cpu = controlled(&owner, &source);
    let mut pause = HeldJob::new("controlled", "published");
    let ran = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let observed = Arc::clone(&ran);
    let job = cpu.run("published", move |_| {
        observed.store(true, std::sync::atomic::Ordering::SeqCst);
        Ok::<_, SqlCompileError>(())
    });
    let (result, ()) = tokio::join!(job, async {
        (&mut pause.started).await.unwrap();
        source.request(QueryCancellationReason::ClientCancelRequested);
    });
    let held = pause.exited.try_recv().is_err();
    pause.resume().await;
    owner
        .shutdown_until(Instant::now() + Duration::from_secs(20))
        .await
        .unwrap();
    assert!(matches!(pending, Err(SqlCompileError::Cancelled)));
    assert!(matches!(result, Err(SqlCompileError::Cancelled)));
    assert!(held);
    assert!(!ran.load(std::sync::atomic::Ordering::SeqCst));
}

#[tokio::test]
async fn dropping_the_wait_does_not_publish_the_late_output_or_prove_exit() {
    let mut owner = DispatchExecutorOwner::new();
    let source = QueryCancellationSource::new();
    let cpu = controlled(&owner, &source);
    let (started, entered) = oneshot::channel();
    let (resume, release) = mpsc::channel::<()>();
    let marker = Arc::new(());
    let output = Arc::downgrade(&marker);
    let job = cpu.run("running", move |_| {
        let _ = started.send(());
        let _ = release.recv();
        Ok::<_, SqlCompileError>(marker)
    });
    let (result, ()) = tokio::join!(job, async {
        entered.await.unwrap();
        source.request(QueryCancellationReason::ClientCancelRequested);
    });
    let live = output.upgrade().is_some();
    drop(resume);
    owner
        .shutdown_until(Instant::now() + Duration::from_secs(20))
        .await
        .unwrap();
    assert!(matches!(result, Err(SqlCompileError::Cancelled)));
    assert!(live);
    assert!(output.upgrade().is_none());
}

#[tokio::test]
async fn refusal_and_panic_keep_the_original_dispatcher_cause() {
    let mut owner = DispatchExecutorOwner::new();
    let cpu = controlled(&owner, &QueryCancellationSource::new());
    cpu.dispatcher
        .submitter()
        .fail_next_thread_spawn_for_test(std::io::Error::other("write planner spawn"));
    let submit = || cpu.run("unused", |_| Ok::<_, SqlCompileError>(()));
    let failed = submit().await;
    let panic = cpu
        .run("panic", |_| -> Result<(), SqlCompileError> {
            std::panic::panic_any(83u32)
        })
        .await;
    owner
        .shutdown_until(Instant::now() + Duration::from_secs(20))
        .await
        .unwrap();
    let refused = submit().await;
    fn cause(result: Result<(), SqlCompileError>) -> SharedFailureCause {
        match result {
            Err(SqlCompileError::CompilationSource(source)) => source,
            other => panic!("lost dispatcher error: {other:?}"),
        }
    }
    assert!(
        matches!(cause(failed).downcast_ref::<ElasticPublishRefusal>(),Some(ElasticPublishRefusal::Claim(WorkerClaimError::Spawn{source,..})) if source.to_string()=="write planner spawn")
    );
    assert!(
        cause(panic)
            .downcast_ref::<ExecutorJobFailure>()
            .unwrap()
            .original_payload_is::<u32>()
    );
    assert!(matches!(
        cause(refused).downcast_ref::<ElasticPublishRefusal>(),
        Some(ElasticPublishRefusal::Claim(WorkerClaimError::Closed(_)))
    ));
}

#[tokio::test]
async fn closing_after_the_encoding_waiter_leaves_observes_the_original_exit() {
    let mut owner = DispatchExecutorOwner::new();
    let cpu = controlled(&owner, &QueryCancellationSource::new());
    let source = CoordinatorCompletionCustody::new();
    let (started, entered) = oneshot::channel();
    let (resume, release) = mpsc::channel::<()>();
    let marker = Arc::new(());
    let retained = Arc::downgrade(&marker);
    {
        let encode = cpu.encode(&source, move |_| {
            let _ = started.send(());
            let _ = release.recv();
            drop(marker);
            Err("late encoding error".into())
        });
        tokio::pin!(encode);
        tokio::select! {
            _ = &mut encode => panic!("encoding exited before release"),
            started = entered => started.unwrap(),
        }
    }
    let close = source.close();
    tokio::pin!(close);
    let pending = futures::poll!(&mut close).is_pending();
    let held = retained.upgrade().is_some();
    drop(resume);
    if pending {
        close.await.unwrap();
    }
    let released = retained.upgrade().is_none();
    owner
        .shutdown_until(Instant::now() + Duration::from_secs(20))
        .await
        .unwrap();
    assert!(pending && held && released);
}
