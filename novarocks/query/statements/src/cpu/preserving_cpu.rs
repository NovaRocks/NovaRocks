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

//! Stable receipt for CPU preparation on the existing elastic worker owner.
//! Reading this API supplies no physical limit or finite-source qualification.

use super::*;
use std::{
    panic::{AssertUnwindSafe, catch_unwind},
    sync::atomic::{AtomicBool, Ordering},
};

/// Normal refusal preserves the same unpublished call in its original slot.
#[derive(Debug)]
pub enum ElasticPublishRefusal {
    Empty,
    ForeignPool,
    Claim(WorkerClaimError),
}

impl std::fmt::Display for ElasticPublishRefusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Empty => f.write_str("elastic executor has no unpublished job"),
            Self::ForeignPool => f.write_str("elastic job belongs to a different executor"),
            Self::Claim(error) => error.fmt(f),
        }
    }
}

impl std::error::Error for ElasticPublishRefusal {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Claim(error) => Some(error),
            _ => None,
        }
    }
}

impl novarocks_failure_types::FailureProjection for ElasticPublishRefusal {
    fn failure_fact(&self) -> novarocks_failure_types::FailureFact {
        match self {
            Self::Claim(error) => error.failure_fact(),
            _ => crate::execution_error::QueryFailureReason::ExecutorSourceContract.failure_fact(),
        }
    }
}
pub struct ElasticPrepareRefusal<F> {
    work: F,
}
impl<F> ElasticPrepareRefusal<F> {
    pub fn into_work(self) -> F {
        self.work
    }
}
impl<F> std::fmt::Debug for ElasticPrepareRefusal<F> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("ElasticPrepareRefusal(nonempty receipt)")
    }
}
#[must_use = "Keep the original unpublished call or publish it once"]
pub struct ElasticPreparedJob {
    work: Arc<CpuWork>,
}
struct CpuInput {
    call: Option<Box<dyn FnOnce() -> CpuResult + Send>>,
    result: Option<oneshot::Sender<Result<CpuResult, ExecutorJobFailure>>>,
    // This is an alias of the original stable input/source owner, not a newly
    // minted budget. Its final Drop is part of this worker's actual exit.
    custody: Option<Arc<dyn Send + Sync>>,
}
pub(super) struct CpuWork {
    pool: std::sync::Weak<ElasticWorkerPool>,
    input: Mutex<CpuInput>,
    exit: Arc<bounded_worker::BoundedWorkerActualExit>,
    notification: Mutex<[Option<ExecutorJobFailure>; 2]>,
    exited: AtomicBool,
}
/// Known requested layouts of this original author, not a complete payment.
/// Platform Mutex/channel backing and the actual retained input/result graph
/// are deliberately excluded rather than guessed from dependency internals.
#[derive(Clone, Copy, Debug)]
pub struct ElasticJobGeometry {
    pub header: std::alloc::Layout,
    pub actual_exit_header: std::alloc::Layout,
    pub call: std::alloc::Layout,
    pub prepared_inline: std::alloc::Layout,
    pub receipt_inline: std::alloc::Layout,
    pub worker_record_inline: std::alloc::Layout,
}
fn make_cpu_call<T, F>(work: F) -> impl FnOnce() -> CpuResult + Send + 'static
where
    T: Send + 'static,
    F: FnOnce() -> T + Send + 'static,
{
    move || Box::new(work()) as CpuResult
}
impl ElasticExecutor {
    pub fn preserving_geometry_for_composition<T, F>() -> Result<
        ElasticJobGeometry,
        novarocks_type_contract::owned_resources::layout::LayoutResourceError,
    >
    where
        T: Send + 'static,
        F: FnOnce() -> T + Send + 'static,
    {
        fn layout<I, O>(_: fn(I) -> O) -> std::alloc::Layout {
            std::alloc::Layout::new::<O>()
        }
        Ok(ElasticJobGeometry {
            header: novarocks_type_contract::owned_resources::layout::arc_layout(
                std::alloc::Layout::new::<CpuWork>(),
            )?,
            actual_exit_header: novarocks_type_contract::owned_resources::layout::arc_layout(
                std::alloc::Layout::new::<bounded_worker::BoundedWorkerActualExit>(),
            )?,
            call: layout(make_cpu_call::<T, F>),
            prepared_inline: std::alloc::Layout::new::<ElasticPreparedJob>(),
            receipt_inline: std::alloc::Layout::new::<ExecutorJobReceipt<T>>(),
            worker_record_inline: std::alloc::Layout::new::<ElasticWorkerState>(),
        })
    }
    /// Original callers must pay/retain the actual input and this header before
    /// preparation. The custody alias points to that same stable packet.
    /// The unique input is not captured by a cancellable publisher future.
    pub fn prepare_cpu_preserving_in<T, F, G>(
        &self,
        work: F,
        custody: &Arc<G>,
        receipt: &mut Option<ExecutorJobReceipt<T>>,
    ) -> Result<ElasticPreparedJob, ElasticPrepareRefusal<F>>
    where
        T: Send + 'static,
        F: FnOnce() -> T + Send + 'static,
        G: Send + Sync + 'static,
    {
        self.prepare_job_in(work, Some(custody.clone()), receipt)
    }

    pub(super) fn prepare_job_in<T, F>(
        &self,
        work: F,
        custody: Option<Arc<dyn Send + Sync>>,
        receipt: &mut Option<ExecutorJobReceipt<T>>,
    ) -> Result<ElasticPreparedJob, ElasticPrepareRefusal<F>>
    where
        T: Send + 'static,
        F: FnOnce() -> T + Send + 'static,
    {
        if receipt.is_some() {
            return Err(ElasticPrepareRefusal { work });
        }
        let (result, receiver) = oneshot::channel();
        let exit = Arc::new(bounded_worker::BoundedWorkerActualExit::new());
        let record = Arc::new(CpuWork {
            pool: Arc::downgrade(&self.pool),
            input: Mutex::new(CpuInput {
                call: Some(Box::new(make_cpu_call(work))),
                result: Some(result),
                custody,
            }),
            exit: Arc::clone(&exit),
            notification: Mutex::new([None, None]),
            exited: AtomicBool::new(false),
        });
        *receipt = Some(ExecutorJobReceipt {
            result: Some(receiver),
            exit,
            _result: std::marker::PhantomData,
        });
        Ok(ElasticPreparedJob { work: record })
    }
    /// Synchronous original worker publication. No job F, callback or wake runs
    /// under pool State; a normal refusal leaves the exact prepared slot full.
    pub fn publish_cpu_preserving_in(
        &self,
        prepared: &mut Option<ElasticPreparedJob>,
    ) -> Result<(), ElasticPublishRefusal> {
        let original = prepared.as_ref().ok_or(ElasticPublishRefusal::Empty)?;
        if !original.work.pool.ptr_eq(&Arc::downgrade(&self.pool)) {
            return Err(ElasticPublishRefusal::ForeignPool);
        }
        let mut claim = self.claim_worker().map_err(ElasticPublishRefusal::Claim)?;
        self.publish_claimed_in(&mut claim, prepared)?.notify();
        Ok(())
    }

    /// Publishes on the exact claimed worker, leaving the original slot
    /// available to its owner on refusal.
    pub fn publish_claimed_in(
        &self,
        claim: &mut WorkerClaim,
        prepared: &mut Option<ElasticPreparedJob>,
    ) -> Result<ElasticPublication, ElasticPublishRefusal> {
        let original = prepared.as_ref().ok_or(ElasticPublishRefusal::Empty)?;
        if !Arc::ptr_eq(&claim.pool, &self.pool)
            || !original.work.pool.ptr_eq(&Arc::downgrade(&self.pool))
        {
            return Err(ElasticPublishRefusal::ForeignPool);
        }
        let publication = claim
            .publish(Arc::clone(&original.work))
            .map_err(ElasticPublishRefusal::Claim)?;
        // The accepted original command/thread already owns another alias.
        drop(prepared.take());
        Ok(publication)
    }
}
impl CpuWork {
    pub(super) fn run(self: &Arc<Self>, pool: &Arc<ElasticWorkerPool>, id: WorkerId) {
        let (call, result) = {
            let mut input = self.input.lock().unwrap_or_else(|e| e.into_inner());
            (
                input.call.take().expect("original CPU call runs once"),
                input
                    .result
                    .take()
                    .expect("original CPU result sender exists"),
            )
        };
        let outcome = {
            let _running = ExecutorGauge::enter(&pool.running_jobs);
            catch_unwind(AssertUnwindSafe(call)).map_err(ExecutorJobFailure::panicked)
        };
        // A normal caught F panic retains the opaque Box in the original
        // result channel. It does not keep the CPU worker position forever.
        if let Err(original) = catch_unwind(AssertUnwindSafe(|| {
            if let Err(undelivered) = result.send(outcome) {
                drop(undelivered);
            }
        })) {
            self.fail(pool, id, ExecutorJobFailure::panicked(original));
        }
    }
    pub(super) fn finish_custody(self: &Arc<Self>, pool: &Arc<ElasticWorkerPool>, id: WorkerId) {
        let custody = self
            .input
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .custody
            .take();
        if let Err(original) = catch_unwind(AssertUnwindSafe(|| drop(custody))) {
            self.fail(pool, id, ExecutorJobFailure::panicked(original));
        }
    }
    pub(super) fn publish_exit(self: &Arc<Self>, pool: &Arc<ElasticWorkerPool>, id: WorkerId) {
        self.exited.store(true, Ordering::Release);
        if let Some(original) = self.exit.publish(1, None) {
            self.fail(pool, id, ExecutorJobFailure::panicked(original));
        }
    }
    fn fail(
        self: &Arc<Self>,
        pool: &Arc<ElasticWorkerPool>,
        id: WorkerId,
        cause: ExecutorJobFailure,
    ) -> ! {
        // The same original worker map retains the record; this is not a
        // second failure registry or reaper. It cannot report a clean drain.
        {
            let mut state = pool.state.lock().unwrap_or_else(|e| e.into_inner());
            state.accepting = false;
            state.workers.insert(
                id,
                ElasticWorkerState::Failed {
                    _original: Arc::clone(self),
                },
            );
        }
        pool.request_close();
        self.notification.lock().unwrap_or_else(|e| e.into_inner())[0] = Some(cause.clone());
        if let Some(original) = self.exit.publish(2, Some(&cause)) {
            self.notification.lock().unwrap_or_else(|e| e.into_inner())[1] =
                Some(ExecutorJobFailure::panicked(original));
        }
        // Thread termination alone does not clear this original failed row.
        // Owner explicit failure disposition is a separate operation.
        std::panic::resume_unwind(Box::new(CpuWorkerUnproven));
    }
}
impl Drop for CpuWork {
    fn drop(&mut self) {
        if !self.exited.load(Ordering::Acquire) {
            // An unpublished refusal or an accepted command lost when its
            // original worker failed has no actual-exit proof. Wake the same
            // observer with a typed unproven phase, never a successful exit.
            if let Some(original) = self
                .exit
                .publish(2, Some(&ExecutorJobFailure::ExecutorClosed))
            {
                std::panic::resume_unwind(original);
            }
        }
    }
}
struct CpuWorkerUnproven;

#[cfg(test)]
mod tests;
