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

//! Original serial owner's stable call/result and borrowed actual-exit poll.
//! No publisher task, implicit Drop submission, queue or capacity author.

use super::*;
use novarocks_query::cpu::{
    DispatchExecutor, ElasticExecutor, ElasticPreparedJob, ExecutorJobReceipt,
};
use novarocks_workload_control::joint_admission::JointClaimView;
use std::task::{Context, Poll};

trait OriginalCall<T>: Send {
    fn run(&mut self, result: &ConnectorSourceCloseResult<'_>) -> Option<T>;
    fn withdraw(&mut self) -> Option<T>;
}
struct OriginalInput<I, T> {
    input: I,
    apply: fn(&mut I, &ConnectorSourceCloseResult<'_>) -> Option<T>,
    return_unpublished: Option<fn(&mut I) -> Option<T>>,
}
impl<I: Send, T> OriginalCall<T> for OriginalInput<I, T> {
    fn run(&mut self, result: &ConnectorSourceCloseResult<'_>) -> Option<T> {
        (self.apply)(&mut self.input, result)
    }

    fn withdraw(&mut self) -> Option<T> {
        self.return_unpublished
            .and_then(|recover| recover(&mut self.input))
    }
}
type Call<T> = Box<dyn OriginalCall<T>>;
struct ConnectorCallLoan<'a, T: Send + 'static> {
    header: &'a Header<T>,
    call: Option<Call<T>>,
}
impl<T: Send + 'static> Drop for ConnectorCallLoan<'_, T> {
    fn drop(&mut self) {
        if std::thread::panicking() {
            self.header.poisoned.store(true, Ordering::Release);
        }
        if self.call.is_some() {
            let mut original = self.header.call.lock().unwrap_or_else(|e| e.into_inner());
            assert!(original.is_none(), "original call lease receiver is empty");
            *original = self.call.take();
        }
    }
}
struct Header<T: Send + 'static> {
    call: Mutex<Option<Call<T>>>,
    value: Mutex<Option<T>>,
    source_close_failure: Mutex<Option<Arc<novarocks_connector_types::ConnectorError>>>,
    callback_failure: Mutex<Option<novarocks_query::cpu::ExecutorJobFailure>>,
    source_drop_unproven: AtomicBool,
    pins: Box<[ConnectorBlockingIoJoinPin]>,
    poisoned: AtomicBool,
}
fn make_work<T: Send + 'static>(header: Arc<Header<T>>) -> impl FnOnce() + Send + 'static {
    move || {
        assert!(
            !header.poisoned.load(Ordering::Acquire),
            "unwound original call is never retried"
        );
        let call = header
            .call
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take()
            .expect("original Connector call runs once");
        let mut lease = ConnectorCallLoan {
            header: &header,
            call: Some(call),
        };
        // An already prepared original call retains its exact source. Stop
        // prevents the serial owner from making a successor; it never drops
        // this input or manufactures a result/actual-exit acknowledgement.
        let value = lease
            .call
            .as_mut()
            .unwrap()
            .run(&ConnectorSourceCloseResult {
                failure: &header.source_close_failure,
                worker_failure: Some(&header.callback_failure),
                source_drop_unproven: Some(&header.source_drop_unproven),
            });
        if let Some(value) = value {
            let previous = header
                .value
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .replace(value);
            assert!(previous.is_none(), "one original output receiver");
            drop(previous);
        }
        // Successful output/typed close cause precedes every input destructor.
        // An apply panic instead restores the same Box/input to the same header.
        drop(lease.call.take());
    }
}
/// Kept in the original serial owner. Borrowing this receipt never owns the
/// input or releases its original responsibility before actual worker exit.
pub(crate) struct ConnectorOperationJob<T: Send + 'static> {
    header: Option<Arc<Header<T>>>,
    executor: ElasticExecutor,
    direct_source: Option<PaidDispatchSource>,
    prepared: Option<ElasticPreparedJob>,
    receipt: Option<ExecutorJobReceipt<()>>,
    published: bool,
    result_observed: bool,
    actual_exited: bool,
    withdrawn: bool,
    failure: Option<ConnectorBlockingIoError>,
    secondary: [Option<ConnectorBlockingIoError>; 2],
}

struct PaidDispatchSource {
    paid_child: ConnectorBlockingIoBacking,
    control: JointClaimView,
}

impl PaidDispatchSource {
    fn check(&self) -> Result<(), WorkError> {
        let parent = &self.paid_child.0;
        let child = parent.owner.as_ref().ok_or(WorkError::Released)?;
        let window = parent._window.as_ref().ok_or(WorkError::Released)?;
        if !window.is_for_scope(&child.scope()) {
            return Err(WorkError::Conflict);
        }
        child.validate_local_action_control(&self.control)
    }
}

impl ConnectorBlockingIoSupervisor {
    #[cfg(test)]
    pub(crate) fn prepare_split_enumeration<I, T>(
        &self,
        pins: Vec<ConnectorBlockingIoJoinPin>,
        input: I,
        apply: fn(&mut I, &ConnectorSourceCloseResult<'_>) -> Option<T>,
    ) -> ConnectorOperationJob<T>
    where
        I: Send + 'static,
        T: Send + 'static,
    {
        ConnectorOperationJob::new(self.executor.clone(), pins, input, apply)
    }

    /// Enumeration lends its source out of the original assignment. A
    /// pre-publication refusal returns that input for normal source close.
    pub(crate) fn prepare_lent_split_enumeration<I, T>(
        &self,
        pins: Vec<ConnectorBlockingIoJoinPin>,
        input: I,
        apply: fn(&mut I, &ConnectorSourceCloseResult<'_>) -> Option<T>,
        return_unpublished: fn(&mut I) -> Option<T>,
    ) -> ConnectorOperationJob<T>
    where
        I: Send + 'static,
        T: Send + 'static,
    {
        ConnectorOperationJob::with_original_call(
            self.executor.clone(),
            pins,
            Box::new(OriginalInput {
                input,
                apply,
                return_unpublished: Some(return_unpublished),
            }),
        )
    }

    pub(crate) fn prepare_split_source_close<I, T>(
        &self,
        pins: Vec<ConnectorBlockingIoJoinPin>,
        input: I,
        apply: fn(&mut I, &ConnectorSourceCloseResult<'_>) -> Option<T>,
    ) -> ConnectorOperationJob<T>
    where
        I: Send + 'static,
        T: Send + 'static,
    {
        ConnectorOperationJob::new(self.executor.clone(), pins, input, apply)
    }

    pub(crate) fn prepare_split_assignment_close<I, T>(
        &self,
        pins: Vec<ConnectorBlockingIoJoinPin>,
        input: I,
        apply: fn(&mut I, &ConnectorSourceCloseResult<'_>) -> Option<T>,
    ) -> ConnectorOperationJob<T>
    where
        I: Send + 'static,
        T: Send + 'static,
    {
        ConnectorOperationJob::new(self.executor.clone(), pins, input, apply)
    }
}

impl<T: Send + 'static> ConnectorOperationJob<T> {
    pub(crate) fn prepare_planning_round<I: Send + 'static>(
        executor: &DispatchExecutor,
        input: I,
        apply: fn(&mut I, &ConnectorSourceCloseResult<'_>) -> Option<T>,
    ) -> Self {
        Self::new(executor.submitter().clone(), Vec::new(), input, apply)
    }

    /// The exact paid child supplies both the original authority check and its
    /// join pin. An unpublished refusal leaves custody with that same child.
    pub(crate) fn prepare_metadata_delete_in<I: Send + 'static>(
        executor: &DispatchExecutor,
        responsibility: &ConnectorBlockingIoResponsibility,
        input: &mut Option<I>,
        apply: fn(&mut I, &ConnectorSourceCloseResult<'_>) -> Option<T>,
        destination: &mut Option<Self>,
    ) -> Result<(), WorkError> {
        if input.is_none() || destination.is_some() {
            return Err(WorkError::Conflict);
        }
        let control = responsibility
            .0
            .owner
            .as_ref()
            .ok_or(WorkError::Released)?
            .control_claim_view()?;
        let source = PaidDispatchSource {
            paid_child: responsibility.retain_backing(),
            control,
        };
        source.check()?;
        let mut job = Self::new(
            executor.submitter().clone(),
            vec![responsibility.join_pin()],
            input.take().expect("checked original DELETE input"),
            apply,
        );
        job.direct_source = Some(source);
        *destination = Some(job);
        Ok(())
    }

    fn new<I: Send + 'static>(
        executor: ElasticExecutor,
        pins: Vec<ConnectorBlockingIoJoinPin>,
        input: I,
        apply: fn(&mut I, &ConnectorSourceCloseResult<'_>) -> Option<T>,
    ) -> Self {
        Self::with_original_call(
            executor,
            pins,
            Box::new(OriginalInput {
                input,
                apply,
                return_unpublished: None,
            }),
        )
    }

    fn with_original_call(
        executor: ElasticExecutor,
        pins: Vec<ConnectorBlockingIoJoinPin>,
        call: Call<T>,
    ) -> Self {
        Self {
            header: Some(Arc::new(Header {
                call: Mutex::new(Some(call)),
                value: Mutex::new(None),
                source_close_failure: Mutex::new(None),
                callback_failure: Mutex::new(None),
                source_drop_unproven: AtomicBool::new(false),
                pins: pins.into_boxed_slice(),
                poisoned: AtomicBool::new(false),
            })),
            executor,
            direct_source: None,
            prepared: None,
            receipt: None,
            published: false,
            result_observed: false,
            actual_exited: false,
            withdrawn: false,
            failure: None,
            secondary: [None, None],
        }
    }
}

impl<T: Send + 'static> ConnectorOperationJob<T> {
    fn header(&self) -> &Arc<Header<T>> {
        self.header.as_ref().expect("original job header retained")
    }
    fn error(&self, cause: OriginalFailureCause, detail: &'static str) -> ConnectorBlockingIoError {
        ConnectorBlockingIoError {
            detail: detail.to_owned(),
            original: Arc::new(OriginalFailure {
                cause,
                _backing: self
                    .header()
                    .pins
                    .iter()
                    .map(|pin| ConnectorBlockingIoBacking(Arc::clone(&pin.cell)))
                    .collect(),
            }),
        }
    }
    fn remember_worker_failure(&mut self, cause: novarocks_query::cpu::ExecutorJobFailure) {
        let same = |error: &ConnectorBlockingIoError| match &error.original.cause {
            OriginalFailureCause::Preserving(old) => old.shares_original_with(&cause),
            _ => false,
        };
        if self.failure.as_ref().is_some_and(same) || self.secondary.iter().flatten().any(same) {
            return;
        }
        let error = self.error(
            OriginalFailureCause::Preserving(cause),
            "original Connector worker failed",
        );
        if self.failure.is_none() {
            self.failure = Some(error);
        } else if let Some(slot) = self.secondary.iter_mut().find(|slot| slot.is_none()) {
            *slot = Some(error);
        } else {
            std::mem::forget(error);
            panic!("three original Connector failure cuts exceeded");
        }
    }
    pub(crate) fn source_close_failure(
        &self,
    ) -> Option<Arc<novarocks_connector_types::ConnectorError>> {
        self.header()
            .source_close_failure
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }
    /// No State/header lock crosses either QA poll, callback or notification.
    pub(crate) fn poll_progress(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<Result<(), ConnectorBlockingIoError>> {
        if !self.published {
            if let Some(error) = &self.failure {
                return Poll::Ready(Err(error.clone()));
            }
            let result = (|| {
                if let Some(source) = &self.direct_source {
                    source.check().map_err(OriginalFailureCause::Admission)?;
                }
                let mut claim = self.executor.claim_worker().map_err(|error| {
                    OriginalFailureCause::Publication(
                        novarocks_query::cpu::ElasticPublishRefusal::Claim(error),
                    )
                })?;
                let header = Arc::clone(self.header());
                self.prepared = Some(
                    self.executor
                        .prepare_cpu_preserving_in(
                            make_work(Arc::clone(&header)),
                            &header,
                            &mut self.receipt,
                        )
                        .map_err(|_| OriginalFailureCause::Admission(WorkError::Conflict))?,
                );
                if let Some(source) = &self.direct_source {
                    source.check().map_err(OriginalFailureCause::Admission)?;
                }
                let publication = self
                    .executor
                    .publish_claimed_in(&mut claim, &mut self.prepared)
                    .map_err(OriginalFailureCause::Publication)?;
                self.published = true;
                publication.notify();
                Ok::<(), OriginalFailureCause>(())
            })();
            if let Err(cause) = result {
                let error = self.error(cause, "original Connector admission/publication failed");
                self.failure = Some(error.clone());
                return Poll::Ready(Err(error));
            }
        }
        let callback_failure = self
            .header()
            .callback_failure
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        if let Some(error) = callback_failure {
            self.remember_worker_failure(error);
        }
        if !self.result_observed {
            let result = self
                .receipt
                .as_mut()
                .expect("original result receiver")
                .poll_result(cx);
            if let Poll::Ready(result) = result {
                self.result_observed = true;
                if let Err(error) = result {
                    self.remember_worker_failure(error);
                }
            }
        }
        let receipt = self.receipt.as_ref().expect("original exit receiver");
        let (exit, failure) = (receipt.poll_actual_exit(cx), receipt.actual_exit_failure());
        if let Some(error) = failure {
            self.remember_worker_failure(error);
        }
        match exit {
            Poll::Pending => Poll::Pending,
            Poll::Ready(Err(_)) => {
                if self.failure.is_none() {
                    self.remember_worker_failure(
                        novarocks_query::cpu::ExecutorJobFailure::ExecutorClosed,
                    );
                }
                Poll::Ready(Err(self.failure.as_ref().unwrap().clone()))
            }
            Poll::Ready(Ok(())) => {
                self.actual_exited = true;
                for pin in &self.header().pins {
                    pin.joined.store(true, Ordering::Release);
                }
                match &self.failure {
                    Some(error) => Poll::Ready(Err(error.clone())),
                    None => Poll::Ready(Ok(())),
                }
            }
        }
    }
    /// A result and a later notification/cleanup failure may coexist. The
    /// original typed consumer moves the value to its own stable late slot;
    /// this never converts the failure into success or releases an input.
    pub(crate) fn take_completed_value_in(&mut self, destination: &mut Option<T>) -> bool {
        if !self.actual_exited || destination.is_some() {
            return false;
        }
        let value = self
            .header()
            .value
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take();
        if let Some(value) = value {
            *destination = Some(value);
            true
        } else {
            false
        }
    }
    pub(crate) fn try_take(&mut self) -> Option<Result<T, ConnectorBlockingIoError>> {
        if !self.actual_exited {
            return None;
        }
        if let Some(error) = &self.failure {
            return Some(Err(error.clone()));
        }
        let value = self
            .header()
            .value
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take()?;
        Some(Ok(value))
    }
    pub(crate) async fn finish_in(
        &mut self,
        destination: &mut Option<Result<T, ConnectorBlockingIoError>>,
    ) {
        assert!(
            destination.is_none(),
            "one original stable Connector output"
        );
        let result = std::future::poll_fn(|cx| self.poll_progress(cx)).await;
        if let Err(error) = result {
            *destination = Some(Err(error));
            return;
        }
        *destination = self.try_take();
        assert!(
            destination.is_some(),
            "business call returned its original output"
        );
    }
    pub(crate) fn source_drop_unproven(&self) -> bool {
        self.header().source_drop_unproven.load(Ordering::Acquire)
    }
    pub(crate) fn input_or_value_retained(&self) -> bool {
        self.header()
            .call
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .is_some()
            || self
                .header()
                .value
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .is_some()
    }
    /// Disposes the same unstarted input. A withdrawn job has no worker exit.
    pub(crate) fn withdraw_unpublished(&mut self) -> bool {
        let mut returned = None;
        let withdrawn = self.withdraw_unpublished_in(&mut returned);
        assert!(
            returned.is_none(),
            "the original source must receive the returned input"
        );
        withdrawn
    }

    pub(crate) fn withdraw_unpublished_in(&mut self, destination: &mut Option<T>) -> bool {
        if self.published || self.withdrawn || destination.is_some() {
            return false;
        }
        drop(self.receipt.take());
        drop(self.prepared.take());
        let header = self.header();
        let mut call = header
            .call
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .take()
            .expect("unpublished call still has its original input");
        *destination = call.withdraw();
        drop(call);
        for pin in &header.pins {
            pin.joined.store(true, Ordering::Release);
        }
        self.withdrawn = true;
        true
    }

    pub(crate) fn actual_exit_observed(&self) -> bool {
        self.actual_exited
    }
}
impl<T: Send + 'static> Drop for ConnectorOperationJob<T> {
    fn drop(&mut self) {
        let Some(header) = self.header.take() else {
            return;
        };
        let empty = header
            .value
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .is_none();
        let call_retained = header
            .call
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .is_some();
        if !(self.actual_exited || self.withdrawn) || !empty || call_retained {
            // Invalid whole-owner Drop is not shutdown. Keep this same charged
            // original source/pins rather than schedule detached retirement or
            // let ordinary field cleanup forge physical/source exit.
            std::mem::forget(header);
        }
    }
}

#[cfg(test)]
mod tests;
