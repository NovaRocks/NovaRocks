// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

//! Keep the original property CPU and its actual exit through command handoff.

use crate::planning_cpu::CoordinatorPlanningCpuSource;
use crate::session_control::ResidualDisposition;
use crate::statement_error::StatementError;
use crate::{
    api::StatementBackendHealthFailure,
    session_control::{GovernedStatementAction, GovernedStatementResidual},
    session_error::QueryServiceError,
};
use std::{
    future::Future,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
};

type Preparation<T> = Pin<
    Box<
        dyn Future<Output = Result<Result<T, QueryServiceError>, StatementBackendHealthFailure>>
            + Send,
    >,
>;
pub struct PropertyActionTail<T> {
    pub cpu: Arc<CoordinatorPlanningCpuSource>,
    pub preparation: Option<Preparation<T>>,
    pub prepared: Option<Result<T, QueryServiceError>>,
    pub inner: Option<Box<dyn GovernedStatementAction>>,
    pub inner_residual: Option<Box<dyn GovernedStatementResidual>>,
    pub health: Option<StatementBackendHealthFailure>,
}
impl<T> PropertyActionTail<T> {
    pub fn new(cpu: Arc<CoordinatorPlanningCpuSource>) -> Self {
        Self {
            cpu,
            preparation: None,
            prepared: None,
            inner: None,
            inner_residual: None,
            health: None,
        }
    }
    pub fn local_health(&self) -> Option<StatementBackendHealthFailure> {
        self.health
            .clone()
            .or_else(|| self.cpu.local_health_failure())
            .or_else(|| {
                self.inner
                    .as_ref()
                    .and_then(|action| action.local_health_failure())
            })
    }
    pub fn start_operation(
        &mut self,
        operation: impl Future<
            Output = Result<Result<T, QueryServiceError>, StatementBackendHealthFailure>,
        > + Send
        + 'static,
    ) {
        assert!(self.preparation.is_none() && self.prepared.is_none());
        self.preparation = Some(Box::pin(operation));
    }

    pub fn handoff(
        tail: &mut Option<Box<Self>>,
        target: &mut Option<Box<dyn GovernedStatementResidual>>,
    ) -> Result<(), StatementBackendHealthFailure>
    where
        T: Send + 'static,
    {
        if target.is_some() {
            return Err(StatementBackendHealthFailure::actual_exit_unproven(
                "property preparation residual receiver is occupied",
                Arc::new(StatementError::Conflict),
            ));
        }
        let original = tail
            .as_mut()
            .expect("original property preparation residual");
        if let Some(inner) = original.inner.as_mut() {
            inner.handoff_residual_in(&mut original.inner_residual)?;
        }
        *target = Some(tail.take().expect("one property preparation residual"));
        Ok(())
    }
    pub fn poll_cpu_closed(&mut self, cx: &mut Context<'_>) -> Poll<()> {
        if let Some(future) = self.preparation.as_mut() {
            match future.as_mut().poll(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(Ok(result)) => self.prepared = Some(result),
                Poll::Ready(Err(health)) => self.health = Some(health),
            }
            drop(self.preparation.take());
        }
        if self.local_health().is_some() {
            return Poll::Pending;
        }
        match self.cpu.poll_closed(cx) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(Err(health)) => {
                self.health = Some(health);
                Poll::Pending
            }
            Poll::Ready(Ok(())) => Poll::Ready(()),
        }
    }
}
impl<T: Send + 'static> GovernedStatementResidual for PropertyActionTail<T> {
    fn poll_retirement(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<Result<ResidualDisposition, StatementBackendHealthFailure>> {
        if let Some(health) = self.local_health() {
            return Poll::Ready(Err(health));
        }
        let cpu = self.poll_cpu_closed(cx);
        if let Some(health) = self.local_health() {
            return Poll::Ready(Err(health));
        }
        std::task::ready!(cpu);
        if let Some(residual) = self.inner_residual.as_mut() {
            return residual.poll_retirement(cx);
        }
        Poll::Ready(Ok(ResidualDisposition::Retired))
    }
}
