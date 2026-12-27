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

//! One ordinary Connector call on its own connector-io thread.

use super::ConnectorBlockingIoSupervisor;
use novarocks_query::cpu::{ElasticPublishRefusal, ExecutorJobFailure, ExecutorJobReceipt};
use std::{
    future::poll_fn,
    task::{Context, Poll, ready},
};

/// A running call. Its wait may be dropped and taken up again: the result
/// stays here until the thread has returned and someone takes it.
pub(crate) struct ConnectorIoJob<T> {
    receipt: ExecutorJobReceipt<T>,
    result: Option<Result<T, ExecutorJobFailure>>,
}

impl ConnectorBlockingIoSupervisor {
    /// Claims a thread before touching the input, so a refused thread leaves
    /// the input with the caller. The call then owns it, and whatever it does
    /// not return is dropped on that thread.
    pub(crate) fn start<I, T>(
        &self,
        input: &mut Option<I>,
        call: impl FnOnce(I) -> T + Send + 'static,
    ) -> Result<ConnectorIoJob<T>, ElasticPublishRefusal>
    where
        I: Send + 'static,
        T: Send + 'static,
    {
        let claim = self
            .executor
            .claim_worker()
            .map_err(ElasticPublishRefusal::Claim)?;
        let input = input.take().expect("a Connector call has its input");
        let receipt = self
            .executor
            .start_claimed_job(claim, move || call(input))?;
        Ok(ConnectorIoJob {
            receipt,
            result: None,
        })
    }
}

impl<T: Send + 'static> ConnectorIoJob<T> {
    /// Ready once the thread is done with the call, not merely once the call
    /// has produced its result.
    pub(crate) fn poll_finish(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<Result<T, ExecutorJobFailure>> {
        if self.result.is_none() {
            self.result = Some(ready!(self.receipt.poll_result(cx)));
        }
        // A panicked call has its cause in the result already.
        let _ = ready!(self.receipt.poll_actual_exit(cx));
        let result = self.result.take().expect("the result was just stored");
        Poll::Ready(match self.receipt.actual_exit_failure() {
            Some(failure) => Err(failure),
            None => result,
        })
    }

    pub(crate) async fn finish(&mut self) -> Result<T, ExecutorJobFailure> {
        poll_fn(|cx| self.poll_finish(cx)).await
    }
}

#[cfg(test)]
mod tests;
