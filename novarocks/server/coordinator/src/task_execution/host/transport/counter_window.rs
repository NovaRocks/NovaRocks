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

//! Forward the original statement's observation cutoff on its own Lifecycle position.

use crate::{
    control_runtime::actor::{CoordinatorActor, CoordinatorInput},
    task_execution::host::startup::AttemptStartup,
};
use novarocks_attempt::input::{AttemptInput, ExecutorFact};
use novarocks_control_runtime::actor_turn::{ActorTurnError, StandingInputObligation};
use novarocks_execution_types::QueryExecutionId;
use novarocks_query::query_control::StatementExecutionWriter;
use std::{
    future::Future,
    pin::Pin,
    task::{Context, Waker},
};

pub(crate) struct CounterWindow {
    position: StandingInputObligation<CoordinatorActor>,
    wake: Waker,
    cutoff: Pin<Box<dyn Future<Output = bool> + Send>>,
    finished: bool,
}

impl CounterWindow {
    pub(crate) fn new(
        position: StandingInputObligation<CoordinatorActor>,
        wake: Waker,
        mut startup: AttemptStartup,
        execution: QueryExecutionId,
        writer: Option<StatementExecutionWriter>,
    ) -> Self {
        let cutoff = Box::pin(async move {
            if startup.wait_initialized().await.is_err() {
                return false;
            }
            if let Some(writer) = writer {
                writer.counter_observation_closed(execution).await;
            }
            true
        });
        Self {
            position,
            wake,
            cutoff,
            finished: false,
        }
    }

    /// The registered host wake covers both the startup and statement watches.
    /// Input consumption wakes retirement independently after a successful fill.
    pub(super) fn progress(&mut self, closing: bool) -> (bool, bool) {
        let mut changed = false;
        if !closing && !self.finished {
            let std::task::Poll::Ready(deliver) = self
                .cutoff
                .as_mut()
                .poll(&mut Context::from_waker(&self.wake))
            else {
                return (false, false);
            };
            if deliver {
                let input = AttemptInput::Executor(ExecutorFact::CounterObservationClosed);
                match self
                    .position
                    .fill(CoordinatorInput::Attempt(Box::new(input)))
                {
                    Ok(_) => {}
                    // The actor may fail or seal after this turn sampled closure.
                    // The passive notification carries no domain result to preserve.
                    Err((ActorTurnError::ActorFailed | ActorTurnError::Closed, _)) => {}
                    Err((error, _)) => panic!("original counter cutoff input: {error:?}"),
                }
            }
            self.finished = true;
            changed = true;
        }
        if !super::receipt_input::retire_passive_report_position(&self.position)
            .expect("original counter cutoff retirement")
        {
            return (changed, false);
        }
        self.position
            .close_after_exit()
            .expect("original counter cutoff exit");
        (true, true)
    }
}
