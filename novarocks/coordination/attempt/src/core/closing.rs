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

//! Each node selects one close, including during early withdrawal.
use super::*;
use crate::{
    dispatch::OperationKey,
    operation::{CoordinatorAction, coordinator_action},
    port_projection::worker_closure,
    remote_node_execution::{CloseChoice, SelectedClose},
    remote_operation::RemoteOperation,
};

impl Core {
    pub(super) fn header_ready(&mut self, p: Part) -> Result<(), Error> {
        let node = self.execution.remote_node_execution_mut(p).unwrap();
        if !std::mem::replace(&mut node.header_ready, true) {
            self.remaining_headers -= 1;
            if self.remaining_headers == 0 {
                self.port(Output::HeadersReady)?;
            }
        }
        Ok(())
    }

    pub(super) fn close_withdrawn_nodes(&mut self) -> Result<(), Error> {
        for p in self.execution.withdrawn_nodes() {
            self.select_close(p, true)?;
            self.header_ready(p)?;
        }
        Ok(())
    }

    pub(super) fn select_closes(&mut self) {
        if self.closing.is_none() || !self.closed_business {
            return;
        }
        for p in self.convergence.exact.clone().iter().copied() {
            if let Err(error) = self.select_close(p, false) {
                self.diagnostic_failure.get_or_insert(protocol(error));
            }
        }
    }

    // Design: ADR-0379 (docs/adr/ADR-0379-own-remote-operations-and-node-closure-in-the-attempt.md)
    fn select_close(&mut self, p: Part, early: bool) -> Result<(), Error> {
        let node = self.execution.remote_node_execution(p).unwrap();
        if node.close.is_some() || self.convergence.resolved(p) {
            return Ok(());
        }
        let possible = node.may_have_started();
        let confirmed = node.acknowledged();
        if early {
            self.stop_node_business(p)?;
        }
        if !possible {
            self.convergence.observe(p, Evidence::NeverEstablished);
            if self.headers[&p].material.has_runtime_filter {
                self.execution
                    .diagnostic_sources
                    .observe_info(p, true, None)?;
            }
            return Ok(());
        }
        let choice = if early {
            CloseChoice::EarlyAbort
        } else if self.business_succeeded && self.closing == Some(Mode::Normal) && confirmed {
            CloseChoice::Release
        } else {
            CloseChoice::Abort
        };
        let id = self.execution.issue_operation_id();
        let request = match choice {
            CloseChoice::Release => {
                OperationIntent::ReleaseNodeExecution(ReleaseNodeExecution::new(id, p))
            }
            CloseChoice::Abort | CloseChoice::EarlyAbort => OperationIntent::AbortNodeExecution(
                AbortNodeExecution::new(id, p, AbortCause::QueryFailed),
            ),
        };
        let local_end = self.now.saturating_add(self.budget);
        let deadline = self
            .convergence
            .end
            .map_or(local_end, |end| end.min(local_end));
        self.execution.remote_node_execution_mut(p).unwrap().close = Some(SelectedClose {
            choice,
            deadline,
            operation: Some(Box::new(RemoteOperation::new(request))),
        });
        self.send_close(p)
    }

    pub(super) fn send_close(&mut self, p: Part) -> Result<(), Error> {
        let close = self
            .execution
            .remote_node_execution(p)
            .unwrap()
            .close
            .as_ref()
            .unwrap();
        let deadline = close.deadline;
        let request = close.operation.as_ref().unwrap().request.clone();
        if let Err(error) = self.send(vec![request], Some(deadline)) {
            self.stop_close(p);
            return Err(error);
        }
        Ok(())
    }

    pub(super) fn shorten_close(&mut self, p: Part, end: Time) {
        let Some(close) = &mut self.execution.remote_node_execution_mut(p).unwrap().close else {
            return;
        };
        close.deadline = close.deadline.min(end);
        if let Some(op) = &mut close.operation
            && let Some(timer) = &mut op.state.replay
        {
            self.dispatch.shorten(
                op.request.operation_id(),
                OperationKey::Close(p),
                timer,
                end,
            );
        }
    }

    pub(super) fn stop_close(&mut self, p: Part) {
        if let Some((id, replay)) = self
            .execution
            .remote_node_execution_mut(p)
            .unwrap()
            .stop_close()
        {
            self.dispatch.retire(id, OperationKey::Close(p), replay);
        }
    }

    pub(super) fn expire_close(&mut self, p: Part) -> Result<(), Error> {
        let close = self
            .execution
            .remote_node_execution(p)
            .unwrap()
            .close
            .as_ref()
            .unwrap();
        let op = close.operation.as_ref().unwrap();
        let err = op.state.replay.as_ref().unwrap().expired(
            self.now,
            op.request.operation_id(),
            op.request.kind(),
        );
        let send = op.state.in_flight;
        self.stop_close(p);
        if let Some(effect) = send {
            self.emit(EffectClass::Cleanup, EffectBody::Withdraw { effect })?;
        }
        self.diagnostic_failure.get_or_insert(protocol(err));
        Ok(())
    }

    pub(super) fn retire_late_closure(&mut self, generation: Action, id: Op) -> Result<(), Error> {
        let Some((OperationKey::Close(p), _)) = self.dispatch.take(generation, id) else {
            return Err(Error::UnknownOperation);
        };
        let node = self.execution.remote_node_execution_mut(p).unwrap();
        let op = node
            .close
            .as_mut()
            .and_then(|c| c.operation.as_mut())
            .ok_or(Error::UnknownOperation)?;
        op.state.receive(generation)?;
        self.stop_close(p);
        Ok(())
    }

    // The host has already compared the original handoff time against the
    // effective cutoff. A timely receipt can still arrive after local expiry.
    pub(super) fn receive_close(
        &mut self,
        p: Part,
        send: Action,
        id: Op,
        reply: Option<&OperationReply>,
    ) -> Result<(), Error> {
        let node = self.execution.remote_node_execution_mut(p).unwrap();
        let op = node
            .close
            .as_mut()
            .and_then(|c| c.operation.as_mut())
            .ok_or(Error::UnknownOperation)?;
        op.state.receive(send)?;
        if reply.is_some_and(|r| r.kind != op.request.kind() || r.operation_id != id) {
            self.stop_close(p);
            return Err(Error::UnknownOperation);
        }
        let retry = reply.is_none_or(|r| {
            coordinator_action(r.kind, r.dispatch_result()) == CoordinatorAction::RetryExactRequest
        });
        if retry
            && let Some(timer) = &mut op.state.replay
            && self.now < timer.deadline
        {
            self.dispatch
                .backoff(self.now, id, OperationKey::Close(p), timer);
            return Ok(());
        }
        self.stop_close(p);
        let Some(r) = reply.filter(|_| !retry) else {
            return Ok(());
        };
        if let (Some(verdict), AckPayload::NodeExecution(receipt)) =
            (r.worker_outcome(), r.payload())
            && let Ok(fact) = worker_closure(r.kind, p, verdict, receipt)
        {
            self.execution.remote_node_execution_mut(p).unwrap().closure = Some(fact);
            self.convergence.ack(p);
            self.info_candidates.insert(p);
        } else if r.kind == Kind::AbortNodeExecution
            && r.worker_outcome() == Some(OperationOutcome::OwnerFailed)
        {
            self.fail(protocol(Error::OperationFailed {
                task: None,
                create_rejected_without_custody: false,
                node_execution: p,
                operation_id: id,
                kind: r.kind,
                rejection: r.worker_header().ok_or(Error::UnknownOperation)?,
            }));
        } else {
            self.diagnostic_failure
                .get_or_insert_with(|| protocol(crate::error::dispatch_rejection(r, r.kind)));
        }
        Ok(())
    }
}
