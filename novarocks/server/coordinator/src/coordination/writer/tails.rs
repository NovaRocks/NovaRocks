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

//! Polling claims the only tail original. Keep it here even before the job is started.

use super::*;
use novarocks_coordination::delivery::StreamedRowsComputedCut;
use novarocks_query::coordination::executor::{
    OriginalTailJoinObligation, OriginalTailKind, OriginalTailWorkObligation,
};

#[derive(Default)]
pub(in crate::coordination) struct Tails {
    pub(in crate::coordination) claimed: VecDeque<OriginalTailWorkObligation>,
    joins: BTreeMap<OriginalTailKind, OriginalTailJoinObligation>,
    cut: Option<StreamedRowsComputedCut>,
    retiring: bool,
    retired: Option<
        tokio::sync::oneshot::Receiver<
            std::result::Result<(), novarocks_workload_control::WorkError>,
        >,
    >,
}

impl Tails {
    pub(in crate::coordination) fn empty(&self) -> bool {
        self.claimed.is_empty() && self.joins.is_empty() && self.cut.is_none() && !self.retiring
    }

    pub(in crate::coordination) fn launch(&mut self, requests: &mut VecDeque<Request>) {
        while let Some(original) = self.claimed.pop_front() {
            let kind = original.kind();
            let (future, join) = original.into_future();
            self.joins.insert(kind, join);
            requests.push_back(Request {
                key: JobKey::Tail(kind),
                control: false,
                closing: true,
                work: Work::Future(future),
            });
        }
        if let Some(cut) = self.cut.take() {
            self.retiring = true;
            let (send, receive) = tokio::sync::oneshot::channel();
            self.retired = Some(receive);
            requests.push_back(Request {
                key: JobKey::RetireProducer,
                control: false,
                closing: true,
                work: Work::Future(Box::pin(async move {
                    let _ = send.send(cut.retire_after_pump_exit().await);
                })),
            });
        }
    }
}

impl Writer {
    pub(in crate::coordination) fn relay_joined(&mut self) {
        self.tails.cut = self.executors.relay.take_joined_cut(self.activation);
    }

    pub(in crate::coordination) fn tail_exit(&mut self, exit: JobExit<JobKey, ()>) -> Result {
        let (key, result) = exit;
        match key {
            JobKey::Tail(kind) => {
                let joined = self
                    .tails
                    .joins
                    .remove(&kind)
                    .expect("original tail was launched");
                let outcome = result
                    .map_err(|error| Arc::new(error) as Arc<dyn std::error::Error + Send + Sync>);
                #[cfg(test)]
                if kind == OriginalTailKind::RootAck {
                    assert!(!self.executors.backend.tails_exited(self.activation));
                    assert!(outcome.is_ok());
                }
                self.executors.backend.tail_joined(joined, outcome)?;
                #[cfg(test)]
                if kind == OriginalTailKind::RootAck {
                    self.slot.probe.ack_joined.set(()).unwrap();
                }
                Ok(())
            }
            JobKey::RetireProducer => {
                self.tails.retiring = false;
                let mut receipt = self.tails.retired.take().unwrap();
                result.map_err(|error| {
                    super::logical::infrastructure(format!("producer retirement failed: {error}"))
                })?;
                receipt
                    .try_recv()
                    .map_err(|_| {
                        super::logical::infrastructure("producer did not report retirement")
                    })?
                    .map_err(|error| {
                        super::logical::infrastructure(format!(
                            "producer retirement failed: {error}"
                        ))
                    })
            }
            _ => unreachable!("only tail jobs settle here"),
        }
    }
}
