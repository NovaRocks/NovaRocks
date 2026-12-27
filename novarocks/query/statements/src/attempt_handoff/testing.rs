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

//! Probes for the original component fixture. A probe cannot issue a Ready source.
use super::*;

pub struct Directory<T>(Arc<Mailbox<T>>);
pub struct Offer<T>(Arc<Cell<T>>);
impl<T> Clone for Directory<T> {
    fn clone(&self) -> Self {
        Self(self.0.clone())
    }
}

impl<T> AttemptHandoffClaimPort<T> {
    pub fn directory_for_test(&self) -> Directory<T> {
        Directory(self.mailbox.clone())
    }
    pub fn view_for_test(&self) -> AttemptHandoffReserveView<T> {
        AttemptHandoffReserveView {
            mailbox: Arc::downgrade(&self.mailbox),
        }
    }
}
impl<T> AttemptHandoffReserveView<T> {
    pub fn inspect(&self) -> Option<Directory<T>> {
        self.mailbox.upgrade().map(Directory)
    }
}
impl<T> Directory<T> {
    pub fn offer(&self) -> Offer<T> {
        Offer(self.0.offer.get().unwrap().clone())
    }
    pub fn reserve(
        &self,
        execution: QueryExecutionId,
    ) -> Result<AttemptHandoffProducer<T>, QueryExecutionError> {
        self.0.reserve(execution)
    }
    pub async fn claim(
        &self,
        activation: AttemptActivationIdentity,
        root: TaskIdentity,
        plan: PlanSeal,
    ) -> Result<AttemptConsumerHandoff<T>, QueryExecutionError> {
        claim_exact(
            self.0.clone(),
            ClaimKey {
                activation,
                root,
                plan,
            },
        )
        .await
    }
}
impl<T> Offer<T> {
    pub fn staged(&self, inspect: impl FnOnce(TaskIdentity, PlanSeal, &T)) {
        let state = self.0.state.lock().unwrap();
        let State::Staged(frozen) = &*state else {
            panic!("the original offer must be staged")
        };
        inspect(frozen.root, frozen.plan, &frozen.resources);
    }
    pub fn claimed(&self) -> bool {
        matches!(*self.0.state.lock().unwrap(), State::Claimed(_))
    }
    pub fn retire(&self) {
        self.0.close(Closed::OwnerConverging)
    }
}
