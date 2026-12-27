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

//! Bind access to the original connector sources and dispatch their jobs.
use super::super::{
    jobs::{JobKey, Request, Running, SplitJob, SplitJobId, SplitJobKind, Work},
    message::{Message, Sender},
};
use crate::runtime::ports::*;
use crate::split::{
    ScanNodeKey,
    supply::{self, SourceLaunch, SplitJobResult},
};
use novarocks_coordination_types::MonotonicInstant;
use std::{
    collections::{BTreeMap, VecDeque},
    sync::Arc,
    task::Wake,
};
pub type SplitSupply<A> = supply::SplitSupply<<A as Bindings>::Sources>;
pub fn start_jobs<A: Bindings>(
    supply: &mut SplitSupply<A>,
    now: MonotonicInstant,
    jobs: &mut BTreeMap<SplitJobId, Running<SplitJobKind>>,
    output: &mut VecDeque<Request<A>>,
    sender: &Arc<Sender<A>>,
) {
    supply.start_jobs(
        now,
        &mut Launch {
            jobs,
            output,
            sender,
        },
    );
}
struct Launch<'a, A: Bindings> {
    jobs: &'a mut BTreeMap<SplitJobId, Running<SplitJobKind>>,
    output: &'a mut VecDeque<Request<A>>,
    sender: &'a Arc<Sender<A>>,
}
impl<A: Bindings> SourceLaunch<A::Sources> for Launch<'_, A> {
    fn waker(&self, scan: ScanNodeKey, id: SplitJobId) -> std::task::Waker {
        Arc::new(SourceReady {
            sender: self.sender.clone(),
            scan,
            job: id,
        })
        .into()
    }
    fn launch(
        &mut self,
        id: SplitJobId,
        scan: ScanNodeKey,
        job: SplitJob,
        work: impl Future<Output = SplitJobResult<A::Sources>> + Send + 'static,
    ) {
        self.jobs
            .insert(id, Running::new(SplitJobKind { scan, job }));
        let sender = self.sender.clone();
        self.output.push_back(Request {
            key: JobKey::Split(id),
            control: false,
            closing: matches!(job, SplitJob::Close(_)),
            work: Work::Future(Box::pin(async move {
                let result = work.await;
                sender.emit(Message::Split(id, Box::new(result)));
            })),
        });
    }
}
/// A connector may wake more than once and long after the source moved on.
struct SourceReady<A: Bindings> {
    sender: Arc<Sender<A>>,
    scan: ScanNodeKey,
    job: SplitJobId,
}

impl<A: Bindings> Wake for SourceReady<A> {
    fn wake(self: Arc<Self>) {
        self.sender.emit(Message::SplitWake(self.scan, self.job));
    }
}
