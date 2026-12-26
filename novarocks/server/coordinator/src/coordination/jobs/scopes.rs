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

//! Both sets of jobs transfer their actual joins to the data reaper on an unexpected drop.

use super::{JobKey, Request, Work};
use crate::{query_reaper::QueryReaper, rpc::transport::Client};
use novarocks_coordination_runtime::{JobExecutor, JobExit, JobScope, OutstandingJobs};
use novarocks_query::reclaim::QueryWorkKind;
use std::{collections::VecDeque, sync::Arc};

type Scope = JobScope<JobKey, ()>;
type Exit = JobExit<JobKey, ()>;

pub(in crate::coordination) struct Scopes {
    business: Scope,
    closing: Scope,
    data: JobExecutor,
    control: JobExecutor,
}

impl Scopes {
    pub(in crate::coordination) fn new(
        id: Arc<str>,
        reaper: Arc<QueryReaper>,
        control: JobExecutor,
    ) -> Self {
        let make_scope = || {
            let id = id.clone();
            let owner = reaper.clone();
            JobScope::new(move |mut jobs: OutstandingJobs<JobKey, ()>| {
                owner.monitor(id, QueryWorkKind::LogicalCleanup, async move {
                    while jobs.next().await.is_some() {}
                });
            })
        };
        Self {
            business: make_scope(),
            closing: make_scope(),
            data: reaper.data.clone(),
            control,
        }
    }

    pub(in crate::coordination) fn stop_business(&mut self) {
        self.business.close(tokio::time::Instant::now());
    }

    pub(in crate::coordination) fn empty(&self) -> bool {
        self.business.is_empty() && self.closing.is_empty()
    }

    pub(in crate::coordination) async fn next(&mut self) -> Exit {
        tokio::select! {
            Some(exit) = self.business.next(), if !self.business.is_empty() => exit,
            Some(exit) = self.closing.next(), if !self.closing.is_empty() => exit,
            else => std::future::pending().await,
        }
    }

    pub(in crate::coordination) fn collect(&mut self, exits: &mut VecDeque<Exit>) {
        while let Some(exit) = self.business.try_next() {
            exits.push_back(exit);
        }
        while let Some(exit) = self.closing.try_next() {
            exits.push_back(exit);
        }
    }

    pub(in crate::coordination) fn spawn(&mut self, request: Request, client: Option<Client>) {
        let set = if request.closing {
            &mut self.closing
        } else {
            &mut self.business
        };
        let executor = if request.control {
            &self.control
        } else {
            &self.data
        };
        let key = request.key;
        let admitted = match request.work {
            Work::Future(job) => set.spawn(executor, key, job).is_ok(),
            Work::Blocking(job) => set.spawn_blocking(executor, key, job).is_ok(),
            Work::Send(send) => set.spawn(executor, key, send.run()).is_ok(),
            Work::Reader(reader) => set
                .spawn(
                    executor,
                    key,
                    novarocks_coordinator_rpc::subscription::reader::run(
                        reader,
                        (*client.expect("reader client")).clone(),
                    ),
                )
                .is_ok(),
        };
        assert!(admitted, "the original scope must be open at launch");
    }
}
