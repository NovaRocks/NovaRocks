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

//! A result is an input. Only a join retires its original job.

pub(super) mod scopes;

use crate::query_execution::split_assignment::ScanNodeKey;
use crate::task_execution::{
    send::job::SendJob,
    subscription::{read_record::StreamKey, reader::Reader},
};
use novarocks_coordination_types::{AttemptActionId, AttemptRequestToken};
use novarocks_execution_types::{NodeExecutionRef, TaskIdentity};
use novarocks_logical_execution::LogicalActionId;
use novarocks_query::api::LogicalFuture;

#[derive(Clone, Copy)]
pub(super) enum StatementJob {
    Activate,
    Backend,
    StartRelay,
    StopRelay,
    Consumer,
}

#[derive(Clone, Copy)]
pub(super) enum AttemptJob {
    Send { closing: bool },
    Reader(StreamKey),
    ReadFilter(AttemptRequestToken, TaskIdentity),
    AdmitFilter(AttemptRequestToken, TaskIdentity),
    NodeInfo(AttemptRequestToken, NodeExecutionRef),
    TaskInfo(AttemptRequestToken, TaskIdentity),
    Profile,
}

/// Counted by the split assignment, apart from the core's actions.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct SplitJobId(pub(crate) u64);

#[derive(Clone, Copy)]
pub(super) enum SplitJob {
    Open,
    Fetch,
    /// Carries why the source is closed, for the log.
    Close(&'static str),
}

#[derive(Clone, Copy)]
pub(super) struct SplitJobKind {
    pub(super) scan: ScanNodeKey,
    pub(super) job: SplitJob,
}

#[derive(Clone, Copy)]
pub(super) enum JobKey {
    Statement(LogicalActionId),
    Attempt(AttemptActionId),
    Split(SplitJobId),
    Release,
    Tail(novarocks_query::coordination::executor::OriginalTailKind),
    RetireProducer,
    Dispose,
    Close(novarocks_execution_types::NodeExecutionRef),
    RecoverApplication,
}

pub(super) enum Work {
    Future(LogicalFuture<'static, ()>),
    Blocking(Box<dyn FnOnce() + Send>),
    Send(Box<SendJob>),
    Reader(Reader),
}

pub(super) struct Request {
    pub(super) key: JobKey,
    pub(super) control: bool,
    pub(super) closing: bool,
    pub(super) work: Work,
}

pub(super) struct Running<K> {
    pub(super) kind: K,
    pub(super) reported: bool,
}

impl<K> Running<K> {
    pub(super) fn new(kind: K) -> Self {
        Self {
            kind,
            reported: false,
        }
    }
}
