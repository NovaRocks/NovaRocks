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

pub mod scopes;

use crate::runtime::ports::*;
use crate::send::job::SendJob;

use crate::logical_source::LogicalFuture;
use crate::{subscription::read_record::StreamKey, subscription::reader::Reader};
use novarocks_coordination_types::{AttemptActionId, AttemptRequestToken};
use novarocks_execution_types::TaskIdentity;
use novarocks_logical_execution::LogicalActionId;

#[derive(Clone, Copy)]
pub enum StatementJob {
    Activate,
    Backend,
    StartRelay,
    StopRelay,
    Consumer,
}

#[derive(Clone, Copy)]
pub enum AttemptJob {
    Send { closing: bool },
    Reader(StreamKey),
    ReadFilter(AttemptRequestToken, TaskIdentity),
    AdmitFilter(AttemptRequestToken, TaskIdentity),
}

pub use crate::split::supply::{SplitJob, SplitJobId, SplitJobKind};
#[derive(Clone, Copy)]
pub enum JobKey {
    Statement(LogicalActionId),
    Attempt(AttemptActionId),
    Split(SplitJobId),
    Release,
    Tail(crate::execution::executor::OriginalTailKind),
    RetireProducer,
    Dispose,
    /// The one job that reads and publishes final statistics.
    Diagnostics,
    Close(novarocks_execution_types::NodeExecutionRef),
    RecoverApplication,
}

pub enum Work<A: Bindings> {
    Future(LogicalFuture<'static, ()>),
    Blocking(Box<dyn FnOnce() + Send>),
    Send(Box<SendJob<A::Backend>>),
    Reader(Reader),
}

pub struct Request<A: Bindings> {
    pub key: JobKey,
    pub control: bool,
    pub closing: bool,
    pub work: Work<A>,
}

pub struct Running<K> {
    pub kind: K,
    pub reported: bool,
}

impl<K> Running<K> {
    pub fn new(kind: K) -> Self {
        Self {
            kind,
            reported: false,
        }
    }
}
