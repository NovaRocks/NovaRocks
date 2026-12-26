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

//! Remaining local work after protocol settlement. The port accepts the
//! original future or retained object, never a recipe for starting it again.

use crate::api::PublicationFacts;
use std::{future::Future, pin::Pin, sync::Arc, time::Duration};

#[derive(Clone, Copy, Debug)]
pub enum QueryWorkKind {
    Statement,
    Publication,
    ArtifactCleanup,
    SuccessResidual,
    LogicalCleanup,
    InternalCompute,
    Blocking,
}

pub struct DetachedQuery {
    pub query_id: Arc<str>,
    pub kind: QueryWorkKind,
    pub waited: Duration,
    pub effects: PublicationFacts,
}

/// Only return Ok on actual exit, including a joined task panic. When a
/// source cannot prove exit it returns the original custody in Err.
pub type RemainingQueryWork =
    Pin<Box<dyn Future<Output = Result<&'static str, Box<dyn Send>>> + Send>>;

pub trait QueryReclaimer: Send + Sync {
    fn continue_cleanup(&self, query: DetachedQuery, work: RemainingQueryWork);
    /// Store a terminal inventory without declaring a local health failure.
    fn hold(&self, query: DetachedQuery, original: Box<dyn Send>);
    fn retain(&self, query: DetachedQuery, original: Box<dyn Send>);
}
