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

//! Core-authored cuts published atomically through the original host records.

pub(crate) mod protocol_cursor;

use novarocks_coordination_types::SelectedTaskTermination;
use novarocks_execution_types::{NodeExecutionRef, TaskIdentity, TaskStatus};
use novarocks_result_types::PerKind;
use std::{collections::BTreeSet, sync::Arc};

/// Frozen memberships from the original plan, separate from changing Task facts.
#[derive(Debug, Default, Eq, PartialEq)]
pub struct ProtocolMembership {
    pub writers: BTreeSet<TaskIdentity>,
    pub summary_sources: PerKind<BTreeSet<TaskIdentity>>,
}

#[derive(Clone, Debug)]
pub struct ProtocolTaskChange {
    pub identity: TaskIdentity,
    pub create_ownership_proven: bool,
    pub create_rejected: bool,
    pub counters: Option<novarocks_execution_types::TaskFinalCounters>,
    pub status: Option<TaskStatus>,
    pub first_writer_witness: Option<TaskStatus>,
}

/// The host validates every identity, then updates the original publisher once
/// under its original lock. Owner and publication revisions remain distinct.
/// The original activation/root/PlanSeal binding stays in that canonical record.
#[derive(Clone, Debug)]
pub struct ProtocolPublication {
    pub owner_revision: u64,
    /// The first publication binds the same writer and per-kind summary obligations.
    pub initial_membership: Option<Arc<ProtocolMembership>>,
    /// Move the charged assembly without a final shrink/copy on the poller.
    pub changes: Vec<ProtocolTaskChange>,
    pub selected_failure: Option<SelectedTaskTermination>,
    pub root_success_sealed: bool,
}

/// Whether the final record of one node execution can be read. Reported once
/// per node execution that carries a runtime filter.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct NodeFact {
    pub node: NodeExecutionRef,
    pub info: NodeInfo,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum NodeInfo {
    /// The node execution closed and every counter it owed has arrived.
    Readable,
    /// Its observation was lost, or the cleanup deadline came first.
    Unreadable,
    /// No Task ever ran there, so there is no record to miss.
    NeverEstablished,
}
