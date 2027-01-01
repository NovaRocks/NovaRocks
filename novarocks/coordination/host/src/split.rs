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

//! Place measured splits and retain the originals until a send encodes them.
mod handle;
pub mod observation;
mod scheduler;
mod scheduling;
mod update;
#[cfg(novarocks_dev_controls)]
mod window;

pub use handle::MeasuredSplit;
pub use scheduler::*;
pub use scheduling::SplitAssignmentError;
pub use update::SplitUpdateSource;
#[cfg(novarocks_dev_controls)]
pub use window::{SplitPlacement, WindowDecision, WindowObserver};

use novarocks_attempt::split_delivery::TaskSplitSnapshot;
use novarocks_connector_api::connector::{
    ConnectorReadWireEncoder, read_stack::ConnectorReadSplit,
};
use novarocks_execution_types::{PlanNodeId, SplitAssignmentIntent, SplitOffer};
use novarocks_failure_types::SharedFailureCause;
use std::collections::VecDeque;

pub struct SplitQuote {
    pub splits: usize,
    pub sealed: bool,
    pub assignment_bytes: usize,
    pub operation_bytes: usize,
}

/// Quoting must neither consume the queue nor encode another copy of a split.
pub trait SplitCodec: Sync + Send {
    /// Measure one source item before transferring a complete batch.
    fn measure(
        &self,
        split: ConnectorReadSplit,
        encoder: &dyn ConnectorReadWireEncoder,
    ) -> Result<MeasuredSplit, SharedFailureCause>;

    fn window_bytes(&self) -> u64;
    fn quote(
        &self,
        progress: &TaskSplitSnapshot,
        node: PlanNodeId,
        first: u64,
        pending: &VecDeque<MeasuredSplit>,
        terminal: bool,
    ) -> Result<SplitQuote, SharedFailureCause>;
    fn encode(
        &self,
        encoder: &dyn ConnectorReadWireEncoder,
        node: PlanNodeId,
        offer: SplitOffer,
        splits: &[ConnectorReadSplit],
    ) -> Result<SplitAssignmentIntent, SharedFailureCause>;
}
pub mod supply;
