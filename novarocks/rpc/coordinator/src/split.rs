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

//! Price a window against the original operation and encode only the selected prefix.
use novarocks_attempt::split_delivery::TaskSplitSnapshot;
use novarocks_connector_api::connector::{
    ConnectorReadWireEncoder, read_stack::ConnectorReadSplit,
};
use novarocks_coordination::split::{MeasuredSplit, SplitCodec, SplitQuote};
use novarocks_execution_types::{PlanNodeId, SplitAssignmentIntent, SplitOffer};
use novarocks_failure_types::SharedFailureCause;
use novarocks_proto::connector_read as dto;
use novarocks_rpc_codec::{
    connector_read::{self, ConnectorReadCodecError, ConnectorReadEncoder},
    domain::wire_split_assignment,
};
use prost::Message;
use std::collections::VecDeque;

pub struct SplitEncoding;

impl SplitCodec for SplitEncoding {
    fn measure(
        &self,
        split: ConnectorReadSplit,
        encoder: &dyn ConnectorReadWireEncoder,
    ) -> Result<MeasuredSplit, SharedFailureCause> {
        let len = encoder
            .encode_split(&split)
            .map_err(SharedFailureCause::new)?
            .encoded_len();
        Ok(MeasuredSplit::new(split, len))
    }

    fn window_bytes(&self) -> u64 {
        connector_read::SPLIT_QUEUE_WINDOW_BYTES
    }
    fn quote(
        &self,
        progress: &TaskSplitSnapshot,
        node: PlanNodeId,
        first: u64,
        pending: &VecDeque<MeasuredSplit>,
        terminal: bool,
    ) -> Result<SplitQuote, SharedFailureCause> {
        let quote = connector_read::quote_target(
            progress.task,
            node,
            progress.operation_limit,
            progress.update_wait,
            first,
            pending.iter().map(MeasuredSplit::encoded_len),
            terminal,
        )
        .map_err(SharedFailureCause::new)?;
        Ok(SplitQuote {
            splits: quote.splits,
            sealed: quote.sealed,
            assignment_bytes: quote.assignment_bytes,
            operation_bytes: quote.operation_bytes,
        })
    }
    fn encode(
        &self,
        encoder: &dyn ConnectorReadWireEncoder,
        node: PlanNodeId,
        offer: SplitOffer,
        splits: &[ConnectorReadSplit],
    ) -> Result<SplitAssignmentIntent, SharedFailureCause> {
        let assignment =
            encode_assignment(encoder, node, offer, splits).map_err(SharedFailureCause::new)?;
        Ok(SplitAssignmentIntent::new(
            node,
            offer,
            wire_split_assignment(assignment),
        ))
    }
}

pub fn encode_assignment(
    encoder: &dyn ConnectorReadWireEncoder,
    node: PlanNodeId,
    offer: SplitOffer,
    splits: &[ConnectorReadSplit],
) -> Result<dto::SplitAssignment, ConnectorReadCodecError> {
    let first = offer.range().map_or(0, |(first, _)| first.get());
    let splits = splits
        .iter()
        .zip(first..)
        .map(|(split, sequence)| encoder.encode_scheduled_split(sequence, node.get(), split))
        .collect::<Result<_, _>>()?;
    Ok(dto::SplitAssignment {
        plan_node_id: node.get(),
        splits,
        no_more_splits: offer.no_more_splits(),
    })
}

#[cfg(novarocks_dev_controls)]
pub mod window;
