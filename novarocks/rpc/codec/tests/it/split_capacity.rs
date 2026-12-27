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

use novarocks_connector_types::{
    CatalogHandle, CatalogName, CatalogVersion, ConnectorCodecCategory, ConnectorEncodedPayload,
    ConnectorEnvelopeHeader, ConnectorName,
};
use novarocks_execution_types::{
    AttemptId, MaxWait, OperationKind, PlanNodeId, QueryExecutionId, QueryId,
    SplitAssignmentIntent, SplitOffer, SplitSequence, StageId, TaskDomainUpdate, TaskId,
    TaskIdentity, UpdateTask,
    failure::{FailureClass, FailureProjection},
};
use novarocks_proto::{connector_read as dto, novarocks::ApplyTaskOperationsRequest};
use novarocks_rpc_codec::{
    FieldPath, ProtocolErrorKind,
    connector_common::encode_connector_payload_message,
    connector_read::{SplitQuote, quote_target},
    domain::{encode_neutral_task_domain, wire_split_assignment},
    operation::{encode_update_task, wire_size},
};
use prost::Message;
use std::num::NonZeroU64;

fn task() -> TaskIdentity {
    TaskIdentity::new(
        QueryExecutionId::new(QueryId::new(13, 14), AttemptId::new(1).unwrap()).unwrap(),
        StageId::new(1).unwrap(),
        TaskId::new(2).unwrap(),
        novarocks_cluster_types::testkit::worker_process_id(),
    )
}

fn item(sequence_id: u64) -> dto::ScheduledSplit {
    item_of(12, sequence_id)
}

fn item_of(plan_node_id: i32, sequence_id: u64) -> dto::ScheduledSplit {
    let payload = ConnectorEncodedPayload::new(
        ConnectorEnvelopeHeader::new(
            ConnectorName::parse("iceberg").unwrap(),
            CatalogHandle::new(
                CatalogName::try_from_canonical("lake").unwrap(),
                CatalogVersion::from_bytes([7; 32]),
            ),
            ConnectorCodecCategory::ReadSplit,
        ),
        vec![0xa1; 512].into(),
    );
    dto::ScheduledSplit {
        sequence_id,
        plan_node_id,
        split: Some(dto::ConnectorSplit {
            split_weight_raw: 100,
            remotely_accessible: true,
            affinity_key: Some("x".repeat(129)),
            retained_size_in_bytes: 16384,
            category: Some(dto::connector_split::Category::Data(dto::DataSplit {
                connector_payload: Some(encode_connector_payload_message(&payload)),
            })),
            ..Default::default()
        }),
    }
}

/// The connector message length, which is all a quote knows about a split.
fn length() -> usize {
    item(1).split.unwrap().encoded_len()
}

/// The assignment a quote stands for, checked against its quoted length.
fn assignment(node: i32, first: u64, quoted: SplitQuote) -> dto::SplitAssignment {
    let assignment = dto::SplitAssignment {
        plan_node_id: node,
        splits: (first..)
            .take(quoted.splits)
            .map(|id| item_of(node, id))
            .collect(),
        no_more_splits: quoted.sealed,
    };
    assert_eq!(assignment.encoded_len(), quoted.assignment_bytes);
    assignment
}

fn verify(identity: TaskIdentity, first: u64, quoted: SplitQuote, wait: MaxWait) -> usize {
    let assignment = assignment(12, first, quoted);
    let sizes = wire_size::task_update_sizes(
        wait,
        identity,
        wire_size::UpdateFields::Split(assignment.encoded_len()),
    )
    .unwrap();
    assert_eq!(
        sizes,
        (
            quoted.operation_bytes,
            wire_size::split_reply_bound(identity).unwrap()
        )
    );
    let offer = match (assignment.splits.first(), assignment.splits.last()) {
        (Some(first), Some(last)) => SplitOffer::batch(
            SplitSequence::new(first.sequence_id).unwrap(),
            SplitSequence::new(last.sequence_id).unwrap(),
            assignment.no_more_splits,
        )
        .unwrap(),
        _ => {
            assert!(assignment.no_more_splits);
            SplitOffer::Seal
        }
    };
    let domain = TaskDomainUpdate::SplitAssignment(SplitAssignmentIntent::new(
        PlanNodeId::new(12).unwrap(),
        offer,
        wire_split_assignment(assignment),
    ));
    let encoded = encode_neutral_task_domain(&domain, FieldPath::root("domain")).unwrap();
    let update = UpdateTask::try_new(
        novarocks_execution_types::testkit::task_operation_id(),
        identity,
        domain,
    )
    .unwrap()
    .with_max_wait(wait);
    let response = NonZeroU64::new(64 << 20).unwrap();
    let request = ApplyTaskOperationsRequest {
        creation_header: None,
        operations: vec![encode_update_task(&update, encoded)],
        response_max_bytes: response.get(),
    };
    assert_eq!(
        request.encoded_len(),
        quoted.operation_bytes + wire_size::apply_response_limit_size(response)
    );
    assert_eq!(request.encode_to_vec().len(), request.encoded_len());
    quoted.operation_bytes
}

#[test]
fn exact_prefix_prices_sequence_width_and_seal_without_allocating_an_identity() {
    let task = task();
    let node = PlanNodeId::new(12).unwrap();
    let wait = MaxWait::default_for(OperationKind::UpdateTask);
    let verify = |first, quoted| verify(task, first, quoted, wait);
    let quote = |seq: std::ops::Range<u64>, limit, terminal| {
        quote_target(
            task,
            node,
            limit,
            wait,
            seq.start,
            vec![length(); (seq.end - seq.start) as usize].into_iter(),
            terminal,
        )
        .unwrap()
    };
    let first = verify(127, quote(127..128, usize::MAX, false));
    // Each of these is the first sequence that needs one more varint byte.
    for wider in [128, 16384] {
        let narrow = verify(wider - 1, quote(wider - 1..wider, usize::MAX, false));
        let wide = verify(wider, quote(wider..wider + 1, usize::MAX, false));
        assert_eq!(wide, narrow + 1);
        verify(wider - 1, quote(wider - 1..wider + 1, usize::MAX, false));
    }
    let exactly = verify(127, quote(127..129, usize::MAX, true));
    let all = quote(127..129, exactly, true);
    assert_eq!((all.splits, all.sealed), (2, true));
    assert_eq!(verify(127, all), exactly);
    let data = quote(127..129, exactly - 1, true);
    assert_eq!((data.splits, data.sealed), (2, false));
    verify(127, data);
    let prefix = quote(127..129, first, true);
    assert_eq!((prefix.splits, prefix.sealed), (1, false));
    verify(127, prefix);
    let seal = verify(129, quote(129..129, first, true));
    assert!(quote_target(task, node, seal - 1, wait, 0, std::iter::empty(), true).is_err());
}

#[test]
fn a_zero_sequence_or_plan_node_takes_no_bytes_in_the_quote() {
    let wait = MaxWait::default_for(OperationKind::UpdateTask);
    let quote = |node, first| {
        let quoted = quote_target(
            task(),
            PlanNodeId::new(node).unwrap(),
            usize::MAX,
            wait,
            first,
            [length(); 2].into_iter(),
            true,
        )
        .unwrap();
        assignment(node, first, quoted);
        quoted.assignment_bytes
    };
    // Sequence 1 costs its tag and value. Sequence 0 is omitted.
    assert_eq!(quote(12, 1), quote(12, 0) + 2);
    // The node is named once by the assignment and once by each split.
    assert_eq!(quote(12, 1), quote(0, 1) + 6);
}

#[test]
fn complete_public_split_and_operation_must_fit_even_when_private_bytes_do() {
    let task = task();
    let node = PlanNodeId::new(12).unwrap();
    for limit in [512, item(1).encoded_len()] {
        let err = quote_target(
            task,
            node,
            limit,
            MaxWait::default_for(OperationKind::UpdateTask),
            1,
            std::iter::once(length()),
            false,
        )
        .unwrap_err();
        assert_eq!(err.protocol().kind(), &ProtocolErrorKind::Capacity);
        assert_eq!(err.failure_fact().class(), FailureClass::Resource);
    }
}

#[test]
fn split_price_tracks_the_configured_wait_across_varint_boundaries() {
    let identity = task();
    let price = |millis| {
        let wait = MaxWait::new(std::time::Duration::from_millis(millis)).unwrap();
        let quote = quote_target(
            identity,
            PlanNodeId::new(12).unwrap(),
            usize::MAX,
            wait,
            1,
            std::iter::once(length()),
            false,
        )
        .unwrap();
        verify(identity, 1, quote, wait)
    };
    assert_eq!(price(128), price(127) + 1);
    assert_eq!(price(16384), price(16383) + 1);
}

#[test]
fn the_carrier_rejects_gaps_before_deriving_the_range() {
    use novarocks_rpc_codec::FieldPath;
    use novarocks_rpc_codec::connector_read::SplitAssignment;
    for (ids, allowed) in [
        ([9, 10], true),
        ([9, 11], false),
        ([9, 9], false),
        ([9, 8], false),
        ([0, 1], false),
        ([u64::MAX - 1, u64::MAX], true),
        ([u64::MAX, 1], false),
    ] {
        let splits = ids.map(item);
        let carrier = dto::SplitAssignment {
            plan_node_id: splits[0].plan_node_id,
            splits: splits.into(),
            no_more_splits: true,
        };
        assert_eq!(
            SplitAssignment::parse(carrier, FieldPath::root("assignment")).is_ok(),
            allowed,
            "{ids:?}"
        );
    }
}
