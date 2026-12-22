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
    connector_read::{QuotedSplitAssignment, quote_target},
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
        plan_node_id: 12,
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

fn verify(identity: TaskIdentity, quoted: QuotedSplitAssignment, wait: MaxWait) -> usize {
    let assignment = quoted.assignment;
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
    let verify = |identity, quoted| verify(identity, quoted, wait);
    let quote = |seq: std::ops::Range<u64>, limit, terminal| {
        quote_target(
            task,
            node,
            limit,
            wait,
            seq.map(|id| Ok(item(id))).collect::<Vec<_>>().into_iter(),
            terminal,
        )
        .unwrap()
    };
    let first = verify(task, quote(127..128, usize::MAX, false));
    let second = verify(task, quote(128..129, usize::MAX, false));
    assert_eq!(second, first + 1);
    let exactly = verify(task, quote(127..129, usize::MAX, true));
    let all = quote(127..129, exactly, true);
    assert!(all.assignment.no_more_splits);
    assert_eq!(all.assignment.splits.len(), 2);
    assert_eq!(verify(task, all), exactly);
    let data = quote(127..129, exactly - 1, true);
    assert!(!data.assignment.no_more_splits);
    assert_eq!(data.assignment.splits.len(), 2);
    verify(task, data);
    let prefix = quote(127..129, first, true);
    assert_eq!(prefix.assignment.splits, [item(127)]);
    assert!(!prefix.assignment.no_more_splits);
    verify(task, prefix);
    let seal = verify(task, quote(129..129, first, true));
    assert!(quote_target(task, node, seal - 1, wait, std::iter::empty(), true).is_err());
}

#[test]
fn complete_public_split_and_operation_must_fit_even_when_private_bytes_do() {
    let task = task();
    let node = PlanNodeId::new(12).unwrap();
    let split = item(1);
    for limit in [512, split.encoded_len()] {
        let err = quote_target(
            task,
            node,
            limit,
            MaxWait::default_for(OperationKind::UpdateTask),
            std::iter::once(Ok(split.clone())),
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
            std::iter::once(Ok(item(1))),
            false,
        )
        .unwrap();
        verify(identity, quote, wait)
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
            SplitAssignment::parse(carrier.clone(), FieldPath::root("assignment")).is_ok(),
            allowed,
            "{ids:?}"
        );
        assert_eq!(
            novarocks_rpc_codec::domain::split_offer(&carrier, FieldPath::root("assignment"))
                .is_ok(),
            allowed
        );
    }
}
