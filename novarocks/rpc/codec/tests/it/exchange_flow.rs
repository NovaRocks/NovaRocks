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

use novarocks_execution_types::TaskIdentity;
use novarocks_execution_types::{AttemptId, QueryExecutionId, QueryId, StageId, TaskId};
use novarocks_execution_types::{ExchangeSource, ExchangeStreamIdentity, FragmentNodeId};
use novarocks_proto::novarocks as wire;
use novarocks_rpc_codec::exchange_flow_codec::{decode_stream, encode_stream};
use novarocks_rpc_codec::{FieldPath, identity::encode_task_identity};
use prost::Message;

fn task(attempt: u64, ordinal: u32) -> TaskIdentity {
    TaskIdentity::new(
        QueryExecutionId::new(QueryId::new(1, 2), AttemptId::new(attempt).unwrap()).unwrap(),
        StageId::new(ordinal).unwrap(),
        TaskId::new(ordinal).unwrap(),
        novarocks_cluster_types::testkit::worker_process_id(),
    )
}

fn stream() -> ExchangeStreamIdentity {
    ExchangeStreamIdentity::try_new(
        ExchangeSource::new(task(1, 1), 1),
        task(1, 2),
        FragmentNodeId::new(7),
    )
    .unwrap()
}

fn path() -> FieldPath {
    FieldPath::root("exchange")
}

#[test]
fn stream_round_trip_preserves_full_source_and_destination_identity() {
    let stream = stream();
    let encoded = encode_stream(stream);
    let wire = wire::ExchangeStreamIdentity::decode(encoded.encode_to_vec().as_slice()).unwrap();
    assert_eq!(decode_stream(&wire, path()).unwrap(), stream);
    assert_eq!(
        wire.source_task,
        Some(encode_task_identity(stream.source().task()))
    );
    assert_eq!(
        wire.destination_task,
        Some(encode_task_identity(stream.destination()))
    );
}

#[test]
fn missing_task_negative_node_cross_attempt_and_invalid_process_are_refused() {
    let valid = encode_stream(stream());
    let mutations: [fn(&mut wire::ExchangeStreamIdentity); 6] = [
        |r| r.source_task = None,
        |r| r.destination_task = None,
        |r| r.destination_node_id = -1,
        |r| r.destination_task = Some(encode_task_identity(task(2, 2))),
        |r| {
            r.source_task
                .as_mut()
                .unwrap()
                .worker_process_id
                .as_mut()
                .unwrap()
                .value = vec![0; 16]
        },
        |r| {
            r.destination_task
                .as_mut()
                .unwrap()
                .worker_process_id
                .as_mut()
                .unwrap()
                .value = vec![7; 15]
        },
    ];
    for mutate in mutations {
        let mut value = valid.clone();
        mutate(&mut value);
        assert!(decode_stream(&value, path()).is_err());
    }
}
