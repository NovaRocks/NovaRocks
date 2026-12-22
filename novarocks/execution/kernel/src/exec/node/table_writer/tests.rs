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

use super::*;
use crate::exec::chunk::Chunk;
use novarocks_cluster_types::UniqueId;
use novarocks_execution_types::identity::TaskIdentity;
use novarocks_execution_types::{AttemptId, QueryExecutionId, QueryId, StageId, TaskId};

#[test]
fn compact_source_retains_exact_roster_through_chunk_slice() {
    assert_eq!(
        std::mem::size_of::<Option<PositionShardChunkSource>>(),
        2 * std::mem::size_of::<usize>()
    );
    let task = |process| {
        TaskIdentity::new(
            QueryExecutionId::new(QueryId::new(1, 2), AttemptId::new(1).unwrap()).unwrap(),
            StageId::new(1).unwrap(),
            TaskId::new(1).unwrap(),
            process,
        )
    };
    let key = UniqueId::new(1, 0x0000_0001_0000_0001);
    let source = ExchangeSource::new(
        task(novarocks_cluster_types::testkit::worker_process_id()),
        0,
    );
    let other_process = ExchangeSource::new(
        task(novarocks_cluster_types::testkit::worker_process_id()),
        0,
    );
    let group = ConnectorMutationContributionGroupId::from_bytes([1; 32]);
    let width = NonZeroU32::new(4).unwrap();
    let roster = || {
        Arc::new(PositionShardWriterSources {
            group,
            receiver_node: 7,
            sources: vec![(source, width)],
        })
    };
    let original = roster();
    assert!(original.matches_receiver(7, group, 1));
    assert!(!original.matches_receiver(8, group, 1));
    assert!(original.authenticate(other_process).is_err());
    assert!(original.bind(None).is_err());

    let mut chunk = Chunk::default();
    chunk.set_position_shard_source(original.authenticate(source).unwrap());
    let slice = chunk.slice(0, 0);
    assert_eq!(slice.position_shard_source(), chunk.position_shard_source());
    assert_ne!(
        slice.position_shard_source(),
        Some(&roster().authenticate(source).unwrap())
    );
    drop(chunk);
    assert!(roster().bind(slice.position_shard_source()).is_err());
    let admitted = original.bind(slice.position_shard_source()).unwrap();
    assert_eq!(admitted.group(), group);
    assert_eq!(admitted.driver_count(), width);
    assert_eq!(admitted.task_key()[..8], key.high().to_be_bytes());
    assert_eq!(admitted.task_key()[8..], key.low().to_be_bytes());
}
