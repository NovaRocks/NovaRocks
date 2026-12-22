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

use novarocks_connector_api::connector::read_stack::ConnectorSplitBatch;

#[test]
fn an_empty_batch_is_not_the_end_of_enumeration() {
    let batch = ConnectorSplitBatch::<u32>::empty();
    assert!(batch.is_empty());
    assert!(!batch.no_more_splits());
    let finished = ConnectorSplitBatch::<u32>::finished();
    assert!(finished.is_empty());
    assert!(finished.no_more_splits());
}

#[test]
fn mapping_preserves_final_and_nonfinal_batches() {
    for last in [false, true] {
        let batch = ConnectorSplitBatch::new(vec![1_u32, 3], last).map_splits(u64::from);
        assert_eq!(batch.no_more_splits(), last);
        assert_eq!(batch.into_splits(), vec![1_u64, 3]);
    }
}

#[test]
fn a_batch_can_carry_splits_and_finish_at_once() {
    let batch = ConnectorSplitBatch::new(vec![1_u32, 2], true);
    assert_eq!(batch.splits().len(), 2);
    assert!(batch.no_more_splits());
}
