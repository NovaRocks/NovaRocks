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

use novarocks_connector_api::connector::read_stack::{
    ConnectorSplitBatch, PrunedSplitFiles, SplitEnumeration, SplitPruningBasis, SplitPruningLedger,
};

#[test]
fn static_source_pruning_keeps_observed_files_and_denies_complete_inventory() {
    let mut observed = SplitPruningLedger::default();
    observed
        .record_file(SplitPruningBasis::StaticPredicate, [11; 32])
        .unwrap();
    observed
        .record_file(SplitPruningBasis::StaticPredicate, [13; 32])
        .unwrap();
    let entries = vec![(
        SplitPruningBasis::StaticPredicate,
        PrunedSplitFiles {
            file_count: 2,
            identity_digest: [24; 32],
        },
    )];
    assert!(observed.complete_file_inventory());
    assert_eq!(observed.entries().collect::<Vec<_>>(), entries);

    let mut unsatisfiable = observed.clone();
    unsatisfiable.mark_unenumerated_unsatisfiable();
    assert!(!unsatisfiable.complete_file_inventory());
    assert!(!unsatisfiable.static_file_sources_unenumerated());
    assert_eq!(unsatisfiable.entries().count(), 2);

    let mut split_remainder = observed.clone();
    split_remainder.mark_unaccounted_split_remainder();
    assert!(!split_remainder.complete_file_inventory());
    assert!(!split_remainder.static_file_sources_unenumerated());
    assert_eq!(split_remainder.entries().collect::<Vec<_>>(), entries);

    observed.mark_static_file_sources_unenumerated();
    let (splits, end) = ConnectorSplitBatch::<u32>::natural_end(Vec::new(), observed).into_parts();
    let SplitEnumeration::NaturalEnd(pruning) = end else {
        panic!("expected natural end of split enumeration");
    };
    assert!(splits.is_empty());
    assert!(pruning.static_file_sources_unenumerated());
    assert!(!pruning.complete_file_inventory());
    assert_eq!(pruning.entries().collect::<Vec<_>>(), entries);
}
