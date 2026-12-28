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
use novarocks_query::preparation::split_sampling::SplitSampling;

/// Samples that draw the given values, one after another.
fn sampling(ratios: &[f64], draws: &'static [f64]) -> SplitSampling {
    let mut draws = draws.iter().copied();
    SplitSampling::new(ratios.into(), move || draws.next().expect("no other draw"))
}

#[test]
fn an_outer_sample_chooses_only_among_the_splits_the_inner_one_kept() {
    // a: 0.1 then 0.8, b: 0.2 then 0.3, c: 0.5 alone.
    let mut sampling = sampling(&[0.5, 0.5], &[0.1, 0.8, 0.2, 0.3, 0.5]);
    let kept = sampling.choose(ConnectorSplitBatch::new(vec!["a", "b", "c"], true));
    assert_eq!(kept.splits(), ["b"]);
    assert!(kept.no_more_splits());
}

#[test]
fn a_batch_without_a_chosen_split_does_not_end_the_scan() {
    let mut sampling = sampling(&[0.5], &[0.9, 0.7, 0.2, 0.6]);
    let kept = sampling.choose(ConnectorSplitBatch::new(vec!["a", "b"], false));
    assert!(kept.is_empty() && !kept.no_more_splits());
    let kept = sampling.choose(ConnectorSplitBatch::<&str>::empty());
    assert!(kept.is_empty() && !kept.no_more_splits());
    let kept = sampling.choose(ConnectorSplitBatch::new(vec!["c", "d"], true));
    assert_eq!(kept.splits(), ["c"]);
    assert!(kept.no_more_splits());
}

#[test]
fn a_scan_without_a_sample_keeps_every_split() {
    let kept = SplitSampling::default().choose(ConnectorSplitBatch::new(vec![1, 2], false));
    assert_eq!(kept.splits(), [1, 2]);
    assert!(!kept.no_more_splits());
}
