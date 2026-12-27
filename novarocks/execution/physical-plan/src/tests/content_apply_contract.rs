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

//! Inspect the input-consumption rule and mutate accepted content-apply fragments before property validation.

use crate::testkit::content_apply::{Shape, build};
use crate::testkit::plan::hash_scheme;
use crate::*;

#[test]
fn content_apply_publishes_data_and_verification_on_distinct_ports() {
    let fragment = build(Shape::Valid).unwrap();
    let root = &fragment.nodes()[&fragment.root()];
    let apply = &fragment.nodes()[&root.inputs[0]];
    assert_eq!(apply.data_output_columns().len(), 6);
    let summary = fragment
        .summaries()
        .iter()
        .find(|output| output.kind() == SummaryKind::DeleteVerification)
        .unwrap();
    assert_eq!(summary.author, SummaryAuthor::Node(apply.id));
    assert_eq!(&apply.output.columns[6..], summary.columns.values());
    let port = &root.expressions.as_ref().unwrap().ports()[0];
    assert!(
        port.values
            .iter()
            .map(|(value, _)| *value)
            .eq(apply.data_output_columns().iter().copied())
    );
    let input_consumption = &crate::wait_graph::input_consumption;
    use crate::wait_graph::InputConsumption;
    assert_eq!(
        input_consumption(&apply.kind, 0),
        InputConsumption::DrainedBeforeOutput
    );
    assert_eq!(
        input_consumption(&apply.kind, 1),
        InputConsumption::Pipelined
    );
}

/// The wait graph only consumes the local operator topology. Turn the two
/// receivers into leaves so this assertion needs no unrelated sender graph.
pub(crate) fn content_apply_wait_fixture() -> Fragment {
    let fragment = build(Shape::Valid).unwrap();
    let mut parts = fragment.into_parts();
    for node in parts.nodes.values_mut() {
        if matches!(node.kind, NodeKind::ExchangeSource { .. }) {
            node.kind = NodeKind::Values {
                rows: Box::default(),
            };
        }
    }
    Fragment::from(parts)
}

#[test]
fn content_apply_requires_the_same_partition_space_for_both_ports() {
    let fragment = build(Shape::Valid).unwrap();
    let apply = fragment.nodes()[&fragment.root()].inputs[0];
    let target = fragment.nodes()[&apply].inputs[1];
    let mut parts = fragment.into_parts();
    let Distribution::Hash { scheme, .. } = &mut parts
        .nodes
        .get_mut(&target)
        .unwrap()
        .output_properties
        .distribution
    else {
        panic!("target fixture is hash partitioned");
    };
    *scheme = hash_scheme(99);
    let fragment = Fragment::from(parts);
    let mut errors = crate::validation::ValidationContext::new();
    crate::validation::validate_node_output_properties(
        &fragment,
        &fragment.nodes()[&apply],
        "content apply",
        &mut errors,
    );
    assert!(errors.into_vec().iter().any(|error| {
        error
            .message()
            .contains("shared exchange hash partition space")
    }));
}
