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

mod occurrences;

use super::fixtures::{CONSUMER, Control, PRODUCER, RECEIVER, admission, gather, int64};
use novarocks_expression_types::RootScope;
use novarocks_physical_plan::{
    testkit::{constant_fixture::ConstantFixture, unit_fixture::DefinitionFixture},
    *,
};
use novarocks_scalar_types::EvaluationDemand;
use std::collections::BTreeMap;

#[test]
fn result_sink_without_result_port_never_reaches_lowering() {
    const VALUES: NodeId = NodeId::new(10);
    let mut constants = ConstantFixture::new();
    let mut producer = FragmentBuilder::new(PRODUCER);
    let mut cells = Vec::new();
    let [a, b] = [(0, 11), (1, 22)].map(|(output_ordinal, literal)| {
        let definition = producer
            .define(VALUES, int64(), constants.i64(literal, &int64()))
            .unwrap();
        cells.push(producer.root_definition(
            VALUES,
            definition,
            EvaluationDemand::Value,
            RootScope::AllPorts,
        ));
        producer
            .add_value(
                int64(),
                ValueOrigin::NodeOutput {
                    node: VALUES,
                    output_ordinal,
                },
            )
            .unwrap()
    });
    producer
        .add_values(
            VALUES,
            Box::from([cells.into_boxed_slice()]),
            Box::from([a, b]),
        )
        .unwrap();
    let plan = gather(
        producer,
        VALUES,
        [b, a],
        constants.into_pools(),
        [("b", Some("bee")), ("a", None)],
        |_, _| RECEIVER,
    )
    .finish_observed(&Control)
    .unwrap();

    let mut pruning = BTreeMap::new();
    let mut admissions = BTreeMap::new();
    for &id in plan.fragments().keys() {
        pruning.insert(
            id,
            FrozenFragmentPruning::try_new(id, vec![], &Control).unwrap(),
        );
        admissions.insert(id, admission());
    }
    let mut input = extract_fragment_packages(
        &plan,
        &BTreeMap::new(),
        &BTreeMap::new(),
        &pruning,
        &admissions,
        &Control,
    )
    .unwrap()
    .remove(&CONSUMER)
    .unwrap()
    .into_input();
    assert!(input.result.take().is_some());
    assert!(FragmentPackage::try_new(input, admission(), &Control).is_err());
}
