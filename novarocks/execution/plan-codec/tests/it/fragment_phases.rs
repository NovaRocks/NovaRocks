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

use super::fixtures::{Control, i64_constant, package_with_input};
use novarocks_expression_types::RootScope;
use novarocks_physical_plan as p;
use novarocks_plan_codec::{
    physical_package_v2::*, resource_preflight_v2::FragmentDecodeResourceModel,
};
use novarocks_scalar_types::EvaluationDemand;
use prost::Message;

fn topn_package(phase: p::TopNPhase) -> p::FragmentPackage {
    package_with_input(i64_constant(), |builder, values, topn, definition, _| {
        let key = builder
            .unit(topn)
            .unwrap()
            .root(definition, EvaluationDemand::Value, RootScope::Port(0))
            .unwrap();
        builder
            .add_top_n(
                topn,
                values,
                Box::new([p::SortExpr {
                    expr: key,
                    direction: p::SortDirection::Descending,
                    null_ordering: p::NullOrdering::Last,
                }]),
                3,
                0,
                phase,
            )
            .unwrap();
    })
}

#[test]
fn topn_stages_round_trip_and_require_an_explicit_phase() {
    use novarocks_proto::physical_package_v2::physical_node::Kind;
    let model = FragmentDecodeResourceModel::try_new(&Control).unwrap();
    for phase in [
        p::TopNPhase::Single,
        p::TopNPhase::Partial,
        p::TopNPhase::Final,
    ] {
        let package = topn_package(phase);
        let mut encoded = encode_fragment_package(&package, &Control).unwrap();
        let decode = |bytes: &[u8]| {
            decode_fragment_package(bytes, &model, &PackageDecodeLimits::FROZEN, &Control)
        };
        let decoded = decode(&encoded.encode_to_vec()).unwrap();
        assert_eq!(decoded.fragment().nodes(), package.fragment().nodes());
        assert_eq!(
            encode_fragment_package(&decoded, &Control).unwrap(),
            encoded
        );
        let node = encoded
            .fragment
            .as_mut()
            .unwrap()
            .nodes
            .iter_mut()
            .find_map(|node| match node.kind.as_mut()? {
                Kind::TopN(node) => Some(node),
                _ => None,
            })
            .unwrap();
        node.phase = None;
        assert!(decode(&encoded.encode_to_vec()).is_err());
    }
}
