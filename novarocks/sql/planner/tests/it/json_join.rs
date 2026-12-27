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

use arrow::datatypes::DataType;
use novarocks_physical_plan::{
    Distribution, EdgeKind, HashJoinCondition, JoinDistribution, JsonJoinKeySource, NodeKind,
    expression_value, json_join_key_source,
};
use novarocks_scalar_types::{JoinKeyMatch, ValueLogicalType};
use novarocks_sql_testkit::sql_source_in;

#[test]
fn canonical_json_hash_join_uses_exact_exchange_positions_and_hides_the_keys() {
    let source = sql_source_in(
        installed![Value, Json],
        "WITH l AS (SELECT json_parse(k) j FROM fixture), \
              r AS (SELECT json_parse(k) j FROM fixture) \
         SELECT l.j AS left_json, r.j AS right_json FROM l FULL JOIN r ON l.j = r.j",
        DataType::Utf8,
    );
    let plan = source.plan();
    let (fragment, join, key) = plan
        .fragments()
        .values()
        .flat_map(|fragment| fragment.nodes().values().map(move |node| (fragment, node)))
        .find_map(|(fragment, node)| match &node.kind {
            NodeKind::HashJoin {
                distribution: JoinDistribution::Partitioned,
                condition: HashJoinCondition::Ordinary { keys, .. },
                ..
            } => keys
                .iter()
                .find(|key| key.match_relation == JoinKeyMatch::JsonCanonical)
                .map(|key| (fragment, node, key)),
            _ => None,
        })
        .expect("ordinary JSON equality must install its partitioned key pair");

    for (root, input) in [key.left, key.right].into_iter().zip(&join.required_inputs) {
        let value = expression_value(fragment, join.id, root).expect("direct frozen key input");
        assert!(!join.output.columns.contains(&value));
        let Distribution::Hash { keys, .. } = &input.distribution else {
            panic!("JSON key is required at a partitioned input");
        };
        assert_eq!(keys.as_ref(), &[value]);
        let Some(JsonJoinKeySource::Exchange { edge, source }) =
            json_join_key_source(fragment, value)
        else {
            panic!("partitioned JSON key must arrive via its stream");
        };
        let stream = &plan.edges()[&edge];
        assert_eq!(stream.kind, EdgeKind::Stream);
        assert_eq!(stream.destination.fragment, fragment.id());
        assert!(
            stream
                .destination
                .receive_mapping
                .contains(&(source, value))
        );
        let producer = &plan.fragments()[&stream.source.fragment];
        assert!(matches!(
            json_join_key_source(producer, source),
            Some(JsonJoinKeySource::Project { .. })
        ));
        let Distribution::Hash { keys, .. } = &stream.partitioning.source else {
            panic!("source stream must send by the prepared key");
        };
        assert_eq!(keys.as_ref(), &[source]);
    }
    let fields = &plan.result_port().unwrap().fields;
    assert_eq!(fields.len(), 2);
    assert!(fields.iter().all(|field| {
        *field.ty.data_type() == DataType::LargeBinary
            && field.ty.logical_type() == ValueLogicalType::Json
            && field.ty.nullable()
    }));
}

#[test]
fn computed_json_join_operands_remain_in_the_original_pair_domain() {
    let source = sql_source_in(
        installed![Value, Json],
        "SELECT l.k, r.k FROM fixture l JOIN fixture r ON json_parse(l.k) = json_parse(r.k)",
        DataType::Utf8,
    );
    let plans = source.plan();
    assert!(plans.fragments().values().any(|fragment| {
        fragment
            .nodes()
            .values()
            .any(|node| matches!(node.kind, NodeKind::NestLoopJoin { .. }))
    }));
}

#[test]
fn counting_json_matches_exchanges_only_canonical_operands() {
    let source = sql_source_in(
        installed![Value, Json, Aggregate],
        "WITH l AS (SELECT json_parse(k) j FROM fixture), \
              r AS (SELECT json_parse(k) j FROM fixture) \
         SELECT count(*) FROM l FULL JOIN r ON l.j = r.j",
        DataType::Utf8,
    );
    let plan = source.plan();
    let (fragment, join, key) = plan
        .fragments()
        .values()
        .find_map(|fragment| {
            fragment.nodes().values().find_map(|node| match &node.kind {
                NodeKind::HashJoin {
                    distribution: JoinDistribution::Partitioned,
                    condition,
                    ..
                } => condition
                    .keys()
                    .iter()
                    .find(|key| key.match_relation == JoinKeyMatch::JsonCanonical)
                    .map(|key| (fragment, node, key)),
                _ => None,
            })
        })
        .expect("a partitioned JSON equality");
    assert!(join.output.columns.is_empty());
    for root in [key.left, key.right] {
        let value = expression_value(fragment, join.id, root).unwrap();
        let Some(JsonJoinKeySource::Exchange { edge, source }) =
            json_join_key_source(fragment, value)
        else {
            panic!("expected a canonical key exchange");
        };
        let stream = &plan.edges()[&edge];
        assert_eq!(stream.source.projection.as_ref(), &[source]);
        assert_eq!(
            stream.destination.receive_mapping.as_ref(),
            &[(source, value)]
        );
        let producer = &plan.fragments()[&stream.source.fragment];
        assert!(matches!(
            json_join_key_source(producer, source),
            Some(JsonJoinKeySource::Project { .. })
        ));
        assert!(
            matches!(&stream.partitioning.source, Distribution::Hash { keys, .. } if keys.as_ref() == [source])
        );
        assert!(
            matches!(&stream.partitioning.destination, Distribution::Hash { keys, .. } if keys.as_ref() == [value])
        );
    }
}
