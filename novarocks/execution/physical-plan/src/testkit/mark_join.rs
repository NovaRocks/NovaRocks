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

//! Build the same mark origin and ports for checked and corrupted join inputs.

use crate::testkit::unit_fixture::DefinitionFixture;
use crate::*;
use arrow_schema::DataType;
use novarocks_expression_types::ExprKind;

pub fn mark_fragment(
    mark_ty: ValueType,
    owner: NodeId,
    include_probe: bool,
    include_build: bool,
    hash: bool,
) -> Result<Fragment, Box<dyn std::error::Error>> {
    mark_fragment_with_member(mark_ty, owner, include_probe, include_build, hash, true)
}

pub fn mark_fragment_with_member(
    mark_ty: ValueType,
    owner: NodeId,
    include_probe: bool,
    include_build: bool,
    hash: bool,
    membership: bool,
) -> Result<Fragment, Box<dyn std::error::Error>> {
    let mut builder = FragmentBuilder::new(FragmentId::new(0));
    let [left, right, join] = [NodeId::new(1), NodeId::new(2), NodeId::new(3)];
    let mut inputs = Vec::new();
    for node in [left, right] {
        let value = builder.add_value(
            ValueType::new(DataType::Binary, true),
            ValueOrigin::NodeOutput {
                node,
                output_ordinal: 0,
            },
        )?;
        builder.add_values(node, Box::default(), Box::from([value]))?;
        inputs.push(value);
    }
    let mark = builder.add_value(mark_ty, ValueOrigin::JoinMark { node: owner })?;
    let properties = PhysicalProperties {
        local: crate::LocalLayout::Unknown,
        distribution: Distribution::Singleton,
        row_multiplicity: RowMultiplicity::SingleCopy,
        ordering: Box::default(),
    };
    let mut output = Vec::new();
    if include_probe {
        output.push(inputs[0]);
    }
    if include_build {
        output.push(inputs[1]);
    }
    output.push(mark);
    let keys = if hash || membership {
        let key_left = builder.define(
            join,
            ValueType::new(DataType::Binary, true),
            ExprKind::input(inputs[0]),
        )?;
        let key_right = builder.define(
            join,
            ValueType::new(DataType::Binary, true),
            ExprKind::input(inputs[1]),
        )?;
        let key_left = builder.root_definition(
            join,
            key_left,
            novarocks_scalar_types::EvaluationDemand::Value,
            novarocks_expression_types::RootScope::Port(0),
        );
        let key_right = builder.root_definition(
            join,
            key_right,
            novarocks_scalar_types::EvaluationDemand::Value,
            novarocks_expression_types::RootScope::Port(1),
        );
        Some(JoinKey {
            left: key_left,
            right: key_right,
            null_safe: false,
            match_relation: novarocks_scalar_types::JoinKeyMatch::Grouping,
        })
    } else {
        None
    };
    let kind = if hash {
        let keys: Box<[JoinKey]> = Box::from([keys.expect("hash key")]);
        NodeKind::HashJoin {
            kind: JoinKind::LeftMark,
            distribution: JoinDistribution::Singleton,
            build_side: JoinSide::Right,
            condition: if membership {
                HashJoinCondition::NullAwareEqual {
                    member_relation: novarocks_scalar_types::KeyRelation::Identical,
                    value_equal_keys: keys,
                    scope_keys: Box::default(),
                    eligibility: None,
                }
            } else {
                HashJoinCondition::Ordinary {
                    keys,
                    residual: None,
                }
            },
            null_extended: Box::default(),
        }
    } else {
        let input = builder.define(
            join,
            ValueType::new(DataType::Binary, true),
            ExprKind::input(inputs[0]),
        )?;
        let predicate = builder.define(
            join,
            ValueType::new(DataType::Boolean, false),
            ExprKind::IsNull {
                expr: input,
                negated: false,
            },
        )?;
        let predicate = builder.root_definition(
            join,
            predicate,
            novarocks_scalar_types::EvaluationDemand::TruthOnly,
            novarocks_expression_types::RootScope::AllPorts,
        );
        NodeKind::NestLoopJoin {
            member: keys.map(|key| crate::NestLoopMember {
                probe: key.left,
                build: key.right,
                member_relation: novarocks_scalar_types::KeyRelation::Equal,
            }),
            kind: JoinKind::LeftMark,
            distribution: NestLoopJoinDistribution::Singleton,
            predicate: Some(predicate),
            null_extended: Box::default(),
        }
    };
    builder.add_join(
        join,
        [left, right],
        Box::from([properties.clone(), properties]),
        output.into_boxed_slice(),
        Distribution::Singleton,
        kind,
    )?;
    Ok(builder.finish_fixture_definition(
        join,
        FragmentSink::Noop,
        PipelineDopDomain {
            min: 1,
            max: 1,
            requires_power_of_two: false,
        },
        StagePlacementPolicy::Singleton,
    )?)
}
