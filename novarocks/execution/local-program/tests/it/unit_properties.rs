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

//! Fragment shape/ref gates borrow real compiled units; port-role derivation is
//! covered by PhysicalPlan's node_roots::tests rather than a second root bank.
use arrow_array::{Int64Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema};
use novarocks_local_program::*;
use novarocks_scalar_types::{EvaluationDemand, FunctionValueType};
use std::{num::NonZeroUsize, sync::Arc};

fn r(ordinal: u32) -> ProgramRootRef {
    crate::fixtures::root(0, ordinal)
}
fn key(probe: u32, build: u32, null_safe: bool) -> ProgramJoinKey {
    ProgramJoinKey {
        probe: r(probe),
        build: r(build),
        null_safe,
        match_relation: novarocks_scalar_types::JoinKeyMatch::Grouping,
    }
}
fn condition() -> ProgramJoinCondition {
    ProgramJoinCondition::NullAwareEqual {
        member_relation: novarocks_scalar_types::KeyRelation::Equal,
        value_equal_keys: vec![key(0, 0, false)],
        scope_keys: vec![key(1, 1, false), key(0, 1, true)],
        eligibility: Some(r(3)),
    }
}
fn graph(
    kind: JoinType,
    condition: ProgramJoinCondition,
    filters: Vec<FilterProducerAtExpr>,
) -> Result<LocalProgramGraph, LocalProgramError> {
    graph_with_filters(kind, condition, filters, vec![])
}
fn graph_with_filters(
    kind: JoinType,
    condition: ProgramJoinCondition,
    filters: Vec<FilterProducerAtExpr>,
    consumers: Vec<FilterConsumerAtJoinKey>,
) -> Result<LocalProgramGraph, LocalProgramError> {
    let schema = Arc::new(Schema::new(vec![Field::new(
        "value",
        DataType::Int64,
        false,
    )]));
    let layout = StaticLayout::try_new(schema.clone(), Arc::from([SlotId::new(1)])).unwrap();
    let values = StaticValues::try_new(
        RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(vec![1]))]).unwrap(),
        layout.clone(),
    )
    .unwrap();
    let units = [crate::fixtures::constant_unit(
        &[
            crate::fixtures::integer(7),
            crate::fixtures::integer(9),
            crate::fixtures::boolean(true),
        ],
        &[
            (0, EvaluationDemand::Value),
            (1, EvaluationDemand::Value),
            (2, EvaluationDemand::Value),
            (2, EvaluationDemand::TruthOnly),
        ],
    )];
    let requirements = if filters.is_empty() && consumers.is_empty() {
        vec![]
    } else {
        vec![BindingRequirement::RuntimeFilter {
            binding_id: std::num::NonZeroU32::new(7).unwrap(),
        }]
    };
    LocalProgramGraph::try_new(
        vec![
            ProgramNode::new_local(
                ProgramNodeId::new(0),
                vec![],
                ProgramNodeKind::Values {
                    values: values.clone(),
                },
                layout.clone(),
            ),
            ProgramNode::new_local(
                ProgramNodeId::new(1),
                vec![],
                ProgramNodeKind::Values { values },
                layout.clone(),
            ),
            ProgramNode::new_local(
                ProgramNodeId::new(2),
                vec![],
                ProgramNodeKind::Join {
                    left: ProgramNodeId::new(0),
                    right: ProgramNodeId::new(1),
                    join_type: kind,
                    distribution_mode: JoinDistributionMode::SharedBuild,
                    left_layout: layout.clone(),
                    right_layout: layout.clone(),
                    join_scope_layout: layout.clone(),
                    output_sources: Arc::from([JoinOutputSource::Probe(0)]),
                    condition,
                    runtime_filters: filters,
                    runtime_filter_consumers: consumers,
                    runtime_filter_build_presence: None,
                },
                layout.clone(),
            ),
        ],
        ProgramNodeId::new(2),
        &units,
        CompileProfile::new(
            NonZeroUsize::new(1).unwrap(),
            None,
            KernelAbiVersion::CURRENT,
        ),
        BindingRequirements::try_new(requirements).unwrap(),
    )
}
#[test]
fn naa_kind_and_closed_condition_must_agree_and_values_cannot_be_empty() {
    for (kind, condition) in [
        (
            JoinType::NullAwareLeftAnti,
            ProgramJoinCondition::Ordinary {
                keys: vec![key(0, 0, false)],
                residual_predicate: None,
            },
        ),
        (JoinType::Inner, condition()),
        (
            JoinType::NullAwareLeftAnti,
            ProgramJoinCondition::NullAwareEqual {
                member_relation: novarocks_scalar_types::KeyRelation::Equal,
                value_equal_keys: vec![],
                scope_keys: vec![key(0, 0, false)],
                eligibility: None,
            },
        ),
    ] {
        assert_eq!(
            graph(kind, condition, vec![]).unwrap_err(),
            LocalProgramError::InvalidNodeShape
        );
    }
    assert!(
        graph(
            JoinType::NullAwareLeftAnti,
            ProgramJoinCondition::NullAwareEqual {
                member_relation: novarocks_scalar_types::KeyRelation::Equal,
                value_equal_keys: vec![key(0, 0, false)],
                scope_keys: vec![],
                eligibility: None
            },
            vec![]
        )
        .is_ok()
    );
}
#[test]
fn every_naa_role_participates_in_expression_reference_validation() {
    for role in 0..5 {
        let mut condition = condition();
        let ProgramJoinCondition::NullAwareEqual {
            member_relation: _,
            value_equal_keys,
            scope_keys,
            eligibility,
        } = &mut condition
        else {
            unreachable!()
        };
        match role {
            0 => value_equal_keys[0].probe = r(999),
            1 => value_equal_keys[0].build = r(999),
            2 => scope_keys[0].probe = r(999),
            3 => scope_keys[0].build = r(999),
            4 => *eligibility = Some(r(999)),
            _ => unreachable!(),
        }
        assert_eq!(
            graph(JoinType::NullAwareLeftAnti, condition, vec![]).unwrap_err(),
            LocalProgramError::InvalidExpression
        );
    }
}
#[test]
fn naa_runtime_filter_ordinals_name_value_keys_and_never_scope_keys() {
    let producer = FilterProducerAtExpr {
        expr_id: r(0),
        key_ordinal: 0,
        producer: StaticFilterProducer::try_new(
            7,
            8,
            StaticFilterContract::membership(
                &FunctionValueType::new(DataType::Int64, false),
                FilterNullSemantics::NeverMatches,
            )
            .unwrap(),
        )
        .unwrap(),
    };
    assert!(
        graph(
            JoinType::NullAwareLeftAnti,
            condition(),
            vec![producer.clone()]
        )
        .is_ok()
    );
    let mut out_of_value_domain = producer.clone();
    out_of_value_domain.key_ordinal = 1;
    assert_eq!(
        graph(
            JoinType::NullAwareLeftAnti,
            condition(),
            vec![out_of_value_domain]
        )
        .unwrap_err(),
        LocalProgramError::InvalidNodeShape
    );
    let mut scope_definition = producer;
    scope_definition.expr_id = r(1);
    assert_eq!(
        graph(
            JoinType::NullAwareLeftAnti,
            condition(),
            vec![scope_definition]
        )
        .unwrap_err(),
        LocalProgramError::InvalidNodeShape
    );
}

#[test]
fn eligibility_cannot_be_bound_as_a_membership_value() {
    let mut condition = condition();
    let ProgramJoinCondition::NullAwareEqual { eligibility, .. } = &mut condition else {
        unreachable!()
    };
    *eligibility = Some(r(2));
    assert!(graph(JoinType::NullAwareLeftAnti, condition, vec![]).is_err());
}

#[test]
fn a_probe_key_filter_needs_a_join_that_drops_unmatched_probe_rows() {
    let refused = [JoinType::LeftOuter, JoinType::FullOuter, JoinType::LeftAnti];
    let admitted = [
        JoinType::Inner,
        JoinType::LeftSemi,
        JoinType::RightOuter,
        JoinType::RightSemi,
        JoinType::RightAnti,
    ];
    for kind in refused.into_iter().chain(admitted) {
        let consumer = FilterConsumerAtJoinKey {
            expr_id: r(0),
            key_ordinal: 0,
            consumer: StaticFilterConsumer::try_new(
                7,
                8,
                FilterConsumerActivation::BlockingSnapshot,
                StaticFilterContract::membership(
                    &FunctionValueType::new(DataType::Int64, false),
                    FilterNullSemantics::NeverMatches,
                )
                .unwrap(),
            )
            .unwrap(),
        };
        let condition = ProgramJoinCondition::Ordinary {
            keys: vec![key(0, 1, false)],
            residual_predicate: None,
        };
        let graph = graph_with_filters(kind, condition, vec![], vec![consumer]);
        if admitted.contains(&kind) {
            graph.unwrap_or_else(|error| panic!("{kind:?}: {error:?}"));
        } else {
            assert_eq!(graph.unwrap_err(), LocalProgramError::InvalidNodeShape);
        }
    }
}
