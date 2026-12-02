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
#[cfg(test)]
use crate::tests::unit_fixture::DefinitionFixture;
use std::collections::BTreeMap;

fn coverage(
    witnesses: impl IntoIterator<Item = RuntimeFilterWitnessId>,
    all_of: bool,
) -> RuntimeFilterCoverage {
    let witnesses = witnesses.into_iter().collect::<Vec<_>>();
    let mut nodes = witnesses
        .iter()
        .copied()
        .map(RuntimeFilterCoverageNode::Witness)
        .collect::<Vec<_>>();
    let children = (0..u32::try_from(witnesses.len()).unwrap()).collect::<Vec<_>>();
    nodes.push(if all_of {
        RuntimeFilterCoverageNode::AllOf {
            children: children.into_boxed_slice(),
        }
    } else {
        RuntimeFilterCoverageNode::AnyOf {
            children: children.into_boxed_slice(),
        }
    });
    RuntimeFilterCoverage {
        root: u32::try_from(nodes.len() - 1).unwrap(),
        nodes: nodes.into_boxed_slice(),
    }
}

fn append_literal(
    builder: &mut FragmentBuilder,
    nullable: bool,
    fixture_constants: &mut crate::tests::constant_fixture::ConstantFixture,
) -> (NodeId, ValueId) {
    append_literal_with_distribution(
        builder,
        nullable,
        Distribution::Singleton,
        fixture_constants,
    )
}

fn append_literal_with_distribution(
    builder: &mut FragmentBuilder,
    nullable: bool,
    distribution: Distribution,
    fixture_constants: &mut crate::tests::constant_fixture::ConstantFixture,
) -> (NodeId, ValueId) {
    let row_multiplicity = if distribution == Distribution::Broadcast {
        RowMultiplicity::Replicated
    } else {
        RowMultiplicity::SingleCopy
    };
    let node = builder.reserve_node_id().unwrap();
    let value_type = ty(DataType::Int64, nullable);
    let expression = builder
        .define(
            node,
            value_type.clone(),
            if nullable {
                fixture_constants.null(&value_type)
            } else {
                fixture_constants.i64(11, &value_type)
            },
        )
        .unwrap();
    let expression = builder.root_definition(
        node,
        expression,
        novarocks_type_contract::EvaluationDemand::Value,
        crate::RootScope::AllPorts,
    );
    let value = builder
        .add_value(
            value_type,
            ValueOrigin::NodeOutput {
                node,
                output_ordinal: 0,
            },
        )
        .unwrap();
    builder
        .insert_node_unchecked(PhysicalNode {
            expressions: None,
            id: node,
            inputs: Box::default(),
            required_inputs: Box::default(),
            output_properties: PhysicalProperties {
                distribution,
                row_multiplicity,
                ordering: Box::default(),
            },
            output: OutputPort {
                node,
                columns: Box::from([value]),
            },
            kind: NodeKind::Values {
                rows: Box::from([Box::from([expression])]),
            },
        })
        .unwrap();
    crate::tests::unit_fixture::seal_pure_unit(builder, node);
    (node, value)
}

#[test]
fn join_key_origin_follows_a_deep_sealed_cast_chain_on_the_same_stack() {
    let mut builder = FragmentBuilder::new(FragmentId::new(99));
    let input = builder.reserve_node_id().unwrap();
    let value_type = ty(DataType::Int64, false);
    let source = builder
        .add_value(
            value_type.clone(),
            ValueOrigin::NodeOutput {
                node: input,
                output_ordinal: 0,
            },
        )
        .unwrap();
    builder
        .add_values(input, Box::default(), Box::from([source]))
        .unwrap();

    let project = builder.reserve_node_id().unwrap();
    let mut expression = builder
        .define(project, value_type.clone(), ExprKind::input(source))
        .unwrap();
    for _ in 0..8_192 {
        expression = builder
            .define(
                project,
                value_type.clone(),
                ExprKind::Cast {
                    cast_mode: novarocks_type_contract::TrinoCastMode::Implicit,
                    expr: expression,
                    target: DataType::Int64,
                },
            )
            .unwrap();
    }
    let root = builder.root_definition(
        project,
        expression,
        novarocks_type_contract::EvaluationDemand::Value,
        crate::RootScope::Port(0),
    );
    let output = builder
        .add_value(
            value_type,
            ValueOrigin::Expr {
                node: project,
                root,
            },
        )
        .unwrap();
    builder
        .add_project(
            project,
            input,
            Box::from([(root, output)]),
            Box::from([output]),
        )
        .unwrap();
    crate::tests::unit_fixture::seal_pure_unit(&mut builder, project);
    let fragment = builder
        .finish_definition(
            project,
            FragmentSink::Noop,
            dop(),
            crate::StagePlacementPolicy::Singleton,
        )
        .unwrap();
    std::thread::Builder::new()
        .stack_size(128 * 1024)
        .spawn(move || {
            assert_eq!(
                crate::join_key_source_value(&fragment, project, root),
                Some(source)
            )
        })
        .unwrap()
        .join()
        .unwrap();
}

fn finish_largeint_literal(
    value_type: ValueType,
    fixture_constants: &mut crate::tests::constant_fixture::ConstantFixture,
) -> Result<Fragment, String> {
    let mut builder = FragmentBuilder::new(FragmentId::new(99));
    let node = builder
        .reserve_node_id()
        .map_err(|error| error.to_string())?;
    let expression = builder
        .define(
            node,
            (value_type.clone()).clone(),
            fixture_constants
                .try_largeint(i128::MIN, &(value_type.clone()))
                .map_err(|error| error.to_string())?,
        )
        .map_err(|error| error.to_string())?;
    let expression = builder.root_definition(
        node,
        expression,
        novarocks_type_contract::EvaluationDemand::Value,
        crate::RootScope::AllPorts,
    );
    let value = builder
        .add_value(
            value_type,
            ValueOrigin::NodeOutput {
                node,
                output_ordinal: 0,
            },
        )
        .map_err(|error| error.to_string())?;
    builder
        .insert_node_unchecked(PhysicalNode {
            expressions: None,
            id: node,
            inputs: Box::default(),
            required_inputs: Box::default(),
            output_properties: singleton(),
            output: OutputPort {
                node,
                columns: Box::from([value]),
            },
            kind: NodeKind::Values {
                rows: Box::from([Box::from([expression])]),
            },
        })
        .map_err(|error| error.to_string())?;
    crate::tests::unit_fixture::seal_pure_unit(&mut builder, node);
    builder
        .finish_fixture_definition(
            node,
            FragmentSink::Noop,
            dop(),
            crate::StagePlacementPolicy::Singleton,
        )
        .map_err(|error| error.to_string())
}

/// A large-int literal must be carried as a large integer, and the carrier
/// may admit null even though the value never is: an exact value standing
/// where the statement admits null is sound, and is how a literal reaches a
/// position typed conservatively.
#[test]
fn largeint_literal_requires_a_largeint_carrier_that_may_admit_null() {
    let mut fixture_constants = crate::tests::constant_fixture::ConstantFixture::new();
    let largeint = DataType::FixedSizeBinary(novarocks_type_contract::LARGEINT_BYTE_WIDTH);
    for nullable in [false, true] {
        finish_largeint_literal(
            ValueType::try_with_logical_type(
                largeint.clone(),
                nullable,
                novarocks_type_contract::ValueLogicalType::LargeInt,
            )
            .unwrap(),
            &mut fixture_constants,
        )
        .unwrap();
    }
    // The same physical width does not author the LARGEINT logical domain.
    let opaque = finish_largeint_literal(ty(largeint, false), &mut fixture_constants).unwrap_err();
    assert!(opaque.contains("LARGEINT factory requires exact logical LARGEINT type"));

    let wrong_type =
        finish_largeint_literal(ty(DataType::Int64, false), &mut fixture_constants).unwrap_err();
    assert!(wrong_type.contains("LARGEINT factory requires exact logical LARGEINT type"));
}

fn null_safe_join_filter(
    null_semantics: RuntimeFilterNullSemantics,
    fixture_constants: &mut crate::tests::constant_fixture::ConstantFixture,
) -> (Fragment, RuntimeFilter, ValueId) {
    let fragment_id = FragmentId::new(100);
    let mut builder = FragmentBuilder::new(fragment_id);
    let (left_source, left_value) = append_literal(&mut builder, true, fixture_constants);
    let left = builder.reserve_node_id().unwrap();
    let left_identity = builder
        .define(left, ty(DataType::Int64, true), ExprKind::input(left_value))
        .unwrap();
    let left_identity = builder.root_definition(
        left,
        left_identity,
        novarocks_type_contract::EvaluationDemand::Value,
        crate::RootScope::Port(0),
    );
    let other_expression = builder
        .define(
            left,
            (ty(DataType::Int64, true)).clone(),
            fixture_constants.null(&(ty(DataType::Int64, true))),
        )
        .unwrap();
    let other_expression = builder.root_definition(
        left,
        other_expression,
        novarocks_type_contract::EvaluationDemand::Value,
        crate::RootScope::Port(0),
    );
    let other_left_value = builder
        .add_value(
            ty(DataType::Int64, true),
            ValueOrigin::Expr {
                node: left,
                root: other_expression,
            },
        )
        .unwrap();
    builder
        .insert_node_unchecked(PhysicalNode {
            expressions: None,
            id: left,
            inputs: Box::from([left_source]),
            required_inputs: Box::from([unconstrained()]),
            output_properties: PhysicalProperties {
                distribution: Distribution::Singleton,
                row_multiplicity: RowMultiplicity::SingleCopy,
                ordering: Box::default(),
            },
            output: OutputPort {
                node: left,
                columns: Box::from([left_value, other_left_value]),
            },
            kind: NodeKind::Project {
                expressions: Box::from([
                    (left_identity, left_value),
                    (other_expression, other_left_value),
                ]),
            },
        })
        .unwrap();
    let (right, right_value) = append_literal_with_distribution(
        &mut builder,
        true,
        Distribution::Broadcast,
        fixture_constants,
    );
    let join = builder.reserve_node_id().unwrap();
    let value_type = ty(DataType::Int64, true);
    let left_key = builder
        .define(join, value_type.clone(), ExprKind::input(left_value))
        .unwrap();
    let left_key = builder.root_definition(
        join,
        left_key,
        novarocks_type_contract::EvaluationDemand::Value,
        crate::RootScope::Port(0),
    );
    let right_key = builder
        .define(join, value_type.clone(), ExprKind::input(right_value))
        .unwrap();
    let right_key = builder.root_definition(
        join,
        right_key,
        novarocks_type_contract::EvaluationDemand::Value,
        crate::RootScope::Port(1),
    );
    builder
        .insert_node_unchecked(PhysicalNode {
            expressions: None,
            id: join,
            inputs: Box::from([left, right]),
            required_inputs: Box::from([
                unconstrained(),
                PhysicalProperties {
                    distribution: Distribution::Broadcast,
                    row_multiplicity: RowMultiplicity::Replicated,
                    ordering: Box::default(),
                },
            ]),
            output_properties: PhysicalProperties {
                distribution: Distribution::Singleton,
                row_multiplicity: RowMultiplicity::SingleCopy,
                ordering: Box::default(),
            },
            output: OutputPort {
                node: join,
                columns: Box::from([left_value, right_value]),
            },
            kind: NodeKind::HashJoin {
                kind: JoinKind::Inner,
                build_side: JoinSide::Right,
                condition: crate::HashJoinCondition::Ordinary {
                    keys: Box::from([JoinKey {
                        left: left_key,
                        right: right_key,
                        null_safe: true,
                        match_relation: novarocks_type_contract::JoinKeyMatch::Grouping,
                    }]),
                    residual: None,
                },
                distribution: JoinDistribution::BroadcastBuild,
                null_extended: Box::default(),
            },
        })
        .unwrap();
    let filter_id = RuntimeFilterId::new(100);
    builder.attach_runtime_filter(filter_id).unwrap();
    let fragment = builder
        .finish_fixture_definition(
            join,
            FragmentSink::Noop,
            dop(),
            crate::StagePlacementPolicy::Singleton,
        )
        .unwrap();
    let witness = RuntimeFilterWitnessId::new(1);
    let equality = RuntimeFilterEqualityWitnessId::new(1);
    let filter = RuntimeFilter {
        id: filter_id,
        kind: RuntimeFilterKind::InList,
        domain: RuntimeFilterDomain::Membership {
            ty: value_type,
            null_semantics,
        },
        lifecycle: RuntimeFilterLifecycle::CompleteOnce,
        availability_coverage: coverage([witness], true),
        terminal_coverage: coverage([witness], true),
        equality_witnesses: Box::from([RuntimeFilterEqualityWitness {
            id: equality,
            fragment: fragment_id,
            join,
            key_ordinal: 0,
            domain_side: JoinSide::Right,
        }]),
        reduction: RuntimeFilterReduction::SetUnion,
        producers: Box::from([RuntimeFilterProducer {
            witness,
            endpoint: RuntimeFilterEndpoint {
                fragment: fragment_id,
                node: join,
                values: Box::from([right_value]),
            },
            apply_point: RuntimeFilterApplyPoint::NodeInput { input_ordinal: 1 },
            contribution_kinds: Box::from([
                RuntimeFilterContributionKind::FinalDomainShard,
                RuntimeFilterContributionKind::ProducerClosed,
            ]),
            completion: RuntimeFilterCompletion::FencedCommittedDomain,
            progress: RuntimeFilterProducerProgress {
                build_edges: Box::default(),
                non_build_edges: Box::default(),
            },
            target: RuntimeFilterProducerTarget::JoinBuildKey { equality },
        }]),
        consumers: Box::from([RuntimeFilterConsumer {
            endpoint: RuntimeFilterEndpoint {
                fragment: fragment_id,
                node: join,
                values: Box::from([left_value]),
            },
            apply_point: RuntimeFilterApplyPoint::NodeInput { input_ordinal: 0 },
            capabilities: Box::from([
                RuntimeFilterArtifactCapability::Membership,
                RuntimeFilterArtifactCapability::EmptyDomain,
            ]),
            activation: RuntimeFilterConsumerActivation::BlockingSnapshot,
            target: RuntimeFilterConsumerTarget::JoinProbeKey { equality },
        }]),
        policy: RuntimeFilterPolicy {
            max_contribution_bytes: 1024,
            max_artifact_bytes: 1024,
            deadline_ms: 100,
            max_retries: 1,
        },
    };
    (fragment, filter, other_left_value)
}

pub(super) fn scan_lineage_filter(
    through_filter: bool,
    through_project: bool,
    through_inner_join: bool,
    second_provider_field: bool,
    fixture_constants: &mut crate::tests::constant_fixture::ConstantFixture,
) -> (Fragment, RuntimeFilter, Option<ValueId>) {
    scan_lineage_filter_with_steps(
        usize::from(through_filter),
        through_project,
        through_inner_join,
        second_provider_field,
        fixture_constants,
    )
}

fn scan_lineage_filter_with_steps(
    filter_steps: usize,
    through_project: bool,
    through_inner_join: bool,
    second_provider_field: bool,
    fixture_constants: &mut crate::tests::constant_fixture::ConstantFixture,
) -> (Fragment, RuntimeFilter, Option<ValueId>) {
    let fragment_id = FragmentId::new(101);
    let binding = connector_binding();
    let first_column = ProviderColumnReference {
        column_payload: encoded(&binding, ConnectorCodecCategory::ReadColumn, 41),
    };
    let second_column = ProviderColumnReference {
        column_payload: encoded(&binding, ConnectorCodecCategory::ReadColumn, 42),
    };
    let mut relation = metadata_relation(&binding, first_column.clone());
    if second_provider_field {
        let schema = Box::from([
            RelationField {
                column: first_column.clone(),
                ty: ty(DataType::Int64, false),
            },
            RelationField {
                column: second_column.clone(),
                ty: ty(DataType::Int64, false),
            },
        ]);
        match &mut relation {
            Relation::Data(relation) => relation.schema = schema,
            Relation::Metadata(relation) => relation.schema = schema,
        }
    }

    let mut builder = FragmentBuilder::new(fragment_id);
    let scan = builder.reserve_node_id().unwrap();
    let provider_outputs = relation
        .schema()
        .iter()
        .map(|field| {
            let value = builder
                .add_value(
                    field.ty.clone(),
                    ValueOrigin::ProviderField {
                        scan_node: scan,
                        field: field.column.clone(),
                    },
                )
                .unwrap();
            (field.column.clone(), value)
        })
        .collect::<Vec<_>>();
    let scan_values = provider_outputs
        .iter()
        .map(|(_, value)| *value)
        .collect::<Vec<_>>();
    builder
        .insert_node_unchecked(PhysicalNode {
            expressions: None,
            id: scan,
            inputs: Box::default(),
            required_inputs: Box::default(),
            output_properties: unconstrained(),
            output: OutputPort {
                node: scan,
                columns: scan_values.clone().into_boxed_slice(),
            },
            kind: NodeKind::Scan {
                occurrence: ProviderReadOccurrenceId::new(0),
                relation: Box::new(relation),
                provider_outputs: provider_outputs.into_boxed_slice(),
                residuals: Box::default(),
            },
        })
        .unwrap();

    let mut lineage_input = scan;
    let mut lineage = Vec::with_capacity(filter_steps);
    for _ in 0..filter_steps {
        let filter = builder.reserve_node_id().unwrap();
        let predicate = builder
            .define(
                filter,
                (ty(DataType::Boolean, false)).clone(),
                fixture_constants.boolean(true, &(ty(DataType::Boolean, false))),
            )
            .unwrap();
        let predicate = builder.root_definition(
            filter,
            predicate,
            novarocks_type_contract::EvaluationDemand::TruthOnly,
            crate::RootScope::Port(0),
        );
        builder
            .insert_node_unchecked(PhysicalNode {
                expressions: None,
                id: filter,
                inputs: Box::from([lineage_input]),
                required_inputs: Box::from([unconstrained()]),
                output_properties: unconstrained(),
                output: OutputPort {
                    node: filter,
                    columns: scan_values.clone().into_boxed_slice(),
                },
                kind: NodeKind::Filter {
                    predicates: Box::from([predicate]),
                },
            })
            .unwrap();
        lineage.push(RuntimeFilterLineageStep::FilterPassThrough {
            fragment: fragment_id,
            node: filter,
            input_ordinal: 0,
        });
        lineage_input = filter;
    }
    lineage.reverse();
    let lineage_value = scan_values[0];

    let (mut probe_node, probe_value, mut lineage) = if through_project {
        let project = builder.reserve_node_id().unwrap();
        let identity = builder
            .define(
                project,
                ty(DataType::Int64, false),
                ExprKind::input(lineage_value),
            )
            .unwrap();
        let identity = builder.root_definition(
            project,
            identity,
            novarocks_type_contract::EvaluationDemand::Value,
            crate::RootScope::Port(0),
        );
        let identity_repeat = builder.root_definition(
            project,
            builder.construction_unit(project).unwrap().roots()[identity.get() as usize].definition,
            novarocks_type_contract::EvaluationDemand::Value,
            crate::RootScope::Port(0),
        );
        let projected = builder
            .add_value(
                ty(DataType::Int64, false),
                ValueOrigin::Expr {
                    node: project,
                    root: identity,
                },
            )
            .unwrap();
        let other_expression = builder
            .define(
                project,
                (ty(DataType::Int64, false)).clone(),
                fixture_constants.i64(7, &(ty(DataType::Int64, false))),
            )
            .unwrap();
        let other_expression = builder.root_definition(
            project,
            other_expression,
            novarocks_type_contract::EvaluationDemand::Value,
            crate::RootScope::Port(0),
        );
        let other = builder
            .add_value(
                ty(DataType::Int64, false),
                ValueOrigin::Expr {
                    node: project,
                    root: other_expression,
                },
            )
            .unwrap();
        builder
            .insert_node_unchecked(PhysicalNode {
                expressions: None,
                id: project,
                inputs: Box::from([lineage_input]),
                required_inputs: Box::from([unconstrained()]),
                output_properties: unconstrained(),
                output: OutputPort {
                    node: project,
                    columns: Box::from([projected, projected, other]),
                },
                kind: NodeKind::Project {
                    expressions: Box::from([
                        (identity, projected),
                        (identity_repeat, projected),
                        (other_expression, other),
                    ]),
                },
            })
            .unwrap();
        lineage.insert(
            0,
            RuntimeFilterLineageStep::ProjectIdentity {
                fragment: fragment_id,
                node: project,
                output_ordinal: 0,
            },
        );
        (project, projected, lineage)
    } else {
        (lineage_input, lineage_value, lineage)
    };

    if through_inner_join {
        let (equivalent, equivalent_value) = append_literal_with_distribution(
            &mut builder,
            false,
            Distribution::Broadcast,
            fixture_constants,
        );
        let inner_join = builder.reserve_node_id().unwrap();
        let left_key = builder
            .define(
                inner_join,
                ty(DataType::Int64, false),
                ExprKind::input(probe_value),
            )
            .unwrap();
        let left_key = builder.root_definition(
            inner_join,
            left_key,
            novarocks_type_contract::EvaluationDemand::Value,
            crate::RootScope::Port(0),
        );
        let right_key = builder
            .define(
                inner_join,
                ty(DataType::Int64, false),
                ExprKind::input(equivalent_value),
            )
            .unwrap();
        let right_key = builder.root_definition(
            inner_join,
            right_key,
            novarocks_type_contract::EvaluationDemand::Value,
            crate::RootScope::Port(1),
        );
        builder
            .insert_node_unchecked(PhysicalNode {
                expressions: None,
                id: inner_join,
                inputs: Box::from([probe_node, equivalent]),
                required_inputs: Box::from([
                    unconstrained(),
                    PhysicalProperties {
                        distribution: Distribution::Broadcast,
                        row_multiplicity: RowMultiplicity::Replicated,
                        ordering: Box::default(),
                    },
                ]),
                output_properties: unconstrained(),
                output: OutputPort {
                    node: inner_join,
                    columns: Box::from([probe_value, equivalent_value]),
                },
                kind: NodeKind::HashJoin {
                    kind: JoinKind::Inner,
                    condition: crate::HashJoinCondition::Ordinary {
                        keys: Box::from([JoinKey {
                            left: left_key,
                            right: right_key,
                            null_safe: false,
                            match_relation: novarocks_type_contract::JoinKeyMatch::Grouping,
                        }]),
                        residual: None,
                    },
                    build_side: JoinSide::Right,
                    distribution: JoinDistribution::BroadcastBuild,
                    null_extended: Box::default(),
                },
            })
            .unwrap();
        lineage.insert(
            0,
            RuntimeFilterLineageStep::JoinEquality {
                fragment: fragment_id,
                node: inner_join,
                key_ordinal: 0,
                source_side: JoinSide::Left,
                target_side: JoinSide::Left,
            },
        );
        probe_node = inner_join;
    }

    let (build, build_value) = append_literal_with_distribution(
        &mut builder,
        false,
        Distribution::Broadcast,
        fixture_constants,
    );
    let join = builder.reserve_node_id().unwrap();
    let probe_key = builder
        .define(
            join,
            ty(DataType::Int64, false),
            ExprKind::input(probe_value),
        )
        .unwrap();
    let probe_key = builder.root_definition(
        join,
        probe_key,
        novarocks_type_contract::EvaluationDemand::Value,
        crate::RootScope::Port(0),
    );
    let build_key = builder
        .define(
            join,
            ty(DataType::Int64, false),
            ExprKind::input(build_value),
        )
        .unwrap();
    let build_key = builder.root_definition(
        join,
        build_key,
        novarocks_type_contract::EvaluationDemand::Value,
        crate::RootScope::Port(1),
    );
    builder
        .insert_node_unchecked(PhysicalNode {
            expressions: None,
            id: join,
            inputs: Box::from([probe_node, build]),
            required_inputs: Box::from([
                unconstrained(),
                PhysicalProperties {
                    distribution: Distribution::Broadcast,
                    row_multiplicity: RowMultiplicity::Replicated,
                    ordering: Box::default(),
                },
            ]),
            output_properties: unconstrained(),
            output: OutputPort {
                node: join,
                columns: Box::from([probe_value, build_value]),
            },
            kind: NodeKind::HashJoin {
                kind: JoinKind::Inner,
                build_side: JoinSide::Right,
                condition: crate::HashJoinCondition::Ordinary {
                    keys: Box::from([JoinKey {
                        left: probe_key,
                        right: build_key,
                        null_safe: false,
                        match_relation: novarocks_type_contract::JoinKeyMatch::Grouping,
                    }]),
                    residual: None,
                },
                distribution: JoinDistribution::BroadcastBuild,
                null_extended: Box::default(),
            },
        })
        .unwrap();
    let filter_id = RuntimeFilterId::new(101);
    builder.attach_runtime_filter(filter_id).unwrap();
    let fragment = builder
        .finish_fixture_definition(
            join,
            FragmentSink::Noop,
            dop(),
            crate::StagePlacementPolicy::Singleton,
        )
        .unwrap();
    let witness = RuntimeFilterWitnessId::new(101);
    let equality = RuntimeFilterEqualityWitnessId::new(101);
    let filter = RuntimeFilter {
        id: filter_id,
        kind: RuntimeFilterKind::InList,
        domain: RuntimeFilterDomain::Membership {
            ty: ty(DataType::Int64, false),
            null_semantics: RuntimeFilterNullSemantics::NeverMatches,
        },
        lifecycle: RuntimeFilterLifecycle::CompleteOnce,
        reduction: RuntimeFilterReduction::SetUnion,
        availability_coverage: coverage([witness], false),
        terminal_coverage: coverage([witness], false),
        equality_witnesses: Box::from([RuntimeFilterEqualityWitness {
            id: equality,
            fragment: fragment_id,
            join,
            key_ordinal: 0,
            domain_side: JoinSide::Right,
        }]),
        producers: Box::from([RuntimeFilterProducer {
            witness,
            endpoint: RuntimeFilterEndpoint {
                fragment: fragment_id,
                node: join,
                values: Box::from([build_value]),
            },
            apply_point: RuntimeFilterApplyPoint::NodeInput { input_ordinal: 1 },
            contribution_kinds: Box::from([
                RuntimeFilterContributionKind::ValueDomainDelta,
                RuntimeFilterContributionKind::ProducerClosed,
            ]),
            completion: RuntimeFilterCompletion::ProducerClosed,
            progress: RuntimeFilterProducerProgress {
                build_edges: Box::default(),
                non_build_edges: Box::default(),
            },
            target: RuntimeFilterProducerTarget::JoinBuildKey { equality },
        }]),
        consumers: Box::from([RuntimeFilterConsumer {
            endpoint: RuntimeFilterEndpoint {
                fragment: fragment_id,
                node: scan,
                values: Box::from([scan_values[0]]),
            },
            apply_point: RuntimeFilterApplyPoint::ScanSource,
            capabilities: Box::from([
                RuntimeFilterArtifactCapability::Membership,
                RuntimeFilterArtifactCapability::EmptyDomain,
            ]),
            activation: RuntimeFilterConsumerActivation::StartUnfilteredThenApplyComplete {
                late_apply: LateApplyGranularity::Batch,
            },
            target: RuntimeFilterConsumerTarget::ScanField {
                equality,
                lineage: lineage.into_boxed_slice(),
            },
        }]),
        policy: RuntimeFilterPolicy {
            max_contribution_bytes: 1024,
            max_artifact_bytes: 1024,
            deadline_ms: 100,
            max_retries: 1,
        },
    };
    (fragment, filter, scan_values.get(1).copied())
}

fn local_required_scope_fixture() -> (Fragment, RuntimeFilter, NodeId) {
    let mut constants = crate::tests::constant_fixture::ConstantFixture::new();
    let (fragment, mut filter, _) = scan_lineage_filter(true, true, false, false, &mut constants);
    let mut parts = fragment.into_parts();
    let producer = &mut filter.producers[0];
    let join = parts.nodes.get_mut(&producer.endpoint.node).unwrap();
    let NodeKind::HashJoin {
        kind,
        condition,
        distribution,
        ..
    } = &mut join.kind
    else {
        unreachable!();
    };
    *kind = JoinKind::LeftSemi;
    *distribution = JoinDistribution::Singleton;
    for key in condition.keys_mut() {
        key.null_safe = true;
    }
    let probe = join.inputs[0];
    let scan = parts
        .nodes
        .get_mut(&filter.consumers[0].endpoint.node)
        .unwrap();
    let NodeKind::Scan { relation, .. } = &mut scan.kind else {
        unreachable!()
    };
    let Relation::Metadata(metadata) = relation.as_ref() else {
        unreachable!()
    };
    let mut read = metadata.read.clone();
    read.relation = ConnectorReadRelationPayload::new(
        ConnectorReadRelationKind::Table,
        encoded(&read.binding, ConnectorCodecCategory::ReadTable, 1),
        encoded(&read.binding, ConnectorCodecCategory::ReadView, 2),
    );
    **relation = Relation::Data(crate::DataRelation {
        read,
        selection_digest: metadata.selection_digest,
        schema: metadata.schema.clone(),
        predicate_guarantees: metadata.predicate_guarantees.clone(),
        provided_properties: metadata.provided_properties.clone(),
    });
    producer.target = RuntimeFilterProducerTarget::JoinBuildPresence;
    producer.endpoint.values = Box::default();
    let witness = producer.witness;
    filter.domain = RuntimeFilterDomain::Membership {
        ty: ty(DataType::Boolean, false),
        null_semantics: RuntimeFilterNullSemantics::NullSafeEqual,
    };
    filter.equality_witnesses = Box::default();
    let all_of = RuntimeFilterCoverage {
        nodes: Box::new([
            RuntimeFilterCoverageNode::Witness(witness),
            RuntimeFilterCoverageNode::AllOf {
                children: Box::new([0]),
            },
        ]),
        root: 1,
    };
    filter.availability_coverage = all_of.clone();
    filter.terminal_coverage = all_of;
    filter.consumers[0].endpoint.values = Box::default();
    filter.consumers[0].target =
        RuntimeFilterConsumerTarget::RequiredScopeScan { producer: witness };
    filter.consumers[0].activation = RuntimeFilterConsumerActivation::BlockingSnapshot;
    (parts.into(), filter, probe)
}

#[test]
fn required_scope_reaches_only_its_exact_singleton_semijoin_probe() {
    use crate::validation::{ValidationContext, validate_fragment_runtime_filter_cuts};

    let (fragment, filter, probe) = local_required_scope_fixture();
    let diagnostics = |fragment: &Fragment, filter: &RuntimeFilter| {
        let mut errors = ValidationContext::new();
        validate_fragment_runtime_filter_cuts(
            fragment,
            &local_runtime_filter_cuts(fragment, filter),
            "scope",
            &mut errors,
        );
        errors.into_vec()
    };
    assert!(diagnostics(&fragment, &filter).is_empty());
    let consumer = &filter.consumers[0];
    assert!(consumer.is_required_scope_scan());
    assert!(!consumer.constrains_provider_scan_value());

    let mut ordinary_column = consumer.clone();
    ordinary_column.target = RuntimeFilterConsumerTarget::ScanField {
        equality: RuntimeFilterEqualityWitnessId::new(101),
        lineage: Box::default(),
    };
    // An ordinary malformed zero-width consumer must reach the original
    // width check; the predicate is about its authored target, not its width.
    assert!(ordinary_column.endpoint.values.is_empty());
    assert!(!ordinary_column.is_required_scope_scan());
    assert!(ordinary_column.constrains_provider_scan_value());

    let mut field_filter = filter.clone();
    field_filter.consumers[0].endpoint.values = Box::new([fragment.nodes()
        [&filter.consumers[0].endpoint.node]
        .output
        .columns[0]]);
    assert!(!diagnostics(&fragment, &field_filter).is_empty());
    let mut optional = filter.clone();
    optional.consumers[0].activation =
        RuntimeFilterConsumerActivation::StartUnfilteredThenApplyComplete {
            late_apply: LateApplyGranularity::Batch,
        };
    assert!(!diagnostics(&fragment, &optional).is_empty());

    let mut shared = fragment.into_parts();
    let join = shared
        .nodes
        .get_mut(&filter.producers[0].endpoint.node)
        .unwrap();
    join.inputs[1] = probe;
    let shared: Fragment = shared.into();
    assert!(!diagnostics(&shared, &filter).is_empty());
    let mut graph = crate::wait_graph::WaitGraph::build(
        &std::collections::BTreeMap::from([(shared.id(), shared)]),
        &std::collections::BTreeMap::new(),
        std::slice::from_ref(&filter),
    )
    .unwrap();
    assert!(matches!(
        graph.resolve(),
        Err(crate::wait_graph::WaitGraphError::UnresolvableFilterConsumer(_))
    ));
}

#[test]
fn required_scope_cut_uses_the_original_control_after_parent_indexing() {
    use crate::validation::{ValidationContext, validate_fragment_cuts_into_in};
    use novarocks_type_contract::owned_resources::layout::LayoutResourceError;
    use novarocks_type_contract::{
        CompileCheckpoints, CompileControlError, CompilePhase, PureCompileControl,
    };
    use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};

    struct Control {
        positive_checks: AtomicUsize,
        reject_check: Option<usize>,
        cause: CompileControlError,
    }
    impl PureCompileControl for Control {
        fn checkpoint(&self, phase: CompilePhase, units: u32) -> Result<(), CompileControlError> {
            assert_eq!(phase, CompilePhase::Validate);
            if units != 0 {
                let index = self.positive_checks.fetch_add(1, Relaxed);
                if self.reject_check == Some(index) {
                    return Err(self.cause.clone());
                }
            }
            Ok(())
        }
    }

    let (fragment, filter, _) = local_required_scope_fixture();
    let cuts = local_runtime_filter_cuts(&fragment, &filter);
    let validate = |control: &Control| {
        let mut errors = ValidationContext::with_limits(PlanLimits {
            plan_semantic_trace_work: 0,
        });
        let mut work = CompileCheckpoints::try_new(control, CompilePhase::Validate)?;
        validate_fragment_cuts_into_in(&fragment, &cuts, &mut errors, &mut work)?;
        work.finish()?;
        assert!(errors.is_empty(), "{:?}", errors.into_vec());
        Ok(())
    };
    let read = Control {
        positive_checks: AtomicUsize::new(0),
        reject_check: None,
        cause: CompileControlError::Cancelled,
    };
    validate(&read).unwrap();
    let checks = read.positive_checks.load(Relaxed);
    assert!(checks >= 2);
    for cause in [
        CompileControlError::Cancelled,
        CompileControlError::DeadlineExceeded,
        CompileControlError::from_domain(LayoutResourceError::Arithmetic),
    ] {
        let reject = Control {
            positive_checks: AtomicUsize::new(0),
            reject_check: Some(checks - 2),
            cause: cause.clone(),
        };
        assert_eq!(validate(&reject), Err(cause));
        assert_eq!(reject.positive_checks.load(Relaxed), checks - 1);
        read.positive_checks.store(0, Relaxed);
        validate(&read).unwrap();
        assert_eq!(read.positive_checks.load(Relaxed), checks);
    }
}

fn split_scope_probe_fixture(kind: JoinKind, adjacent_count: usize) -> PhysicalPlan {
    let (fragment, mut filter, probe) = local_required_scope_fixture();
    let mut producer_fragment = fragment.clone().into_parts();
    let producer = filter.producers[0].endpoint.node;
    let first_scan = filter.consumers[0].endpoint.node;
    let next_id = producer_fragment
        .nodes
        .keys()
        .map(|node| node.get())
        .max()
        .unwrap()
        + 1;
    let second_scan = NodeId::new(next_id);
    let cross = NodeId::new(next_id + 1);
    let mut repeated = producer_fragment.nodes[&first_scan].clone();
    repeated.id = second_scan;
    repeated.output.node = second_scan;
    let NodeKind::Scan { occurrence, .. } = &mut repeated.kind else {
        unreachable!();
    };
    *occurrence = ProviderReadOccurrenceId::new(91);
    producer_fragment.nodes.insert(second_scan, repeated);
    let join_kind = match kind {
        JoinKind::Inner => {
            let NodeKind::HashJoin { condition, .. } = &fragment.nodes()[&producer].kind else {
                unreachable!();
            };
            NodeKind::HashJoin {
                kind,
                condition: condition.clone(),
                build_side: JoinSide::Right,
                distribution: JoinDistribution::Singleton,
                null_extended: Box::default(),
            }
        }
        _ => NodeKind::NestLoopJoin {
            kind,
            distribution: crate::NestLoopJoinDistribution::Singleton,
            predicate: None,
            null_extended: Box::default(),
        },
    };
    producer_fragment.nodes.insert(
        cross,
        PhysicalNode {
            expressions: None,
            id: cross,
            inputs: Box::new([probe, second_scan]),
            required_inputs: Box::new([unconstrained(), unconstrained()]),
            output_properties: unconstrained(),
            output: OutputPort {
                node: cross,
                columns: fragment.nodes()[&probe].output.columns.clone(),
            },
            kind: join_kind,
        },
    );
    producer_fragment.nodes.get_mut(&producer).unwrap().inputs[0] = cross;
    let mut consumers = filter.consumers.to_vec();
    let mut consumer = consumers[0].clone();
    consumer.endpoint.node = second_scan;
    consumers.push(consumer);
    let mut fragments = BTreeMap::new();
    let mut edges = BTreeMap::new();
    for (index, consumer) in consumers.iter_mut().take(adjacent_count).enumerate() {
        let node = consumer.endpoint.node;
        let source_id = FragmentId::new(201 + index as u32);
        let edge = EdgeId::new(201 + index as u32);
        let original = producer_fragment.nodes.get_mut(&node).unwrap();
        let scan = original.clone();
        // The test isolates runtime-filter placement. No scan field participates
        // in the required Boolean channel or the stream endpoint proof.
        original.kind = NodeKind::ExchangeSource {
            edge,
            imports: Box::default(),
        };
        original.output.columns = Box::default();
        let mut source = fragment.clone().into_parts();
        source.id = source_id;
        source.root = node;
        source.nodes = BTreeMap::from([(node, scan)]);
        source.sink = FragmentSink::Stream { edge };
        consumer.endpoint.fragment = source_id;
        fragments.insert(source_id, source.into());
        edges.insert(
            edge,
            Edge {
                id: edge,
                role: crate::OutputRole::Relational,
                delivery: crate::DeliveryRequirement::MustDrain,
                kind: EdgeKind::Stream,
                source: EdgeSource {
                    fragment: source_id,
                    port: crate::FragmentOutputPort::Root,
                    projection: Box::default(),
                },
                destination: EdgeDestination {
                    fragment: fragment.id(),
                    node,
                    receive_mapping: Box::default(),
                },
                partitioning: EdgePartitioning {
                    source: Distribution::Unconstrained,
                    source_multiplicity: RowMultiplicity::SingleCopy,
                    destination: Distribution::Singleton,
                    destination_multiplicity: RowMultiplicity::SingleCopy,
                    routing_only: Box::default(),
                },
            },
        );
    }
    fragments.insert(fragment.id(), producer_fragment.into());
    filter.producers[0].progress.non_build_edges = edges.keys().copied().collect();
    filter.consumers = consumers.into_boxed_slice();
    scope_plan(fragments, edges, filter)
}

fn scope_plan(
    fragments: BTreeMap<FragmentId, Fragment>,
    edges: BTreeMap<EdgeId, Edge>,
    filter: RuntimeFilter,
) -> PhysicalPlan {
    crate::plan::PhysicalPlanParts {
        constants: ConstantPools::empty(),
        parameters: novarocks_type_contract::SemanticParameters::try_new([]).unwrap(),
        version: version(),
        fragments,
        edges,
        runtime_filters: BTreeMap::from([(filter.id, filter)]),
        result_port: None,
        required: RequiredContracts {
            plan_contract_revision: crate::PLAN_CONTRACT_REVISION,
        },
        annotations: Box::default(),
        write_layouts: BTreeMap::new(),
    }
    .into()
}

fn scope_filter_is_valid(plan: &PhysicalPlan) -> bool {
    let mut errors = crate::validation::ValidationContext::new();
    crate::validation::validate_runtime_filters(plan, &mut errors);
    errors.into_vec().is_empty()
}

#[test]
fn required_scope_covers_exact_local_and_adjacent_join_probe_leaves() {
    for kind in [JoinKind::Inner, JoinKind::Cross] {
        for adjacent_count in 0..=2 {
            let plan = split_scope_probe_fixture(kind, adjacent_count);
            let filter = plan.runtime_filters().values().next().unwrap();
            assert_eq!(filter.producers.len(), 1);
            assert_eq!(filter.consumers.len(), 2);
            let scans = filter
                .consumers
                .iter()
                .map(|consumer| {
                    let fragment = &plan.fragments()[&consumer.endpoint.fragment];
                    let NodeKind::Scan {
                        occurrence,
                        relation,
                        ..
                    } = &fragment.nodes()[&consumer.endpoint.node].kind
                    else {
                        unreachable!();
                    };
                    (*occurrence, relation.read())
                })
                .collect::<Vec<_>>();
            assert_ne!(scans[0].0, scans[1].0);
            assert_eq!(scans[0].1, scans[1].1);
            assert!(scope_filter_is_valid(&plan));

            for fragment in plan.fragments().values() {
                let cuts = crate::validation::fragment_cuts(&plan, fragment.id()).unwrap();
                let mut errors = crate::validation::ValidationContext::new();
                crate::validation::validate_fragment_runtime_filter_cuts(
                    fragment,
                    &cuts,
                    "scope",
                    &mut errors,
                );
                let diagnostics = errors.into_vec();
                assert!(diagnostics.is_empty(), "{diagnostics:?}");
            }

            for bad_leaves in [
                vec![filter.consumers[0].clone()],
                vec![filter.consumers[0].clone(), filter.consumers[0].clone()],
            ] {
                let mut wrong = filter.clone();
                wrong.consumers = bad_leaves.into_boxed_slice();
                let invalid = scope_plan(plan.fragments().clone(), plan.edges().clone(), wrong);
                assert!(!scope_filter_is_valid(&invalid));
            }
            let mut graph = crate::wait_graph::WaitGraph::build(
                plan.fragments(),
                plan.edges(),
                std::slice::from_ref(filter),
            )
            .unwrap();
            assert!(graph.resolve().unwrap().is_acyclic());
        }
    }
}

#[test]
fn required_scope_rejects_extra_uses_wrong_adjacent_cuts_and_self_waits() {
    assert!(!scope_filter_is_valid(&split_scope_probe_fixture(
        JoinKind::LeftOuter,
        0
    )));
    let plan = split_scope_probe_fixture(JoinKind::Cross, 2);
    let filter = plan.runtime_filters().values().next().unwrap();
    let producer = &filter.producers[0].endpoint;
    let mut edges = plan.edges().clone();
    edges.values_mut().next().unwrap().source.port =
        crate::FragmentOutputPort::Summary(crate::SummaryKind::WriteCounts);
    assert!(!scope_filter_is_valid(&scope_plan(
        plan.fragments().clone(),
        edges,
        filter.clone()
    )));

    let mut fragments = plan.fragments().clone();
    let source = filter.consumers[1].endpoint.fragment;
    let mut part = fragments[&source].clone().into_parts();
    part.sink = FragmentSink::Noop;
    fragments.insert(source, part.into());
    assert!(!scope_filter_is_valid(&scope_plan(
        fragments,
        plan.edges().clone(),
        filter.clone()
    )));

    let mut fragments = plan.fragments().clone();
    let mut fragment = fragments[&producer.fragment].clone().into_parts();
    let second_input = plan.edges().values().last().unwrap().destination.node;
    fragment.nodes.get_mut(&producer.node).unwrap().inputs[1] = second_input;
    fragments.insert(producer.fragment, fragment.into());
    let invalid = scope_plan(fragments, plan.edges().clone(), filter.clone());
    assert!(!scope_filter_is_valid(&invalid));
    let mut graph = crate::wait_graph::WaitGraph::build(
        invalid.fragments(),
        invalid.edges(),
        std::slice::from_ref(filter),
    )
    .unwrap();
    assert!(matches!(
        graph.resolve(),
        Err(crate::wait_graph::WaitGraphError::UnresolvableFilterConsumer(_))
    ));
}

fn assert_runtime_filter_plan_accepted(
    fragment: Fragment,
    filter: RuntimeFilter,
    fixture_constants: &mut crate::tests::constant_fixture::ConstantFixture,
) {
    let cuts = local_runtime_filter_cuts(&fragment, &filter);
    validate_fragment(&fragment, &cuts).unwrap();
    let mut builder = PlanBuilder::new(version());
    builder.add_fragment(fragment).unwrap();
    builder.add_runtime_filter(filter).unwrap();
    crate::tests::constant_fixture::publish_plan(builder, fixture_constants).unwrap();
}

fn local_runtime_filter_cuts(fragment: &Fragment, filter: &RuntimeFilter) -> FragmentCuts {
    FragmentCuts {
        inbound: Box::default(),
        outbound: Box::default(),
        runtime_filters: Box::from([filter.clone()]),
        runtime_filter_bindings: single_fragment_runtime_filter_bindings(
            fragment.id(),
            std::slice::from_ref(filter),
        ),
    }
}

fn aggregate_topn_filter() -> (Fragment, RuntimeFilter) {
    let fragment_id = FragmentId::new(105);
    let binding = connector_binding();
    let column = ProviderColumnReference {
        column_payload: encoded(&binding, ConnectorCodecCategory::ReadColumn, 51),
    };
    let mut relation = metadata_relation(&binding, column.clone());
    match &mut relation {
        Relation::Data(relation) => relation.provided_properties = singleton(),
        Relation::Metadata(relation) => relation.provided_properties = singleton(),
    }
    let mut builder = FragmentBuilder::new(fragment_id);
    let scan = builder.reserve_node_id().unwrap();
    let scan_value = builder
        .add_value(
            ty(DataType::Int64, false),
            ValueOrigin::ProviderField {
                scan_node: scan,
                field: column.clone(),
            },
        )
        .unwrap();
    builder
        .insert_node_unchecked(PhysicalNode {
            expressions: None,
            id: scan,
            inputs: Box::default(),
            required_inputs: Box::default(),
            output_properties: singleton(),
            output: OutputPort {
                node: scan,
                columns: Box::from([scan_value]),
            },
            kind: NodeKind::Scan {
                occurrence: ProviderReadOccurrenceId::new(0),
                relation: Box::new(relation),
                provider_outputs: Box::from([(column, scan_value)]),
                residuals: Box::default(),
            },
        })
        .unwrap();
    let aggregate = builder.reserve_node_id().unwrap();
    let group_key = builder
        .define(
            aggregate,
            ty(DataType::Int64, false),
            ExprKind::input(scan_value),
        )
        .unwrap();
    let group_key = builder.root_definition(
        aggregate,
        group_key,
        novarocks_type_contract::EvaluationDemand::Value,
        crate::RootScope::Port(0),
    );
    builder
        .insert_node_unchecked(PhysicalNode {
            expressions: None,
            id: aggregate,
            inputs: Box::from([scan]),
            required_inputs: Box::from([singleton()]),
            output_properties: singleton(),
            output: OutputPort {
                node: aggregate,
                columns: Box::from([scan_value]),
            },
            kind: NodeKind::Aggregate {
                group_by: Box::from([(group_key, scan_value)]),
                calls: Box::default(),
                grouping: crate::AggregateGrouping::Complete,
            },
        })
        .unwrap();
    let topn = builder.reserve_node_id().unwrap();
    let order_key = builder
        .define(
            topn,
            ty(DataType::Int64, false),
            ExprKind::input(scan_value),
        )
        .unwrap();
    let order_key = builder.root_definition(
        topn,
        order_key,
        novarocks_type_contract::EvaluationDemand::Value,
        crate::RootScope::Port(0),
    );
    builder
        .insert_node_unchecked(PhysicalNode {
            expressions: None,
            id: topn,
            inputs: Box::from([aggregate]),
            required_inputs: Box::from([singleton()]),
            output_properties: PhysicalProperties {
                distribution: Distribution::Singleton,
                row_multiplicity: RowMultiplicity::SingleCopy,
                ordering: Box::from([OrderingKey {
                    value: scan_value,
                    direction: SortDirection::Ascending,
                    null_ordering: NullOrdering::Last,
                }]),
            },
            output: OutputPort {
                node: topn,
                columns: Box::from([scan_value]),
            },
            kind: NodeKind::TopN {
                reduction: crate::TopNReduction::Rows,
                order_by: Box::from([SortExpr {
                    expr: order_key,
                    direction: SortDirection::Ascending,
                    null_ordering: NullOrdering::Last,
                }]),
                limit: 5,
                offset: 0,
                phase: TopNPhase::Single,
            },
        })
        .unwrap();
    let filter_id = RuntimeFilterId::new(105);
    builder.attach_runtime_filter(filter_id).unwrap();
    let fragment = builder
        .finish_fixture_definition(
            topn,
            FragmentSink::Noop,
            dop(),
            crate::StagePlacementPolicy::Singleton,
        )
        .unwrap();
    let witness = RuntimeFilterWitnessId::new(105);
    let filter = RuntimeFilter {
        id: filter_id,
        kind: RuntimeFilterKind::MinMax,
        domain: RuntimeFilterDomain::Ordered {
            key: RuntimeFilterOrderKey {
                ty: ty(DataType::Int64, false),
                direction: SortDirection::Ascending,
                null_ordering: NullOrdering::Last,
            },
            inclusive: true,
            comparator: OrderedComparisonAlgorithm::NativeScalarOrderV1,
        },
        lifecycle: RuntimeFilterLifecycle::MonotonicUpdates,
        reduction: RuntimeFilterReduction::TightenOrderedBound,
        availability_coverage: coverage([witness], true),
        terminal_coverage: coverage([witness], true),
        equality_witnesses: Box::default(),
        producers: Box::from([RuntimeFilterProducer {
            witness,
            endpoint: RuntimeFilterEndpoint {
                fragment: fragment_id,
                node: aggregate,
                values: Box::from([scan_value]),
            },
            apply_point: RuntimeFilterApplyPoint::NodeInput { input_ordinal: 0 },
            contribution_kinds: Box::from([
                RuntimeFilterContributionKind::OrderedBoundUpdate,
                RuntimeFilterContributionKind::ProducerClosed,
            ]),
            completion: RuntimeFilterCompletion::ProducerClosed,
            progress: RuntimeFilterProducerProgress {
                build_edges: Box::default(),
                non_build_edges: Box::default(),
            },
            target: RuntimeFilterProducerTarget::AggregateTopNKey {
                group_key_ordinal: 0,
                topn,
                phase: TopNPhase::Single,
                order_key_ordinal: 0,
                limit: 5,
                offset: 0,
                direction: SortDirection::Ascending,
                null_ordering: NullOrdering::Last,
            },
        }]),
        consumers: Box::from([RuntimeFilterConsumer {
            endpoint: RuntimeFilterEndpoint {
                fragment: fragment_id,
                node: scan,
                values: Box::from([scan_value]),
            },
            apply_point: RuntimeFilterApplyPoint::ScanSource,
            capabilities: Box::from([RuntimeFilterArtifactCapability::OrderedRange]),
            activation: RuntimeFilterConsumerActivation::NonBlockingLive {
                late_apply: LateApplyGranularity::Batch,
            },
            target: RuntimeFilterConsumerTarget::AggregateTopNScanField {
                producer: witness,
                lineage: Box::default(),
            },
        }]),
        policy: RuntimeFilterPolicy {
            max_contribution_bytes: 1024,
            max_artifact_bytes: 1024,
            deadline_ms: 100,
            max_retries: 1,
        },
    };
    (fragment, filter)
}

#[test]
fn aggregate_topn_runtime_filter_requires_a_positive_frozen_limit() {
    let mut fixture_constants = crate::tests::constant_fixture::ConstantFixture::new();
    let (fragment, filter) = aggregate_topn_filter();
    assert_runtime_filter_plan_accepted(fragment.clone(), filter.clone(), &mut fixture_constants);

    let mut invalid = filter;
    let RuntimeFilterProducerTarget::AggregateTopNKey { limit, .. } =
        &mut invalid.producers[0].target
    else {
        unreachable!();
    };
    *limit = 0;
    assert_local_runtime_filter_rejected_at_both_boundaries(
        fragment,
        invalid,
        "runtime filter Aggregate TopN producer has a zero limit",
        &mut fixture_constants,
    );
}

#[test]
fn aggregate_topn_runtime_filter_recomputes_the_exact_topn_witness() {
    let mut fixture_constants = crate::tests::constant_fixture::ConstantFixture::new();
    let (fragment, mut filter) = aggregate_topn_filter();
    let RuntimeFilterProducerTarget::AggregateTopNKey { direction, .. } =
        &mut filter.producers[0].target
    else {
        unreachable!();
    };
    *direction = SortDirection::Descending;
    assert_local_runtime_filter_rejected_at_both_boundaries(
        fragment,
        filter,
        "runtime filter Aggregate TopN producer target does not match its exact group key",
        &mut fixture_constants,
    );
}

#[test]
fn aggregate_topn_runtime_filter_consumer_requires_its_exact_producer_witness() {
    let mut fixture_constants = crate::tests::constant_fixture::ConstantFixture::new();
    let (fragment, mut filter) = aggregate_topn_filter();
    let RuntimeFilterConsumerTarget::AggregateTopNScanField { producer, .. } =
        &mut filter.consumers[0].target
    else {
        unreachable!();
    };
    *producer = RuntimeFilterWitnessId::new(10_105);
    assert_local_runtime_filter_rejected_at_both_boundaries(
        fragment,
        filter,
        "runtime filter Aggregate TopN consumer has no exact producer witness",
        &mut fixture_constants,
    );
}

#[test]
fn aggregate_topn_monotonic_updates_require_live_activation() {
    let mut fixture_constants = crate::tests::constant_fixture::ConstantFixture::new();
    let (fragment, mut filter) = aggregate_topn_filter();
    filter.consumers[0].activation =
        RuntimeFilterConsumerActivation::StartUnfilteredThenApplyComplete {
            late_apply: LateApplyGranularity::Batch,
        };

    assert_local_runtime_filter_rejected_at_both_boundaries(
        fragment,
        filter,
        "monotonic runtime-filter consumer requires non-blocking live-update activation",
        &mut fixture_constants,
    );
}

#[test]
fn runtime_filter_scan_field_accepts_direct_and_identity_project_lineage() {
    let mut fixture_constants = crate::tests::constant_fixture::ConstantFixture::new();
    for (through_filter, through_project) in
        [(false, false), (false, true), (true, false), (true, true)]
    {
        let (fragment, filter, _) = scan_lineage_filter(
            through_filter,
            through_project,
            false,
            false,
            &mut fixture_constants,
        );
        assert_runtime_filter_plan_accepted(fragment, filter, &mut fixture_constants);
    }
}

#[test]
fn runtime_filter_long_lineage_checks_each_original_step_at_both_boundaries() {
    use crate::validation::{
        RuntimeFilterLineageIndexes, SemanticTraceWorkBudget, ValidationContext,
        runtime_filter_witness_index, validate_local_runtime_filter_consumer_lineage,
        validate_runtime_filter_consumer_lineage,
    };
    use novarocks_type_contract::owned_resources::layout::LayoutResourceError;
    use novarocks_type_contract::{
        CompileCheckpoints, CompileControlError, CompilePhase, PureCompileControl,
    };
    use std::{collections::BTreeMap, sync::Mutex};

    #[derive(Default)]
    struct Control {
        units: Mutex<Vec<u32>>,
        reject_tail: Option<CompileControlError>,
    }
    impl PureCompileControl for Control {
        fn checkpoint(&self, phase: CompilePhase, units: u32) -> Result<(), CompileControlError> {
            assert_eq!(phase, CompilePhase::Validate);
            self.units.lock().unwrap().push(units);
            if units == 1
                && let Some(cause) = &self.reject_tail
            {
                return Err(cause.clone());
            }
            Ok(())
        }
    }

    let mut constants = crate::tests::constant_fixture::ConstantFixture::new();
    let (fragment, filter, _) =
        scan_lineage_filter_with_steps(4097, false, false, false, &mut constants);
    let mut builder = PlanBuilder::new(version());
    builder.add_fragment(fragment.clone()).unwrap();
    builder.add_runtime_filter(filter.clone()).unwrap();
    let plan = crate::tests::constant_fixture::publish_plan(builder, &constants).unwrap();
    let cuts = fragment_cuts(&plan, fragment.id()).unwrap();
    validate_fragment(&fragment, &cuts).unwrap();

    let RuntimeFilterConsumerTarget::ScanField { lineage, .. } = &filter.consumers[0].target else {
        unreachable!();
    };
    assert_eq!(lineage.len(), 4097);
    let count_cut_items = |cuts| {
        let mut errors = ValidationContext::new();
        let mut usage = crate::resource::CutResourcePreflight::new();
        usage.add_cuts(&fragment, cuts, &mut errors);
        let facts = usage.facts();
        usage.validate("fragment.cuts.resources", &mut errors);
        assert!(errors.is_empty());
        facts.items
    };
    let mut without_lineage = cuts.clone();
    let RuntimeFilterConsumerTarget::ScanField { lineage, .. } =
        &mut without_lineage.runtime_filters[0].consumers[0].target
    else {
        unreachable!();
    };
    *lineage = Box::default();
    assert_eq!(
        count_cut_items(&cuts) - count_cut_items(&without_lineage),
        4097
    );

    let witnesses = runtime_filter_witness_index(&filter.equality_witnesses);
    let run = |local, control: &Control| {
        let mut work = CompileCheckpoints::try_new(control, CompilePhase::Validate)?;
        let mut trace = SemanticTraceWorkBudget::observed(&PlanLimits::FROZEN, &mut work);
        let mut errors = ValidationContext::new();
        let mut indexes = RuntimeFilterLineageIndexes::default();
        if local {
            validate_local_runtime_filter_consumer_lineage(
                &fragment,
                &BTreeMap::new(),
                &BTreeMap::new(),
                &witnesses,
                &filter.producers,
                &filter.consumers[0],
                "runtime_filters",
                &mut indexes,
                &mut errors,
                &mut trace,
            )?;
        } else {
            validate_runtime_filter_consumer_lineage(
                &plan,
                &witnesses,
                &filter.producers,
                &filter.consumers[0],
                "runtime_filters",
                &mut indexes,
                &mut errors,
                &mut trace,
            )?;
        }
        assert!(errors.is_empty());
        Ok::<_, CompileControlError>(())
    };
    let expected = [0]
        .into_iter()
        .chain([256; 16])
        .chain([1])
        .collect::<Vec<_>>();
    for local in [false, true] {
        for cause in [
            CompileControlError::Cancelled,
            CompileControlError::DeadlineExceeded,
            CompileControlError::from_domain(LayoutResourceError::Arithmetic),
        ] {
            let control = Control {
                reject_tail: Some(cause.clone()),
                ..Control::default()
            };
            assert_eq!(run(local, &control), Err(cause));
            assert_eq!(*control.units.lock().unwrap(), expected);
            let control = Control::default();
            run(local, &control).unwrap();
            assert_eq!(*control.units.lock().unwrap(), expected);
        }
    }

    let mut invalid = filter;
    let RuntimeFilterConsumerTarget::ScanField { lineage, .. } = &mut invalid.consumers[0].target
    else {
        unreachable!();
    };
    let RuntimeFilterLineageStep::FilterPassThrough { input_ordinal, .. } =
        lineage.last_mut().unwrap()
    else {
        unreachable!();
    };
    *input_ordinal = 1;
    assert_local_runtime_filter_rejected_at_both_boundaries(
        fragment,
        invalid,
        "runtime filter scan consumer is not connected to its exact probe key by a safe lineage",
        &mut constants,
    );
}

#[test]
fn runtime_filter_combined_lineage_uses_both_original_output_occurrences() {
    let mut constants = crate::tests::constant_fixture::ConstantFixture::new();
    let (fragment, mut filter, _) =
        scan_lineage_filter_with_steps(2048, true, false, false, &mut constants);
    let mut second = filter.consumers[0].clone();
    let RuntimeFilterConsumerTarget::ScanField { lineage, .. } = &mut second.target else {
        unreachable!();
    };
    assert_eq!(lineage.len(), 2049);
    let RuntimeFilterLineageStep::ProjectIdentity { output_ordinal, .. } = &mut lineage[0] else {
        unreachable!();
    };
    assert_eq!(*output_ordinal, 0);
    *output_ordinal = 1;
    // Both declared consumers prove their own exact output occurrence.
    filter.consumers = Box::from([filter.consumers[0].clone(), second]);
    assert_runtime_filter_plan_accepted(fragment, filter, &mut constants);
}

#[test]
fn remote_labels_cannot_bypass_local_runtime_filter_lineage() {
    let mut fixture_constants = crate::tests::constant_fixture::ConstantFixture::new();
    let (fragment, filter, _) =
        scan_lineage_filter(true, true, false, false, &mut fixture_constants);
    for mutation in 0..3 {
        let mut malformed = filter.clone();
        let RuntimeFilterConsumerTarget::ScanField { lineage, .. } =
            &mut malformed.consumers[0].target
        else {
            unreachable!()
        };
        let mut steps = lineage.to_vec();
        match mutation {
            0 => steps.insert(
                0,
                RuntimeFilterLineageStep::ExchangeMapping {
                    edge: EdgeId::new(900_001),
                    mapping_ordinal: 0,
                },
            ),
            1 => {
                let RuntimeFilterLineageStep::ProjectIdentity { fragment: id, .. } = &mut steps[0]
                else {
                    unreachable!()
                };
                *id = FragmentId::new(900_001);
            }
            _ => {
                let RuntimeFilterLineageStep::FilterPassThrough { input_ordinal, .. } =
                    &mut steps[1]
                else {
                    unreachable!()
                };
                *input_ordinal = 1;
                steps.insert(
                    0,
                    RuntimeFilterLineageStep::ExchangeMapping {
                        edge: EdgeId::new(900_001),
                        mapping_ordinal: 0,
                    },
                );
            }
        }
        *lineage = steps.into_boxed_slice();
        assert_local_runtime_filter_rejected_at_both_boundaries(
            fragment.clone(),
            malformed,
            "runtime filter scan consumer is not connected to its exact probe key by a safe lineage",
            &mut fixture_constants,
        );
    }
}

pub(super) fn cross_fragment_scan_lineage_plan(
    fixture_constants: &mut crate::tests::constant_fixture::ConstantFixture,
) -> (PhysicalPlan, FragmentId, FragmentId) {
    let (original, mut filter, _) =
        scan_lineage_filter(true, true, false, false, fixture_constants);
    let destination_id = original.id();
    let source_id = FragmentId::new(900);
    let edge_id = EdgeId::new(900);
    let join = &original.nodes()[&original.root()];
    let probe_root = join.inputs[0];
    let mut source_nodes = std::collections::BTreeSet::new();
    let mut pending = vec![probe_root];
    while let Some(id) = pending.pop() {
        if source_nodes.insert(id) {
            pending.extend(original.nodes()[&id].inputs.iter().copied());
        }
    }
    let source_owns_value = |value: &ValueDef| match value.origin {
        ValueOrigin::ProviderField { scan_node, .. } => source_nodes.contains(&scan_node),
        ValueOrigin::Expr { node, .. } | ValueOrigin::NodeOutput { node, .. } => {
            source_nodes.contains(&node)
        }
        _ => false,
    };
    let output = original.nodes()[&probe_root].output.columns.clone();
    let mut source = FragmentBuilder::new(source_id);
    let mut destination = FragmentBuilder::new(destination_id);
    for value in original.values().values() {
        if source_owns_value(value) {
            source.insert_value(value.clone()).unwrap();
            if output.contains(&value.id) {
                let mut imported = value.clone();
                imported.origin = ValueOrigin::ExchangeImport {
                    edge: edge_id,
                    source_value: value.id,
                };
                destination.insert_value(imported).unwrap();
            }
        } else {
            destination.insert_value(value.clone()).unwrap();
        }
    }
    for node in original.nodes().values() {
        if source_nodes.contains(&node.id) {
            source.insert_node_unchecked(node.clone()).unwrap();
        } else {
            destination.insert_node_unchecked(node.clone()).unwrap();
        }
    }
    let properties = original.nodes()[&probe_root].output_properties.clone();
    destination
        .insert_node_unchecked(PhysicalNode {
            expressions: None,
            id: probe_root,
            inputs: Box::default(),
            required_inputs: Box::default(),
            output_properties: properties.clone(),
            output: OutputPort {
                node: probe_root,
                columns: output.clone(),
            },
            kind: NodeKind::ExchangeSource {
                edge: edge_id,
                imports: output.iter().map(|value| (*value, *value)).collect(),
            },
        })
        .unwrap();
    source.attach_runtime_filter(filter.id).unwrap();
    destination.attach_runtime_filter(filter.id).unwrap();
    filter.consumers[0].endpoint.fragment = source_id;
    let RuntimeFilterConsumerTarget::ScanField { lineage, .. } = &mut filter.consumers[0].target
    else {
        unreachable!()
    };
    let mut steps = vec![RuntimeFilterLineageStep::ExchangeMapping {
        edge: edge_id,
        mapping_ordinal: 0,
    }];
    for mut step in lineage.iter().cloned() {
        match &mut step {
            RuntimeFilterLineageStep::FilterPassThrough { fragment, .. }
            | RuntimeFilterLineageStep::ProjectIdentity { fragment, .. } => *fragment = source_id,
            _ => unreachable!(),
        }
        steps.push(step);
    }
    *lineage = steps.into_boxed_slice();
    filter.producers[0].progress.non_build_edges = Box::from([edge_id]);
    let source = source
        .finish_fixture_definition(
            probe_root,
            FragmentSink::Stream { edge: edge_id },
            dop(),
            crate::StagePlacementPolicy::Singleton,
        )
        .unwrap();
    let destination = destination
        .finish_fixture_definition(
            original.root(),
            original.sink().clone(),
            dop(),
            crate::StagePlacementPolicy::Singleton,
        )
        .unwrap();
    let mut plan = PlanBuilder::new(version());
    plan.add_fragment(source).unwrap();
    plan.add_fragment(destination).unwrap();
    plan.add_edge(Edge {
        role: crate::OutputRole::Relational,
        delivery: crate::DeliveryRequirement::DemandDriven,
        id: edge_id,
        kind: EdgeKind::Stream,
        source: EdgeSource {
            port: crate::FragmentOutputPort::Root,
            fragment: source_id,
            projection: output.clone(),
        },
        destination: EdgeDestination {
            fragment: destination_id,
            node: probe_root,
            receive_mapping: output.iter().map(|value| (*value, *value)).collect(),
        },
        partitioning: EdgePartitioning {
            source: properties.distribution.clone(),
            source_multiplicity: properties.row_multiplicity,
            destination: properties.distribution,
            destination_multiplicity: properties.row_multiplicity,
            routing_only: Box::default(),
        },
    })
    .unwrap();
    plan.add_runtime_filter(filter).unwrap();
    (
        crate::tests::constant_fixture::publish_plan(plan, fixture_constants).unwrap(),
        source_id,
        destination_id,
    )
}

#[test]
fn cross_fragment_runtime_filter_validates_local_prefix_and_suffix() {
    let mut fixture_constants = crate::tests::constant_fixture::ConstantFixture::new();
    let (plan, source_id, destination_id) =
        cross_fragment_scan_lineage_plan(&mut fixture_constants);
    for id in [source_id, destination_id] {
        let fragment = &plan.fragments()[&id];
        let cuts = fragment_cuts(&plan, id).unwrap();
        validate_fragment(fragment, &cuts).unwrap();
        for mutation in 0..5 {
            let mut malformed = cuts.clone();
            let RuntimeFilterConsumerTarget::ScanField { lineage, .. } =
                &mut malformed.runtime_filters[0].consumers[0].target
            else {
                unreachable!()
            };
            match mutation {
                0 => {
                    let RuntimeFilterLineageStep::ExchangeMapping {
                        mapping_ordinal, ..
                    } = &mut lineage[0]
                    else {
                        unreachable!()
                    };
                    *mapping_ordinal = 2; // The other projected value cannot reach the requested provider field.
                }
                1 => {
                    let RuntimeFilterLineageStep::ProjectIdentity { output_ordinal, .. } =
                        &mut lineage[1]
                    else {
                        unreachable!()
                    };
                    *output_ordinal = 2;
                }
                2 => {
                    let RuntimeFilterLineageStep::FilterPassThrough { input_ordinal, .. } =
                        &mut lineage[2]
                    else {
                        unreachable!()
                    };
                    *input_ordinal = 1;
                }
                3 => {
                    let RuntimeFilterLineageStep::ExchangeMapping { edge, .. } = &mut lineage[0]
                    else {
                        unreachable!()
                    };
                    *edge = EdgeId::new(900_001);
                }
                _ => {
                    let RuntimeFilterLineageStep::ProjectIdentity { fragment, .. } =
                        &mut lineage[1]
                    else {
                        unreachable!()
                    };
                    *fragment = FragmentId::new(900_001);
                }
            }
            // Remote suffix mistakes remain FE-owned at the producer. Both
            // ends must still refuse an unknown or inconsistent local cut.
            if id == source_id || mutation == 0 || mutation == 3 || mutation == 4 {
                assert!(
                    validate_fragment(fragment, &malformed).is_err(),
                    "accepted mutation {mutation} at fragment {}",
                    id.get()
                );
            }
        }
    }
}

#[test]
fn runtime_filter_scan_field_rejects_filter_lineage_drift() {
    let mut fixture_constants = crate::tests::constant_fixture::ConstantFixture::new();
    let (fragment, mut filter, _) =
        scan_lineage_filter(true, false, false, false, &mut fixture_constants);
    let RuntimeFilterConsumerTarget::ScanField { lineage, .. } = &mut filter.consumers[0].target
    else {
        unreachable!();
    };
    let RuntimeFilterLineageStep::FilterPassThrough { input_ordinal, .. } = &mut lineage[0] else {
        unreachable!();
    };
    *input_ordinal = 1;

    let cuts = local_runtime_filter_cuts(&fragment, &filter);
    let independent = validate_fragment(&fragment, &cuts).unwrap_err();
    assert!(independent.to_string().contains(
        "runtime filter scan consumer is not connected to its exact probe key by a safe lineage"
    ));
}

#[test]
fn runtime_filter_project_identity_uses_the_exact_output_occurrence() {
    let mut fixture_constants = crate::tests::constant_fixture::ConstantFixture::new();
    let (fragment, mut filter, _) =
        scan_lineage_filter(false, true, false, false, &mut fixture_constants);
    assert_runtime_filter_plan_accepted(fragment.clone(), filter.clone(), &mut fixture_constants);

    let RuntimeFilterConsumerTarget::ScanField { lineage, .. } = &mut filter.consumers[0].target
    else {
        unreachable!();
    };
    let RuntimeFilterLineageStep::ProjectIdentity { output_ordinal, .. } = &mut lineage[0] else {
        unreachable!();
    };
    *output_ordinal = 2;
    assert_local_runtime_filter_rejected_at_both_boundaries(
        fragment,
        filter,
        "runtime filter scan consumer is not connected to its exact probe key by a safe lineage",
        &mut fixture_constants,
    );
}

#[test]
fn runtime_filter_join_equality_lineage_recomputes_inner_key_direction() {
    let mut fixture_constants = crate::tests::constant_fixture::ConstantFixture::new();
    let (fragment, mut filter, _) =
        scan_lineage_filter(false, false, true, false, &mut fixture_constants);
    assert_runtime_filter_plan_accepted(fragment.clone(), filter.clone(), &mut fixture_constants);

    let RuntimeFilterConsumerTarget::ScanField { lineage, .. } = &mut filter.consumers[0].target
    else {
        unreachable!();
    };
    let RuntimeFilterLineageStep::JoinEquality { target_side, .. } = &mut lineage[0] else {
        unreachable!();
    };
    *target_side = JoinSide::Right;
    assert_local_runtime_filter_rejected_at_both_boundaries(
        fragment,
        filter,
        "runtime filter scan consumer is not connected to its exact probe key by a safe lineage",
        &mut fixture_constants,
    );
}

#[test]
fn runtime_filter_scan_field_rejects_a_same_typed_non_key_provider_field() {
    let mut fixture_constants = crate::tests::constant_fixture::ConstantFixture::new();
    let (fragment, mut filter, second) =
        scan_lineage_filter(false, false, false, true, &mut fixture_constants);
    filter.consumers[0].endpoint.values = Box::from([second.unwrap()]);

    let cuts = local_runtime_filter_cuts(&fragment, &filter);
    let independent = validate_fragment(&fragment, &cuts).unwrap_err();
    assert!(independent.to_string().contains(
        "runtime filter scan consumer is not connected to its exact probe key by a safe lineage"
    ));
    let mut builder = PlanBuilder::new(version());
    builder.add_fragment(fragment).unwrap();
    builder.add_runtime_filter(filter).unwrap();
    let error =
        crate::tests::constant_fixture::publish_plan(builder, &fixture_constants).unwrap_err();
    assert!(error.to_string().contains(
        "runtime filter scan consumer is not connected to its exact probe key by a safe lineage"
    ));
}

#[test]
fn null_safe_join_membership_filter_preserves_null_matches_at_both_boundaries() {
    let mut fixture_constants = crate::tests::constant_fixture::ConstantFixture::new();
    for null_semantics in [
        RuntimeFilterNullSemantics::NeverMatches,
        RuntimeFilterNullSemantics::NullSafeEqual,
    ] {
        let (fragment, filter, _) = null_safe_join_filter(null_semantics, &mut fixture_constants);
        let cuts = local_runtime_filter_cuts(&fragment, &filter);
        let standalone_result = validate_fragment(&fragment, &cuts);
        let mut builder = PlanBuilder::new(version());
        builder.add_fragment(fragment).unwrap();
        builder.add_runtime_filter(filter).unwrap();
        let plan_result = crate::tests::constant_fixture::publish_plan(builder, &fixture_constants);
        if null_semantics == RuntimeFilterNullSemantics::NeverMatches {
            for error in [standalone_result.unwrap_err(), plan_result.unwrap_err()] {
                assert!(error.to_string().contains(
                    "runtime filter equality witness does not prove a safe hash-join key direction"
                ));
            }
        } else {
            standalone_result.unwrap();
            let plan = plan_result.unwrap();
            let fragment_id = FragmentId::new(100);
            validate_fragment(
                &plan.fragments()[&fragment_id],
                &fragment_cuts(&plan, fragment_id).unwrap(),
            )
            .unwrap();
        }
    }
}

#[test]
fn runtime_filter_consumer_cannot_substitute_a_same_typed_non_key_value() {
    let mut fixture_constants = crate::tests::constant_fixture::ConstantFixture::new();
    let (fragment, mut filter, non_key) = null_safe_join_filter(
        RuntimeFilterNullSemantics::NullSafeEqual,
        &mut fixture_constants,
    );
    filter.consumers[0].endpoint.values = Box::from([non_key]);

    assert_local_runtime_filter_rejected_at_both_boundaries(
        fragment,
        filter,
        "runtime filter consumer target is not locally valid for its equality witness",
        &mut fixture_constants,
    );
}

#[test]
fn runtime_filter_consumer_requires_a_producer_for_its_exact_equality_witness() {
    let mut fixture_constants = crate::tests::constant_fixture::ConstantFixture::new();
    let (fragment, mut filter, _) = null_safe_join_filter(
        RuntimeFilterNullSemantics::NullSafeEqual,
        &mut fixture_constants,
    );
    let mut second = filter.equality_witnesses[0];
    second.id = RuntimeFilterEqualityWitnessId::new(10_001);
    filter.equality_witnesses = Box::from([filter.equality_witnesses[0], second]);
    match &mut filter.consumers[0].target {
        RuntimeFilterConsumerTarget::JoinProbeKey { equality }
        | RuntimeFilterConsumerTarget::ScanField { equality, .. } => *equality = second.id,
        RuntimeFilterConsumerTarget::AggregateTopNScanField { .. }
        | RuntimeFilterConsumerTarget::ContentDemandScanField { .. }
        | RuntimeFilterConsumerTarget::RequiredScopeScan { .. } => {
            panic!("null-safe join fixture must use a join equality target")
        }
    }

    assert_local_runtime_filter_rejected_at_both_boundaries(
        fragment,
        filter,
        "runtime filter consumer equality witness has no producer for the same join key",
        &mut fixture_constants,
    );
}

fn assert_local_runtime_filter_rejected_at_both_boundaries(
    fragment: Fragment,
    filter: RuntimeFilter,
    expected: &str,
    fixture_constants: &mut crate::tests::constant_fixture::ConstantFixture,
) {
    let cuts = local_runtime_filter_cuts(&fragment, &filter);
    let independent = validate_fragment(&fragment, &cuts).unwrap_err();

    let mut builder = PlanBuilder::new(version());
    builder.add_fragment(fragment).unwrap();
    builder.add_runtime_filter(filter).unwrap();
    let whole_plan =
        crate::tests::constant_fixture::publish_plan(builder, fixture_constants).unwrap_err();

    for error in [independent, whole_plan] {
        assert!(
            error.to_string().contains(expected),
            "expected '{expected}' in {error}"
        );
    }
}

#[test]
fn complete_once_coverage_requires_the_same_boolean_shape_not_only_the_same_leaves() {
    let mut fixture_constants = crate::tests::constant_fixture::ConstantFixture::new();
    let (fragment, mut filter, _) = null_safe_join_filter(
        RuntimeFilterNullSemantics::NullSafeEqual,
        &mut fixture_constants,
    );
    let witness = filter.producers[0].witness;
    filter.terminal_coverage = coverage([witness], false);

    assert_local_runtime_filter_rejected_at_both_boundaries(
        fragment,
        filter,
        "complete-once runtime filter has different availability and terminal coverage",
        &mut fixture_constants,
    );
}

#[test]
fn runtime_filter_coverage_accepts_deep_arena_and_rejects_shared_witness_paths() {
    let mut fixture_constants = crate::tests::constant_fixture::ConstantFixture::new();
    let (fragment, mut filter, _) = null_safe_join_filter(
        RuntimeFilterNullSemantics::NullSafeEqual,
        &mut fixture_constants,
    );
    let witness = filter.producers[0].witness;
    let coverage = |links| {
        let mut nodes = vec![RuntimeFilterCoverageNode::Witness(witness)];
        for child in 0..links {
            nodes.push(RuntimeFilterCoverageNode::AllOf {
                children: Box::from([child]),
            });
        }
        RuntimeFilterCoverage {
            root: links,
            nodes: nodes.into_boxed_slice(),
        }
    };
    let charged_items = |filter: &RuntimeFilter| {
        let mut errors = crate::validation::ValidationContext::new();
        let mut usage = crate::resource::CutResourcePreflight::new();
        usage.add_filter(filter, "runtime_filters", &mut errors);
        let counted = usage.facts();
        usage.validate("runtime_filters", &mut errors);
        assert!(errors.is_empty());
        counted.items
    };
    filter.availability_coverage = coverage(1);
    filter.terminal_coverage = coverage(1);
    let shallow_items = charged_items(&filter);

    // Both definitions and references in each root cross the old shape cap.
    // Each extra link contributes one node and one child reference per root.
    let links = 16_385;
    filter.availability_coverage = coverage(links);
    filter.terminal_coverage = coverage(links);
    assert_eq!(
        charged_items(&filter) - shallow_items,
        4 * (links as usize - 1)
    );
    let cuts = local_runtime_filter_cuts(&fragment, &filter);
    validate_fragment(&fragment, &cuts).unwrap();
    let mut builder = PlanBuilder::new(version());
    builder.add_fragment(fragment.clone()).unwrap();
    builder.add_runtime_filter(filter.clone()).unwrap();
    crate::tests::constant_fixture::publish_plan(builder, &fixture_constants).unwrap();

    for duplicate_leaf in [false, true] {
        let mut repeated = filter.clone();
        let second = if duplicate_leaf {
            RuntimeFilterCoverageNode::Witness(witness)
        } else {
            RuntimeFilterCoverageNode::AllOf {
                children: Box::from([0]),
            }
        };
        repeated.availability_coverage = RuntimeFilterCoverage {
            root: 2,
            nodes: Box::new([
                RuntimeFilterCoverageNode::Witness(witness),
                second,
                RuntimeFilterCoverageNode::AllOf {
                    children: Box::from([0, 1]),
                },
            ]),
        };
        assert_local_runtime_filter_rejected_at_both_boundaries(
            fragment.clone(),
            repeated,
            "runtime filter availability coverage repeats a producer witness",
            &mut fixture_constants,
        );
    }
}

#[test]
fn membership_filter_rejects_each_contribution_and_completion_matrix_drift() {
    let mut fixture_constants = crate::tests::constant_fixture::ConstantFixture::new();
    let (fragment, filter, _) = null_safe_join_filter(
        RuntimeFilterNullSemantics::NullSafeEqual,
        &mut fixture_constants,
    );

    let mut wrong_coverage = filter.clone();
    let witness = wrong_coverage.producers[0].witness;
    wrong_coverage.availability_coverage = coverage([witness], false);
    wrong_coverage.terminal_coverage = coverage([witness], false);
    assert_local_runtime_filter_rejected_at_both_boundaries(
        fragment.clone(),
        wrong_coverage,
        "fenced final-domain runtime filter requires null-safe AllOf coverage",
        &mut fixture_constants,
    );

    let mut wrong_contributions = filter.clone();
    wrong_contributions.producers[0].contribution_kinds = Box::from([
        RuntimeFilterContributionKind::ValueDomainDelta,
        RuntimeFilterContributionKind::FinalDomainShard,
        RuntimeFilterContributionKind::ProducerClosed,
    ]);
    assert_local_runtime_filter_rejected_at_both_boundaries(
        fragment.clone(),
        wrong_contributions,
        "runtime filter producer contributions differ from the channel matrix",
        &mut fixture_constants,
    );

    let mut wrong_completion = filter;
    wrong_completion.producers[0].completion = RuntimeFilterCompletion::ProducerClosed;
    assert_local_runtime_filter_rejected_at_both_boundaries(
        fragment,
        wrong_completion,
        "runtime filter producer completion differs from the channel matrix",
        &mut fixture_constants,
    );
}

fn ordered_join_filter() -> (Fragment, RuntimeFilter) {
    let fragment_id = FragmentId::new(104);
    let mut builder = FragmentBuilder::new(fragment_id);
    let scheme = hash_scheme(104);
    let (probe, probe_value) = append_hash_exchange_source(
        &mut builder,
        EdgeId::new(1040),
        ValueId::new(1040),
        scheme.clone(),
    );
    let (aggregate_input, aggregate_value) = append_hash_exchange_source(
        &mut builder,
        EdgeId::new(1041),
        ValueId::new(1041),
        scheme.clone(),
    );
    let aggregate = builder.reserve_node_id().unwrap();
    let group_key = builder
        .define(
            aggregate,
            ty(DataType::Int64, false),
            ExprKind::input(aggregate_value),
        )
        .unwrap();
    let group_key = builder.root_definition(
        aggregate,
        group_key,
        novarocks_type_contract::EvaluationDemand::Value,
        crate::RootScope::Port(0),
    );
    builder
        .insert_node_unchecked(PhysicalNode {
            expressions: None,
            id: aggregate,
            inputs: Box::from([aggregate_input]),
            required_inputs: Box::from([PhysicalProperties {
                distribution: Distribution::Hash {
                    keys: Box::from([aggregate_value]),
                    scheme: scheme.clone(),
                },
                row_multiplicity: RowMultiplicity::SingleCopy,
                ordering: Box::default(),
            }]),
            output_properties: PhysicalProperties {
                distribution: Distribution::Hash {
                    keys: Box::from([aggregate_value]),
                    scheme: scheme.clone(),
                },
                row_multiplicity: RowMultiplicity::SingleCopy,
                ordering: Box::default(),
            },
            output: OutputPort {
                node: aggregate,
                columns: Box::from([aggregate_value]),
            },
            kind: NodeKind::Aggregate {
                group_by: Box::from([(group_key, aggregate_value)]),
                calls: Box::default(),
                grouping: crate::AggregateGrouping::Complete,
            },
        })
        .unwrap();
    let hash = |value| PhysicalProperties {
        distribution: Distribution::Hash {
            keys: Box::from([value]),
            scheme: scheme.clone(),
        },
        row_multiplicity: RowMultiplicity::SingleCopy,
        ordering: Box::default(),
    };
    let join = append_partitioned_inner_join(
        &mut builder,
        (probe, probe_value),
        (aggregate, aggregate_value),
        hash(probe_value),
        hash(aggregate_value),
    );
    let filter_id = RuntimeFilterId::new(104);
    builder.attach_runtime_filter(filter_id).unwrap();
    let fragment = builder
        .finish_fixture_definition(
            join,
            FragmentSink::Noop,
            dop(),
            crate::StagePlacementPolicy::Singleton,
        )
        .unwrap();
    let witness = RuntimeFilterWitnessId::new(104);
    let equality = RuntimeFilterEqualityWitnessId::new(104);
    let filter = RuntimeFilter {
        id: filter_id,
        kind: RuntimeFilterKind::MinMax,
        domain: RuntimeFilterDomain::Ordered {
            key: RuntimeFilterOrderKey {
                ty: ty(DataType::Int64, false),
                direction: SortDirection::Ascending,
                null_ordering: NullOrdering::Last,
            },
            inclusive: true,
            comparator: OrderedComparisonAlgorithm::NativeScalarOrderV1,
        },
        lifecycle: RuntimeFilterLifecycle::CompleteOnce,
        reduction: RuntimeFilterReduction::UnionOrderedHull,
        availability_coverage: coverage([witness], true),
        terminal_coverage: coverage([witness], true),
        equality_witnesses: Box::from([RuntimeFilterEqualityWitness {
            id: equality,
            fragment: fragment_id,
            join,
            key_ordinal: 0,
            domain_side: JoinSide::Right,
        }]),
        producers: Box::from([RuntimeFilterProducer {
            witness,
            endpoint: RuntimeFilterEndpoint {
                fragment: fragment_id,
                node: join,
                values: Box::from([aggregate_value]),
            },
            apply_point: RuntimeFilterApplyPoint::NodeInput { input_ordinal: 1 },
            contribution_kinds: Box::from([
                RuntimeFilterContributionKind::FinalOrderedHullShard,
                RuntimeFilterContributionKind::ProducerClosed,
            ]),
            completion: RuntimeFilterCompletion::FencedCommittedDomain,
            progress: RuntimeFilterProducerProgress {
                build_edges: Box::default(),
                non_build_edges: Box::default(),
            },
            target: RuntimeFilterProducerTarget::JoinBuildKey { equality },
        }]),
        consumers: Box::from([RuntimeFilterConsumer {
            endpoint: RuntimeFilterEndpoint {
                fragment: fragment_id,
                node: join,
                values: Box::from([probe_value]),
            },
            apply_point: RuntimeFilterApplyPoint::NodeInput { input_ordinal: 0 },
            capabilities: Box::from([
                RuntimeFilterArtifactCapability::OrderedRange,
                RuntimeFilterArtifactCapability::EmptyDomain,
            ]),
            activation: RuntimeFilterConsumerActivation::BlockingSnapshot,
            target: RuntimeFilterConsumerTarget::JoinProbeKey { equality },
        }]),
        policy: RuntimeFilterPolicy {
            max_contribution_bytes: 1024,
            max_artifact_bytes: 1024,
            deadline_ms: 100,
            max_retries: 1,
        },
    };
    (fragment, filter)
}

fn append_hash_exchange_source(
    builder: &mut FragmentBuilder,
    edge: EdgeId,
    source_value: ValueId,
    scheme: HashPartitionScheme,
) -> (NodeId, ValueId) {
    let node = builder.reserve_node_id().unwrap();
    let value = builder
        .add_value(
            ty(DataType::Int64, false),
            ValueOrigin::ExchangeImport { edge, source_value },
        )
        .unwrap();
    builder
        .insert_node_unchecked(PhysicalNode {
            expressions: None,
            id: node,
            inputs: Box::default(),
            required_inputs: Box::default(),
            output_properties: PhysicalProperties {
                distribution: Distribution::Hash {
                    keys: Box::from([value]),
                    scheme,
                },
                row_multiplicity: RowMultiplicity::SingleCopy,
                ordering: Box::default(),
            },
            output: OutputPort {
                node,
                columns: Box::from([value]),
            },
            kind: NodeKind::ExchangeSource {
                edge,
                imports: Box::from([(source_value, value)]),
            },
        })
        .unwrap();
    (node, value)
}

fn append_partitioned_inner_join(
    builder: &mut FragmentBuilder,
    left: (NodeId, ValueId),
    right: (NodeId, ValueId),
    left_properties: PhysicalProperties,
    right_properties: PhysicalProperties,
) -> NodeId {
    let node = builder.reserve_node_id().unwrap();
    let value_type = ty(DataType::Int64, false);
    let left_key = builder
        .define(node, value_type.clone(), ExprKind::input(left.1))
        .unwrap();
    let left_key = builder.root_definition(
        node,
        left_key,
        novarocks_type_contract::EvaluationDemand::Value,
        crate::RootScope::Port(0),
    );
    let right_key = builder
        .define(node, value_type, ExprKind::input(right.1))
        .unwrap();
    let right_key = builder.root_definition(
        node,
        right_key,
        novarocks_type_contract::EvaluationDemand::Value,
        crate::RootScope::Port(1),
    );
    builder
        .insert_node_unchecked(PhysicalNode {
            expressions: None,
            id: node,
            inputs: Box::from([left.0, right.0]),
            required_inputs: Box::from([left_properties.clone(), right_properties]),
            output_properties: left_properties,
            output: OutputPort {
                node,
                columns: Box::from([left.1, right.1]),
            },
            kind: NodeKind::HashJoin {
                kind: JoinKind::Inner,
                build_side: JoinSide::Right,
                condition: crate::HashJoinCondition::Ordinary {
                    keys: Box::from([JoinKey {
                        left: left_key,
                        right: right_key,
                        null_safe: false,
                        match_relation: novarocks_type_contract::JoinKeyMatch::Grouping,
                    }]),
                    residual: None,
                },
                distribution: JoinDistribution::Partitioned,
                null_extended: Box::default(),
            },
        })
        .unwrap();
    node
}

#[test]
fn runtime_filter_producer_target_must_match_its_reduction() {
    let mut fixture_constants = crate::tests::constant_fixture::ConstantFixture::new();
    let (fragment, mut filter) = ordered_join_filter();
    filter.producers[0].apply_point = RuntimeFilterApplyPoint::NodeOutput;

    assert_local_runtime_filter_rejected_at_both_boundaries(
        fragment,
        filter,
        "runtime filter producer target does not match its equality witness and exact build key",
        &mut fixture_constants,
    );
}

#[test]
fn ordered_runtime_filter_rejects_an_unfrozen_comparison_domain() {
    let mut fixture_constants = crate::tests::constant_fixture::ConstantFixture::new();
    let (fragment, mut filter) = ordered_join_filter();
    let RuntimeFilterDomain::Ordered { key, .. } = &mut filter.domain else {
        panic!("ordered fixture must have an ordered domain");
    };
    key.ty = ty(DataType::Float64, false);

    assert_local_runtime_filter_rejected_at_both_boundaries(
        fragment,
        filter,
        "ordered runtime-filter key type is unsupported by its comparison algorithm",
        &mut fixture_constants,
    );
}

#[test]
fn runtime_filter_safety_must_match_the_exact_consumer_join_semantics() {
    let mut fixture_constants = crate::tests::constant_fixture::ConstantFixture::new();
    let (fragment, mut filter) = ordered_join_filter();
    filter.consumers[0].target = RuntimeFilterConsumerTarget::JoinProbeKey {
        equality: RuntimeFilterEqualityWitnessId::new(999),
    };

    assert_local_runtime_filter_rejected_at_both_boundaries(
        fragment,
        filter,
        "runtime filter equality witness references differ from their definitions",
        &mut fixture_constants,
    );
}

#[test]
fn runtime_filter_late_apply_granularity_must_match_the_consumer_target() {
    let mut fixture_constants = crate::tests::constant_fixture::ConstantFixture::new();
    let (fragment, mut filter, _) = null_safe_join_filter(
        RuntimeFilterNullSemantics::NullSafeEqual,
        &mut fixture_constants,
    );
    filter.consumers[0].activation =
        RuntimeFilterConsumerActivation::StartUnfilteredThenApplyComplete {
            late_apply: LateApplyGranularity::File,
        };

    assert_local_runtime_filter_rejected_at_both_boundaries(
        fragment,
        filter,
        "runtime filter late-apply granularity is unsupported at its consumer target",
        &mut fixture_constants,
    );
}

#[derive(Clone)]
struct JoinBuildFrontierFixture {
    fragments: Vec<Fragment>,
    edges: Vec<Edge>,
    filter: RuntimeFilter,
    target_fragment: FragmentId,
    nested_build_edges: [EdgeId; 1],
    probe_edge: EdgeId,
    outer_sibling_edge: EdgeId,
}

fn append_exchange_source(
    builder: &mut FragmentBuilder,
    edge: EdgeId,
    source_value: ValueId,
    properties: PhysicalProperties,
) -> (NodeId, ValueId) {
    let node = builder.reserve_node_id().unwrap();
    let value_type = ty(DataType::Int64, false);
    let value = builder
        .add_value(
            value_type,
            ValueOrigin::ExchangeImport { edge, source_value },
        )
        .unwrap();
    builder
        .insert_node_unchecked(PhysicalNode {
            expressions: None,
            id: node,
            inputs: Box::default(),
            required_inputs: Box::default(),
            output_properties: properties,
            output: OutputPort {
                node,
                columns: Box::from([value]),
            },
            kind: NodeKind::ExchangeSource {
                edge,
                imports: Box::from([(source_value, value)]),
            },
        })
        .unwrap();
    (node, value)
}

fn append_inner_join_with_properties(
    builder: &mut FragmentBuilder,
    left: (NodeId, ValueId),
    right: (NodeId, ValueId),
    left_properties: PhysicalProperties,
    right_properties: PhysicalProperties,
    output_properties: PhysicalProperties,
) -> NodeId {
    let node = builder.reserve_node_id().unwrap();
    let value_type = ty(DataType::Int64, false);
    let left_key = builder
        .define(node, value_type.clone(), ExprKind::input(left.1))
        .unwrap();
    let left_key = builder.root_definition(
        node,
        left_key,
        novarocks_type_contract::EvaluationDemand::Value,
        crate::RootScope::Port(0),
    );
    let right_key = builder
        .define(node, value_type, ExprKind::input(right.1))
        .unwrap();
    let right_key = builder.root_definition(
        node,
        right_key,
        novarocks_type_contract::EvaluationDemand::Value,
        crate::RootScope::Port(1),
    );
    builder
        .insert_node_unchecked(PhysicalNode {
            expressions: None,
            id: node,
            inputs: Box::from([left.0, right.0]),
            required_inputs: Box::from([left_properties, right_properties]),
            output_properties,
            output: OutputPort {
                node,
                columns: Box::from([left.1, right.1]),
            },
            kind: NodeKind::HashJoin {
                kind: JoinKind::Inner,
                build_side: JoinSide::Right,
                condition: crate::HashJoinCondition::Ordinary {
                    keys: Box::from([JoinKey {
                        left: left_key,
                        right: right_key,
                        null_safe: false,
                        match_relation: novarocks_type_contract::JoinKeyMatch::Grouping,
                    }]),
                    residual: None,
                },
                distribution: JoinDistribution::BroadcastBuild,
                null_extended: Box::default(),
            },
        })
        .unwrap();
    node
}

fn append_broadcast_inner_join(
    builder: &mut FragmentBuilder,
    left: (NodeId, ValueId),
    right: (NodeId, ValueId),
) -> NodeId {
    let single_copy = PhysicalProperties {
        distribution: Distribution::Singleton,
        row_multiplicity: RowMultiplicity::SingleCopy,
        ordering: Box::default(),
    };
    let broadcast = PhysicalProperties {
        distribution: Distribution::Broadcast,
        row_multiplicity: RowMultiplicity::Replicated,
        ordering: Box::default(),
    };
    append_inner_join_with_properties(
        builder,
        left,
        right,
        single_copy.clone(),
        broadcast,
        single_copy,
    )
}

fn join_build_frontier_fixture(
    fixture_constants: &mut crate::tests::constant_fixture::ConstantFixture,
) -> JoinBuildFrontierFixture {
    let target_fragment = FragmentId::new(210);
    let probe_edge = EdgeId::new(210);
    let nested_probe_edge = EdgeId::new(211);
    let nested_leaf_build_edge = EdgeId::new(212);
    let outer_sibling_edge = EdgeId::new(213);
    let nested_build_edges = [EdgeId::new(214)];
    let edge_ids = [
        probe_edge,
        nested_probe_edge,
        nested_leaf_build_edge,
        outer_sibling_edge,
    ];

    let mut fragments = Vec::new();
    let mut source_values = Vec::new();
    for (ordinal, edge) in edge_ids.into_iter().enumerate() {
        let (fragment, value) = literal_fragment(
            FragmentId::new(220 + u32::try_from(ordinal).unwrap()),
            FragmentSink::Stream { edge },
            false,
            fixture_constants,
        );
        fragments.push(fragment);
        source_values.push(value);
    }

    let single_copy = PhysicalProperties {
        distribution: Distribution::Singleton,
        row_multiplicity: RowMultiplicity::SingleCopy,
        ordering: Box::default(),
    };
    let broadcast = PhysicalProperties {
        distribution: Distribution::Broadcast,
        row_multiplicity: RowMultiplicity::Replicated,
        ordering: Box::default(),
    };

    let nested_fragment_id = FragmentId::new(224);
    let mut nested = FragmentBuilder::new(nested_fragment_id);
    let nested_probe = append_exchange_source(
        &mut nested,
        nested_probe_edge,
        source_values[1],
        single_copy.clone(),
    );
    let nested_leaf_build = append_exchange_source(
        &mut nested,
        nested_leaf_build_edge,
        source_values[2],
        broadcast.clone(),
    );
    let nested_root = append_broadcast_inner_join(&mut nested, nested_probe, nested_leaf_build);
    let nested = nested
        .finish_fixture_definition(
            nested_root,
            FragmentSink::Stream {
                edge: nested_build_edges[0],
            },
            dop(),
            crate::StagePlacementPolicy::Singleton,
        )
        .unwrap();
    let nested_output = nested.nodes()[&nested_root].output.columns[1];

    let mut target = FragmentBuilder::new(target_fragment);
    let probe = append_exchange_source(
        &mut target,
        probe_edge,
        source_values[0],
        single_copy.clone(),
    );
    let nested_build = append_exchange_source(
        &mut target,
        nested_build_edges[0],
        nested_output,
        broadcast.clone(),
    );
    let outer_sibling =
        append_exchange_source(&mut target, outer_sibling_edge, source_values[3], broadcast);
    let producer_join = append_broadcast_inner_join(&mut target, probe, nested_build);
    let root = append_broadcast_inner_join(&mut target, (producer_join, probe.1), outer_sibling);

    let filter_id = RuntimeFilterId::new(210);
    target.attach_runtime_filter(filter_id).unwrap();
    let target = target
        .finish_fixture_definition(
            root,
            FragmentSink::Noop,
            dop(),
            crate::StagePlacementPolicy::Singleton,
        )
        .unwrap();

    let witness = RuntimeFilterWitnessId::new(210);
    let equality = RuntimeFilterEqualityWitnessId::new(210);
    let filter = RuntimeFilter {
        id: filter_id,
        kind: RuntimeFilterKind::InList,
        domain: RuntimeFilterDomain::Membership {
            ty: ty(DataType::Int64, false),
            null_semantics: RuntimeFilterNullSemantics::NeverMatches,
        },
        lifecycle: RuntimeFilterLifecycle::CompleteOnce,
        reduction: RuntimeFilterReduction::SetUnion,
        availability_coverage: coverage([witness], false),
        terminal_coverage: coverage([witness], false),
        equality_witnesses: Box::from([RuntimeFilterEqualityWitness {
            id: equality,
            fragment: target_fragment,
            join: producer_join,
            key_ordinal: 0,
            domain_side: JoinSide::Right,
        }]),
        producers: Box::from([RuntimeFilterProducer {
            witness,
            endpoint: RuntimeFilterEndpoint {
                fragment: target_fragment,
                node: producer_join,
                values: Box::from([nested_build.1]),
            },
            apply_point: RuntimeFilterApplyPoint::NodeInput { input_ordinal: 1 },
            contribution_kinds: Box::from([
                RuntimeFilterContributionKind::ValueDomainDelta,
                RuntimeFilterContributionKind::ProducerClosed,
            ]),
            completion: RuntimeFilterCompletion::ProducerClosed,
            progress: RuntimeFilterProducerProgress {
                build_edges: Box::from(nested_build_edges),
                non_build_edges: Box::from([probe_edge, outer_sibling_edge]),
            },
            target: RuntimeFilterProducerTarget::JoinBuildKey { equality },
        }]),
        consumers: Box::from([RuntimeFilterConsumer {
            endpoint: RuntimeFilterEndpoint {
                fragment: target_fragment,
                node: producer_join,
                values: Box::from([probe.1]),
            },
            apply_point: RuntimeFilterApplyPoint::NodeInput { input_ordinal: 0 },
            capabilities: Box::from([
                RuntimeFilterArtifactCapability::Membership,
                RuntimeFilterArtifactCapability::EmptyDomain,
            ]),
            activation: RuntimeFilterConsumerActivation::BlockingSnapshot,
            target: RuntimeFilterConsumerTarget::JoinProbeKey { equality },
        }]),
        policy: RuntimeFilterPolicy {
            max_contribution_bytes: 1024,
            max_artifact_bytes: 1024,
            deadline_ms: 100,
            max_retries: 1,
        },
    };

    let target_nodes = target.nodes();
    let nested_nodes = nested.nodes();
    let mut edges = Vec::new();
    for (ordinal, edge) in edge_ids.into_iter().enumerate() {
        let source_fragment = fragments[ordinal].id();
        let destination_fragment = if edge == nested_probe_edge || edge == nested_leaf_build_edge {
            nested_fragment_id
        } else {
            target_fragment
        };
        let destination_node = if destination_fragment == nested_fragment_id {
            nested_nodes
        } else {
            target_nodes
        }
            .values()
            .find(|node| matches!(node.kind, NodeKind::ExchangeSource { edge: found, .. } if found == edge))
            .unwrap();
        let destination_value = destination_node.output.columns[0];
        let is_broadcast = edge == nested_leaf_build_edge || edge == outer_sibling_edge;
        edges.push(Edge {
            role: crate::OutputRole::Relational,
            delivery: crate::DeliveryRequirement::DemandDriven,
            id: edge,
            kind: EdgeKind::Stream,
            source: EdgeSource {
                port: crate::FragmentOutputPort::Root,
                fragment: source_fragment,
                projection: Box::from([source_values[ordinal]]),
            },
            destination: EdgeDestination {
                fragment: destination_fragment,
                node: destination_node.id,
                receive_mapping: Box::from([(source_values[ordinal], destination_value)]),
            },
            partitioning: EdgePartitioning {
                source: if is_broadcast {
                    Distribution::Broadcast
                } else {
                    Distribution::Singleton
                },
                source_multiplicity: RowMultiplicity::SingleCopy,
                destination: if is_broadcast {
                    Distribution::Broadcast
                } else {
                    Distribution::Singleton
                },
                destination_multiplicity: if is_broadcast {
                    RowMultiplicity::Replicated
                } else {
                    RowMultiplicity::SingleCopy
                },
                routing_only: Box::default(),
            },
        });
    }
    let nested_destination = target_nodes
        .values()
        .find(|node| matches!(node.kind, NodeKind::ExchangeSource { edge, .. } if edge == nested_build_edges[0]))
        .unwrap();
    edges.push(Edge {
        role: crate::OutputRole::Relational,
        delivery: crate::DeliveryRequirement::DemandDriven,
        id: nested_build_edges[0],
        kind: EdgeKind::Stream,
        source: EdgeSource {
            port: crate::FragmentOutputPort::Root,
            fragment: nested_fragment_id,
            projection: Box::from([nested_output]),
        },
        destination: EdgeDestination {
            fragment: target_fragment,
            node: nested_destination.id,
            receive_mapping: Box::from([(nested_output, nested_destination.output.columns[0])]),
        },
        partitioning: EdgePartitioning {
            source: Distribution::Broadcast,
            source_multiplicity: RowMultiplicity::SingleCopy,
            destination: Distribution::Broadcast,
            destination_multiplicity: RowMultiplicity::Replicated,
            routing_only: Box::default(),
        },
    });
    fragments.push(nested);
    fragments.push(target);

    JoinBuildFrontierFixture {
        fragments,
        edges,
        filter,
        target_fragment,
        nested_build_edges,
        probe_edge,
        outer_sibling_edge,
    }
}

fn build_join_build_frontier_plan(
    fixture: &JoinBuildFrontierFixture,
    filter: RuntimeFilter,
    fixture_constants: &mut crate::tests::constant_fixture::ConstantFixture,
) -> Result<PhysicalPlan, ValidationErrors> {
    let mut builder = PlanBuilder::new(version());
    for fragment in &fixture.fragments {
        builder.add_fragment(fragment.clone()).unwrap();
    }
    for edge in &fixture.edges {
        builder.add_edge(edge.clone()).unwrap();
    }
    builder.add_runtime_filter(filter).unwrap();
    crate::tests::constant_fixture::publish_plan(builder, fixture_constants)
}

fn assert_frontier_rejected_at_both_boundaries(
    fixture: &JoinBuildFrontierFixture,
    filter: RuntimeFilter,
    fixture_constants: &mut crate::tests::constant_fixture::ConstantFixture,
) {
    let valid_plan =
        build_join_build_frontier_plan(fixture, fixture.filter.clone(), fixture_constants).unwrap();
    let fragment = &valid_plan.fragments()[&fixture.target_fragment];
    let mut cuts = fragment_cuts(&valid_plan, fixture.target_fragment).unwrap();
    cuts.runtime_filters = Box::from([filter.clone()]);
    let independent = validate_fragment(fragment, &cuts).unwrap_err();
    let whole_plan =
        build_join_build_frontier_plan(fixture, filter, fixture_constants).unwrap_err();

    for error in [independent, whole_plan] {
        assert!(error.to_string().contains(
            "runtime filter join-build frontier differs from the exact join input exchange cuts"
        ));
    }
}

#[test]
fn join_build_frontier_cannot_omit_a_nested_build_subtree_edge() {
    let mut fixture_constants = crate::tests::constant_fixture::ConstantFixture::new();
    let fixture = join_build_frontier_fixture(&mut fixture_constants);
    let mut filter = fixture.filter.clone();
    filter.producers[0].progress = RuntimeFilterProducerProgress {
        build_edges: Box::default(),
        non_build_edges: Box::from([fixture.probe_edge, fixture.outer_sibling_edge]),
    };

    assert_frontier_rejected_at_both_boundaries(&fixture, filter, &mut fixture_constants);
}

#[test]
fn join_build_frontier_non_build_partition_includes_outer_sibling_inbound_edges() {
    let mut fixture_constants = crate::tests::constant_fixture::ConstantFixture::new();
    let fixture = join_build_frontier_fixture(&mut fixture_constants);
    let mut filter = fixture.filter.clone();
    filter.producers[0].progress = RuntimeFilterProducerProgress {
        build_edges: Box::from(fixture.nested_build_edges),
        non_build_edges: Box::from([fixture.probe_edge]),
    };

    assert_frontier_rejected_at_both_boundaries(&fixture, filter, &mut fixture_constants);
}

#[derive(Clone, Copy)]
enum TableFunctionFixture {
    Valid,
    PassThroughAsResult,
    NonNullableOuterResult,
}

fn table_function_fragment(
    left_outer: bool,
    fixture: TableFunctionFixture,
    fixture_constants: &mut crate::tests::constant_fixture::ConstantFixture,
) -> Result<Fragment, ValidationErrors> {
    let mut builder = FragmentBuilder::new(FragmentId::new(101));
    let (input, outer_value) = append_literal(&mut builder, false, fixture_constants);
    let node = builder.reserve_node_id().unwrap();
    let argument = builder
        .define(
            node,
            ty(DataType::Int64, false),
            ExprKind::input(outer_value),
        )
        .unwrap();
    let argument = builder.root_definition(
        node,
        argument,
        novarocks_type_contract::EvaluationDemand::Value,
        crate::RootScope::Port(0),
    );
    let nullable = left_outer && !matches!(fixture, TableFunctionFixture::NonNullableOuterResult);
    let text_result = builder
        .add_value(
            ty(DataType::Utf8, nullable),
            ValueOrigin::NodeOutput {
                node,
                output_ordinal: 0,
            },
        )
        .unwrap();
    let number_result = if matches!(fixture, TableFunctionFixture::PassThroughAsResult) {
        outer_value
    } else {
        builder
            .add_value(
                ty(DataType::Int64, nullable),
                ValueOrigin::NodeOutput {
                    node,
                    output_ordinal: 2,
                },
            )
            .unwrap()
    };
    builder
        .insert_node_unchecked(PhysicalNode {
            expressions: None,
            id: node,
            inputs: Box::from([input]),
            required_inputs: Box::from([unconstrained()]),
            output_properties: PhysicalProperties {
                distribution: Distribution::Singleton,
                row_multiplicity: RowMultiplicity::SingleCopy,
                ordering: Box::default(),
            },
            output: OutputPort {
                node,
                columns: Box::from([text_result, outer_value, number_result]),
            },
            kind: NodeKind::TableFunction {
                function: BoundTableFunction {
                    legacy_metadata: Some(crate::LegacyBindingMetadata {
                        semantic_parameters: Box::default(),
                        volatility: FunctionVolatility::Immutable,
                        argument_evaluation: FunctionArgumentEvaluation::Eager,
                        failure_behavior: FunctionFailureBehavior::Propagate,
                        intrinsic_row_error:
                            novarocks_type_contract::FunctionIntrinsicRowError::NoRowError,
                    }),
                    function_id: FunctionId::try_new("builtin/test_relation/v1").unwrap(),
                    overload: FunctionOverloadId::try_new("i64-to-i64-utf8").unwrap(),
                    argument_types: novarocks_type_contract::TypedFactSlice::from_pure_boxed(
                        Box::from([FunctionArgumentType::Value(ty(DataType::Int64, false))]),
                    ),
                    result_types: novarocks_type_contract::TypedFactSlice::from_pure_boxed(
                        Box::from([ty(DataType::Int64, false), ty(DataType::Utf8, false)]),
                    ),
                },
                arguments: Box::from([argument]),
                outputs: Box::from([
                    TableFunctionOutput::FunctionResult {
                        result_ordinal: 1,
                        value: text_result,
                    },
                    TableFunctionOutput::PassThrough(outer_value),
                    TableFunctionOutput::FunctionResult {
                        result_ordinal: 0,
                        value: number_result,
                    },
                ]),
                left_outer,
            },
        })
        .unwrap();
    let fragment = builder.finish_fixture_structure(
        node,
        FragmentSink::Noop,
        dop(),
        crate::StagePlacementPolicy::Singleton,
    )?;
    let fragment = super::original_call_requests::with_original_relational_requests(
        fragment,
        &GroupedConstantControl,
    );
    let fragment = super::unit_fixture::with_immutable_relation_claims(fragment);
    crate::validate_fragment_definition(&fragment)?;
    Ok(fragment)
}

#[test]
fn table_function_relation_results_and_outer_occurrences_have_separate_mappings() {
    let mut fixture_constants = crate::tests::constant_fixture::ConstantFixture::new();
    for left_outer in [false, true] {
        let fragment = table_function_fragment(
            left_outer,
            TableFunctionFixture::Valid,
            &mut fixture_constants,
        )
        .unwrap();
        let root = &fragment.nodes()[&fragment.root()];
        let columns = &root.output.columns;
        assert_eq!(
            fragment.values()[&columns[0]].ty,
            ty(DataType::Utf8, left_outer)
        );
        assert_eq!(
            fragment.values()[&columns[1]].ty,
            ty(DataType::Int64, false)
        );
        assert_eq!(
            fragment.values()[&columns[2]].ty,
            ty(DataType::Int64, left_outer)
        );
        let mut builder = PlanBuilder::new(version());
        builder.add_fragment(fragment).unwrap();
        let plan =
            crate::tests::constant_fixture::publish_plan(builder, &fixture_constants).unwrap();
        let fragment_id = FragmentId::new(101);
        validate_fragment(
            &plan.fragments()[&fragment_id],
            &fragment_cuts(&plan, fragment_id).unwrap(),
        )
        .unwrap();
    }
}

#[test]
fn table_function_cannot_claim_outer_input_as_a_function_result() {
    let mut fixture_constants = crate::tests::constant_fixture::ConstantFixture::new();
    let error = table_function_fragment(
        false,
        TableFunctionFixture::PassThroughAsResult,
        &mut fixture_constants,
    )
    .unwrap_err()
    .to_string();
    assert!(error.contains("table function result value is not owned by its output occurrence"));
}

#[test]
fn left_outer_table_function_requires_nullable_function_results() {
    let mut fixture_constants = crate::tests::constant_fixture::ConstantFixture::new();
    let error = table_function_fragment(
        true,
        TableFunctionFixture::NonNullableOuterResult,
        &mut fixture_constants,
    )
    .unwrap_err()
    .to_string();
    assert!(error.contains("table function result type differs from its bound schema"));
}

#[derive(Clone, Copy)]
pub(super) enum TableWriterFixture {
    InputPort,
    TargetField,
    Distribution,
    SchemaRevision,
    SchemaRole,
    ProviderName(usize),
}

pub(super) fn invalid_table_writer_fragment(
    fixture: TableWriterFixture,
    fixture_constants: &mut crate::tests::constant_fixture::ConstantFixture,
) -> Result<Fragment, ValidationErrors> {
    use novarocks_connector_contract::{ConnectorCodecCategory, ConnectorWriteFieldToken};

    let mut builder = FragmentBuilder::new(FragmentId::new(105));
    let (input, input_value) = append_literal(&mut builder, false, fixture_constants);
    let writer = builder.reserve_node_id().unwrap();
    let output_specs = [
        (
            "kind",
            DataType::Int8,
            false,
            WriterRelationFieldRole::Kind,
            WriterDerivedKind::RelationKind,
        ),
        (
            "write_target_ordinal",
            DataType::Int32,
            false,
            WriterRelationFieldRole::TargetOrdinal,
            WriterDerivedKind::WriteTargetOrdinal,
        ),
        (
            "row_count",
            DataType::Int64,
            true,
            WriterRelationFieldRole::RowCount,
            WriterDerivedKind::AffectedRows,
        ),
        (
            "commit_fragment",
            DataType::Binary,
            true,
            WriterRelationFieldRole::CommitFragment,
            WriterDerivedKind::CommitFragment,
        ),
    ];
    let mut output_fields = output_specs
        .into_iter()
        .map(|(name, data_type, nullable, role, kind)| {
            let value_type = ty(data_type, nullable);
            let value = builder
                .add_value(
                    value_type.clone(),
                    ValueOrigin::WriterDerived {
                        writer_node: writer,
                        kind,
                    },
                )
                .unwrap();
            WriterRelationField {
                value,
                name: name.into(),
                ty: value_type,
                role,
            }
        })
        .collect::<Vec<_>>();
    if matches!(fixture, TableWriterFixture::SchemaRole) {
        output_fields[1].role = WriterRelationFieldRole::Auxiliary;
    }
    let output_value = output_fields[2].value;
    let binding = connector_binding();
    let writer_distribution = if matches!(fixture, TableWriterFixture::Distribution) {
        Distribution::Singleton
    } else {
        Distribution::Unconstrained
    };
    let projected_target_fields_0: Box<[crate::WriterTargetField]> =
        Box::from([WriterTargetField {
            storage_type: None,
            projected: builder
                .add_value(
                    (ty(DataType::Int64, false)).clone(),
                    crate::ValueOrigin::WriterDerived {
                        writer_node: writer,
                        kind: crate::WriterDerivedKind::ProjectedInput,
                    },
                )
                .unwrap(),
            provider_name: match fixture {
                TableWriterFixture::ProviderName(bytes) => "v".repeat(bytes).into(),
                _ => "v".into(),
            },
            token: ConnectorWriteFieldToken::from_bytes([7; 32]),
            input: if matches!(fixture, TableWriterFixture::TargetField) {
                output_value
            } else {
                input_value
            },
            ty: ty(DataType::Int64, false),
            hidden: false,
        }]);
    builder
        .insert_node_unchecked(PhysicalNode {
            expressions: None,
            id: writer,
            inputs: Box::from([input]),
            required_inputs: Box::from([unconstrained()]),
            output_properties: unconstrained(),
            output: OutputPort {
                node: writer,
                columns: output_fields.iter().map(|field| field.value).collect(),
            },
            kind: NodeKind::TableWriter {
                target: WriterTarget {
                    handle: encoded(&binding, ConnectorCodecCategory::WriteHandle, 7),
                    write_target_ordinal: write_target_ordinal(0),
                    input: Box::from([if matches!(fixture, TableWriterFixture::InputPort) {
                        output_value
                    } else {
                        input_value
                    }]),
                    required_distribution: writer_distribution,
                    target_fields: projected_target_fields_0,
                    output_schema: WriterRelationSchema {
                        revision: if matches!(fixture, TableWriterFixture::SchemaRevision) {
                            WRITER_MULTIPLEX_SCHEMA_REVISION + 1
                        } else {
                            WRITER_MULTIPLEX_SCHEMA_REVISION
                        },
                        fields: output_fields.into_boxed_slice(),
                    },
                    partial_aggregates: Box::default(),
                },
            },
        })
        .unwrap();
    builder.finish_fixture_definition(
        writer,
        FragmentSink::Noop,
        dop(),
        crate::StagePlacementPolicy::Singleton,
    )
}

#[test]
fn table_writer_input_must_equal_its_exact_child_port() {
    let mut fixture_constants = crate::tests::constant_fixture::ConstantFixture::new();
    let error =
        invalid_table_writer_fragment(TableWriterFixture::InputPort, &mut fixture_constants)
            .unwrap_err()
            .to_string();
    assert!(error.contains("table writer input differs from its exact child output"));
}

#[test]
fn table_writer_target_fields_must_come_from_its_exact_child_port() {
    let mut fixture_constants = crate::tests::constant_fixture::ConstantFixture::new();
    let error =
        invalid_table_writer_fragment(TableWriterFixture::TargetField, &mut fixture_constants)
            .unwrap_err()
            .to_string();
    assert!(error.contains("table writer target field is absent from its exact child output"));
}

#[test]
fn table_writer_has_one_input_distribution_authority() {
    let mut fixture_constants = crate::tests::constant_fixture::ConstantFixture::new();
    let error =
        invalid_table_writer_fragment(TableWriterFixture::Distribution, &mut fixture_constants)
            .unwrap_err()
            .to_string();
    assert!(error.contains("table writer has two different input distribution contracts"));
}

#[test]
fn table_writer_rejects_an_unknown_relation_schema_revision() {
    let mut fixture_constants = crate::tests::constant_fixture::ConstantFixture::new();
    let error =
        invalid_table_writer_fragment(TableWriterFixture::SchemaRevision, &mut fixture_constants)
            .unwrap_err()
            .to_string();
    assert!(error.contains("writer relation schema has an unsupported revision or width"));
}

#[test]
fn table_writer_rejects_a_relabelled_fixed_relation_field() {
    let mut fixture_constants = crate::tests::constant_fixture::ConstantFixture::new();
    let error =
        invalid_table_writer_fragment(TableWriterFixture::SchemaRole, &mut fixture_constants)
            .unwrap_err()
            .to_string();
    assert!(error.contains("writer relation field differs from its closed role contract"));
}

#[test]
fn table_writer_provider_name_accepts_wide_nonempty_names() {
    let mut fixture_constants = crate::tests::constant_fixture::ConstantFixture::new();
    invalid_table_writer_fragment(TableWriterFixture::ProviderName(1), &mut fixture_constants)
        .unwrap();
    invalid_table_writer_fragment(
        TableWriterFixture::ProviderName(1024),
        &mut fixture_constants,
    )
    .unwrap();
    let empty =
        invalid_table_writer_fragment(TableWriterFixture::ProviderName(0), &mut fixture_constants)
            .unwrap_err();
    assert!(empty.to_string().contains("empty provider name"));
    invalid_table_writer_fragment(
        TableWriterFixture::ProviderName(1025),
        &mut fixture_constants,
    )
    .unwrap();
}

#[derive(Clone, Copy)]
enum GroupedWriterFixture {
    SharedChannel,
    SingleStatisticsTarget,
    MissingTarget,
    NonFinalInput,
    UnmappedFinalOutput,
    WrongConstantType,
    MissingGroupedUnpivot,
    DuplicateMapping,
    NonLiteralScalar,
    MismatchedValueOutputType,
    OverlappingOutputRoles,
    UncoveredAuxiliaryOutput,
    EmptyMapKey,
    UnsortedMapKeys,
    DuplicateMapKey,
    InputSchemaDrift,
    AggregateInputDrift,
    MultiArgumentBinding,
    GroupingRoleDrift,
    PassthroughOriginDrift,
    WideBatchBounds,
    ZeroBatchRows,
    ZeroBatchBytes,
    WideNestedLiteral,
}

fn writer_schema_role(ordinal: usize) -> WriterRelationFieldRole {
    match ordinal {
        0 => WriterRelationFieldRole::Kind,
        1 => WriterRelationFieldRole::TargetOrdinal,
        2 => WriterRelationFieldRole::RowCount,
        3 => WriterRelationFieldRole::CommitFragment,
        _ => WriterRelationFieldRole::Auxiliary,
    }
}

// These are explicit finite test-source admission ceilings, not production
// defaults or a replacement for the mandatory special-consumer gate.
fn grouped_constant_policy() -> novarocks_constant_contract::ConstantPolicy {
    novarocks_constant_contract::ConstantPolicy {
        max_rows: 3,
        max_array_nodes: 4096,
        max_logical_elements: 1_000_000,
        max_retained_buffer_bytes: 16_777_216,
        max_type_depth: 64,
        max_type_nodes: 4096,
        max_dictionary_depth: 16,
        max_metadata_bytes: 1_048_576,
        max_library_validation_work: 67_108_864,
        max_library_validation_bytes: 67_108_864,
    }
}
#[derive(Default)]
struct GroupedConstantControl;
impl novarocks_type_contract::PureCompileControl for GroupedConstantControl {
    fn checkpoint(
        &self,
        _: novarocks_type_contract::CompilePhase,
        units: u32,
    ) -> Result<(), novarocks_type_contract::CompileControlError> {
        assert!(units <= 256);
        Ok(())
    }
}
fn grouped_collection_pools(
    fixture: GroupedWriterFixture,
    control: &dyn novarocks_type_contract::PureCompileControl,
) -> ConstantPools {
    use arrow_array::{
        Array,
        builder::{Int32Builder, ListBuilder, MapBuilder, StringBuilder},
    };
    use arrow_schema::Field;
    use std::sync::Arc;
    let mut lists = ListBuilder::new(Int32Builder::new()).with_field(Arc::new(Field::new(
        "item",
        DataType::Int32,
        false,
    )));
    // The first row is deliberately unused; selected rows are nonzero ordinals.
    for row in 0..3 {
        let n = if row == 1 && matches!(fixture, GroupedWriterFixture::WideNestedLiteral) {
            4_097
        } else {
            1
        };
        for _ in 0..n {
            lists
                .values()
                .append_value(if row == 0 { 99 } else { row + 10 });
        }
        lists.append(true);
    }
    let lists = lists.finish();
    let mut maps = MapBuilder::new(None, StringBuilder::new(), StringBuilder::new())
        .with_keys_field(Arc::new(Field::new("key", DataType::Utf8, false)))
        .with_values_field(Arc::new(Field::new("value", DataType::Utf8, false)));
    for row in 0..3 {
        let pairs: &[(&str, &str)] = match (row, fixture) {
            (0, _) => &[("unused", "prefix")],
            (1, GroupedWriterFixture::EmptyMapKey) => &[("", "value")],
            (1, GroupedWriterFixture::UnsortedMapKeys) => &[("zeta", "first"), ("alpha", "second")],
            (1, GroupedWriterFixture::DuplicateMapKey) => &[("same", "first"), ("same", "second")],
            _ => &[],
        };
        for (key, value) in pairs {
            maps.keys().append_value(key);
            maps.values().append_value(value);
        }
        maps.append(true).unwrap();
    }
    let maps = maps.finish();
    let mut pools = ConstantPools::empty();
    for (id, data) in [(0, lists.to_data()), (u32::MAX, maps.to_data())] {
        let source = ty(data.data_type().clone(), false);
        let field = Arc::new(source.try_to_field("grouped_collection_source").unwrap());
        let pool = novarocks_constant_contract::ConstantPool::try_new(
            field,
            source,
            data,
            grouped_constant_policy(),
            novarocks_type_contract::CompilePhase::Validate,
            control,
        )
        .unwrap();
        pools.insert(ConstantPoolId::new(id), pool).unwrap();
    }
    pools
}
fn grouped_reference(pool: u32, target: usize) -> ConstantReference {
    ConstantReference {
        pool: ConstantPoolId::new(pool),
        ordinal: u32::try_from(target + 1).unwrap(),
    }
}
fn grouped_writer_fragment(
    fixture: GroupedWriterFixture,
    fixture_constants: &mut crate::tests::constant_fixture::ConstantFixture,
) -> Result<Fragment, PlanConstructionError> {
    grouped_writer_fragment_with_sources(fixture, fixture_constants).map(|(fragment, _)| fragment)
}
// This helper exercises structure first, then the original mandatory observed
// constant consumer. It is not a complete FragmentPackage or runtime fixture.
fn grouped_writer_fragment_with_sources(
    fixture: GroupedWriterFixture,
    fixture_constants: &mut crate::tests::constant_fixture::ConstantFixture,
) -> Result<(Fragment, ConstantPools), PlanConstructionError> {
    use std::sync::Arc;

    use arrow_schema::{Field, Fields};

    const WRITE_RELATION_COLUMN_COUNT: usize = 4;
    const WRITE_RELATION_TARGET_INDEX: usize = 1;
    const ROOT_WRITE_RESULT_TARGET_INDEX: usize = 1;
    const ROOT_WRITE_RESULT_INPUT_FIELDS_INDEX: usize = 4;
    const ROOT_WRITE_RESULT_BLOB_TYPE_INDEX: usize = 5;
    const ROOT_WRITE_RESULT_BODY_INDEX: usize = 6;
    const ROOT_WRITE_RESULT_PROPERTIES_INDEX: usize = 7;
    const WRITER_MULTIPLEX_SCHEMA_REVISION: u32 = 1;
    const ROOT_WRITE_RESULT_SCHEMA_REVISION: u32 = 2;

    let control = GroupedConstantControl;
    let mut pools = grouped_collection_pools(fixture, &control);
    let mut builder = FragmentBuilder::new(FragmentId::new(103));
    let input = builder.reserve_node_id().unwrap();
    let finish = builder.reserve_node_id().unwrap();
    let writer_fields = [
        ("kind", DataType::Int8, false),
        ("write_target_ordinal", DataType::Int32, false),
        ("row_count", DataType::Int64, true),
        ("commit_fragment", DataType::Binary, true),
        ("shared_statistics", DataType::Binary, true),
    ];
    let input_fields = writer_fields
        .into_iter()
        .enumerate()
        .map(|(ordinal, (name, data_type, nullable))| {
            let value_type = ty(data_type, nullable);
            let value = builder
                .add_value(
                    value_type.clone(),
                    ValueOrigin::NodeOutput {
                        node: input,
                        output_ordinal: u32::try_from(ordinal).unwrap(),
                    },
                )
                .unwrap();
            WriterRelationField {
                value,
                name: name.into(),
                ty: value_type,
                role: writer_schema_role(ordinal),
            }
        })
        .collect::<Vec<_>>();
    builder
        .insert_node_unchecked(PhysicalNode {
            expressions: None,
            id: input,
            inputs: Box::default(),
            required_inputs: Box::default(),
            output_properties: PhysicalProperties {
                distribution: Distribution::Singleton,
                row_multiplicity: RowMultiplicity::SingleCopy,
                ordering: Box::default(),
            },
            output: OutputPort {
                node: input,
                columns: input_fields.iter().map(|field| field.value).collect(),
            },
            kind: NodeKind::Values {
                rows: Box::default(),
            },
        })
        .unwrap();

    let input_item = Arc::new(Field::new("item", DataType::Int32, false));
    let property_entries = Arc::new(Field::new(
        "entries",
        DataType::Struct(Fields::from(vec![
            Field::new("key", DataType::Utf8, false),
            Field::new("value", DataType::Utf8, false),
        ])),
        false,
    ));
    let root_fields = [
        ("kind", DataType::Int8, false),
        ("write_target_ordinal", DataType::Int32, true),
        ("row_count", DataType::Int64, true),
        ("commit_fragment", DataType::Binary, true),
        ("input_fields", DataType::List(input_item), true),
        ("blob_type", DataType::Utf8, true),
        ("body", DataType::Binary, true),
        ("properties", DataType::Map(property_entries, false), true),
        ("requested", DataType::Int64, true),
        ("matched", DataType::Int64, true),
        ("insufficient_keys", DataType::Int64, true),
        (
            "insufficient_fingerprint",
            DataType::FixedSizeBinary(16),
            true,
        ),
    ];
    let output_fields = root_fields
        .into_iter()
        .enumerate()
        .map(|(ordinal, (name, data_type, nullable))| {
            let value_type = ty(data_type, nullable);
            let value = builder
                .add_value(
                    value_type.clone(),
                    ValueOrigin::WriterDerived {
                        writer_node: finish,
                        kind: match writer_schema_role(ordinal) {
                            WriterRelationFieldRole::TargetOrdinal => {
                                if matches!(fixture, GroupedWriterFixture::PassthroughOriginDrift) {
                                    WriterDerivedKind::AffectedRows
                                } else {
                                    WriterDerivedKind::WriteTargetOrdinal
                                }
                            }
                            WriterRelationFieldRole::RowCount => WriterDerivedKind::AffectedRows,
                            WriterRelationFieldRole::CommitFragment => {
                                WriterDerivedKind::CommitFragment
                            }
                            WriterRelationFieldRole::Kind => WriterDerivedKind::RelationKind,
                            WriterRelationFieldRole::Auxiliary => {
                                WriterDerivedKind::RelationAuxiliary
                            }
                        },
                    },
                )
                .unwrap();
            WriterRelationField {
                value,
                name: name.into(),
                ty: value_type,
                role: writer_schema_role(ordinal),
            }
        })
        .collect::<Vec<_>>();
    let grouping_output = builder
        .add_value(
            ty(DataType::Int32, false),
            ValueOrigin::WriterDerived {
                writer_node: finish,
                kind: WriterDerivedKind::GroupingKey,
            },
        )
        .unwrap();
    let shared_final_output = builder
        .add_value(
            ty(DataType::Binary, true),
            ValueOrigin::WriterDerived {
                writer_node: finish,
                kind: WriterDerivedKind::RelationAuxiliary,
            },
        )
        .unwrap();
    let shared_state_input = input_fields[WRITE_RELATION_COLUMN_COUNT].value;
    let final_aggregate = WriterAggregateCall {
        input: if matches!(fixture, GroupedWriterFixture::AggregateInputDrift) {
            shared_final_output
        } else {
            shared_state_input
        },
        binding: AggregateBinding {
            function: BoundFunction {
                legacy_metadata: Some(crate::LegacyBindingMetadata {
                    semantic_parameters: Box::default(),
                    volatility: FunctionVolatility::Immutable,
                    argument_evaluation: FunctionArgumentEvaluation::Eager,
                    failure_behavior: FunctionFailureBehavior::Propagate,
                    intrinsic_row_error:
                        novarocks_type_contract::FunctionIntrinsicRowError::NotRowEvaluated,
                }),
                function_id: FunctionId::try_new("builtin/test_statistics/v1").unwrap(),
                overload: FunctionOverloadId::try_new("i64-to-binary").unwrap(),
                kind: FunctionKind::Aggregate,
                argument_types: if matches!(fixture, GroupedWriterFixture::MultiArgumentBinding) {
                    novarocks_type_contract::TypedFactSlice::from_pure_boxed(Box::from([
                        FunctionArgumentType::Value(ty(DataType::Int64, true)),
                        FunctionArgumentType::Value(ty(DataType::Int64, true)),
                    ]))
                } else {
                    novarocks_type_contract::TypedFactSlice::from_pure_boxed(Box::from([
                        FunctionArgumentType::Value(ty(DataType::Int64, true)),
                    ]))
                },
                result_type: ty(DataType::Binary, true),
            },
            phase: AggregatePhase::Final {
                sequence: AggregateSequenceId::new(1),
            },
            logical_argument_count: if matches!(fixture, GroupedWriterFixture::MultiArgumentBinding)
            {
                2
            } else {
                1
            },
            merge_state: Some(crate::AggregateMergeBinding {
                state_interpretation: None,
                state_argument_contract:
                    novarocks_type_contract::AggregateStateArgumentContract::ExactSignature,
                intermediate_type: ty(DataType::Binary, true),
                state_format: AggregateStateFormatId::try_new("test_statistics/state-v1").unwrap(),
            }),
        },
        output: shared_final_output,
    };
    let mut final_aggregates = vec![final_aggregate];
    if matches!(fixture, GroupedWriterFixture::UnmappedFinalOutput) {
        let mut extra = final_aggregates[0].clone();
        extra.output = builder
            .add_value(
                ty(DataType::Binary, true),
                ValueOrigin::WriterDerived {
                    writer_node: finish,
                    kind: WriterDerivedKind::RelationAuxiliary,
                },
            )
            .unwrap();
        final_aggregates.push(extra);
    }
    let mut mappings = Vec::new();
    for target in 0..if matches!(
        fixture,
        GroupedWriterFixture::MissingTarget | GroupedWriterFixture::SingleStatisticsTarget
    ) {
        1
    } else {
        2
    } {
        let scalar_constant = if matches!(fixture, GroupedWriterFixture::NonLiteralScalar) {
            // A valid, closed, non-literal scalar isolates the grouped-Unpivot
            // constant-only law without borrowing this node's own output.
            let ty = output_fields[ROOT_WRITE_RESULT_BLOB_TYPE_INDEX].ty.clone();
            let literal = builder
                .define(
                    finish,
                    ty.clone(),
                    fixture_constants.utf8("statistics", &ty),
                )
                .unwrap();
            builder
                .define(
                    finish,
                    ty,
                    ExprKind::Cast {
                        cast_mode: novarocks_type_contract::TrinoCastMode::Implicit,
                        expr: literal,
                        target: DataType::Utf8,
                    },
                )
                .unwrap()
        } else if matches!(fixture, GroupedWriterFixture::MismatchedValueOutputType) {
            builder
                .define(
                    finish,
                    (ty(DataType::Binary, false)).clone(),
                    fixture_constants.binary(
                        &(format!("target-{target}-statistics").into_bytes()),
                        &(ty(DataType::Binary, false)),
                    ),
                )
                .unwrap()
        } else {
            builder
                .define(
                    finish,
                    (ty(DataType::Utf8, false)).clone(),
                    fixture_constants.utf8(
                        &(format!("target-{target}-statistics")),
                        &(ty(DataType::Utf8, false)),
                    ),
                )
                .unwrap()
        };
        let scalar_constant = builder.root_definition(
            finish,
            scalar_constant,
            novarocks_type_contract::EvaluationDemand::Value,
            crate::RootScope::Port(0),
        );
        let mut constants = vec![
            if matches!(fixture, GroupedWriterFixture::WrongConstantType) {
                UnpivotConstant::Utf8Map(grouped_reference(u32::MAX, target))
            } else {
                UnpivotConstant::Int32List(grouped_reference(0, target))
            },
            UnpivotConstant::Scalar(scalar_constant),
            UnpivotConstant::Utf8Map(grouped_reference(u32::MAX, target)),
        ];
        if matches!(fixture, GroupedWriterFixture::UncoveredAuxiliaryOutput) {
            constants.pop();
        }
        mappings.push(WriterGroupedUnpivotMapping {
            write_target_ordinal: write_target_ordinal(u32::try_from(target).unwrap()),
            input: if matches!(fixture, GroupedWriterFixture::NonFinalInput) {
                shared_state_input
            } else {
                shared_final_output
            },
            constants: constants.into_boxed_slice(),
        });
    }
    if matches!(fixture, GroupedWriterFixture::DuplicateMapping) {
        let mut repeated = mappings[0].clone();
        for constant in &mut repeated.constants {
            if let UnpivotConstant::Scalar(root) = constant {
                let definition = builder.construction_unit(finish).unwrap().roots()
                    [root.get() as usize]
                    .definition;
                *root = builder.root_definition(
                    finish,
                    definition,
                    novarocks_type_contract::EvaluationDemand::Value,
                    crate::RootScope::Port(0),
                );
            }
        }
        mappings.insert(1, repeated);
    }
    let value_output = if matches!(fixture, GroupedWriterFixture::MismatchedValueOutputType) {
        output_fields[ROOT_WRITE_RESULT_BLOB_TYPE_INDEX].value
    } else {
        output_fields[ROOT_WRITE_RESULT_BODY_INDEX].value
    };
    let mut literal_outputs = if matches!(fixture, GroupedWriterFixture::MismatchedValueOutputType)
    {
        vec![
            output_fields[ROOT_WRITE_RESULT_INPUT_FIELDS_INDEX].value,
            output_fields[ROOT_WRITE_RESULT_BODY_INDEX].value,
            output_fields[ROOT_WRITE_RESULT_PROPERTIES_INDEX].value,
        ]
    } else {
        vec![
            output_fields[ROOT_WRITE_RESULT_INPUT_FIELDS_INDEX].value,
            output_fields[ROOT_WRITE_RESULT_BLOB_TYPE_INDEX].value,
            output_fields[ROOT_WRITE_RESULT_PROPERTIES_INDEX].value,
        ]
    };
    if matches!(fixture, GroupedWriterFixture::OverlappingOutputRoles) {
        literal_outputs[0] = value_output;
    } else if matches!(fixture, GroupedWriterFixture::UncoveredAuxiliaryOutput) {
        literal_outputs.pop();
    }
    let grouped_unpivot = WriterGroupedUnpivotSpec {
        statistics_target_ordinals: if matches!(
            fixture,
            GroupedWriterFixture::SingleStatisticsTarget
        ) {
            Box::from([write_target_ordinal(0)])
        } else {
            Box::from([write_target_ordinal(0), write_target_ordinal(1)])
        },
        grouping_input: input_fields[WRITE_RELATION_TARGET_INDEX].value,
        grouping_output,
        passthrough_output: output_fields[ROOT_WRITE_RESULT_TARGET_INDEX].value,
        value_output,
        literal_outputs: literal_outputs.into_boxed_slice(),
        mappings: mappings.into_boxed_slice(),
        max_output_rows: match fixture {
            GroupedWriterFixture::WideBatchBounds => (1 << 30) + 1,
            GroupedWriterFixture::ZeroBatchRows => 0,
            _ => 4096,
        },
        max_output_bytes: match fixture {
            GroupedWriterFixture::WideBatchBounds => (1 << 30) + 1,
            GroupedWriterFixture::ZeroBatchBytes => 0,
            _ => 64 * 1024,
        },
    };
    let mut finish_input_fields = input_fields.clone();
    if matches!(fixture, GroupedWriterFixture::InputSchemaDrift) {
        finish_input_fields.swap(0, 1);
    }
    if matches!(fixture, GroupedWriterFixture::GroupingRoleDrift) {
        finish_input_fields[WRITE_RELATION_TARGET_INDEX].role = WriterRelationFieldRole::Auxiliary;
    }
    let output = OutputPort {
        node: finish,
        columns: output_fields.iter().map(|field| field.value).collect(),
    };
    builder
        .insert_node_unchecked(PhysicalNode {
            expressions: None,
            id: finish,
            inputs: Box::from([input]),
            required_inputs: Box::from([PhysicalProperties {
                distribution: Distribution::Singleton,
                row_multiplicity: RowMultiplicity::SingleCopy,
                ordering: Box::default(),
            }]),
            output_properties: PhysicalProperties {
                distribution: Distribution::Singleton,
                row_multiplicity: RowMultiplicity::SingleCopy,
                ordering: Box::default(),
            },
            output,
            kind: NodeKind::TableFinish(WriterFinishSpec {
                count_mode: crate::FinishCountMode::WriterReported,
                inputs: crate::FinishInputs {
                    writer_results: 0,
                    summaries: Default::default(),
                },
                summaries: Default::default(),
                expected_target_ordinals: Box::from([
                    write_target_ordinal(0),
                    write_target_ordinal(1),
                ]),
                input_schema: WriterRelationSchema {
                    revision: WRITER_MULTIPLEX_SCHEMA_REVISION,
                    fields: finish_input_fields.into_boxed_slice(),
                },
                output_schema: WriterRelationSchema {
                    revision: ROOT_WRITE_RESULT_SCHEMA_REVISION,
                    fields: output_fields.into_boxed_slice(),
                },
                final_aggregates: final_aggregates.into_boxed_slice(),
                grouped_unpivot: if matches!(fixture, GroupedWriterFixture::MissingGroupedUnpivot) {
                    None
                } else {
                    Some(grouped_unpivot)
                },
            }),
        })
        .unwrap();
    let fragment = builder.finish_fixture_structure(
        finish,
        FragmentSink::Noop,
        dop(),
        crate::StagePlacementPolicy::Singleton,
    )?;
    let fragment =
        super::original_call_requests::with_original_relational_requests(fragment, &control);
    let fragment = super::unit_fixture::with_immutable_relation_claims(fragment);
    crate::validate_fragment_definition(&fragment)?;
    for (id, pool) in fixture_constants.for_fragment(&fragment).entries() {
        pools.insert(*id, pool.clone()).unwrap();
    }
    crate::constants::validate_fragment_constants_observed(&fragment, &pools, true, &control)?;
    Ok((fragment, pools))
}

#[test]
fn writer_grouped_unpivot_allows_a_write_target_without_statistics() {
    let mut fixture_constants = crate::tests::constant_fixture::ConstantFixture::new();
    let fragment = grouped_writer_fragment(
        GroupedWriterFixture::SingleStatisticsTarget,
        &mut fixture_constants,
    )
    .unwrap();
    let NodeKind::TableFinish(finish) = &fragment.nodes()[&fragment.root()].kind else {
        panic!("expected a table finish node");
    };
    let unpivot = finish.grouped_unpivot.as_ref().unwrap();
    assert_eq!(
        finish.expected_target_ordinals.as_ref(),
        [write_target_ordinal(0), write_target_ordinal(1)]
    );
    assert_eq!(
        unpivot.statistics_target_ordinals.as_ref(),
        [write_target_ordinal(0)]
    );
    assert_eq!(unpivot.mappings.len(), 1);
}

#[test]
fn writer_grouped_unpivot_keeps_target_local_mappings_for_a_shared_aggregate_channel() {
    let mut fixture_constants = crate::tests::constant_fixture::ConstantFixture::new();
    let (fragment, pools) = grouped_writer_fragment_with_sources(
        GroupedWriterFixture::SharedChannel,
        &mut fixture_constants,
    )
    .unwrap();
    let NodeKind::TableFinish(finish) = &fragment.nodes()[&fragment.root()].kind else {
        panic!("expected a table finish node");
    };
    let unpivot = finish.grouped_unpivot.as_ref().unwrap();
    assert_eq!(finish.final_aggregates.len(), 1);
    assert_eq!(unpivot.mappings.len(), 2);
    assert_eq!(
        unpivot.mappings[0].write_target_ordinal,
        write_target_ordinal(0)
    );
    assert_eq!(
        unpivot.mappings[1].write_target_ordinal,
        write_target_ordinal(1)
    );
    assert_eq!(unpivot.mappings[0].input, unpivot.mappings[1].input);
    assert_ne!(unpivot.mappings[0].constants, unpivot.mappings[1].constants);
    assert!(fragment.values()[&unpivot.passthrough_output].ty.nullable());
    assert!(!fragment.values()[&unpivot.grouping_output].ty.nullable());

    let control = GroupedConstantControl;
    let mut work = novarocks_type_contract::CompileCheckpoints::try_new(
        &control,
        novarocks_type_contract::CompilePhase::Validate,
    )
    .unwrap();
    for (target, expected) in [11, 12].into_iter().enumerate() {
        let UnpivotConstant::Int32List(reference) = unpivot.mappings[target].constants[0] else {
            panic!("selected list source");
        };
        assert_eq!(reference, grouped_reference(0, target));
        let selected = pools.resolve_source_observed(reference, &mut work).unwrap();
        work.flush().unwrap();
        let view = selected
            .int32_list_observed(novarocks_type_contract::CompilePhase::Validate, &control)
            .unwrap()
            .unwrap();
        work.flush().unwrap();
        assert_eq!(view.len(), 1);
        assert_eq!(view.item_observed(0, &mut work).unwrap(), Some(expected));
        assert_eq!(selected.ordinal(), u32::try_from(target + 1).unwrap());
        assert!(!selected.value_type().nullable());
        let UnpivotConstant::Utf8Map(reference) = unpivot.mappings[target].constants[2] else {
            panic!("selected map source");
        };
        assert_eq!(reference, grouped_reference(u32::MAX, target));
        let selected = pools.resolve_source_observed(reference, &mut work).unwrap();
        work.flush().unwrap();
        let view = selected
            .utf8_map_observed(novarocks_type_contract::CompilePhase::Validate, &control)
            .unwrap()
            .unwrap();
        work.flush().unwrap();
        assert!(view.is_empty());
    }
    work.finish().unwrap();
}

#[test]
fn writer_grouped_unpivot_requires_every_expected_target() {
    let mut fixture_constants = crate::tests::constant_fixture::ConstantFixture::new();
    let error =
        grouped_writer_fragment(GroupedWriterFixture::MissingTarget, &mut fixture_constants)
            .unwrap_err()
            .to_string();
    assert!(error.contains("writer grouped Unpivot mappings do not cover every statistics target"));
}

#[test]
fn writer_grouped_unpivot_cannot_expand_an_intermediate_input_as_a_final_result() {
    let mut fixture_constants = crate::tests::constant_fixture::ConstantFixture::new();
    let error =
        grouped_writer_fragment(GroupedWriterFixture::NonFinalInput, &mut fixture_constants)
            .unwrap_err()
            .to_string();
    assert!(error.contains("writer grouped Unpivot mapping input is not a final aggregate output"));
}

#[test]
fn writer_grouped_unpivot_cannot_drop_a_declared_final_aggregate_output() {
    let mut fixture_constants = crate::tests::constant_fixture::ConstantFixture::new();
    let error = grouped_writer_fragment(
        GroupedWriterFixture::UnmappedFinalOutput,
        &mut fixture_constants,
    )
    .unwrap_err()
    .to_string();
    assert!(
        error.contains("writer grouped Unpivot mappings do not cover every final aggregate output")
    );
}

#[test]
fn writer_grouped_unpivot_constants_must_match_the_root_relation_field_types() {
    let mut fixture_constants = crate::tests::constant_fixture::ConstantFixture::new();
    let error = grouped_writer_fragment(
        GroupedWriterFixture::WrongConstantType,
        &mut fixture_constants,
    )
    .unwrap_err()
    .to_string();
    assert!(error.contains("writer grouped Unpivot constant type differs from its literal output"));
}

#[test]
fn writer_final_aggregates_require_a_grouped_unpivot_contract() {
    let mut fixture_constants = crate::tests::constant_fixture::ConstantFixture::new();
    let error = grouped_writer_fragment(
        GroupedWriterFixture::MissingGroupedUnpivot,
        &mut fixture_constants,
    )
    .unwrap_err()
    .to_string();
    assert!(error.contains(
        "table finish final aggregates and grouped Unpivot must be both absent or both present"
    ));
}

#[test]
fn writer_grouped_unpivot_rejects_a_duplicate_target_input_pair() {
    let mut fixture_constants = crate::tests::constant_fixture::ConstantFixture::new();
    let error = grouped_writer_fragment(
        GroupedWriterFixture::DuplicateMapping,
        &mut fixture_constants,
    )
    .unwrap_err()
    .to_string();
    assert!(error.contains("writer grouped Unpivot repeats a target and aggregate output mapping"));
}

#[test]
fn writer_grouped_unpivot_scalar_constants_must_be_literals() {
    let mut fixture_constants = crate::tests::constant_fixture::ConstantFixture::new();
    let error = grouped_writer_fragment(
        GroupedWriterFixture::NonLiteralScalar,
        &mut fixture_constants,
    )
    .unwrap_err()
    .to_string();
    assert!(error.contains("writer grouped Unpivot constant type differs from its literal output"));
}

#[test]
fn writer_grouped_unpivot_value_output_type_must_match_the_final_aggregate() {
    let mut fixture_constants = crate::tests::constant_fixture::ConstantFixture::new();
    let error = grouped_writer_fragment(
        GroupedWriterFixture::MismatchedValueOutputType,
        &mut fixture_constants,
    )
    .unwrap_err()
    .to_string();
    assert!(error.contains("writer grouped Unpivot aggregate type differs from its value output"));
}

#[test]
fn writer_grouped_unpivot_value_and_literal_roles_cannot_overlap() {
    let mut fixture_constants = crate::tests::constant_fixture::ConstantFixture::new();
    let error = grouped_writer_fragment(
        GroupedWriterFixture::OverlappingOutputRoles,
        &mut fixture_constants,
    )
    .unwrap_err()
    .to_string();
    assert!(error.contains(
        "writer grouped Unpivot roles do not exactly cover distinct auxiliary finish fields"
    ));
}

#[test]
fn writer_grouped_unpivot_roles_must_cover_every_auxiliary_output() {
    let mut fixture_constants = crate::tests::constant_fixture::ConstantFixture::new();
    let error = grouped_writer_fragment(
        GroupedWriterFixture::UncoveredAuxiliaryOutput,
        &mut fixture_constants,
    )
    .unwrap_err()
    .to_string();
    assert!(error.contains(
        "writer grouped Unpivot roles do not exactly cover distinct auxiliary finish fields"
    ));
}

#[test]
fn writer_grouped_unpivot_map_keys_must_be_non_empty() {
    let mut fixture_constants = crate::tests::constant_fixture::ConstantFixture::new();
    let error = grouped_writer_fragment(GroupedWriterFixture::EmptyMapKey, &mut fixture_constants)
        .unwrap_err();
    assert_eq!(
        error,
        PlanConstructionError::Constants(ConstantReferenceError::InvalidConsumer(
            "unpivot map keys must be non-empty and strictly increasing",
        ))
    );
}

#[test]
fn writer_grouped_unpivot_map_keys_must_be_strictly_ordered() {
    let mut fixture_constants = crate::tests::constant_fixture::ConstantFixture::new();
    let error = grouped_writer_fragment(
        GroupedWriterFixture::UnsortedMapKeys,
        &mut fixture_constants,
    )
    .unwrap_err();
    assert_eq!(
        error,
        PlanConstructionError::Constants(ConstantReferenceError::InvalidConsumer(
            "unpivot map keys must be non-empty and strictly increasing",
        ))
    );
}

#[test]
fn writer_grouped_unpivot_map_keys_must_be_unique() {
    let mut fixture_constants = crate::tests::constant_fixture::ConstantFixture::new();
    let error = grouped_writer_fragment(
        GroupedWriterFixture::DuplicateMapKey,
        &mut fixture_constants,
    )
    .unwrap_err();
    assert_eq!(
        error,
        PlanConstructionError::Constants(ConstantReferenceError::InvalidConsumer(
            "unpivot map keys must be non-empty and strictly increasing",
        ))
    );
}

#[test]
fn table_finish_input_schema_must_equal_its_exact_child_port() {
    let mut fixture_constants = crate::tests::constant_fixture::ConstantFixture::new();
    let error = grouped_writer_fragment(
        GroupedWriterFixture::InputSchemaDrift,
        &mut fixture_constants,
    )
    .unwrap_err()
    .to_string();
    assert!(error.contains("table finish input schema differs from its exact child output"));
}

#[test]
fn table_finish_aggregate_input_must_come_from_its_exact_child_port() {
    let mut fixture_constants = crate::tests::constant_fixture::ConstantFixture::new();
    let error = grouped_writer_fragment(
        GroupedWriterFixture::AggregateInputDrift,
        &mut fixture_constants,
    )
    .unwrap_err()
    .to_string();
    assert!(error.contains("table finish aggregate input is absent from its exact child output"));
}

#[test]
fn writer_aggregate_single_input_carrier_rejects_multi_argument_bindings() {
    let mut fixture_constants = crate::tests::constant_fixture::ConstantFixture::new();
    let error = grouped_writer_fragment(
        GroupedWriterFixture::MultiArgumentBinding,
        &mut fixture_constants,
    )
    .unwrap_err()
    .to_string();
    assert!(error.contains("writer aggregate carrier supports exactly one logical argument"));
}

#[test]
fn writer_grouped_unpivot_grouping_input_must_have_the_target_ordinal_role() {
    let mut fixture_constants = crate::tests::constant_fixture::ConstantFixture::new();
    let error = grouped_writer_fragment(
        GroupedWriterFixture::GroupingRoleDrift,
        &mut fixture_constants,
    )
    .unwrap_err()
    .to_string();
    assert!(
        error.contains(
            "writer grouped Unpivot grouping input is not the finish target ordinal field"
        )
    );
}

#[test]
fn writer_grouped_unpivot_passthrough_must_be_owned_as_the_target_ordinal() {
    let mut fixture_constants = crate::tests::constant_fixture::ConstantFixture::new();
    let error = grouped_writer_fragment(
        GroupedWriterFixture::PassthroughOriginDrift,
        &mut fixture_constants,
    )
    .unwrap_err()
    .to_string();
    assert!(error.contains(
        "writer grouped Unpivot passthrough output is not this finish node's target ordinal"
    ));
}

#[test]
fn writer_grouped_unpivot_keeps_positive_batch_bounds_without_a_shape_ceiling() {
    let mut fixture_constants = crate::tests::constant_fixture::ConstantFixture::new();
    grouped_writer_fragment(
        GroupedWriterFixture::WideBatchBounds,
        &mut fixture_constants,
    )
    .unwrap();
    for fixture in [
        GroupedWriterFixture::ZeroBatchRows,
        GroupedWriterFixture::ZeroBatchBytes,
    ] {
        let error = grouped_writer_fragment(fixture, &mut fixture_constants)
            .unwrap_err()
            .to_string();
        assert!(error.contains("unpivot row/byte bounds are zero"));
    }
}

#[test]
fn writer_grouped_unpivot_accepts_nested_literal_collections_in_the_package_envelope() {
    let mut fixture_constants = crate::tests::constant_fixture::ConstantFixture::new();
    grouped_writer_fragment(
        GroupedWriterFixture::WideNestedLiteral,
        &mut fixture_constants,
    )
    .unwrap();
}

#[test]
fn writer_grouped_unpivot_source_gate_preserves_each_original_control_and_ordinary_tail() {
    let mut fixture_constants = crate::tests::constant_fixture::ConstantFixture::new();
    use novarocks_type_contract::{CompileControlError, CompilePhase, PureCompileControl};
    use std::sync::Mutex;
    struct Control {
        trace: Mutex<Vec<(CompilePhase, u32)>>,
        refusal: Option<(usize, CompileControlError)>,
    }
    impl PureCompileControl for Control {
        fn checkpoint(&self, phase: CompilePhase, units: u32) -> Result<(), CompileControlError> {
            assert_eq!(phase, CompilePhase::Validate);
            assert!(units <= 256);
            let mut trace = self.trace.lock().unwrap();
            let at = trace.len();
            if let Some((stop, _)) = self.refusal {
                assert!(at <= stop, "callback after original refusal");
            }
            trace.push((phase, units));
            match self.refusal.clone() {
                Some((stop, cause)) if stop == at => Err(cause),
                _ => Ok(()),
            }
        }
    }
    let (fragment, pools) = grouped_writer_fragment_with_sources(
        GroupedWriterFixture::SharedChannel,
        &mut fixture_constants,
    )
    .unwrap();
    let mut parts = fragment.clone().into_parts();
    let NodeKind::TableFinish(finish) = &mut parts.nodes.get_mut(&fragment.root()).unwrap().kind
    else {
        unreachable!()
    };
    let UnpivotConstant::Int32List(reference) =
        &mut finish.grouped_unpivot.as_mut().unwrap().mappings[0].constants[0]
    else {
        unreachable!()
    };
    reference.pool = ConstantPoolId::new(42);
    let missing: Fragment = parts.into();
    for (source, ordinary) in [(&fragment, false), (&missing, true)] {
        let baseline = Control {
            trace: Mutex::default(),
            refusal: None,
        };
        let result =
            crate::constants::validate_fragment_constants_observed(source, &pools, true, &baseline);
        if ordinary {
            assert_eq!(
                result,
                Err(ConstantReferenceError::Table(
                    novarocks_constant_contract::ConstantTableError::MissingPool(
                        ConstantPoolId::new(42)
                    )
                ))
            );
        } else {
            result.unwrap();
        }
        let trace = baseline.trace.lock().unwrap().clone();
        assert!(trace.len() >= 2);
        for at in 0..trace.len() {
            for cause in [
                CompileControlError::Cancelled,
                CompileControlError::DeadlineExceeded,
                CompileControlError::ResourceExhausted,
            ] {
                let refusal = Control {
                    trace: Mutex::default(),
                    refusal: Some((at, cause.clone())),
                };
                assert_eq!(
                    crate::constants::validate_fragment_constants_observed(
                        source, &pools, true, &refusal
                    ),
                    Err(ConstantReferenceError::Control(cause))
                );
                assert_eq!(*refusal.trace.lock().unwrap(), trace[..=at]);
            }
        }
    }
}

#[test]
fn package_parameter_closure_includes_writer_final_state_calls() {
    let mut fixture_constants = crate::tests::constant_fixture::ConstantFixture::new();
    use novarocks_type_contract::{
        ArgumentControl, CallEffects, CallProofScope, CompileControlError, CompilePhase,
        FunctionInstanceState, FunctionNullBehavior, ObservableEffects, PureCompileControl,
        RelationCallId, RelationEffectContext, SemanticParameterError, SemanticParameterId,
        SemanticParameterKey, SemanticParameterProjectionError, SemanticParameterRef,
        SemanticParameterValue, SemanticParameters,
    };
    struct Control;
    impl PureCompileControl for Control {
        fn checkpoint(&self, _: CompilePhase, _: u32) -> Result<(), CompileControlError> {
            Ok(())
        }
    }
    let fragment =
        grouped_writer_fragment(GroupedWriterFixture::SharedChannel, &mut fixture_constants)
            .unwrap();
    let reference = SemanticParameterRef {
        id: SemanticParameterId::new(u32::MAX),
        expected_key: SemanticParameterKey::TimeZone,
    };
    // This is a real checked writer definition. Complete occurrence claims
    // remain independent of its legacy binding metadata and are not an owner
    // authentication receipt or a fabricated writer-cut package.
    let site = PhysicalCallSite::WriterFinal {
        node: fragment.root(),
        call: 0,
    };
    let call = FrozenPhysicalCall {
        materialized_writer_input: Some(RelationEffectContext::materialized_input(
            RelationCallId::new(u32::MAX),
        )),
        decimal_overflow_policy: novarocks_type_contract::DecimalOverflowPolicy::OutputNull,
        site,
        context: RelationEffectContext::call(RelationCallId::new(u32::MAX)),
        effects: CallEffects {
            value_stability: FunctionVolatility::Stable,
            own_row_error: FunctionIntrinsicRowError::NotRowEvaluated,
            failure_behavior: FunctionFailureBehavior::Propagate,
            null_behavior: FunctionNullBehavior::CalledOnNull,
            argument_control: ArgumentControl::Aggregate,
            instance_state: FunctionInstanceState::AggregateInstance,
            observable_effects: ObservableEffects::NONE,
            environment: Box::from([reference]),
            proof_scope: CallProofScope::Unconditional,
        },
    };
    let calls = FrozenFragmentCalls::try_new(&fragment, vec![call.clone()], &Control).unwrap();
    let NodeKind::TableFinish(finish) = &fragment.nodes()[&fragment.root()].kind else {
        unreachable!()
    };
    let Some(PhysicalCallBinding::Aggregate(binding)) = calls.binding(&fragment, site) else {
        unreachable!()
    };
    assert!(std::ptr::eq(binding, &finish.final_aggregates[0].binding));
    assert!(
        binding
            .function
            .legacy_metadata
            .as_ref()
            .unwrap()
            .semantic_parameters
            .is_empty()
    );
    assert_eq!(
        calls.parameter_references().collect::<Vec<_>>(),
        vec![reference]
    );
    let mut wrong_site = call;
    wrong_site.site = PhysicalCallSite::WriterPartial {
        node: fragment.root(),
        call: 0,
    };
    assert_eq!(
        FrozenFragmentCalls::try_new(&fragment, vec![wrong_site], &Control),
        Err(FrozenCallError::MissingSite(site))
    );
    let required = SemanticParameters::try_new([(
        reference.id,
        SemanticParameterValue::TimeZone(
            novarocks_type_contract::TimeZoneKey::parse("UTC").unwrap(),
        ),
    )])
    .unwrap();
    let parameters = SemanticParameters::try_new([
        (
            reference.id,
            SemanticParameterValue::TimeZone(
                novarocks_type_contract::TimeZoneKey::parse("UTC").unwrap(),
            ),
        ),
        (
            SemanticParameterId::new(0),
            SemanticParameterValue::StatementStartUtc(
                novarocks_type_contract::StatementStartUtc::try_new(1, 0).unwrap(),
            ),
        ),
    ])
    .unwrap();
    assert_eq!(
        parameters
            .project_observed(
                calls.parameter_references(),
                CompilePhase::Validate,
                &Control
            )
            .unwrap(),
        required
    );
    assert_eq!(
        SemanticParameters::default().project_observed(
            calls.parameter_references(),
            CompilePhase::Validate,
            &Control
        ),
        Err(SemanticParameterProjectionError::Parameter(
            SemanticParameterError::MissingId(reference.id)
        ))
    );
    let wrong_key = SemanticParameters::try_new([(
        reference.id,
        SemanticParameterValue::StatementStartUtc(
            novarocks_type_contract::StatementStartUtc::try_new(1, 0).unwrap(),
        ),
    )])
    .unwrap();
    assert_eq!(
        wrong_key.project_observed(
            calls.parameter_references(),
            CompilePhase::Validate,
            &Control
        ),
        Err(SemanticParameterProjectionError::Parameter(
            SemanticParameterError::KeyMismatch(reference)
        ))
    );
}

// RF owner-local proof regressions: reuse the original complete aggregate
// sequence and validate both real publication boundaries. These tests own no
// service/input fixture and run with the existing short RF owner lane.
fn grouped_runtime_filter_parent_fixture(nullable: bool) -> (Fragment, RuntimeFilter) {
    let fragment =
        super::aggregate_sequence_contract::runtime_filter_grouped_utf8_fragment(nullable);
    let grouped = fragment
        .nodes()
        .values()
        .find(|n| {
            matches!(
                n.kind,
                NodeKind::TopN {
                    reduction: TopNReduction::GroupedStates { .. },
                    ..
                }
            )
        })
        .unwrap();
    let aggregate = &fragment.nodes()[&grouped.inputs[0]];
    let scan = &fragment.nodes()[&aggregate.inputs[0]];
    assert!(matches!(scan.kind, NodeKind::Scan { .. }));
    let NodeKind::Aggregate {
        group_by,
        calls,
        grouping: AggregateGrouping::Partial,
    } = &aggregate.kind
    else {
        panic!("original partial aggregate required")
    };
    let input = crate::expression_value(&fragment, aggregate.id, group_by[0].0).unwrap();
    let NodeKind::TopN {
        order_by,
        limit,
        offset,
        phase,
        reduction:
            TopNReduction::GroupedStates {
                calls: merged_calls,
                ..
            },
    } = &grouped.kind
    else {
        unreachable!()
    };
    let AggregatePhase::Partial { sequence } = calls[0].binding.phase else {
        unreachable!()
    };
    assert_eq!(
        merged_calls[0].binding.phase,
        AggregatePhase::Intermediate { sequence }
    );
    assert_ne!(merged_calls[0].output, calls[0].output);
    let TopNPhase::Partial {
        sequence: topn_sequence,
    } = phase
    else {
        unreachable!()
    };
    assert_ne!(
        sequence.get(),
        topn_sequence.get(),
        "separate identity domains"
    );
    let (_, mut filter) = aggregate_topn_filter();
    let RuntimeFilterDomain::Ordered { key, .. } = &mut filter.domain else {
        unreachable!()
    };
    key.ty = fragment.values()[&input].ty.clone();
    key.direction = order_by[0].direction;
    key.null_ordering = order_by[0].null_ordering;
    filter.producers[0].endpoint = RuntimeFilterEndpoint {
        fragment: fragment.id(),
        node: aggregate.id,
        values: Box::from([input]),
    };
    filter.producers[0].target = RuntimeFilterProducerTarget::AggregateTopNKey {
        group_key_ordinal: 0,
        topn: grouped.id,
        phase: *phase,
        order_key_ordinal: 0,
        limit: *limit,
        offset: *offset,
        direction: order_by[0].direction,
        null_ordering: order_by[0].null_ordering,
    };
    filter.consumers[0].endpoint = RuntimeFilterEndpoint {
        fragment: fragment.id(),
        node: scan.id,
        values: Box::from([input]),
    };
    let mut parts = fragment.into_parts();
    parts.runtime_filters = Box::from([filter.id]);
    (parts.into(), filter)
}

#[test]
fn runtime_filter_grouped_parent_accepts_exact_sequence_at_both_boundaries() {
    for nullable in [false, true] {
        let (fragment, filter) = grouped_runtime_filter_parent_fixture(nullable);
        let cuts = local_runtime_filter_cuts(&fragment, &filter);
        validate_fragment(&fragment, &cuts).unwrap();
        let mut builder = PlanBuilder::new(version());
        builder.add_fragment(fragment).unwrap();
        builder.add_runtime_filter(filter).unwrap();
        builder.finish_observed(&GroupedConstantControl).unwrap();
    }
}

#[test]
fn runtime_filter_grouped_parent_preserves_the_exact_frozen_witness_at_both_boundaries() {
    let (fragment, filter) = grouped_runtime_filter_parent_fixture(true);
    let mut wrong = filter.clone();
    let RuntimeFilterProducerTarget::AggregateTopNKey { phase, .. } =
        &mut wrong.producers[0].target
    else {
        unreachable!()
    };
    *phase = TopNPhase::Single;
    let mut reversed = filter;
    let RuntimeFilterProducerTarget::AggregateTopNKey { direction, .. } =
        &mut reversed.producers[0].target
    else {
        unreachable!()
    };
    *direction = SortDirection::Descending;
    for invalid in [wrong, reversed] {
        let cuts = local_runtime_filter_cuts(&fragment, &invalid);
        let cut_error = validate_fragment(&fragment, &cuts).unwrap_err();
        let mut builder = PlanBuilder::new(version());
        builder.add_fragment(fragment.clone()).unwrap();
        builder.add_runtime_filter(invalid).unwrap();
        let plan_error = builder
            .finish_observed(&GroupedConstantControl)
            .unwrap_err();
        for error in [cut_error.to_string(), plan_error.to_string()] {
            assert!(error.contains("runtime filter Aggregate TopN producer target does not match its exact group key"), "{error}");
        }
    }
}

#[test]
fn runtime_filter_grouped_parent_reuses_complete_type_state_and_work_proofs() {
    use crate::validation::{SemanticTraceWorkBudget, aggregate_topn_grouped_parent_matches};
    let (fragment, filter) = grouped_runtime_filter_parent_fixture(true);
    let aggregate = &fragment.nodes()[&filter.producers[0].endpoint.node];
    let RuntimeFilterProducerTarget::AggregateTopNKey { topn, .. } = filter.producers[0].target
    else {
        unreachable!()
    };
    let grouped = &fragment.nodes()[&topn];
    let mut budget = SemanticTraceWorkBudget::new(&PlanLimits::FROZEN);
    let initial = budget.remaining;
    assert!(aggregate_topn_grouped_parent_matches(
        &fragment,
        aggregate,
        grouped,
        &mut budget
    ));
    let used = initial - budget.remaining;
    assert!(used > 0);
    let mut exact = SemanticTraceWorkBudget::with_remaining(used);
    assert!(aggregate_topn_grouped_parent_matches(
        &fragment, aggregate, grouped, &mut exact
    ));
    assert_eq!(exact.remaining, 0);
    assert!(
        !aggregate_topn_grouped_parent_matches(&fragment, aggregate, grouped, &mut exact),
        "same caller budget cannot reset for another producer"
    );
    let mut short = SemanticTraceWorkBudget::with_remaining(used - 1);
    assert!(!aggregate_topn_grouped_parent_matches(
        &fragment, aggregate, grouped, &mut short
    ));
    let mut wrong_state = grouped.clone();
    let NodeKind::TopN {
        reduction: TopNReduction::GroupedStates { calls, .. },
        ..
    } = &mut wrong_state.kind
    else {
        unreachable!()
    };
    calls[0].binding.phase = AggregatePhase::Intermediate {
        sequence: AggregateSequenceId::new(999),
    };
    let mut wrong_parent = grouped.clone();
    wrong_parent.inputs = aggregate.inputs.clone();
    for invalid in [wrong_state, wrong_parent] {
        let mut budget = SemanticTraceWorkBudget::new(&PlanLimits::FROZEN);
        assert!(!aggregate_topn_grouped_parent_matches(
            &fragment,
            aggregate,
            &invalid,
            &mut budget
        ));
    }
    let NodeKind::Aggregate { group_by, .. } = &aggregate.kind else {
        unreachable!()
    };
    let mut parts = fragment.clone().into_parts();
    let definition = parts.values.get_mut(&group_by[0].1).unwrap();
    definition.ty = definition.ty.with_nullable(false).unwrap();
    let changed: Fragment = parts.into();
    let mut budget = SemanticTraceWorkBudget::new(&PlanLimits::FROZEN);
    assert!(
        !aggregate_topn_grouped_parent_matches(&changed, aggregate, grouped, &mut budget),
        "exact key nullability is not a physical layout guess"
    );
}

#[test]
fn runtime_filter_grouped_parent_observed_control_retains_every_first_refusal() {
    use novarocks_type_contract::owned_resources::layout::LayoutResourceError;
    use novarocks_type_contract::{
        CompileCheckpoints, CompileControlError, CompilePhase, PureCompileControl,
    };
    use std::sync::Mutex;
    struct Control {
        trace: Mutex<Vec<u32>>,
        refusal: Option<(usize, CompileControlError)>,
    }
    impl PureCompileControl for Control {
        fn checkpoint(&self, phase: CompilePhase, units: u32) -> Result<(), CompileControlError> {
            assert_eq!(phase, CompilePhase::Validate);
            assert!(units <= novarocks_type_contract::MAX_UNOBSERVED_COMPILE_WORK);
            let mut trace = self.trace.lock().unwrap();
            let at = trace.len();
            trace.push(units);
            if let Some((refuse_at, cause)) = self.refusal.clone()
                && at == refuse_at
            {
                return Err(cause);
            }
            Ok(())
        }
    }
    let (fragment, filter) = grouped_runtime_filter_parent_fixture(false);
    let aggregate = &fragment.nodes()[&filter.producers[0].endpoint.node];
    let RuntimeFilterProducerTarget::AggregateTopNKey { topn, .. } = filter.producers[0].target
    else {
        unreachable!()
    };
    let grouped = &fragment.nodes()[&topn];
    let evaluate = |control: &Control| {
        let mut work = CompileCheckpoints::try_new(control, CompilePhase::Validate)?;
        let valid = crate::aggregate_topn_grouped_parent_matches_observed(
            &fragment, aggregate, grouped, &mut work,
        )?;
        work.finish()?;
        Ok::<_, CompileControlError>(valid)
    };
    let control = Control {
        trace: Mutex::default(),
        refusal: None,
    };
    assert_eq!(evaluate(&control), Ok(true));
    let trace = control.trace.into_inner().unwrap();
    assert!(trace.iter().any(|units| *units > 0));
    for at in 0..trace.len() {
        for cause in [
            CompileControlError::Cancelled,
            CompileControlError::DeadlineExceeded,
            CompileControlError::ResourceExhausted,
            CompileControlError::from_domain(LayoutResourceError::Arithmetic),
        ] {
            let control = Control {
                trace: Mutex::default(),
                refusal: Some((at, cause.clone())),
            };
            assert_eq!(evaluate(&control), Err(cause));
            assert_eq!(*control.trace.lock().unwrap(), trace[..=at]);
            assert_eq!(
                evaluate(&Control {
                    trace: Mutex::default(),
                    refusal: None,
                }),
                Ok(true)
            );
        }
    }
}
