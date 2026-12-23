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

//! Build content-apply outputs and their original wait and binding inputs.

use crate::testkit::plan::{
    dop, hash_properties, ty, unconstrained, write_route_id, write_target_ordinal,
};
use crate::testkit::unit_fixture::DefinitionFixture;
use crate::*;
use arrow_schema::DataType;
use novarocks_connector_types::{ConnectorRowMutationEffect, ConnectorWriteFieldToken};
use novarocks_expression_types::{ExprKind, RootScope};

#[derive(Clone, Copy)]
pub enum Shape {
    Valid,
    DifferentContentDomain,
    EmptyRoute,
    ForeignRouteOrdinal,
    MissingTargetPosition,
    MissingSummaryField,
    RelationalSummaryOutput,
    WrongAuthor,
}

fn receive(
    builder: &mut FragmentBuilder,
    edge: EdgeId,
    types: &[ValueType],
) -> (NodeId, Vec<ValueId>) {
    let id = builder.reserve_node_id().unwrap();
    let imports = types
        .iter()
        .enumerate()
        .map(|(ordinal, ty)| {
            let source_value = ValueId::new(ordinal as u32);
            let value = builder
                .add_value(
                    ty.clone(),
                    ValueOrigin::ExchangeImport { edge, source_value },
                )
                .unwrap();
            (source_value, value)
        })
        .collect::<Box<[_]>>();
    let values = imports.iter().map(|&(_, value)| value).collect::<Vec<_>>();
    builder
        .insert_node_unchecked(PhysicalNode {
            id,
            inputs: Box::default(),
            required_inputs: Box::default(),
            output_properties: hash_properties(values[0]),
            output: OutputPort {
                node: id,
                columns: values.clone().into_boxed_slice(),
            },
            kind: NodeKind::ExchangeSource { edge, imports },
            expressions: None,
        })
        .unwrap();
    (id, values)
}

fn output(builder: &mut FragmentBuilder, node: NodeId, ordinal: u32, ty: ValueType) -> ValueId {
    builder
        .add_value(
            ty,
            ValueOrigin::NodeOutput {
                node,
                output_ordinal: ordinal,
            },
        )
        .unwrap()
}

fn summary(builder: &mut FragmentBuilder, kind: SummaryKind) -> SummaryColumns {
    let values = kind
        .fields()
        .iter()
        .map(|&field| {
            let ty = match field.wire_type() {
                SummaryWireType::Int64 => DataType::Int64,
                SummaryWireType::FixedSizeBinary(width) => {
                    DataType::FixedSizeBinary(i32::from(width))
                }
            };
            builder
                .add_value(ValueType::new(ty, false), ValueOrigin::Summary { field })
                .unwrap()
        })
        .collect::<Vec<_>>();
    match kind {
        SummaryKind::WriteCounts => SummaryColumns::write_counts(values[0], values[1], values[2]),
        SummaryKind::DeleteVerification => {
            SummaryColumns::delete_verification(values[0], values[1], values[2], values[3])
        }
    }
}

pub fn build(shape: Shape) -> Result<Fragment, ValidationErrors> {
    let mut builder = FragmentBuilder::new(FragmentId::new(1));
    let content_ty = ty(DataType::Int64, false);
    let weight_ty = ty(DataType::Int8, false);
    let (weighted, left) = receive(
        &mut builder,
        EdgeId::new(5),
        &[content_ty.clone(), weight_ty.clone()],
    );
    let metadata = [
        DataType::Utf8,
        DataType::Int64,
        DataType::Int32,
        DataType::Struct(Default::default()),
    ];
    let right_content_ty = if matches!(shape, Shape::DifferentContentDomain) {
        ty(DataType::Int32, false)
    } else {
        content_ty.clone()
    };
    let target_types = std::iter::once(right_content_ty)
        .chain(metadata.iter().cloned().map(|carrier| ty(carrier, false)))
        .collect::<Vec<_>>();
    let (target, right) = receive(&mut builder, EdgeId::new(6), &target_types);
    let apply = builder.reserve_node_id().unwrap();
    let mut columns = Vec::new();
    columns.push(output(&mut builder, apply, 0, content_ty.clone()));
    for (ordinal, carrier) in metadata.into_iter().enumerate() {
        columns.push(output(
            &mut builder,
            apply,
            ordinal as u32 + 1,
            ty(carrier, true),
        ));
    }
    columns.push(output(&mut builder, apply, 5, weight_ty.clone()));
    let data = columns[0];
    let verification = summary(&mut builder, SummaryKind::DeleteVerification);
    columns.extend(verification.values().iter().copied());
    if matches!(shape, Shape::MissingSummaryField) {
        columns.pop();
    }
    let route_keys = match shape {
        Shape::EmptyRoute => Box::from([]),
        Shape::ForeignRouteOrdinal => Box::from([1]),
        _ => Box::from([0]),
    };
    builder
        .insert_node_unchecked(PhysicalNode {
            id: apply,
            inputs: Box::from([weighted, target]),
            required_inputs: Box::from([hash_properties(left[0]), hash_properties(right[0])]),
            output_properties: unconstrained(),
            output: OutputPort {
                node: apply,
                columns: columns.into_boxed_slice(),
            },
            kind: NodeKind::ContentApply(ContentApplySpec {
                verify_only: false,
                weighted_content: Box::from([left[0]]),
                target_content: Box::from([right[0]]),
                route_keys,
                weight: left[1],
                target: ContentApplyTarget {
                    file: right[1],
                    position: if matches!(shape, Shape::MissingTargetPosition) {
                        left[0]
                    } else {
                        right[2]
                    },
                    spec_id: right[3],
                    partition: right[4],
                },
            }),
            expressions: None,
        })
        .unwrap();
    let root = builder.reserve_node_id().unwrap();
    let effect = output(&mut builder, root, 0, weight_ty);
    let writer_data = output(&mut builder, root, 1, content_ty.clone());
    let mut root_output = vec![effect, writer_data];
    if matches!(shape, Shape::RelationalSummaryOutput) {
        root_output.push(verification.values()[0]);
    }
    let definition = builder
        .define(root, content_ty, ExprKind::input(data))
        .unwrap();
    let expr = builder.root_definition(
        root,
        definition,
        novarocks_scalar_types::EvaluationDemand::Value,
        RootScope::Port(0),
    );
    builder
        .insert_node_unchecked(PhysicalNode {
            id: root,
            inputs: Box::from([apply]),
            required_inputs: Box::from([unconstrained()]),
            output_properties: unconstrained(),
            output: OutputPort {
                node: root,
                columns: root_output.into_boxed_slice(),
            },
            kind: NodeKind::ChangeEventExpand {
                effect_output: effect,
                events: Box::from([ChangeEventSpec {
                    predicate: None,
                    effect: ConnectorRowMutationEffect::Insert,
                    assignments: Box::from([ChangeAssignment::exact(writer_data, Some(expr))]),
                }]),
            },
            expressions: None,
        })
        .unwrap();
    let write_counts = summary(&mut builder, SummaryKind::WriteCounts);
    builder.set_summaries(Box::from([
        SummaryOutput {
            edge: EdgeId::new(8),
            columns: verification,
            author: SummaryAuthor::Node(if matches!(shape, Shape::WrongAuthor) {
                root
            } else {
                apply
            }),
        },
        SummaryOutput {
            edge: EdgeId::new(9),
            columns: write_counts,
            author: SummaryAuthor::RouterSink,
        },
    ]));
    builder.finish_fixture_definition(
        root,
        FragmentSink::Router {
            effect,
            routes: Box::from([ChangeStreamRoute {
                route_id: write_route_id(4),
                write_target_ordinal: write_target_ordinal(0),
                accepted_effects: Box::from([ConnectorRowMutationEffect::Insert]),
                input_mapping: Box::from([(
                    ConnectorWriteFieldToken::from_bytes([7; 32]),
                    writer_data,
                )]),
                requirements: WriteRouteRequirements {
                    colocation: WriteColocation::None,
                    layout: WriteLayoutPreference::None,
                },
                edge: EdgeId::new(7),
            }]),
        },
        dop(),
        StagePlacementPolicy::Singleton,
    )
}

pub fn runtime_filter_content_apply_fixture() -> (Fragment, RuntimeFilter) {
    let fragment = build(Shape::Valid).unwrap();
    let apply = &fragment.nodes()[&fragment.nodes()[&fragment.root()].inputs[0]];
    let NodeKind::ContentApply(spec) = &apply.kind else {
        unreachable!()
    };
    let witness = RuntimeFilterWitnessId::new(1);
    let coverage = RuntimeFilterCoverage {
        nodes: Box::new([
            RuntimeFilterCoverageNode::Witness(witness),
            RuntimeFilterCoverageNode::AllOf {
                children: Box::new([0]),
            },
        ]),
        root: 1,
    };
    let filter = RuntimeFilter {
        id: RuntimeFilterId::new(1),
        kind: RuntimeFilterKind::InList,
        domain: RuntimeFilterDomain::Membership {
            ty: ty(DataType::Int64, false),
            null_semantics: RuntimeFilterNullSemantics::NullSafeEqual,
        },
        lifecycle: RuntimeFilterLifecycle::CompleteOnce,
        reduction: RuntimeFilterReduction::SetUnion,
        availability_coverage: coverage.clone(),
        terminal_coverage: coverage,
        producers: Box::new([RuntimeFilterProducer {
            witness,
            endpoint: RuntimeFilterEndpoint {
                fragment: fragment.id(),
                node: apply.id,
                values: spec.weighted_content.clone(),
            },
            apply_point: RuntimeFilterApplyPoint::NodeInput { input_ordinal: 0 },
            completion: RuntimeFilterCompletion::ProducerClosed,
            contribution_kinds: Box::new([
                RuntimeFilterContributionKind::ValueDomainDelta,
                RuntimeFilterContributionKind::ProducerClosed,
            ]),
            progress: RuntimeFilterProducerProgress {
                build_edges: Box::new([EdgeId::new(5)]),
                non_build_edges: Box::new([EdgeId::new(6)]),
            },
            target: RuntimeFilterProducerTarget::ContentDemand { content_ordinal: 0 },
        }]),
        consumers: Box::new([RuntimeFilterConsumer {
            endpoint: RuntimeFilterEndpoint {
                fragment: fragment.id(),
                node: apply.inputs[1],
                values: spec.target_content.clone(),
            },
            apply_point: RuntimeFilterApplyPoint::ScanSource,
            activation: RuntimeFilterConsumerActivation::BlockingSnapshot,
            capabilities: Box::new([
                RuntimeFilterArtifactCapability::Membership,
                RuntimeFilterArtifactCapability::EmptyDomain,
            ]),
            target: RuntimeFilterConsumerTarget::ContentDemandScanField { producer: witness },
        }]),
        equality_witnesses: Box::default(),
        policy: RuntimeFilterPolicy {
            max_contribution_bytes: 1024,
            max_artifact_bytes: 4096,
            deadline_ms: 30_000,
            max_retries: 3,
        },
    };
    (fragment, filter)
}

/// Check the original filter graph in isolation from the unrelated writer and summary.
pub fn validate_content_filter(
    apply: &Fragment,
    scan: &Fragment,
    edges: &[Edge],
    filter: &RuntimeFilter,
) -> Vec<ValidationError> {
    let plan = crate::plan::PhysicalPlanParts {
        constants: ConstantPools::empty(),
        parameters: novarocks_scalar_types::SemanticParameters::try_new([]).unwrap(),
        version: crate::testkit::plan::version(),
        fragments: [(apply.id(), apply.clone()), (scan.id(), scan.clone())].into(),
        edges: edges.iter().map(|edge| (edge.id, edge.clone())).collect(),
        runtime_filters: [(filter.id, filter.clone())].into(),
        result_port: None,
        annotations: Box::default(),
        write_layouts: Default::default(),
    }
    .into();
    let mut errors = crate::validation::ValidationContext::new();
    let mut work = crate::validation::plain_validation_work();
    crate::validation::validate_runtime_filters(&plan, &mut errors, &mut work).unwrap();
    work.finish().unwrap();
    errors.into_vec()
}
