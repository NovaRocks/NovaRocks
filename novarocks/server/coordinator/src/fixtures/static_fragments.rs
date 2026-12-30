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

//! Exercise shared plan bytes with the real statement and RPC fixtures.
use novarocks_coordination::graph::StaticSinkTarget;
use novarocks_physical_plan::{EdgeId, FragmentPackage, PipelineDopDomain};
use novarocks_plan_codec::physical_package_v2::PackageFreezeError;
use novarocks_query::preparation::frozen::{
    FragmentArtifact, test_support::freezes_on_this_thread,
};
use novarocks_query::preparation::package_freeze::CompiledPackageCarrier;
use novarocks_scalar_types::{CompileControlError, CompilePhase, PureCompileControl};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
/// Freeze a structurally checked package for control-plane tests. Padding
/// belongs to real uncompressed Binary constants, so descriptor capacity
/// tests measure the actual carrier bytes. This fixture claims no runtime
/// support beyond Result and a single Stream sink.
pub(crate) fn frozen_package(
    fragment_id: u32,
    root_node_id: i32,
    version: [u8; 16],
    dop_domain: PipelineDopDomain,
    target: Option<(
        EdgeId,
        u32,
        i32,
        novarocks_execution_types::ExchangeDeliveryRequirement,
    )>,
    padding: usize,
) -> Arc<FragmentArtifact> {
    use novarocks_expression_types::{ExprKind, RootScope};
    use novarocks_physical_plan as p;
    use novarocks_scalar_types::{
        CompileCheckpoints, CompilePhase, EvaluationDemand, SemanticParameters,
    };
    let control = novarocks_sql::compiler::SqlCompileControl::unbounded();
    let id = p::FragmentId::new(fragment_id);
    let node = p::NodeId::new(u32::try_from(root_node_id).expect("nonnegative root"));
    let ty = p::ValueType::new(arrow::datatypes::DataType::Binary, false);
    let mut builder = p::FragmentBuilder::new(id);
    let mut constants = p::ConstantPools::empty();
    let mut values = Vec::new();
    let mut expressions = Vec::new();
    // Each pool stays below the flat-batch per-pool ceiling while the
    // complete package can exceed the task descriptor ceiling.
    let mut remaining = padding;
    loop {
        let width = remaining.min(4 << 20);
        let bytes = vec![1; width];
        let literal = p::ConstantValue::from_binary(
            Arc::new(arrow::datatypes::Field::new(
                "payload",
                arrow::datatypes::DataType::Binary,
                false,
            )),
            ty.clone(),
            &bytes,
            novarocks_plan_codec::physical_package_v2::CONSTANT_POLICY_FIXTURE,
            CompilePhase::Validate,
            &control,
        )
        .expect("an admitted real Binary constant");
        let pool = p::ConstantPoolId::new(values.len() as u32);
        constants
            .insert(pool, literal.pool().clone())
            .expect("unique constant pool");
        let value = builder
            .add_value(
                ty.clone(),
                p::ValueOrigin::NodeOutput {
                    node,
                    output_ordinal: values.len() as u32,
                },
            )
            .expect("output value");
        let expr = builder
            .unit(node)
            .unwrap()
            .add(
                None,
                ty.clone(),
                ExprKind::Constant(p::ConstantReference {
                    pool,
                    ordinal: literal.ordinal(),
                }),
            )
            .expect("constant expression");
        values.push(value);
        expressions.push(
            builder
                .unit(node)
                .unwrap()
                .root(expr, EvaluationDemand::Value, RootScope::AllPorts)
                .unwrap(),
        );
        remaining -= width;
        if remaining == 0 {
            break;
        }
    }
    builder
        .add_values(
            node,
            vec![expressions.into_boxed_slice()].into_boxed_slice(),
            values.clone().into_boxed_slice(),
        )
        .expect("Values node");
    let sink = if let Some((edge_id, ..)) = target {
        p::FragmentSink::Stream { edge: edge_id }
    } else {
        p::FragmentSink::Result
    };
    let mut work = CompileCheckpoints::try_new(&control, CompilePhase::Validate).unwrap();
    let ports = builder.node_ports(node).unwrap();
    let unit = builder
        .take_unit_builder(node)
        .unwrap()
        .seal(ports, &mut work)
        .unwrap()
        .finish(BTreeMap::new(), &mut work)
        .unwrap();
    builder.install_unit(node, Arc::new(unit)).unwrap();
    work.finish().unwrap();
    let fragment = builder
        .finish_definition(
            node,
            sink,
            dop_domain,
            novarocks_physical_plan::StagePlacementPolicy::Singleton,
        )
        .expect("checked fragment definition");

    let mut edges = BTreeMap::new();
    let mut cuts = p::FragmentCuts::default();
    let result = match target {
        Some((edge_id, target_fragment, target_node, delivery)) => {
            let delivery = match delivery {
                novarocks_execution_types::ExchangeDeliveryRequirement::DemandDriven => {
                    p::DeliveryRequirement::DemandDriven
                }
                novarocks_execution_types::ExchangeDeliveryRequirement::MustDrain => {
                    p::DeliveryRequirement::MustDrain
                }
            };
            let target_fragment = p::FragmentId::new(target_fragment);
            let target_node =
                p::NodeId::new(u32::try_from(target_node).expect("nonnegative target"));
            let partitioning = p::EdgePartitioning {
                source: p::Distribution::Singleton,
                source_multiplicity: p::RowMultiplicity::SingleCopy,
                destination: p::Distribution::Singleton,
                destination_multiplicity: p::RowMultiplicity::SingleCopy,
                routing_only: Box::default(),
            };
            edges.insert(
                edge_id,
                p::Edge {
                    merge_keys: None,
                    role: novarocks_physical_plan::OutputRole::Relational,
                    delivery,
                    id: edge_id,
                    kind: p::EdgeKind::Stream,
                    source: p::EdgeSource {
                        port: novarocks_physical_plan::FragmentOutputPort::Root,
                        fragment: id,
                        projection: values.clone().into_boxed_slice(),
                    },
                    destination: p::EdgeDestination {
                        fragment: target_fragment,
                        node: target_node,
                        receive_mapping: values.iter().map(|v| (*v, *v)).collect(),
                    },
                    partitioning: partitioning.clone(),
                },
            );
            cuts.outbound = vec![p::OutboundFragmentCut {
                merge_keys: Box::default(),
                order: novarocks_physical_plan::ExchangeInputOrder::Unordered,
                edge: edge_id,
                kind: p::EdgeKind::Stream,
                destination_fragment: target_fragment,
                destination_node: target_node,
                projection: values
                    .iter()
                    .map(|v| p::CutValue {
                        value: *v,
                        ty: ty.clone(),
                    })
                    .collect(),
                destination_imports: values
                    .iter()
                    .map(|v| p::CutImport {
                        source: p::CutValue {
                            value: *v,
                            ty: ty.clone(),
                        },
                        destination: *v,
                    })
                    .collect(),
                partitioning,
                source_port: novarocks_physical_plan::FragmentOutputPort::Root,
                delivery,
                payload: novarocks_physical_plan::ExchangePayloadContract::Relational,
            }]
            .into_boxed_slice();
            None
        }
        None => Some(p::ResultPort {
            fragment: id,
            output: fragment.nodes()[&node].output.clone(),
            fields: values
                .iter()
                .enumerate()
                .map(|(i, v)| p::ResultField {
                    domain: p::ResultValueDomain::Plain,
                    name: format!("payload{i}").into(),
                    alias: None,
                    value: *v,
                    ty: ty.clone(),
                })
                .collect(),
        }),
    };
    let package = p::FragmentPackage::try_new(
        p::FragmentPackageInput {
            constants,
            version: p::PlanVersionId::try_new(version).expect("nonzero version"),
            fragment,

            cuts,
            result,
            parameters: SemanticParameters::default(),
            scans: BTreeMap::new(),
            writes: BTreeMap::new(),
            layouts: Default::default(),
        },
        novarocks_plan_codec::physical_package_v2::PACKAGE_ADMISSION_FIXTURE,
        &control,
    )
    .expect("checked package");
    FragmentArtifact::freeze_package(
        &package,
        &edges,
        &CompiledPackageCarrier::for_test(),
        &control,
    )
    .expect("a genuine package freezes")
}

fn statement_package() -> FragmentPackage {
    use novarocks_plan_codec::physical_package_v2::{PackageDecodeLimits, decode_fragment_package};
    use novarocks_plan_codec::resource_preflight_v2::FragmentDecodeResourceModel;
    let original = frozen_package(
        3,
        11,
        [7; 16],
        PipelineDopDomain {
            min: 1,
            max: 8,
            requires_power_of_two: false,
        },
        None,
        0,
    );
    let control = novarocks_sql::compiler::SqlCompileControl::unbounded();
    let model = FragmentDecodeResourceModel::try_new(&control).unwrap();
    decode_fragment_package(
        original.content().bytes(),
        &model,
        &PackageDecodeLimits::FROZEN,
        &control,
    )
    .unwrap()
}

#[test]
fn statement_freeze_preserves_result_windows_and_observes_last_byte_alias() {
    use novarocks_query::cancellation::deadlines::StatementService;
    use novarocks_query::preparation::fragment_metrics::retained_static_fragments;
    use novarocks_query_admission::AdmissionConfig;
    use novarocks_query_results::ResultWindowClass;

    let package = statement_package();
    let control = novarocks_sql::compiler::SqlCompileControl::unbounded();
    let carrier = CompiledPackageCarrier::for_test();

    let workload =
        StatementService::new(AdmissionConfig::default(), std::task::Waker::wake).unwrap();
    let _capacity = workload.results.clone();
    workload.admission.open();

    for class in [ResultWindowClass::Client, ResultWindowClass::Internal] {
        let (root, window) = workload.test_window(class);
        let window = window.retain_alias();
        let _occupied = window.track_payload_bytes(1 << 30).unwrap();
        let before = window.retained_payload_bytes();
        let (before_count, before_bytes) = retained_static_fragments();
        let artifact = FragmentArtifact::freeze_statement_package(
            &root.statement.clone(),
            &package,
            &BTreeMap::new(),
            &carrier,
            &control,
        )
        .unwrap();
        assert_eq!(window.retained_payload_bytes(), before);
        let len = artifact.content().len() as i64;
        assert!(artifact.content().encoded_backing_capacity().unwrap() >= len as usize);
        let gauges_with_fragment = (before_count + 1, before_bytes + len);
        assert_eq!(retained_static_fragments(), gauges_with_fragment);
        let rpc = artifact.content().to_bytes();
        let replay = rpc.clone();
        assert!(
            artifact
                .content()
                .shares_backing_with(&novarocks_execution_types::FrozenBytes::freeze(rpc.clone()))
        );
        drop(artifact);
        assert_eq!(retained_static_fragments(), gauges_with_fragment);
        drop(rpc);
        assert_eq!(retained_static_fragments(), gauges_with_fragment);
        assert!(!replay.is_empty());
        drop(replay);
        assert_eq!(retained_static_fragments(), (before_count, before_bytes));
        assert_eq!(window.retained_payload_bytes(), before);
    }
}

#[test]
fn cancellation_during_statement_freeze_preserves_original_control_and_window() {
    struct CancelDuringFreeze(AtomicUsize);

    impl PureCompileControl for CancelDuringFreeze {
        fn checkpoint(
            &self,
            phase: CompilePhase,
            work_units: u32,
        ) -> Result<(), CompileControlError> {
            if phase == CompilePhase::LowerProgram
                && work_units == 0
                && self.0.fetch_add(1, Ordering::Relaxed) == 1
            {
                return Err(CompileControlError::Cancelled);
            }
            Ok(())
        }
    }

    let package = statement_package();
    let (_workload, root, capacity, _positions) =
        crate::query_execution::internal_result_cpu::admitted_internal_fixture();
    let window = capacity.try_window_alias().unwrap();
    let before = window.retained_payload_bytes();
    let control = CancelDuringFreeze(AtomicUsize::new(0));
    let carrier = CompiledPackageCarrier::for_test();
    let result = FragmentArtifact::freeze_statement_package(
        &root.statement.clone(),
        &package,
        &BTreeMap::new(),
        &carrier,
        &control,
    );
    assert!(matches!(
        result,
        Err(PackageFreezeError::Control(CompileControlError::Cancelled))
    ));
    assert_eq!(window.retained_payload_bytes(), before);

    use novarocks_query::statement_error::StatementError;
    use novarocks_query_admission::CancellationReason;
    root.statement
        .cancel(CancellationReason::ClientCancelRequested);
    let unentered = CancelDuringFreeze(AtomicUsize::new(0));
    let error = FragmentArtifact::freeze_statement_package(
        &root.statement.clone(),
        &package,
        &BTreeMap::new(),
        &carrier,
        &unentered,
    )
    .unwrap_err();
    let PackageFreezeError::Control(CompileControlError::Source(cause)) = error else {
        panic!("preserve the original statement cancellation");
    };
    assert_eq!(
        cause.downcast_ref::<StatementError>(),
        Some(&StatementError::Cancelled(
            CancellationReason::ClientCancelRequested
        ))
    );
    assert_eq!(unentered.0.load(Ordering::Relaxed), 0);
    assert_eq!(window.retained_payload_bytes(), before);
}

#[test]
fn freezing_encodes_the_package_once_and_reads_its_facts_from_the_same_package() {
    let before = freezes_on_this_thread();
    let artifact = frozen_package(
        3,
        11,
        [7; 16],
        PipelineDopDomain {
            min: 1,
            max: 8,
            requires_power_of_two: false,
        },
        Some((
            EdgeId::new(0),
            5,
            20,
            novarocks_execution_types::ExchangeDeliveryRequirement::DemandDriven,
        )),
        0,
    );
    assert_eq!(freezes_on_this_thread() - before, 1);
    let facts = artifact.facts();
    assert_eq!(facts.fragment_id(), 3);
    assert_eq!(facts.root_plan_node_id(), 11);
    assert_eq!(
        facts.sink_targets(),
        &[StaticSinkTarget::for_test(
            EdgeId::new(0),
            5,
            20,
            novarocks_execution_types::ExchangeDeliveryRequirement::DemandDriven,
        )]
    );
    assert!(!facts.declares_table_writer());
    assert!(facts.summary_outputs().is_empty());
    let frozen = artifact.content();
    assert!(!frozen.is_empty());
    let control = novarocks_sql::compiler::SqlCompileControl::unbounded();
    let model =
        novarocks_plan_codec::resource_preflight_v2::FragmentDecodeResourceModel::try_new(&control)
            .expect("decode model");
    let decoded = novarocks_plan_codec::physical_package_v2::decode_fragment_package(
        frozen.bytes(),
        &model,
        &novarocks_plan_codec::physical_package_v2::testkit::decode_limits(),
        &control,
    )
    .expect("checked package decodes");
    assert_eq!(decoded.version().as_bytes(), &[7; 16]);
    assert_eq!(decoded.fragment().id().get(), 3);
    assert_eq!(decoded.fragment().root().get(), 11);
}
