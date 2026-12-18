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

//! Replace private fragment inputs after publication and inspect validation in the original caller scope.

use crate::testkit::runtime_filter_wait::acyclic_cross_fragment_fixture;
use crate::*;
use novarocks_expression_types::ExprKind;

fn replace_source_fragment(
    plan: &PhysicalPlan,
    source_id: FragmentId,
    change: impl FnOnce(&mut crate::plan::FragmentParts),
) -> PhysicalPlan {
    let source = &plan.fragments()[&source_id];
    let mut parts = crate::plan::FragmentParts {
        summaries: Box::default(),
        stage_placement: crate::StagePlacementPolicy::Singleton,
        input_completion: crate::FragmentInputCompletion::MayShortCircuit,
        id: source.id(),
        root: source.root(),
        values: source.values().clone(),

        nodes: source.nodes().clone(),
        sink: source.sink().clone(),
        dop_domain: source.dop_domain(),
        runtime_filters: source.runtime_filters().to_vec().into_boxed_slice(),
        call_requests: source.call_requests().clone(),
        calls: source.calls().clone(),
    };
    change(&mut parts);
    let mut fragments = plan.fragments().clone();
    fragments.insert(source_id, Fragment::from(parts));
    PhysicalPlan::from(crate::PhysicalPlanParts {
        constants: plan.constants().clone(),
        parameters: plan.parameters().clone(),

        version: plan.version(),
        fragments,
        edges: plan.edges().clone(),
        runtime_filters: plan.runtime_filters().clone(),
        result_port: plan.result_port().cloned(),
        annotations: plan.annotations().to_vec().into_boxed_slice(),
        write_layouts: Default::default(),
    })
}

#[test]
fn remote_execution_growth_does_not_expand_local_boundary_facts() {
    use novarocks_expression_types::{BoundExprSet, BoundExprSetBuilder, UnitLimits};
    use novarocks_scalar_types::{
        CompileCheckpoints, CompileControlError, CompilePhase, EvaluationDemand,
        PureCompileControl, ValueTypeStorageHold, ValueTypeStorageLifetime,
    };
    use std::sync::Arc;
    struct Control;
    impl PureCompileControl for Control {
        fn checkpoint(&self, _: CompilePhase, _: u32) -> Result<(), CompileControlError> {
            Ok(())
        }
    }
    struct Source {
        _unit: Arc<BoundExprSet>,
    }
    impl ValueTypeStorageHold for Source {}
    let mut fixture_constants = crate::testkit::constant_fixture::ConstantFixture::new();
    let fixture = acyclic_cross_fragment_fixture(&mut fixture_constants);
    let cuts = fragment_cuts(&fixture.plan, fixture.target_fragment).unwrap();
    for count in [2, 64, 1024] {
        let enlarged =
            replace_source_fragment(&fixture.plan, fixture.recursive_source_fragment, |parts| {
                let node = parts.nodes.get_mut(&parts.root).unwrap();
                let NodeKind::Values { rows } = &node.kind else {
                    panic!("fixture source must contain literal rows")
                };
                assert_eq!(rows.len(), 1);
                assert_eq!(rows[0].len(), 1);
                let source = node.expressions.take().unwrap();
                assert_eq!(source.definitions().len(), 1);
                let definition = &source.definitions()[0];
                let ExprKind::Constant(reference) = definition.kind else {
                    panic!("the actual source fixture is one checked constant")
                };
                let ty = definition.ty.clone();
                let ports = source.ports().to_vec();
                let mut draft = BoundExprSetBuilder::new(UnitLimits {
                    expression_semantic_depth: PlanLimits::FROZEN.expression_semantic_depth,
                })
                .with_storage_lifetime(ValueTypeStorageLifetime::held(Arc::new(Source {
                    _unit: source,
                })))
                .unwrap();
                let shared_definition = draft.add(None, ty, ExprKind::Constant(reference)).unwrap();
                let mut rows = Vec::with_capacity(count);
                for _ in 0..count {
                    // A new field occurrence owns its own root/use even when the
                    // original checked constant definition is genuinely shared.
                    let root = draft
                        .root(
                            shared_definition,
                            EvaluationDemand::Value,
                            novarocks_expression_types::RootScope::AllPorts,
                        )
                        .unwrap();
                    rows.push(Box::from([root]));
                }
                let mut work =
                    CompileCheckpoints::try_new(&Control, CompilePhase::Validate).unwrap();
                let unit = draft
                    .seal(ports, &mut work)
                    .unwrap()
                    .finish(std::collections::BTreeMap::new(), &mut work)
                    .unwrap();
                work.finish().unwrap();
                assert_eq!(unit.definitions().len(), 1);
                assert_eq!(unit.roots().len(), count);
                assert_eq!(unit.root_use_ids().len(), count);
                assert!(
                    unit.roots()
                        .iter()
                        .all(|root| root.definition == shared_definition)
                );
                node.kind = NodeKind::Values {
                    rows: rows.into_boxed_slice(),
                };
                node.expressions = Some(Arc::new(unit));
            });
        assert_eq!(
            enlarged.constants().entries().keys().collect::<Vec<_>>(),
            fixture
                .plan
                .constants()
                .entries()
                .keys()
                .collect::<Vec<_>>()
        );
        for (id, pool) in fixture.plan.constants().entries() {
            assert_eq!(
                enlarged.constants().entries()[id].backing_identity(),
                pool.backing_identity()
            );
        }
        validate_plan(&enlarged).unwrap();
        let local = fragment_cuts(&enlarged, fixture.target_fragment).unwrap();
        assert_eq!(cuts, local);
        validate_fragment(&enlarged.fragments()[&fixture.target_fragment], &local).unwrap();
    }
}

#[test]
fn global_validation_rejects_remote_sink_ownership_that_local_facts_cannot_prove() {
    let mut fixture_constants = crate::testkit::constant_fixture::ConstantFixture::new();
    let fixture = acyclic_cross_fragment_fixture(&mut fixture_constants);
    let cuts = fragment_cuts(&fixture.plan, fixture.target_fragment).unwrap();
    let direct_edge = cuts.inbound[0].edge;
    for sink in [
        FragmentSink::Noop,
        FragmentSink::Stream { edge: direct_edge },
        FragmentSink::Multicast {
            edges: Box::from([fixture.recursive_build_edge]),
        },
    ] {
        let malformed =
            replace_source_fragment(&fixture.plan, fixture.recursive_source_fragment, |parts| {
                parts.sink = sink
            });
        assert!(validate_plan(&malformed).is_err());
        // The receiver cannot reconstruct remote executable dependencies. Its
        // own self-consistent input boundary remains independently valid.
        validate_fragment(&malformed.fragments()[&fixture.target_fragment], &cuts).unwrap();
    }
}

#[test]
fn caller_observed_complete_plan_waits_keep_the_original_three_control_causes() {
    let mut fixture_constants = crate::testkit::constant_fixture::ConstantFixture::new();
    use novarocks_scalar_types::{
        CompileCheckpoints, CompileControlError, CompilePhase, PureCompileControl,
    };
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct RefuseGraphWork {
        cause: CompileControlError,
        calls: AtomicUsize,
    }
    impl PureCompileControl for RefuseGraphWork {
        fn checkpoint(&self, phase: CompilePhase, units: u32) -> Result<(), CompileControlError> {
            assert_eq!(phase, CompilePhase::Validate);
            self.calls.fetch_add(1, Ordering::Relaxed);
            if units == 0 {
                Ok(())
            } else {
                Err(self.cause.clone())
            }
        }
    }
    let fixture = acyclic_cross_fragment_fixture(&mut fixture_constants);
    for cause in [
        CompileControlError::Cancelled,
        CompileControlError::DeadlineExceeded,
        CompileControlError::ResourceExhausted,
    ] {
        let owner = RefuseGraphWork {
            cause: cause.clone(),
            calls: AtomicUsize::new(0),
        };
        let mut work = CompileCheckpoints::try_new(&owner, CompilePhase::Validate).unwrap();
        // Enter the complete-plan core with the caller's existing scope, not
        // the graph convenience API or the plain validation adapter.
        let error = crate::validation::validate_plan_with_limits_in(
            &fixture.plan,
            PlanLimits::FROZEN,
            &mut work,
        )
        .unwrap_err();
        assert!(matches!(
            &error,
            PlanConstructionError::Constants(ConstantReferenceError::Control(original))
                if original == &cause
        ));
        let calls = owner.calls.load(Ordering::Relaxed);
        let finished = work
            .finish_result::<(), PlanConstructionError>(Err(error.clone()), |cause| {
                ConstantReferenceError::from(cause).into()
            });
        assert_eq!(finished, Err(error));
        assert_eq!(owner.calls.load(Ordering::Relaxed), calls);
        assert!(
            fixture.plan.runtime_filters().values().all(|filter| filter
                .consumers
                .iter()
                .all(|consumer| consumer.activation
                    == RuntimeFilterConsumerActivation::BlockingSnapshot))
        );
    }
}
