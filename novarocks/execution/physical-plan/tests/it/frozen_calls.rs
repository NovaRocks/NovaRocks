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

use novarocks_physical_plan::testkit::frozen_calls::{
    Control, integer, special_fixture, special_fixture_with_rows, wide_relation_fixture,
};
use novarocks_physical_plan::*;
use novarocks_scalar_types::{
    ArgumentControl, CallProofScope, CompileControlError, CompilePhase, EffectContractError,
    EvaluationDemand, ExpressionUseId, MAX_CONTROL_USE_REFERENCES,
};
use std::sync::Mutex;

mod replica;
#[test]
fn real_aggregate_window_table_positions_borrow_selected_bindings() {
    let mut constants = novarocks_physical_plan::testkit::constant_fixture::ConstantFixture::new();
    let fixture = special_fixture(&mut constants);
    let checked = fixture.checked().unwrap();
    assert_eq!(checked.entries().len(), 4);
    for call in fixture.relations().values() {
        match (call.site, checked.binding(&fixture.fragment, call.site)) {
            (
                PhysicalCallSite::Aggregate {
                    node,
                    call: ordinal,
                },
                Some(PhysicalCallBinding::Aggregate(actual)),
            ) => {
                let NodeKind::Aggregate { calls, .. } = &fixture.fragment.nodes()[&node].kind
                else {
                    unreachable!()
                };
                let selected = &calls[ordinal as usize];
                assert!(std::ptr::eq(actual, &selected.binding));
                assert_eq!(
                    selected.id,
                    AggregateCallId::new(if ordinal == 0 { 0 } else { u32::MAX })
                );
                if ordinal != 0 {
                    assert_ne!(selected.id.get(), ordinal);
                }
            }
            (
                PhysicalCallSite::Window {
                    node,
                    call: ordinal,
                },
                Some(PhysicalCallBinding::Window {
                    function: actual,
                    aggregate,
                }),
            ) => {
                let NodeKind::Window(spec) = &fixture.fragment.nodes()[&node].kind else {
                    unreachable!()
                };
                assert!(std::ptr::eq(actual, &spec.calls[ordinal as usize].binding));
                assert!(aggregate.is_none());
            }
            (PhysicalCallSite::Table { node }, Some(PhysicalCallBinding::Table(actual))) => {
                let NodeKind::TableFunction { function, .. } =
                    &fixture.fragment.nodes()[&node].kind
                else {
                    unreachable!()
                };
                assert!(std::ptr::eq(actual, function));
                assert_eq!(actual.result_types.as_slice(), &[integer()]);
            }
            _ => panic!("wrong actual binding family"),
        }
    }
}

#[test]
fn relational_occurrences_require_fresh_ids_value_demand_actual_domain_and_kind() {
    let mut constants = novarocks_physical_plan::testkit::constant_fixture::ConstantFixture::new();
    let fixture = special_fixture(&mut constants);
    let original = fixture.relations().values().cloned().collect::<Vec<_>>();
    // Same integer in an unrelated expression namespace is valid. Real
    // relation identities must instead be unique among actual relation sites.
    assert_eq!(original[0].context.identity.call.get(), 0);
    assert!(
        fixture
            .unit()
            .control_flow()
            .uses()
            .contains_key(&ExpressionUseId::new(0))
    );
    assert!(matches!(
        fixture.candidate_relations(
            |calls| calls[1].context.identity.call = calls[0].context.identity.call
        ),
        Err(FrozenCallError::DuplicateIdentity)
    ));
    assert!(matches!(
        fixture.candidate_relations(|calls| calls[0].context.demand = EvaluationDemand::TruthOnly),
        Err(FrozenCallError::WrongContext)
    ));
    assert!(matches!(
        fixture.candidate_relations(|calls| calls[0].context.identity.role =
            novarocks_scalar_types::RelationEffectRole::MaterializedInput),
        Err(FrozenCallError::WrongContext)
    ));
    assert!(matches!(
        fixture.candidate_relations(|calls| {
            calls[0].effects.proof_scope = CallProofScope::Relation(
                novarocks_scalar_types::RelationEffectContext::call(
                    novarocks_scalar_types::RelationCallId::new(123),
                )
                .identity,
            );
        }),
        Err(FrozenCallError::WrongProofScope)
    ));
    assert!(matches!(
            fixture.candidate_relations(
                |calls| calls[0].effects.argument_control = ArgumentControl::Eager
            ),
            Err(FrozenCallError::InvalidEffects(
                EffectContractError::KindMismatch
            ))
        ));
    assert!(
        matches!(fixture.candidate_relations(|calls| { calls.pop(); }), Err(FrozenCallError::MissingSite(site)) if site == original.last().unwrap().site)
    );
    assert!(
        matches!(fixture.candidate_relations(|calls| calls[0].site = PhysicalCallSite::WriterPartial { node: fixture.fragment.root(), call: 0 }), Err(FrozenCallError::MissingSite(site)) if site == original[0].site)
    );
    let foreign = wide_relation_fixture(2);
    let checked = fixture.checked().unwrap();
    assert_eq!(
        checked.validate_fragment(&foreign.fragment, &Control::default()),
        Err(FrozenCallError::WrongFragment)
    );
    assert!(
        checked
            .binding(&foreign.fragment, original[0].site)
            .is_none()
    );
}

#[test]
fn combined_expression_and_relational_occurrences_share_one_near_over_budget() {
    let mut constants = novarocks_physical_plan::testkit::constant_fixture::ConstantFixture::new();
    for (rows, accepted) in [
        (MAX_CONTROL_USE_REFERENCES - 4, true),
        (MAX_CONTROL_USE_REFERENCES - 3, false),
    ] {
        let result = special_fixture_with_rows(rows, &mut constants);
        assert_eq!(
            rows + 4,
            MAX_CONTROL_USE_REFERENCES + usize::from(!accepted)
        );
        if accepted {
            let fixture = result.expect("exact original mixed boundary");
            assert_eq!(fixture.unit().control_flow().use_reference_count(), rows);
            assert_eq!(fixture.checked().unwrap().entries().len(), 4);
        } else {
            assert!(matches!(result, Err(FrozenCallError::TooManyItems)));
        }
    }
}

#[test]
fn entry_and_mid_quantum_compile_failures_keep_exact_outer_categories() {
    let fixture = wide_relation_fixture(300);
    let calls = fixture.relations().values().cloned().collect::<Vec<_>>();
    let checked = fixture.checked().unwrap();
    let baseline = Control::default();
    checked
        .validate_fragment(&fixture.fragment, &baseline)
        .unwrap();
    let baseline = baseline.observations.lock().unwrap().clone();
    assert!(baseline.iter().all(|(_, units)| *units <= 256));
    let first_positive = baseline.iter().find(|(_, units)| *units > 0).unwrap().1;
    for cause in [
        CompileControlError::Cancelled,
        CompileControlError::DeadlineExceeded,
        CompileControlError::ResourceExhausted,
    ] {
        for positive_only in [false, true] {
            let control = Control {
                stop: Some(cause.clone()),
                positive_only,
                observations: Mutex::default(),
            };
            assert!(
                matches!(FrozenFragmentCalls::try_new(&fixture.fragment, calls.clone(), &control), Err(FrozenCallError::Control(actual)) if actual == cause)
            );
            let observations = control.observations.lock().unwrap();
            assert_eq!(observations[0], (CompilePhase::Validate, 0));
            if positive_only {
                assert_eq!(observations.last(), Some(&(CompilePhase::Validate, 256)));
            }
            drop(observations);
            let control = Control {
                stop: Some(cause.clone()),
                positive_only,
                observations: Mutex::default(),
            };
            assert_eq!(
                checked.validate_fragment(&fixture.fragment, &control),
                Err(FrozenCallError::Control(cause.clone()))
            );
            if positive_only {
                assert_eq!(
                    control.observations.lock().unwrap().last(),
                    Some(&(CompilePhase::Validate, first_positive))
                );
            }
        }
    }
    // Actual scalar source construction retains its own 300-use primary-cause
    // test at the unit owner; an empty relation table cannot prove that work.
}

#[test]
fn call_count_preflight_rejects_over_budget_without_visiting_entries() {
    let mut constants = novarocks_physical_plan::testkit::constant_fixture::ConstantFixture::new();
    let fixture = special_fixture(&mut constants);
    let calls =
        vec![fixture.relations().values().next().unwrap().clone(); MAX_CONTROL_USE_REFERENCES + 1];
    let control = Control::default();
    assert!(matches!(
        FrozenFragmentCalls::try_new(&fixture.fragment, calls, &control),
        Err(FrozenCallError::TooManyItems)
    ));
    assert_eq!(
        *control.observations.lock().unwrap(),
        vec![(CompilePhase::Validate, 0), (CompilePhase::Validate, 0)]
    );
}

#[test]
fn relational_and_window_sites_preserve_their_own_explicit_decimal_policy() {
    use novarocks_scalar_types::DecimalOverflowPolicy::{OutputNull, ReportError};
    let mut constants = novarocks_physical_plan::testkit::constant_fixture::ConstantFixture::new();
    let mut fixture = special_fixture(&mut constants);
    let policies = [ReportError, OutputNull, ReportError, OutputNull];
    fixture.fragment = fixture
        .candidate_relations(|calls| {
            for (call, policy) in calls.iter_mut().zip(policies) {
                call.decimal_overflow_policy = policy;
            }
        })
        .unwrap();
    let checked = fixture.checked().unwrap();
    let entries = checked.entries().values().collect::<Vec<_>>();
    assert!(matches!(
        entries[0].site,
        PhysicalCallSite::Aggregate { call: 0, .. }
    ));
    assert!(matches!(
        entries[1].site,
        PhysicalCallSite::Aggregate { call: 1, .. }
    ));
    assert!(matches!(
        entries[2].site,
        PhysicalCallSite::Window { call: 0, .. }
    ));
    assert!(matches!(entries[3].site, PhysicalCallSite::Table { .. }));
    for (call, policy) in entries.into_iter().zip(policies) {
        assert_eq!(call.decimal_overflow_policy, policy);
        assert!(checked.binding(&fixture.fragment, call.site).is_some());
    }
    checked
        .validate_fragment(&fixture.fragment, &Control::default())
        .unwrap();
    assert!(std::ptr::eq(checked, fixture.checked().unwrap()));
}
