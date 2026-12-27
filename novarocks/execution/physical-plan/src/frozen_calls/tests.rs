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

//! Substitute private fragment units and observe the exact claims at each use and relation site.

use super::*;

use crate::*;
use arrow_schema::DataType;
use novarocks_expression_types::RootOrdinal;
use novarocks_scalar_types::{
    AggregateStateFormatId, ArgumentControl, ControlShape, ExpressionControlFlow,
    ExpressionInvocation, FunctionFailureBehavior, FunctionInstanceState,
    FunctionIntrinsicRowError, FunctionNullBehavior, FunctionVolatility, ObservableEffects,
    SemanticParameterId, SemanticParameterKey,
};
use novarocks_scalar_types::{CompileCheckpoints, EvaluationDemand, ExpressionUseId};
use std::sync::Mutex;

use crate::testkit::frozen_calls::*;
mod all_property_derivation;
mod dynamic_items_owned;
mod owned_property_finalization;
mod property_derivation;
mod property_formula;
mod property_proof;
mod replica;
mod visit;

impl Fixture {
    fn edit_unit(&mut self, edit: impl FnOnce(&mut novarocks_expression_types::UnitParts)) {
        let unit = self
            .candidate_unit(edit)
            .expect("fixture's intended valid claim edit");
        let mut parts = self.fragment.clone().into_parts();
        parts.nodes.get_mut(&self.primary).unwrap().expressions = Some(std::sync::Arc::new(unit));
        self.fragment = parts.into();
    }
}
#[test]
fn repeated_definition_preserves_complete_per_use_claims_and_exact_binding_borrow() {
    let mut constants = crate::testkit::constant_fixture::ConstantFixture::new();
    let mut fixture = scalar_fixture(2, 0, &mut constants);
    let reference = SemanticParameterRef {
        id: SemanticParameterId::new(u32::MAX),
        expected_key: SemanticParameterKey::TimeZone,
    };
    fixture.edit_unit(|parts| {
        let rich = &mut parts
            .claims
            .get_mut(&ExpressionUseId::new(0))
            .unwrap()
            .effects;
        rich.value_stability = FunctionVolatility::Volatile;
        rich.own_row_error = FunctionIntrinsicRowError::MayRaise;
        rich.failure_behavior = FunctionFailureBehavior::ReturnsNull;
        rich.null_behavior = FunctionNullBehavior::Strict;
        rich.instance_state = FunctionInstanceState::ScalarInstance;
        rich.observable_effects = ObservableEffects {
            rng_sampling: true,
            warnings: true,
            controlled_wait: true,
        };
        rich.environment = Box::from([reference]);
        parts
            .claims
            .get_mut(&ExpressionUseId::new(u32::MAX))
            .unwrap()
            .effects
            .proof_scope = CallProofScope::Unconditional;
    });
    let checked = fixture.checked().unwrap();
    assert_eq!(checked.fragment(), FragmentId::new(0));
    assert!(
        checked.entries().is_empty(),
        "scalar claims belong only to the node unit"
    );
    assert_eq!(fixture.claims().len(), 2);
    let actual_refs = fixture
        .claims()
        .values()
        .flat_map(|call| call.effects.environment.iter().copied())
        .collect::<Vec<_>>();
    assert_eq!(actual_refs, vec![reference]);
    let unit = fixture.unit();
    let first = &unit.control_flow().uses()[&ExpressionUseId::new(0)];
    let second = &unit.control_flow().uses()[&ExpressionUseId::new(u32::MAX)];
    assert_eq!(first.definition, second.definition);
    assert_ne!(first.context.region, second.context.region);
    let ExprKind::FunctionCall { function, .. } = &unit.definition(first.definition).unwrap().kind
    else {
        panic!("actual scalar binding")
    };
    for call in unit.claims().values() {
        let actual = &unit
            .definition(unit.control_flow().uses()[&call.context.use_id].definition)
            .unwrap()
            .kind;
        let ExprKind::FunctionCall {
            function: actual, ..
        } = actual
        else {
            panic!("exact definition")
        };
        assert!(std::ptr::eq(actual, function));
        assert_eq!(
            call.context,
            unit.control_flow().uses()[&call.context.use_id].context
        );
    }
    assert_ne!(
        unit.claims()[&first.context.use_id].effects.value_stability,
        function.legacy_metadata.as_ref().unwrap().volatility
    );
}

// Pure unit rejection scenarios moved, without dropping their assertions, to
// expression-contract-claims.candidate.rs in this offline proposal:
// missing_extra_duplicate_foreign_fragment_context_scope_and_control_fail_closed
// malformed_full_effect_shape_and_duplicate_environment_are_rejected
// type_only_parent_retains_static_child_binding_without_runtime_child_claim
// The fragment/snapshot part is also retained by property_proof_tests.

#[test]
fn one_scalar_definition_has_independent_guarded_case_value_occurrences() {
    let mut constants = crate::testkit::constant_fixture::ConstantFixture::new();
    let mut fixture = case_fixture(&mut constants);
    fixture.edit_unit(|parts| {
        parts
            .claims
            .get_mut(&ExpressionUseId::new(u32::MAX))
            .unwrap()
            .effects
            .own_row_error = FunctionIntrinsicRowError::MayRaise;
    });
    fixture.checked().unwrap();
    let first = &fixture.claims()[&ExpressionUseId::new(0)];
    let then = &fixture.claims()[&ExpressionUseId::new(u32::MAX)];
    assert_eq!(first.context.demand, EvaluationDemand::Value);
    assert_eq!(then.context.demand, EvaluationDemand::Value);
    assert_ne!(first.context.region, then.context.region);
    assert_eq!(
        then.effects.proof_scope,
        CallProofScope::Region(then.context.region)
    );
    assert_eq!(
        then.effects.own_row_error,
        FunctionIntrinsicRowError::MayRaise
    );
    assert_eq!(
        fixture.unit().control_flow().uses()[&first.context.use_id].definition,
        fixture.unit().control_flow().uses()[&then.context.use_id].definition
    );
    // Cross-region scalar proof refusal is tested at its real unit constructor
    // in scalar_claim_cannot_borrow_another_guarded_occurrences_proof.
}

#[test]
fn decimal_policy_is_independent_of_equal_effects_and_call_context() {
    use novarocks_scalar_types::DecimalOverflowPolicy::{OutputNull, ReportError};
    let mut constants = crate::testkit::constant_fixture::ConstantFixture::new();
    let mut fixture = scalar_fixture(1, 83, &mut constants);
    let before = fixture.claims()[&ExpressionUseId::new(0)].clone();
    fixture.edit_unit(|parts| {
        parts
            .claims
            .get_mut(&ExpressionUseId::new(0))
            .unwrap()
            .decimal_overflow_policy = ReportError
    });
    fixture.checked().unwrap();
    let after = &fixture.claims()[&ExpressionUseId::new(0)];
    assert_eq!(before.context, after.context);
    assert_eq!(before.effects, after.effects);
    assert_eq!(before.decimal_overflow_policy, OutputNull);
    assert_eq!(after.decimal_overflow_policy, ReportError);
    assert_ne!(&before, after);
    let repeated = fixture.candidate_unit(|_| {}).unwrap();
    assert_eq!(&repeated, fixture.unit());
}

#[test]
fn shared_definition_occurrences_keep_distinct_decimal_policies_in_one_table() {
    use novarocks_scalar_types::DecimalOverflowPolicy::{OutputNull, ReportError};
    let mut constants = crate::testkit::constant_fixture::ConstantFixture::new();
    let mut fixture = scalar_fixture(2, 84, &mut constants);
    fixture.edit_unit(|parts| {
        for call in parts.claims.values_mut() {
            call.effects.proof_scope = CallProofScope::Unconditional;
        }
        parts
            .claims
            .get_mut(&ExpressionUseId::new(0))
            .unwrap()
            .decimal_overflow_policy = ReportError;
        parts
            .claims
            .get_mut(&ExpressionUseId::new(u32::MAX))
            .unwrap()
            .decimal_overflow_policy = OutputNull;
    });
    fixture.checked().unwrap();
    let first = &fixture.claims()[&ExpressionUseId::new(0)];
    let second = &fixture.claims()[&ExpressionUseId::new(u32::MAX)];
    assert_eq!(first.effects, second.effects);
    let first_id = fixture.unit().control_flow().uses()[&first.context.use_id].definition;
    let second_id = fixture.unit().control_flow().uses()[&second.context.use_id].definition;
    assert_eq!(first_id, second_id);
    let ExprKind::FunctionCall {
        function: first_binding,
        ..
    } = &fixture.unit().definition(first_id).unwrap().kind
    else {
        panic!("actual binding")
    };
    let ExprKind::FunctionCall {
        function: second_binding,
        ..
    } = &fixture.unit().definition(second_id).unwrap().kind
    else {
        panic!("actual binding")
    };
    assert!(std::ptr::eq(first_binding, second_binding));
    assert_eq!(first.decimal_overflow_policy, ReportError);
    assert_eq!(second.decimal_overflow_policy, OutputNull);
}
