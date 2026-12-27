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

use arrow_schema::DataType;
use novarocks_functions::*;
fn argument(ty: FunctionValueType) -> FunctionArgument {
    FunctionArgument::Value {
        value_type: ty,
        constant: None,
    }
}
fn request(arguments: &[FunctionArgument]) -> FunctionBindingRequest<'_> {
    FunctionBindingRequest {
        arguments,
        logical_argument_count: arguments.len(),
        expected_result_type: None,
    }
}

use novarocks_scalar_types::{
    CallProofScope, DecimalOverflowPolicy, EvaluationDemand, EvaluationRegionId,
    ExpressionEffectContext, ExpressionUseId, SemanticParameters,
};
use std::sync::Arc;
fn context() -> ExpressionEffectContext {
    ExpressionEffectContext {
        use_id: ExpressionUseId::new(17),
        region: EvaluationRegionId::new(5),
        demand: EvaluationDemand::Value,
    }
}
fn input<'a>(
    owner: &'a FunctionId,
    selected: &'a FunctionBindingSelection,
    arguments: &'a [FunctionArgument],
    uses: &'a [Option<ExpressionUseId>],
    parameters: &'a SemanticParameters,
) -> CallEffectInput<'a> {
    CallEffectInput {
        context: (context()).into(),
        argument_uses: CallArgumentUses::SelectedChannels(uses),
        function_id: owner,
        kind: FunctionKind::Scalar,
        selected,
        request: request(arguments),
        environment: &[],
        parameters,
        decimal_overflow_policy: DecimalOverflowPolicy::ReportError,
        proof_scope: CallProofScope::Region(context().region),
    }
}
fn uses(count: usize) -> Vec<Option<ExpressionUseId>> {
    (0..count)
        .map(|ordinal| Some(ExpressionUseId::new(100 + ordinal as u32)))
        .collect()
}
fn preparation() -> PureCallPreparation {
    PureCallPreparation::ControlIntrinsic {
        arguments: ScopedExpressionEffects::pure_value(context()),
    }
}

#[test]
fn ordered_regexp_prepares_only_the_original_operation_and_selected_types() {
    let catalog = testkit::installed_bundles(&[&novarocks_string_functions::StringFunctions]);
    let control = binding_test_control();
    let parameters = SemanticParameters::default();
    for (name, late) in [
        ("regexp_like", &[][..]),
        ("regexp_split", &[]),
        ("regexp_count", &[]),
        ("regexp_position", &[]),
        ("regexp_position", &[DataType::Int32]),
        ("regexp_position", &[DataType::Int32, DataType::Int32]),
        ("regexp_extract", &[]),
        ("regexp_extract", &[DataType::Int64]),
        ("regexp_extract_all", &[]),
        ("regexp_extract_all", &[DataType::Int64]),
        ("regexp_replace", &[]),
        ("regexp_replace", &[DataType::Utf8]),
    ] {
        let arguments = [DataType::Utf8, DataType::Utf8]
            .into_iter()
            .chain(late.iter().cloned())
            .map(|ty| argument(FunctionValueType::new(ty, true)))
            .collect::<Vec<_>>();
        let uses = uses(arguments.len());
        let bound = catalog
            .metadata()
            .resolve_bound_user(name, FunctionKind::Scalar, request(&arguments), control)
            .unwrap();
        let owner = bound.function_id;
        let selected = Arc::new(bound.selected);
        let exact = input(&owner, &selected, &arguments, &uses, &parameters);
        let fresh = catalog
            .prepare_fresh(exact, selected.clone(), preparation(), control)
            .unwrap();
        let frozen = catalog
            .prepare_frozen(
                exact,
                selected.clone(),
                fresh.call_contract().effects(),
                preparation(),
                control,
            )
            .unwrap();
        for specialization in [&fresh, &frozen] {
            let PreparedPureKernel::OrderedRegexp(_) = specialization.prepared() else {
                panic!("ordered regexp must retain its prepared operation");
            };
            assert!(Arc::ptr_eq(
                specialization.call_contract().selected_owner(),
                &selected
            ));
        }

        // Two-argument extract and replace share the same text carriers.
        // Matching the shape alone must not authorize the other operation.
        let other = if name == "regexp_extract" {
            "regexp_replace"
        } else {
            "regexp_extract"
        };
        let alternate = catalog
            .metadata()
            .definition(other, FunctionKind::Scalar)
            .unwrap()
            .binding_declaration()
            .unwrap()
            .function_id();
        let mut wrong_operation = exact;
        wrong_operation.function_id = alternate;
        assert!(
            catalog
                .prepare_fresh(wrong_operation, selected.clone(), preparation(), control)
                .is_err()
        );

        let mut wrong_count = exact;
        wrong_count.request.logical_argument_count = 1;
        assert!(
            catalog
                .prepare_fresh(wrong_count, selected.clone(), preparation(), control)
                .is_err()
        );
        let mut wrong_type = selected.as_ref().clone();
        wrong_type.result_type =
            FunctionResultType::Scalar(FunctionValueType::new(DataType::Float64, true));
        let wrong_type = Arc::new(wrong_type);
        assert!(
            catalog
                .prepare_fresh(
                    input(&owner, &wrong_type, &arguments, &uses, &parameters),
                    wrong_type.clone(),
                    preparation(),
                    control
                )
                .is_err()
        );
    }
}

#[test]
fn ordered_regexp_public_forms_leave_the_existing_overloads_intact() {
    let catalog = testkit::installed_bundles(&[&novarocks_string_functions::StringFunctions]);
    for (name, result) in [
        ("regexp_like", "boolean"),
        ("regexp_split", "array(varchar(x))"),
    ] {
        let mut rows = catalog
            .public_function_overloads()
            .filter(|r| r.name == name);
        let row = rows.next().unwrap();
        assert_eq!(row.kind, FunctionKind::Scalar);
        assert_eq!(row.return_type, result);
        assert_eq!(row.argument_types, "varchar(x), joniregexp");
        assert!(row.deterministic);
        assert!(rows.next().is_none());
    }
    for (name, count) in [
        ("regexp_count", 1),
        ("regexp_position", 3),
        ("regexp_extract", 2),
        ("regexp_extract_all", 2),
        ("regexp_replace", 2),
    ] {
        let rows = catalog
            .public_function_overloads()
            .filter(|r| r.name == name);
        assert_eq!(
            rows.inspect(|row| assert!(!row.argument_types.contains("joniregexp")))
                .count(),
            count
        );
    }
}
