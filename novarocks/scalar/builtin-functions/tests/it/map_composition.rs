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

use std::{sync::Arc, time::Duration};

use arrow_array::{Array, ArrayRef, Int32Array, Int64Array, ListArray, MapArray, types};
use arrow_schema::DataType;
use novarocks_builtin_functions::build_builtin_engine_function_catalog;
use novarocks_functions::CallArgumentUses;
use novarocks_functions::CallEffectInput;
use novarocks_functions::EvaluatedArgument;
use novarocks_functions::FunctionArgument;
use novarocks_functions::FunctionBindingRequest;
use novarocks_functions::FunctionKind;
use novarocks_functions::KernelEvaluationControl;
use novarocks_functions::KernelFailure;
use novarocks_functions::PreparedPureKernel;
use novarocks_functions::PureCallPreparation;
use novarocks_functions::RowDataError;
use novarocks_functions::ScalarEvaluationInstance;
use novarocks_functions::ScopedExpressionEffects;
use novarocks_functions::Selection;
use novarocks_functions::testkit::checked_evaluation::CheckedScalar;
use novarocks_scalar_types::{
    CallProofScope, CompileControlError, CompilePhase, DecimalOverflowPolicy, EvaluationDemand,
    EvaluationRegionId, ExpressionEffectContext, ExpressionUseId, FunctionValueType,
    PureCompileControl, SemanticParameters,
};

struct Control;

impl PureCompileControl for Control {
    fn checkpoint(&self, _: CompilePhase, _: u32) -> Result<(), CompileControlError> {
        Ok(())
    }
}

impl KernelEvaluationControl for Control {
    fn checkpoint(&self, _: u32) -> Result<(), KernelFailure> {
        Ok(())
    }

    fn wait(&self, _: Duration) -> Result<(), KernelFailure> {
        panic!("collection kernels must not wait");
    }
}

#[derive(Debug)]
struct Output {
    values: ArrayRef,
    errors: Box<[RowDataError]>,
}

impl Output {
    fn values(&self) -> &ArrayRef {
        &self.values
    }

    fn errors(&self) -> &[RowDataError] {
        &self.errors
    }
}

fn invoke(name: &str, columns: &[ArrayRef], rows: usize) -> Result<Output, KernelFailure> {
    let catalog = build_builtin_engine_function_catalog().unwrap();
    let arguments = columns
        .iter()
        .map(|column| FunctionArgument::Value {
            value_type: FunctionValueType::new(column.data_type().clone(), true),
            constant: None,
        })
        .collect::<Vec<_>>();
    let request = FunctionBindingRequest {
        expected_result_type: None,
        arguments: &arguments,
        logical_argument_count: arguments.len(),
    };
    let bound = catalog
        .resolve_bound_user(name, FunctionKind::Scalar, request, &Control)
        .unwrap();
    let evaluated = columns
        .iter()
        .map(EvaluatedArgument::Column)
        .collect::<Vec<_>>();
    invoke_bound(&catalog, bound, request, Selection::all(rows), &evaluated)
}

fn invoke_bound(
    catalog: &novarocks_functions::EngineFunctionCatalog,
    bound: novarocks_functions::ResolvedFunctionBinding,
    request: FunctionBindingRequest<'_>,
    selection: Selection<'_>,
    evaluated: &[EvaluatedArgument<'_>],
) -> Result<Output, KernelFailure> {
    let selected = Arc::new(bound.selected);
    let uses = (1..=request.arguments.len() as u32)
        .map(|index| Some(ExpressionUseId::new(index)))
        .collect::<Vec<_>>();
    let context = ExpressionEffectContext {
        use_id: ExpressionUseId::new(0),
        region: EvaluationRegionId::new(0),
        demand: EvaluationDemand::Value,
    };
    let parameters = SemanticParameters::try_new([]).unwrap();
    let prepared = catalog
        .prepare_fresh_selected(
            CallEffectInput {
                context: context.into(),
                argument_uses: CallArgumentUses::SelectedChannels(&uses),
                function_id: &bound.function_id,
                kind: FunctionKind::Scalar,
                selected: &selected,
                request,
                environment: &[],
                parameters: &parameters,
                decimal_overflow_policy: DecimalOverflowPolicy::ReportError,
                proof_scope: CallProofScope::Unconditional,
            },
            Arc::clone(&selected),
            PureCallPreparation::Scalar {
                arguments: ScopedExpressionEffects::pure_value(context),
            },
            &Control,
        )
        .unwrap()
        .into_prepared();
    let PreparedPureKernel::Scalar(prepared) = prepared else {
        panic!("expected scalar kernel");
    };
    let mut instance = ScalarEvaluationInstance::instantiate_with_allocator(
        prepared,
        Some(Arc::new(
            novarocks_functions::testkit::CountingAllocator::new(usize::MAX),
        )),
    )
    .unwrap();
    let (_, values, errors) = instance
        .evaluate_checked(selection, evaluated, &Control)?
        .into_parts();
    Ok(Output { values, errors })
}

fn evaluate(name: &str, columns: &[ArrayRef], rows: usize) -> Output {
    invoke(name, columns, rows).unwrap()
}

#[test]
fn empty_map_cardinality_is_zero() {
    let empty = evaluate("map", &[], 2);
    assert!(empty.errors().is_empty());
    let actual = empty.values().as_any().downcast_ref::<MapArray>().unwrap();
    assert_eq!(actual.keys().data_type(), &DataType::Null);
    assert_eq!(actual.values().data_type(), &DataType::Null);
    assert_eq!(actual.value_offsets(), &[0, 0, 0]);
    let count = evaluate("cardinality", &[empty.values().clone()], 2);
    let counts = count
        .values()
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    assert_eq!(counts.iter().collect::<Vec<_>>(), [Some(0), Some(0)]);
}
#[test]
fn map_entries_projects_anonymous_fields_and_concat_keeps_last_value() {
    use arrow_array::StructArray;
    use novarocks_scalar_types::ValueKind;

    let list = |items: Vec<Option<i32>>| -> ArrayRef {
        Arc::new(ListArray::from_iter_primitive::<types::Int32Type, _, _>([
            Some(items),
        ]))
    };
    let a = evaluate(
        "map",
        &[list(vec![Some(1), Some(2)]), list(vec![Some(10), Some(20)])],
        1,
    );
    let b = evaluate(
        "map",
        &[list(vec![Some(2), Some(3)]), list(vec![None, Some(30)])],
        1,
    );
    let merged = evaluate("map_concat", &[a.values().clone(), b.values().clone()], 1);
    let key: ArrayRef = Arc::new(Int32Array::from(vec![2]));
    let found = evaluate("element_at", &[merged.values().clone(), key], 1);
    assert_eq!(
        found.values().to_data(),
        Int32Array::from(vec![None]).to_data()
    );

    let output = evaluate("map_entries", &[merged.values().clone()], 1);
    let list = output
        .values()
        .as_any()
        .downcast_ref::<ListArray>()
        .unwrap();
    let entries = list
        .values()
        .as_any()
        .downcast_ref::<StructArray>()
        .unwrap();
    let declared = FunctionValueType::new(list.data_type().clone(), true);
    let item = declared.child_at(0).unwrap();
    let ValueKind::Struct(fields) = item.value_type().kind() else {
        panic!("ROW item")
    };
    assert_eq!(
        fields
            .iter()
            .map(|field| field.row_name())
            .collect::<Vec<_>>(),
        vec![None, None]
    );
    assert!(!fields[0].value_type().nullable());
    let merged = merged.values().as_any().downcast_ref::<MapArray>().unwrap();
    assert_eq!(entries.column(0).to_data(), merged.keys().to_data());
    assert_eq!(entries.column(1).to_data(), merged.values().to_data());
    let keys = entries
        .column(0)
        .as_any()
        .downcast_ref::<Int32Array>()
        .unwrap();
    let values = entries
        .column(1)
        .as_any()
        .downcast_ref::<Int32Array>()
        .unwrap();
    let mut pairs: Vec<_> = keys.values().iter().copied().zip(values.iter()).collect();
    pairs.sort_unstable_by_key(|pair| pair.0);
    assert_eq!(pairs, vec![(1, Some(10)), (2, None), (3, Some(30))]);
}

#[test]
fn map_concat_direct_nullable_roots_in_both_positions() {
    let list: ArrayRef = Arc::new(ListArray::from_iter_primitive::<types::Int32Type, _, _>([
        Some(vec![Some(1)]),
    ]));
    let map = evaluate("map", &[list.clone(), list], 1).values;
    let missing = arrow_array::new_null_array(map.data_type(), 1);
    for args in [[map.clone(), missing.clone()], [missing, map]] {
        let out = invoke("map_concat", &args, 1).unwrap();
        assert!(out.errors().is_empty());
        assert_eq!(out.values().len(), 1);
        assert!(out.values().is_null(0));
    }
}
