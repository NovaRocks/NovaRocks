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

use arrow_array::{
    Array, ArrayRef, Int32Array, Int64Array, ListArray,
    builder::{Int32Builder, MapBuilder},
    types,
};
use arrow_schema::DataType;
use novarocks_builtin_functions::build_builtin_engine_function_catalog;
use novarocks_builtin_functions::testkit::shared_installed_builtin_owner_catalogue;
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
use novarocks_functions::testkit::CallBinding;
use novarocks_functions::testkit::CallCase;
use novarocks_functions::testkit::checked_evaluation::CheckedScalar;
use novarocks_functions::testkit::scalar::ArgumentKind;
use novarocks_functions::testkit::scalar::Coverage;
use novarocks_functions::testkit::scalar::ExpectedRow;
use novarocks_functions::testkit::scalar::RunShape;
use novarocks_functions::testkit::scalar::ScalarCase;
use novarocks_functions::testkit::scalar::ScalarReport;
use novarocks_functions::testkit::scalar::check_scalar;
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
fn row_constructor_keeps_sparse_selection_broadcast_and_child_nulls() {
    use arrow_array::StructArray;
    use arrow_schema::Field;
    let id: ArrayRef = Arc::new(Int32Array::from(vec![7]));
    let nullable: ArrayRef = Arc::new(Int32Array::from(vec![Some(10), None, Some(30), Some(40)]));
    let result_type = FunctionValueType::new(
        DataType::Struct(
            vec![
                Field::new("ID", DataType::Int32, false),
                Field::new("", DataType::Int32, true),
            ]
            .into(),
        ),
        false,
    );
    let arguments = [
        FunctionArgument::Value {
            value_type: FunctionValueType::new(DataType::Int32, false),
            constant: None,
        },
        FunctionArgument::Value {
            value_type: FunctionValueType::new(DataType::Int32, true),
            constant: None,
        },
    ];
    let request = FunctionBindingRequest {
        arguments: &arguments,
        logical_argument_count: arguments.len(),
        expected_result_type: Some(&result_type),
    };
    let catalog = build_builtin_engine_function_catalog().unwrap();
    let bound = catalog
        .resolve_bound_trusted("row", FunctionKind::Scalar, request, &Control)
        .unwrap();
    let evaluated = [
        EvaluatedArgument::Scalar(&id),
        EvaluatedArgument::Column(&nullable),
    ];
    let selection = Selection::try_sparse(4, &[1, 3]).unwrap();
    let output = invoke_bound(&catalog, bound, request, selection, &evaluated).unwrap();
    assert!(output.errors().is_empty());
    let row = output
        .values()
        .as_any()
        .downcast_ref::<StructArray>()
        .unwrap();
    assert_eq!(row.null_count(), 0);
    assert_eq!(row.data_type(), result_type.data_type());
    assert_eq!(
        row.column(0).to_data(),
        Int32Array::from(vec![7, 7]).to_data()
    );
    assert_eq!(
        row.column(1).to_data(),
        Int32Array::from(vec![None, Some(40)]).to_data()
    );
}

#[test]
fn list_cardinality_preserves_nulls_and_empty_values() {
    let list: ArrayRef = Arc::new(ListArray::from_iter_primitive::<types::Int32Type, _, _>([
        Some(vec![None, Some(2)]),
        None,
        Some(vec![]),
        Some(vec![Some(7)]),
    ]));
    let count = evaluate("cardinality", &[list.slice(0, 2)], 2);
    let counts = count
        .values()
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    assert_eq!(counts.iter().collect::<Vec<_>>(), [Some(2), None]);

    let report = check_cardinality(&list, &[Some(2), None, Some(0), Some(1)], 0);
    let sparse = report
        .runs
        .iter()
        .filter(|run| run.coverage.contains(&Coverage::DefaultSparse))
        .collect::<Vec<_>>();
    assert_eq!(sparse.len(), 2);
    for run in sparse {
        assert_eq!(run.context.selected_rows, [1, 3]);
        let actual = run.values.as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(actual.iter().collect::<Vec<_>>(), [None, Some(1)]);
    }
}

fn collection_binding(column: &ArrayRef) -> FunctionArgument {
    FunctionArgument::Value {
        value_type: FunctionValueType::from_legacy_declared_projection(
            column.data_type().clone(),
            true,
        ),
        constant: None,
    }
}

fn check_cardinality(source: &ArrayRef, values: &[Option<i64>], source_row: usize) -> ScalarReport {
    let catalogue = shared_installed_builtin_owner_catalogue();
    let bindings = [collection_binding(source)];
    let call = CallCase::scalar(
        "cardinality",
        &catalogue,
        CallBinding::User("cardinality"),
        &bindings,
    );
    let arguments = [EvaluatedArgument::Column(source)];
    let expected: ArrayRef = Arc::new(Int64Array::from(values.to_vec()));
    let rows = values
        .iter()
        .map(|value| {
            if value.is_some() {
                ExpectedRow::Value
            } else {
                ExpectedRow::SqlNull
            }
        })
        .collect::<Vec<_>>();
    let result_type = FunctionValueType::new(DataType::Int64, true);
    let mut case = ScalarCase::new(
        call,
        source.len(),
        &arguments,
        &result_type,
        Some(&expected),
        &rows,
    );
    let sources = [(0, source_row)];
    case.broadcast_sources = &sources;
    let report = check_scalar(&case).unwrap();
    assert_broadcast_arguments(&report, &sources);
    report
}

fn assert_broadcast_arguments(report: &ScalarReport, sources: &[(usize, usize)]) {
    let argument_count = report.pair.bound().selected.argument_types.len();
    for prepared in [report.pair.fresh(), report.pair.frozen()] {
        let PreparedPureKernel::Scalar(kernel) = prepared.prepared() else {
            panic!("a collection sample must install an ordinary scalar");
        };
        for &(argument, _) in sources {
            assert!(kernel.supports_scalar_broadcast(argument));
        }
        assert!(!kernel.supports_scalar_broadcast(argument_count));
    }
    for &(argument, source_row) in sources {
        let scalar = report
            .runs
            .iter()
            .find(|run| {
                run.context.shape
                    == Some(RunShape::BroadcastScalar {
                        argument,
                        source_row,
                    })
            })
            .unwrap();
        let column = report
            .runs
            .iter()
            .find(|run| {
                run.context.shape
                    == Some(RunShape::BroadcastColumn {
                        argument,
                        source_row,
                    })
            })
            .unwrap();
        assert!(!scalar.context.selected_rows.is_empty());
        assert_eq!(scalar.context.selected_rows, column.context.selected_rows);
        assert_eq!(
            scalar.context.arguments[argument].kind,
            ArgumentKind::Scalar
        );
        assert_eq!(scalar.context.arguments[argument].rows, 1);
        assert_eq!(
            column.context.arguments[argument].kind,
            ArgumentKind::Column
        );
        assert_eq!(
            column.context.arguments[argument].rows,
            column.context.batch_rows
        );
    }
}

#[test]
fn scalar_broadcast_differential_for_list_and_map_cardinality() {
    let list: ArrayRef = Arc::new(ListArray::from_iter_primitive::<types::Int32Type, _, _>([
        Some(vec![None, Some(7), None]),
        Some(vec![]),
        None,
        Some(vec![Some(9)]),
        Some(vec![None]),
    ]));
    let mut map = MapBuilder::new(None, Int32Builder::new(), Int32Builder::new());
    for (entries, present) in [
        (vec![(1, None), (2, Some(20))], true),
        (vec![], true),
        (vec![(3, None), (4, None)], false),
        (vec![(5, Some(50))], true),
        (vec![(6, None)], true),
    ] {
        for (key, value) in entries {
            map.keys().append_value(key);
            map.values().append_option(value);
        }
        map.append(present).unwrap();
    }
    let map: ArrayRef = Arc::new(map.finish());
    for (source, values) in [
        (list, [Some(3), Some(0), None, Some(1), Some(1)]),
        (map, [Some(2), Some(0), None, Some(1), Some(1)]),
    ] {
        for source_row in [1, 2, 3] {
            let report = check_cardinality(&source, &values, source_row);
            for run in report
                .runs
                .iter()
                .filter(|run| run.coverage.contains(&Coverage::Broadcast))
            {
                let actual = run.values.as_any().downcast_ref::<Int64Array>().unwrap();
                assert!(actual.iter().all(|value| value == values[source_row]));
            }
        }
    }
}
