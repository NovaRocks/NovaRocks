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

//! Start with the original columns. Expression must materialize the selected
//! common element type before the row body can copy either argument.

use super::*;
use arrow::{
    array::{BinaryArray, ListArray},
    buffer::OffsetBuffer,
    datatypes::{Field, Int32Type},
};
use novarocks_functions::{
    EngineFunctionCatalogBuilder, FunctionArgument, FunctionArgumentType, FunctionBindingRequest,
    FunctionFailureBehavior, FunctionIntrinsicRowError, FunctionResultType, FunctionVisibility,
    FunctionVolatility, KernelFailure, PureEngineFunctionCatalog, PureImplementationId,
    ScalarCallContract,
    authoring::{
        ArgumentControl, FunctionEffectDeclaration, FunctionInstanceState, FunctionNullBehavior,
        ObservableEffects, PureCompileControl, ScalarFunctionFacts, ScalarImplementation,
        ScalarOverload, ScalarPartialDefinition, Signature, TypeSpec,
        row::{
            Array as ArrayArg, Nested, RowFailure, RowFunction, RowInputs, RowKernelFactory,
            RowOutput, RowResult, RowWork,
        },
    },
    testkit::{CallBinding, CallCase},
    validate_installed_operator_functions,
};
use novarocks_scalar_types::{TrinoCastMode, ValueTypeStorageLifetime};
use std::sync::LazyLock;

const COPY: &str = "copy_array_items";

struct CopyItems;

impl RowFunction for CopyItems {
    type Inputs = (ArrayArg<Nested>, ArrayArg<Nested>);
    type Output = ArrayArg<Nested>;
    type State = ();

    fn prepare(
        &self,
        _: &ScalarCallContract,
        _: FunctionBindingRequest<'_>,
        _: &dyn PureCompileControl,
    ) -> Result<(), KernelFailure> {
        Ok(())
    }

    fn evaluate<'batch, 'row, 'control: 'row>(
        &self,
        _: &(),
        (left, right): <Self::Inputs as RowInputs>::Values<'batch, 'row, 'control>,
        writer: &mut <Self::Output as RowOutput>::Writer<'row, 'control>,
        _: &'row RowWork<'control>,
    ) -> Result<RowResult<()>, RowFailure> {
        let (left, right) = (left.unwrap(), right.unwrap());
        for item in left.iter().chain(right.iter()) {
            writer.element(|slot| slot.copy_from(item?))?;
        }
        Ok(RowResult::Value(()))
    }
}

static FUNCTIONS: LazyLock<PureEngineFunctionCatalog> = LazyLock::new(|| {
    let array = TypeSpec::List(Box::new(TypeSpec::Any("T")));
    let definition = ScalarPartialDefinition {
        facts: ScalarFunctionFacts {
            name: COPY,
            visibility: FunctionVisibility::Public,
            description: "",
        },
        overloads: vec![ScalarOverload {
            dependencies: Vec::new(),
            may_raise_invocation_data: false,
            signature: Signature::new(vec![array.clone(), array.clone()], array),
            effects: FunctionEffectDeclaration {
                value_stability: FunctionVolatility::Immutable,
                own_row_error: FunctionIntrinsicRowError::NoRowError,
                failure_behavior: FunctionFailureBehavior::Propagate,
                argument_control: ArgumentControl::OrderedNull,
                null_behavior: FunctionNullBehavior::Strict,
                instance_state: FunctionInstanceState::None,
                observable_effects: ObservableEffects::NONE,
                environment_dependencies: Box::new([]),
            },
            implementation_id: PureImplementationId::try_new("test/copy-array-items/v1").unwrap(),
            support_version: "test-v1",
            result_type: None,
            static_row_error: None,
            refine_effects: None,
            implementation: ScalarImplementation::Row(RowKernelFactory::new(CopyItems)),
        }],
    };
    let mut builder = EngineFunctionCatalogBuilder::new();
    builder
        .register_partial_scalar("test copy", definition)
        .unwrap();
    novarocks_builtin_functions::contribute_builtin_functions(&mut builder).unwrap();
    let metadata = builder.seal_bound().unwrap();
    let mut builder = EngineFunctionCatalogBuilder::new();
    for definition in metadata.definitions() {
        if definition.pure_definition_exclusion().is_none() {
            builder.register(definition.clone()).unwrap();
        }
    }
    let catalog = builder
        .seal_checked_pure(metadata.checked_pure_installations())
        .unwrap();
    validate_installed_operator_functions(&catalog, &HarnessControl).unwrap();
    catalog
});

fn list(values: ArrayRef, offsets: &[i32], nullable_item: bool) -> ArrayRef {
    Arc::new(ListArray::new(
        Arc::new(Field::new_list_field(
            values.data_type().clone(),
            nullable_item,
        )),
        OffsetBuffer::new(offsets.to_vec().into()),
        values,
        None,
    ))
}

fn columns(left: &ArrayRef, right: &ArrayRef) -> [TextColumn; 2] {
    [
        column("a", 1, left.data_type().clone(), false),
        column("b", 2, right.data_type().clone(), false),
    ]
}

// Only a needs conversion. Check the actual argument edges in both orders,
// including the original input identity underneath the conversion.
fn check_orders(
    functions: &PureEngineFunctionCatalog,
    name: &str,
    columns: &[TextColumn; 2],
    data: &RecordBatch,
    expected: &[ArrayRef; 2],
) {
    let parameters = parameters();
    let ctx = context(functions, &parameters);
    for (order, expected) in [[0usize, 1], [1, 0]].into_iter().zip(expected) {
        let arguments = order.map(|i| FunctionArgument::Value {
            value_type: columns[i].value_type.clone(),
            constant: None,
        });
        let selected = CallCase::scalar(name, functions, CallBinding::User(name), &arguments)
            .bind(&HarnessControl)
            .unwrap();
        let target = FunctionValueType::new(expected.data_type().clone(), false);
        assert_eq!(
            &*selected.selected.argument_types,
            &order.map(|_| FunctionArgumentType::Value(target.clone()))
        );
        let result_type = FunctionValueType::new(expected.data_type().clone(), true);
        assert_eq!(
            selected.selected.result_type,
            FunctionResultType::Scalar(result_type.clone())
        );
        let [first, second] = order.map(|i| &columns[i].name);
        let sql = format!("{name}({first},{second})");
        let typed = compile(&sql, columns, &ctx);
        let unit = typed.unit();
        let root = unit.definition(unit.roots()[0].definition).unwrap();
        let ExprKind::FunctionCall { function, args } = &root.kind else {
            panic!("expected a scalar call for {sql}");
        };
        assert_eq!(function.function_id, selected.function_id);
        assert_eq!(function.overload, selected.selected.overload);
        assert_eq!(function.argument_types, selected.selected.argument_types);
        assert_eq!(root.ty, result_type);
        assert_eq!(function.result_type, result_type);
        assert_eq!(args.len(), 2);
        for (&id, index) in args.iter().zip(order) {
            let argument = unit.definition(id).unwrap();
            assert_eq!(argument.ty, target, "{sql}");
            let source = match (index, name, &argument.kind) {
                (1, _, _) => argument,
                (
                    0,
                    COPY,
                    ExprKind::Cast {
                        expr,
                        cast_mode: TrinoCastMode::Implicit,
                        ..
                    },
                ) => unit.definition(*expr).unwrap(),
                (0, "concat", ExprKind::FunctionCall { function, args }) => {
                    assert_eq!(
                        function.overload,
                        novarocks_functions::authoring::ExactPattern::Conversion(
                            novarocks_functions::value_conversion::Conversion::ArrayCommon
                        )
                        .identity()
                        .unwrap()
                    );
                    assert_eq!(args.len(), 1);
                    unit.definition(args[0]).unwrap()
                }
                _ => panic!("unexpected conversion for {sql}: {:?}", argument.kind),
            };
            assert_eq!(source.kind.input_value(), Some(columns[index].value));
            assert_eq!(source.ty, columns[index].value_type);
        }
        let result = evaluate(&typed, data);
        assert!(result.batch.errors.is_empty(), "{sql}");
        assert_eq!(result.batch.values.to_data(), expected.to_data(), "{sql}");
    }
}

#[test]
fn widens_required_integer_items_before_copying_empty_and_null_arrays() {
    // Rows of a: [[1]], [[]]. Rows of b: [[2, NULL]], [NULL].
    let left = list(
        list(Arc::new(Int32Array::from(vec![1])), &[0, 1, 1], false),
        &[0, 1, 2],
        true,
    );
    let integers =
        |rows| Arc::new(ListArray::from_iter_primitive::<Int32Type, _, _>(rows)) as ArrayRef;
    let one = Some(vec![Some(1)]);
    let two = Some(vec![Some(2), None]);
    let empty = Some(vec![]);
    let right = list(integers(vec![two.clone(), None]), &[0, 1, 2], true);
    let columns = columns(&left, &right);
    let data = batch(&columns, vec![left, right]);
    let expected = [
        vec![one.clone(), two.clone(), empty.clone(), None],
        vec![two, one, None, empty],
    ]
    .map(|rows| list(integers(rows), &[0, 2, 4], true));
    check_orders(&FUNCTIONS, COPY, &columns, &data, &expected);
}

#[test]
fn converts_only_the_offset_text_before_copying_both_sources() {
    let a = "long offset text";
    let b = "different long view text";
    let left = list(Arc::new(StringArray::from(vec![a])), &[0, 1], true);
    let right = list(Arc::new(StringViewArray::from(vec![b])), &[0, 1], true);
    let columns = columns(&left, &right);
    let data = batch(&columns, vec![left, right]);
    let expected = [vec![a, b], vec![b, a]]
        .map(|values| list(Arc::new(StringViewArray::from(values)), &[0, 2], true));
    check_orders(&FUNCTIONS, COPY, &columns, &data, &expected);
}

#[test]
fn binary_leaf_conversion_is_independent_of_shared_semantic_nodes() {
    let a = &b"long offset binary\xff"[..];
    let b = &b"long view binary\xfe"[..];
    let wrap = |values: ArrayRef| list(list(values, &[0, 1], true), &[0, 1], true);
    let left = wrap(Arc::new(BinaryArray::from(vec![a])));
    let right = wrap(Arc::new(BinaryViewArray::from(vec![b])));
    let expected = [vec![a, b], vec![b, a]].map(|values| {
        let inner = list(Arc::new(BinaryViewArray::from(values)), &[0, 1, 2], true);
        list(inner, &[0, 2], true)
    });
    let [offset, independent] = columns(&left, &right);
    let binding = offset
        .value_type
        .typed_binding()
        .with_ordinary_execution_layout(ValueTypeStorageLifetime::pure())
        .unwrap();
    let view = TextColumn {
        value_type: FunctionValueType::try_from_typed_binding(binding).unwrap(),
        ..independent.clone()
    };
    for (shared, second) in [(false, independent), (true, view)] {
        let columns = [offset.clone(), second];
        let [a, b] = columns
            .each_ref()
            .map(|column| column.value_type.value_type().child_type_at(0).unwrap());
        assert_eq!(a.shares_storage(b), shared);
        let data = batch(&columns, vec![left.clone(), right.clone()]);
        check_orders(&FUNCTIONS, COPY, &columns, &data, &expected);
        if shared {
            check_orders(&fixture(), "concat", &columns, &data, &expected);
        }
    }
}
