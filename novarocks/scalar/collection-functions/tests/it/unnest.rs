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

use arrow_array::{
    Array, ArrayRef, DictionaryArray, Int8Array, Int32Array, ListArray, StringArray, StructArray,
    types::Int8Type,
};
use arrow_buffer::{NullBuffer, OffsetBuffer, ScalarBuffer};
use arrow_schema::{DataType, Field};
use novarocks_functions::kernel_control::{internal, invalid};
use novarocks_functions::testkit::output_contract::{Stage, assert_table, assert_values};
use novarocks_functions::*;
use novarocks_scalar_types::{
    ArgumentControl, CallProofScope, CompileControlError, CompilePhase, DecimalOverflowPolicy,
    EvaluationDemand, EvaluationRegionId, ExpressionEffectContext, ExpressionUseId,
    FunctionInstanceState, FunctionNullBehavior, PureCompileControl, SemanticParameters,
};
use std::{
    sync::{Arc, Mutex},
    time::Duration,
};

#[derive(Default)]
struct CompileControl {
    trace: Mutex<Vec<(CompilePhase, u32)>>,
    refusal: Option<(usize, CompileControlError)>,
}
impl PureCompileControl for CompileControl {
    fn checkpoint(&self, phase: CompilePhase, units: u32) -> Result<(), CompileControlError> {
        assert!(units <= 256);
        let mut trace = self.trace.lock().unwrap();
        let at = trace.len();
        if let Some((stop, _)) = self.refusal {
            assert!(at <= stop, "compile callback after primary");
        }
        trace.push((phase, units));
        match self.refusal.clone() {
            Some((stop, cause)) if stop == at => Err(cause),
            _ => Ok(()),
        }
    }
}
#[derive(Default)]
struct RuntimeControl {
    trace: Mutex<Vec<u32>>,
    refusal: Option<(usize, KernelFailure)>,
}
impl KernelEvaluationControl for RuntimeControl {
    fn checkpoint(&self, units: u32) -> Result<(), KernelFailure> {
        assert!(units <= 256);
        let mut trace = self.trace.lock().unwrap();
        let at = trace.len();
        if let Some((stop, _)) = &self.refusal {
            assert!(at <= *stop, "runtime callback after primary");
        }
        trace.push(units);
        match &self.refusal {
            Some((stop, cause)) if *stop == at => Err(cause.clone()),
            _ => Ok(()),
        }
    }
    fn wait(&self, _: Duration) -> Result<(), KernelFailure> {
        panic!("UNNEST never waits");
    }
}
fn runtime_causes() -> [KernelFailure; 7] {
    [
        KernelFailure::Cancelled,
        KernelFailure::DeadlineExceeded,
        KernelFailure::ResourceExhausted,
        invalid("original refusal"),
        internal("original refusal"),
        KernelFailure::Operational(KernelDiagnostic::new("original refusal")),
        KernelFailure::InstanceFailed,
    ]
}
fn compile_causes() -> [CompileControlError; 3] {
    [
        CompileControlError::Cancelled,
        CompileControlError::DeadlineExceeded,
        CompileControlError::ResourceExhausted,
    ]
}
fn context() -> novarocks_scalar_types::RelationEffectContext {
    novarocks_scalar_types::RelationEffectContext::call(
        novarocks_scalar_types::RelationCallId::new(0),
    )
}
struct Fixture {
    catalog: PureEngineFunctionCatalog,
    function: FunctionId,
    selected: Arc<FunctionBindingSelection>,
    arguments: Vec<FunctionArgument>,
    uses: Vec<Option<ExpressionUseId>>,
    parameters: SemanticParameters,
}
impl Fixture {
    fn new(types: &[FunctionValueType]) -> Self {
        let original = novarocks_functions::testkit::bundle_metadata(&[
            &novarocks_collection_functions::CollectionFunctions,
        ]);
        let mut builder = EngineFunctionCatalogBuilder::new();
        builder
            .register(
                original
                    .definition("unnest", FunctionKind::Table)
                    .unwrap()
                    .clone(),
            )
            .unwrap();
        let unnest = FunctionId::try_new("builtin.table/unnest/v1").unwrap();
        let catalog = builder
            .seal_checked_pure(
                original
                    .checked_pure_installations()
                    .filter(|entry| entry.identity().function == unnest),
            )
            .unwrap();
        let arguments: Vec<_> = types
            .iter()
            .cloned()
            .map(|value_type| FunctionArgument::Value {
                value_type,
                constant: None,
            })
            .collect();
        let resolved = catalog
            .metadata()
            .resolve_bound_user(
                "unnest",
                FunctionKind::Table,
                FunctionBindingRequest {
                    arguments: &arguments,
                    logical_argument_count: arguments.len(),
                    expected_result_type: None,
                },
                &CompileControl::default(),
            )
            .unwrap();
        Self {
            catalog,
            function: resolved.function_id,
            selected: Arc::new(resolved.selected),
            uses: (0..arguments.len())
                .map(|n| Some(ExpressionUseId::new(n as u32 + 1)))
                .collect(),
            arguments,
            parameters: SemanticParameters::try_new([]).unwrap(),
        }
    }
    fn input(&self) -> CallEffectInput<'_> {
        CallEffectInput {
            context: (context()).into(),
            argument_uses: novarocks_functions::CallArgumentUses::SelectedChannels(&self.uses),
            function_id: &self.function,
            kind: FunctionKind::Table,
            selected: self.selected.as_ref(),
            request: FunctionBindingRequest {
                arguments: &self.arguments,
                logical_argument_count: self.arguments.len(),
                expected_result_type: None,
            },
            environment: &[],
            parameters: &self.parameters,
            decimal_overflow_policy: DecimalOverflowPolicy::ReportError,
            proof_scope: CallProofScope::Relation(context().identity),
        }
    }
    fn options(&self) -> PureCallPreparation {
        PureCallPreparation::Table {
            arguments: ScopedRelationalEffects::pure_value(context()),
        }
    }
    fn prepare(
        &self,
        control: &CompileControl,
    ) -> Result<PureCallSpecialization, FunctionSpecializationFailure> {
        self.catalog
            .prepare_fresh(self.input(), self.selected.clone(), self.options(), control)
    }
    fn kernel(&self) -> Arc<dyn PreparedTableKernel> {
        let PreparedPureKernel::Table(kernel) = self
            .prepare(&CompileControl::default())
            .unwrap()
            .into_prepared()
        else {
            panic!("actual table kernel required");
        };
        Arc::new(CheckedKernel(kernel))
    }
}
/// The installed kernel, with every delivered page and source cell checked
/// against the declaration.
#[derive(Debug)]
struct CheckedKernel(Arc<dyn PreparedTableKernel>);
impl PreparedTableKernel for CheckedKernel {
    fn contract(&self) -> &Arc<TableCallContract> {
        self.0.contract()
    }
    fn expansion_lengths(
        &self,
        arguments: &[ArrayRef],
        control: &dyn KernelEvaluationControl,
    ) -> Result<Vec<usize>, KernelFailure> {
        self.0.expansion_lengths(arguments, control)
    }
    fn expansion_source<'a>(
        &self,
        arguments: &'a [ArrayRef],
        result: usize,
        parent: usize,
        position: usize,
    ) -> Result<Option<(&'a ArrayRef, usize)>, KernelFailure> {
        self.0
            .expansion_source(arguments, result, parent, position)
            .inspect(|source| {
                if let Some((values, index)) = source {
                    assert_values(
                        Stage::Table,
                        self.contract().call().function_id(),
                        &values.slice(*index, 1),
                        &self.contract().result_types()[result],
                    );
                }
            })
    }
    fn expand(
        &self,
        arguments: &[ArrayRef],
        ranges: &[ExpansionRange],
        control: &dyn KernelEvaluationControl,
    ) -> Result<Box<[ArrayRef]>, KernelFailure> {
        self.0
            .expand(arguments, ranges, control)
            .inspect(|columns| assert_table(self.contract(), columns))
    }
}
fn ty(array: &ArrayRef, nullable: bool) -> FunctionValueType {
    FunctionValueType::from_legacy_declared_projection(array.data_type().clone(), nullable)
}
fn lists(offsets: Vec<i32>, values: Vec<Option<i32>>, validity: Option<Vec<bool>>) -> ArrayRef {
    let raw: ArrayRef = Arc::new(ListArray::new(
        Arc::new(Field::new("original-item", DataType::Int32, true)),
        OffsetBuffer::new(ScalarBuffer::from(offsets)),
        Arc::new(Int32Array::from(values)),
        validity.map(NullBuffer::from),
    ));
    novarocks_functions::test_value_ingress::array_for_binding(
        &raw,
        &FunctionValueType::new(raw.data_type().clone(), true),
    )
    .unwrap()
}
fn range(parent: usize, start: usize, len: usize) -> ExpansionRange {
    ExpansionRange { parent, start, len }
}
fn ints(column: &ArrayRef) -> Vec<Option<i32>> {
    column
        .as_any()
        .downcast_ref::<Int32Array>()
        .unwrap()
        .iter()
        .collect()
}

#[test]
fn unnest_projected_sources_cover_each_argument_in_order_and_skip_padding() {
    let args = [
        lists(vec![0, 1], vec![None], None),
        lists(vec![0, 2], vec![Some(1), Some(2)], None),
    ];
    let kernel = Fixture::new(&[ty(&args[0], true), ty(&args[1], true)]).kernel();
    assert_eq!(kernel.contract().result_types().len(), 2);
    assert!(kernel.expansion_source(&args, 0, 0, 0).unwrap().is_some());
    assert!(kernel.expansion_source(&args, 0, 0, 1).unwrap().is_none());
    let (values, offset) = kernel.expansion_source(&args, 1, 0, 1).unwrap().unwrap();
    assert_eq!(ints(values)[offset], Some(2));
}

#[test]
fn installed_unnest_fresh_and_frozen_keep_exact_selection_full_fields_and_table_effects() {
    let child = Arc::new(Field::new("inner", DataType::Int32, true).with_metadata(
        std::collections::HashMap::<String, String>::from([(
            "nested-source".into(),
            "preserved".into(),
        )]),
    ));
    let items = Arc::new(
        Field::new("struct-item", DataType::Struct(vec![child].into()), false).with_metadata(
            std::collections::HashMap::<String, String>::from([(
                "item-source".into(),
                "exact".into(),
            )]),
        ),
    );
    let source =
        FunctionValueType::from_legacy_declared_projection(DataType::List(items.clone()), true);
    let row = FunctionValueType::from_legacy_declared_projection(items.data_type().clone(), true);
    let fields = vec![
        Field::new("key", DataType::Int64, false),
        Field::new("value", items.data_type().clone(), true),
    ];
    let map = FunctionValueType::from_legacy_declared_projection(
        DataType::Map(
            Arc::new(Field::new(
                "entries",
                DataType::Struct(fields.into()),
                false,
            )),
            false,
        ),
        true,
    );
    let key = FunctionValueType::new(DataType::Int64, true);
    let integer = FunctionValueType::new(DataType::Int32, true);
    verify_selection(
        std::slice::from_ref(&source),
        std::slice::from_ref(&integer),
    );
    let nested = DataType::Struct(
        vec![
            Field::new("id", DataType::Int64, false),
            Field::new("payload", items.data_type().clone(), true),
        ]
        .into(),
    );
    let rows = FunctionValueType::from_legacy_declared_projection(
        DataType::List(Arc::new(Field::new("item", nested, true))),
        true,
    );
    verify_selection(&[rows], &[key.clone(), row.clone()]);
    verify_selection(
        &[map.clone(), map.clone()],
        &[key.clone(), row.clone(), key.clone(), row.clone()],
    );
    verify_selection(
        &[source.clone(), map, source],
        &[integer.clone(), key, row, integer],
    );
}

fn verify_selection(inputs: &[FunctionValueType], outputs: &[FunctionValueType]) {
    let fixture = Fixture::new(inputs);
    let installed = fixture
        .catalog
        .installed_overload_observed(
            &fixture.function,
            FunctionKind::Table,
            &fixture.selected.overload,
            &CompileControl::default(),
        )
        .unwrap();
    let installed = installed.checked_installation().unwrap().identity();
    assert_eq!(
        installed.implementation.overload.as_str(),
        "builtin.table/unnest/((array(T) or array(row(F...)) or map(K,V))...)->relation((T or F... or (K,V))...)"
    );
    assert_eq!(
        installed.implementation.implementation.as_str(),
        "builtin.table/unnest/selected-v1"
    );
    assert_eq!(installed.implementation.abi, PureKernelAbi::TableV1);
    let fresh = fixture.prepare(&CompileControl::default()).unwrap();
    let frozen = fixture
        .catalog
        .prepare_frozen(
            fixture.input(),
            fixture.selected.clone(),
            fresh.call_contract().effects(),
            fixture.options(),
            &CompileControl::default(),
        )
        .unwrap();
    for prepared in [&fresh, &frozen] {
        assert!(Arc::ptr_eq(
            prepared.call_contract().selected_owner(),
            &fixture.selected
        ));
        assert_eq!(
            prepared.call_contract().decimal_overflow_policy(),
            DecimalOverflowPolicy::ReportError
        );
        assert_eq!(prepared.implementation().abi, PureKernelAbi::TableV1);
        let effects = prepared.call_contract().effects();
        assert_eq!(effects.value_stability, FunctionVolatility::Immutable);
        assert_eq!(effects.null_behavior, FunctionNullBehavior::CalledOnNull);
        assert_eq!(effects.own_row_error, FunctionIntrinsicRowError::NoRowError);
        assert_eq!(effects.argument_control, ArgumentControl::Table);
        assert_eq!(effects.instance_state, FunctionInstanceState::TableInstance);
        assert!(effects.environment.is_empty());
        let PreparedPureKernel::Table(kernel) = prepared.prepared() else {
            panic!("table ABI required");
        };
        assert!(kernel.contract().argument_types().eq(inputs));
        assert_eq!(kernel.contract().result_types(), outputs);
    }
    assert_eq!(fresh.source(), PurePreparationSource::Fresh);
    assert_eq!(frozen.source(), PurePreparationSource::Frozen);
    let mut forged = fixture.selected.as_ref().clone();
    let FunctionResultType::Relation(results) = &mut forged.result_type else {
        unreachable!()
    };
    let mut revised = results.to_vec();
    let last = revised.last_mut().unwrap();
    *last = last
        .with_nullable(false)
        .expect("valid function nullability declaration");
    *results =
        novarocks_scalar_types::FunctionParameterTypes::from_pure_boxed(revised.into_boxed_slice());
    let forged = Arc::new(forged);
    let mut bad_input = fixture.input();
    bad_input.selected = forged.as_ref();
    assert!(
        fixture
            .catalog
            .prepare_frozen(
                bad_input,
                forged.clone(),
                fresh.call_contract().effects(),
                fixture.options(),
                &CompileControl::default()
            )
            .is_err()
    );
    // Scalar options cannot silently substitute for the table lifecycle.
    assert!(
        fixture
            .catalog
            .prepare_fresh(
                fixture.input(),
                fixture.selected.clone(),
                PureCallPreparation::Scalar {
                    arguments: novarocks_functions::ScopedExpressionEffects::pure_value(
                        ExpressionEffectContext {
                            use_id: ExpressionUseId::new(900),
                            region: EvaluationRegionId::new(901),
                            demand: EvaluationDemand::Value
                        }
                    )
                },
                &CompileControl::default()
            )
            .is_err()
    );
}

#[test]
fn longest_zip_sliced_parents_split_pages_and_preserve_nullable_child_values() {
    let left = lists(
        vec![0, 1, 4, 4, 5, 7],
        vec![Some(99), Some(1), None, Some(3), Some(9), Some(4), Some(5)],
        None,
    )
    .slice(1, 4);
    let right = lists(
        vec![0, 1, 2, 2, 4, 5],
        vec![Some(99), Some(10), Some(20), Some(21), Some(40)],
        None,
    )
    .slice(1, 4);
    let fixture = Fixture::new(&[ty(&left, true), ty(&right, true)]);
    let kernel = fixture.kernel();
    let control = RuntimeControl::default();
    let mut expansion = TableExpansion::begin(kernel, 4, vec![left, right], &control).unwrap();
    assert_eq!(expansion.lengths(), [3, 0, 2, 2]);
    let a = expansion.expand(&[range(0, 0, 2)], &control).unwrap();
    assert_eq!(ints(&a[0]), [Some(1), None]);
    assert_eq!(ints(&a[1]), [Some(10), None]);
    let b = expansion
        .expand(&[range(0, 2, 1), range(2, 0, 2), range(3, 0, 1)], &control)
        .unwrap();
    assert_eq!(ints(&b[0]), [Some(3), Some(9), None, Some(4)]);
    assert_eq!(ints(&b[1]), [None, Some(20), Some(21), Some(40)]);
    let c = expansion.expand(&[range(3, 1, 1)], &control).unwrap();
    assert_eq!(ints(&c[0]), [Some(5)]);
    assert_eq!(ints(&c[1]), [None]);
}

#[test]
fn null_and_empty_parents_have_zero_length_and_pad_left_rows() {
    let left = lists(
        vec![0, 2, 2, 3],
        vec![Some(88), Some(89), Some(7)],
        Some(vec![false, true, true]),
    );
    let right = lists(vec![0, 0, 0, 0], vec![], None);
    let fixture = Fixture::new(&[ty(&left, true), ty(&right, true)]);
    let kernel = fixture.kernel();
    let control = RuntimeControl::default();
    let empty = TableExpansion::begin(
        kernel.clone(),
        0,
        vec![left.slice(0, 0), right.slice(0, 0)],
        &control,
    )
    .unwrap();
    assert!(empty.lengths().is_empty());
    let mut expansion = TableExpansion::begin(kernel, 3, vec![left, right], &control).unwrap();
    assert_eq!(expansion.lengths(), [0, 0, 1]);
    let result = expansion
        .expand(&[range(0, 0, 1), range(1, 0, 1), range(2, 0, 1)], &control)
        .unwrap();
    assert_eq!(ints(&result[0]), [None, None, Some(7)]);
    assert_eq!(ints(&result[1]), [None, None, None]);
}

#[test]
fn explicit_dictionary_plain_ingress_and_nested_values_keep_padding_semantics() {
    let dictionary: ArrayRef = Arc::new(
        DictionaryArray::<Int8Type>::try_new(
            Int8Array::from(vec![Some(0), None, Some(1)]),
            Arc::new(StringArray::from(vec!["first", "second"])),
        )
        .unwrap(),
    );
    let dictionary = arrow_cast::cast(dictionary.as_ref(), &DataType::Utf8).unwrap();
    let field = Arc::new(
        Field::new("dictionary-item", dictionary.data_type().clone(), true).with_metadata(
            std::collections::HashMap::<String, String>::from([(
                "child-source".into(),
                "unaltered".into(),
            )]),
        ),
    );
    let array: ArrayRef = Arc::new(ListArray::new(
        field,
        OffsetBuffer::new(ScalarBuffer::from(vec![0, 3])),
        dictionary,
        None,
    ));
    let nested_field = Arc::new(Field::new("nested", DataType::Int32, true).with_metadata(
        std::collections::HashMap::<String, String>::from([("nested-key".into(), "exact".into())]),
    ));
    let structs: ArrayRef = Arc::new(StructArray::new(
        vec![nested_field].into(),
        vec![Arc::new(Int32Array::from(vec![Some(7)]))],
        None,
    ));
    let nested: ArrayRef = Arc::new(ListArray::new(
        Arc::new(Field::new("struct", structs.data_type().clone(), true)),
        OffsetBuffer::new(ScalarBuffer::from(vec![0, 1])),
        structs,
        None,
    ));
    let array =
        novarocks_functions::test_value_ingress::array_for_binding(&array, &ty(&array, true))
            .unwrap();
    let nested =
        novarocks_functions::test_value_ingress::array_for_binding(&nested, &ty(&nested, true))
            .unwrap();
    let fixture = Fixture::new(&[ty(&array, true), ty(&nested, true)]);
    let kernel = fixture.kernel();
    let control = RuntimeControl::default();
    let mut expansion =
        TableExpansion::begin(kernel.clone(), 1, vec![array, nested], &control).unwrap();
    let result = expansion.expand(&[range(0, 0, 3)], &control).unwrap();
    let plain = result[0].as_any().downcast_ref::<StringArray>().unwrap();
    assert_eq!(
        plain.iter().collect::<Vec<_>>(),
        [Some("first"), None, Some("second")]
    );
    assert!(novarocks_scalar_types::arrow_data_types_exact(
        result[1].data_type(),
        kernel.contract().result_types()[1].data_type()
    ));
    assert_eq!(ints(&result[1]), [Some(7), None, None]);
}

#[test]
fn union_padding_preserves_the_result_type_while_run_encoded_input_is_refused() {
    use arrow_array::{Int16Array, RunArray, UnionArray, types::Int16Type};
    use arrow_schema::UnionFields;
    let fields = UnionFields::try_new(
        [0],
        [Field::new("original-union-child", DataType::Int32, true)],
    )
    .unwrap();
    let union: ArrayRef = Arc::new(
        UnionArray::try_new(
            fields,
            ScalarBuffer::from(vec![0_i8]),
            Some(ScalarBuffer::from(vec![0_i32])),
            vec![Arc::new(Int32Array::from(vec![Some(7)]))],
        )
        .unwrap(),
    );
    let run: ArrayRef = Arc::new(
        RunArray::<Int16Type>::try_new(
            &Int16Array::from(vec![1]),
            &Int32Array::from(vec![Some(9)]),
        )
        .unwrap(),
    );
    let union_list: ArrayRef = Arc::new(ListArray::new(
        Arc::new(Field::new("union-item", union.data_type().clone(), true)),
        OffsetBuffer::new(ScalarBuffer::from(vec![0, 1])),
        union,
        None,
    ));
    let run_list: ArrayRef = Arc::new(ListArray::new(
        Arc::new(Field::new("run-item", run.data_type().clone(), true)),
        OffsetBuffer::new(ScalarBuffer::from(vec![0, 1])),
        run,
        None,
    ));
    let longest = lists(vec![0, 3], vec![Some(1), Some(2), Some(3)], None);
    let run_kernel = Fixture::new(&[ty(&run_list, true)]).kernel();
    let control = RuntimeControl::default();
    assert!(TableExpansion::begin(run_kernel, 1, vec![run_list], &control).is_err());
    let union_list = novarocks_functions::test_value_ingress::array_for_binding(
        &union_list,
        &ty(&union_list, true),
    )
    .unwrap();
    let fixture = Fixture::new(&[ty(&union_list, true), ty(&longest, true)]);
    let kernel = fixture.kernel();
    let mut expansion =
        TableExpansion::begin(kernel.clone(), 1, vec![union_list, longest], &control).unwrap();
    let output = expansion.expand(&[range(0, 0, 3)], &control).unwrap();
    for (index, column) in output.iter().enumerate() {
        assert!(novarocks_scalar_types::arrow_data_types_exact(
            column.data_type(),
            kernel.contract().result_types()[index].data_type()
        ));
        assert_eq!(column.len(), 3);
    }
    assert_eq!(output[0].logical_null_count(), 2);
    let union = output[0].as_any().downcast_ref::<UnionArray>().unwrap();
    assert_eq!(ints(union.child(0))[0], Some(7));
    assert_eq!(ints(&output[1]), [Some(1), Some(2), Some(3)]);
}

#[test]
fn source_class_metadata_and_nullability_mismatches_are_refused() {
    let original = lists(vec![0, 0, 1], vec![Some(7)], Some(vec![false, true]));
    let fixture = Fixture::new(&[ty(&original, false)]);
    let kernel = fixture.kernel();
    let control = RuntimeControl::default();
    assert!(TableExpansion::begin(kernel.clone(), 2, vec![original.clone()], &control).is_err());
    assert!(TableExpansion::begin(kernel.clone(), 1, vec![original.slice(1, 1)], &control).is_ok());
    let wrong: ArrayRef = Arc::new(Int32Array::from(vec![1, 2]));
    assert!(TableExpansion::begin(kernel.clone(), 2, vec![wrong], &control).is_err());
    let field = Arc::new(Field::new("changed-item", DataType::Int32, true));
    let changed: ArrayRef = Arc::new(ListArray::new(
        field,
        OffsetBuffer::new(ScalarBuffer::from(vec![0, 1])),
        Arc::new(Int32Array::from(vec![7])),
        None,
    ));
    assert!(TableExpansion::begin(kernel, 1, vec![changed], &control).is_err());
    // The installed binder requires at least one argument.
    let empty = [];
    assert!(
        fixture
            .catalog
            .metadata()
            .resolve_bound_user(
                "unnest",
                FunctionKind::Table,
                FunctionBindingRequest {
                    arguments: &empty,
                    logical_argument_count: 0,
                    expected_result_type: None
                },
                &CompileControl::default()
            )
            .is_err()
    );
}

fn compile_refusal(
    result: Result<PureCallSpecialization, FunctionSpecializationFailure>,
    cause: CompileControlError,
) {
    let matches = match result {
        Err(FunctionSpecializationFailure::Control(actual))
        | Err(FunctionSpecializationFailure::Binding(FunctionBindingError::Control(actual))) => {
            actual == cause
        }
        Err(FunctionSpecializationFailure::Kernel(actual)) => {
            actual == KernelFailure::CompileControl(cause.clone())
        }
        _ => false,
    };
    assert!(matches, "original typed compile cause was lost");
}
#[test]
fn actual_installed_compile_callbacks_preserve_three_causes_success_and_ordinary_tails() {
    let array = lists(vec![0, 1], vec![Some(7)], None);
    let fixture = Fixture::new(&[ty(&array, true)]);
    for ordinary in [false, true] {
        let run = |control: &CompileControl| {
            let mut input = fixture.input();
            if ordinary {
                input.request.logical_argument_count = 2;
            }
            fixture.catalog.prepare_fresh(
                input,
                fixture.selected.clone(),
                fixture.options(),
                control,
            )
        };
        let healthy = CompileControl::default();
        assert_eq!(run(&healthy).is_err(), ordinary);
        let trace = healthy.trace.lock().unwrap().clone();
        assert!(!trace.is_empty());
        for at in 0..trace.len() {
            for cause in compile_causes() {
                let control = CompileControl {
                    refusal: Some((at, cause.clone())),
                    ..Default::default()
                };
                compile_refusal(run(&control), cause);
                assert_eq!(*control.trace.lock().unwrap(), trace[..=at]);
            }
        }
    }
    let fixture = Fixture::new(&vec![ty(&array, true); 320]);
    let healthy = CompileControl::default();
    fixture.prepare(&healthy).unwrap();
    let trace = healthy.trace.lock().unwrap().clone();
    let quantum = trace
        .iter()
        .position(|(_, units)| *units == 256)
        .expect("actual variadic 256 work boundary");
    for at in [0, quantum, trace.len() - 1] {
        for cause in compile_causes() {
            let control = CompileControl {
                refusal: Some((at, cause.clone())),
                ..Default::default()
            };
            compile_refusal(fixture.prepare(&control), cause);
            assert_eq!(*control.trace.lock().unwrap(), trace[..=at]);
        }
    }
}

#[test]
fn expand_callbacks_preserve_all_seven_causes_on_reentry() {
    for count in [3, 320] {
        let array = lists(vec![0, count], (0..count).map(Some).collect(), None);
        let fixture = Fixture::new(&[ty(&array, true)]);
        let kernel = fixture.kernel();
        let create = || {
            TableExpansion::begin(
                kernel.clone(),
                1,
                vec![array.clone()],
                &RuntimeControl::default(),
            )
            .unwrap()
        };
        let healthy = RuntimeControl::default();
        let ranges = [range(0, 0, count as usize)];
        let result = create().expand(&ranges, &healthy).unwrap();
        assert_eq!(result[0].len(), count as usize);
        let trace = healthy.trace.lock().unwrap().clone();
        let indices: Vec<_> = if count == 3 {
            (0..trace.len()).collect()
        } else {
            vec![
                0,
                trace
                    .iter()
                    .position(|n| *n == 256)
                    .expect("actual 320 child-copy boundary"),
                trace.len() - 1,
            ]
        };
        for at in indices {
            for cause in runtime_causes() {
                let control = RuntimeControl {
                    refusal: Some((at, cause.clone())),
                    ..Default::default()
                };
                let mut expansion = create();
                let actual = expansion.expand(&ranges, &control);
                assert!(
                    matches!(&actual, Err(error) if error == &cause),
                    "count={count}, at={at}, cause={cause:?}, actual={actual:?}"
                );
                assert_eq!(*control.trace.lock().unwrap(), trace[..=at]);
                assert_eq!(expansion.expand(&ranges, &control).unwrap_err(), cause);
                assert_eq!(*control.trace.lock().unwrap(), trace[..=at]);
            }
        }
    }
}

#[test]
fn dense_input_and_expansion_length_callbacks_keep_original_seven_typed_causes() {
    let array = lists(vec![0, 1], vec![Some(7)], None);
    let fixture = Fixture::new(&[ty(&array, true)]);
    let kernel = fixture.kernel();
    let run = |control: &RuntimeControl| {
        TableExpansion::begin(kernel.clone(), 1, vec![array.clone()], control)
    };
    let healthy = RuntimeControl::default();
    run(&healthy).unwrap();
    let trace = healthy.trace.lock().unwrap().clone();
    for at in 0..trace.len() {
        for cause in runtime_causes() {
            let control = RuntimeControl {
                refusal: Some((at, cause.clone())),
                ..Default::default()
            };
            let actual = run(&control);
            assert!(
                matches!(&actual, Err(error) if error == &cause),
                "at={at}, cause={cause:?}, actual={actual:?}"
            );
            assert_eq!(*control.trace.lock().unwrap(), trace[..=at]);
        }
    }
}

#[test]
fn unnest_view_children_keep_bounded_pages_and_null_padding_for_selected_parents() {
    use arrow_array::StringViewArray;

    let values = Arc::new(StringViewArray::from(vec![
        Some("unselected"),
        Some("long selected view"),
        None,
        Some("tail"),
        Some("masked"),
    ]));
    let source: ArrayRef = Arc::new(ListArray::new(
        Arc::new(Field::new("view-item", DataType::Utf8View, true)),
        OffsetBuffer::new(vec![0, 1, 4, 5].into()),
        values.clone(),
        Some(NullBuffer::from(vec![true, true, false])),
    ));
    let shorter: ArrayRef = Arc::new(ListArray::new(
        Arc::new(Field::new("integer", DataType::Int32, true)),
        OffsetBuffer::new(vec![0, 1, 2, 2].into()),
        Arc::new(Int32Array::from(vec![1, 7])),
        None,
    ));
    let fixture = Fixture::new(&[ty(&source, true), ty(&shorter, true)]);
    let kernel = fixture.kernel();
    let mut types = kernel.contract().argument_types();
    let source_type = types.next().expect("first selected List channel");
    let shorter_type = types.next().expect("second selected List channel");
    let source =
        novarocks_functions::test_value_ingress::array_for_binding(&source, source_type).unwrap();
    let shorter =
        novarocks_functions::test_value_ingress::array_for_binding(&shorter, shorter_type).unwrap();
    let control = RuntimeControl::default();
    let mut expansion =
        TableExpansion::begin(kernel.clone(), 3, vec![source, shorter], &control).unwrap();
    assert_eq!(expansion.lengths(), [1, 3, 0]);
    let first = expansion.expand(&[range(1, 0, 2)], &control).unwrap();
    let child = first[0].as_any().downcast_ref::<StringViewArray>().unwrap();
    assert_eq!(
        child.iter().collect::<Vec<_>>(),
        [Some("long selected view"), None]
    );
    assert_eq!(child.value(0).as_ptr(), values.value(1).as_ptr());
    assert_eq!(ints(&first[1]), [Some(7), None]);
    let second = expansion.expand(&[range(1, 2, 1)], &control).unwrap();
    let child = second[0]
        .as_any()
        .downcast_ref::<StringViewArray>()
        .unwrap();
    assert_eq!(child.iter().collect::<Vec<_>>(), [Some("tail")]);
    assert_eq!(ints(&second[1]), [None]);
    let third = expansion.expand(&[range(2, 0, 1)], &control).unwrap();
    assert_eq!(third[0].data_type(), &DataType::Utf8View);
    assert!(third[0].is_null(0));
    assert_eq!(ints(&third[1]), [None]);
}

#[test]
fn standalone_unnest_reuses_one_argument_across_output_pages() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[derive(Debug)]
    struct Counted {
        inner: Arc<dyn PreparedTableKernel>,
        lengths: AtomicUsize,
        emitted: AtomicUsize,
        input: ArrayRef,
    }
    impl PreparedTableKernel for Counted {
        fn contract(&self) -> &Arc<TableCallContract> {
            self.inner.contract()
        }

        fn expansion_lengths(
            &self,
            args: &[ArrayRef],
            control: &dyn KernelEvaluationControl,
        ) -> Result<Vec<usize>, KernelFailure> {
            assert!(Arc::ptr_eq(&self.input, &args[0]));
            self.lengths.fetch_add(1, Ordering::Relaxed);
            self.inner.expansion_lengths(args, control)
        }

        fn expand(
            &self,
            args: &[ArrayRef],
            ranges: &[ExpansionRange],
            control: &dyn KernelEvaluationControl,
        ) -> Result<Box<[ArrayRef]>, KernelFailure> {
            assert!(Arc::ptr_eq(&self.input, &args[0]));
            let columns = self.inner.expand(args, ranges, control)?;
            self.emitted.fetch_add(columns[0].len(), Ordering::Relaxed);
            Ok(columns)
        }
    }

    let input = lists(vec![0, 4097], (0..4097).map(Some).collect(), None);
    let kernel = Arc::new(Counted {
        inner: Fixture::new(&[ty(&input, true)]).kernel(),
        lengths: AtomicUsize::new(0),
        emitted: AtomicUsize::new(0),
        input: input.clone(),
    });
    let control = RuntimeControl::default();
    let mut expansion = TableExpansion::begin(kernel.clone(), 1, vec![input], &control).unwrap();
    assert_eq!(expansion.lengths(), [4097]);
    for start in [0, 2] {
        let page = expansion.expand(&[range(0, start, 2)], &control).unwrap();
        assert_eq!(ints(&page[0]), [Some(start as i32), Some(start as i32 + 1)]);
    }
    drop(expansion);
    assert_eq!(kernel.lengths.load(Ordering::Relaxed), 1);
    assert_eq!(kernel.emitted.load(Ordering::Relaxed), 4);
}

#[test]
fn unnest_sliced_maps_share_positions_across_pages_and_pad_both_fields() {
    let map = super::map::maps(
        Arc::new(Int32Array::from(vec![99, 7, 3, 8, 2])),
        Arc::new(Int32Array::from(vec![
            Some(99),
            None,
            Some(30),
            Some(80),
            Some(20),
        ])),
        &[0, 1, 3, 3, 4, 5],
        Some(vec![true, true, true, false, true]),
        false,
    )
    .slice(1, 4);
    let array = lists(
        vec![0, 3, 3, 4, 4],
        vec![Some(1), Some(2), Some(3), Some(4)],
        None,
    );
    let kernel = Fixture::new(&[ty(&map, true), ty(&array, true), ty(&map, true)]).kernel();
    let control = RuntimeControl::default();
    let mut expansion =
        TableExpansion::begin(kernel, 4, vec![map.clone(), array, map], &control).unwrap();
    assert_eq!(expansion.lengths(), [3, 0, 1, 1]);
    for field in [0, 1, 3, 4] {
        assert_eq!(expansion.source(field, 0, 0).unwrap().unwrap().1, 1);
        assert!(expansion.source(field, 0, 2).unwrap().is_none());
        assert!(expansion.source(field, 2, 0).unwrap().is_none());
    }
    assert_eq!(expansion.source(2, 0, 2).unwrap().unwrap().1, 2);
    let first = expansion.expand(&[range(0, 0, 1)], &control).unwrap();
    assert_eq!(ints(&first[0]), [Some(7)]);
    assert_eq!(ints(&first[1]), [None]);
    let rest = expansion
        .expand(
            &[
                range(0, 1, 2),
                range(2, 0, 1),
                range(3, 0, 1),
                range(0, 0, 1),
            ],
            &control,
        )
        .unwrap();
    for start in [0, 3] {
        assert_eq!(ints(&rest[start]), [Some(3), None, None, Some(2), Some(7)]);
        assert_eq!(
            ints(&rest[start + 1]),
            [Some(30), None, None, Some(20), None]
        );
    }
    assert_eq!(ints(&rest[2]), [Some(2), Some(3), Some(4), None, Some(1)]);
}

#[test]
fn unnest_map_copies_only_page_values_even_when_the_consumer_keeps_only_keys() {
    for width in [1, 256] {
        let text = "v".repeat(width);
        let map = super::map::maps(
            Arc::new(Int32Array::from_iter_values(0..1024)),
            Arc::new(StringArray::from(vec![text.as_str(); 1024])),
            &[0, 1024],
            None,
            false,
        );
        let kernel = Fixture::new(&[ty(&map, true)]).kernel();
        let control = RuntimeControl::default();
        let mut expansion = TableExpansion::begin(kernel, 1, vec![map], &control).unwrap();
        assert_eq!(expansion.lengths(), [1024]);
        let page = [range(0, 1021, 3)];
        for keep_values in [true, false] {
            let columns = expansion.expand(&page, &control).unwrap();
            assert_eq!(ints(&columns[0]), [Some(1021), Some(1022), Some(1023)]);
            let values = columns[1].as_any().downcast_ref::<StringArray>().unwrap();
            assert_eq!(values.value_data().len(), 3 * width);
            if keep_values {
                assert_eq!(values.value(2), text);
            }
        }
        let stop = RuntimeControl {
            refusal: Some((3, KernelFailure::Cancelled)),
            ..Default::default()
        };
        assert!(matches!(
            expansion.expand(&page, &stop),
            Err(KernelFailure::Cancelled)
        ));
        assert!(matches!(
            expansion.expand(&page, &control),
            Err(KernelFailure::Cancelled)
        ));
    }
}

#[test]
fn row_unnest_masks_hidden_values_on_sliced_pages_at_every_width() {
    for width in [1, 32] {
        let fields: Vec<_> = (0..width)
            .map(|i| Field::new(format!("f{i}"), DataType::Int32, true))
            .collect();
        let children: Vec<ArrayRef> = (0..width)
            .map(|i| {
                Arc::new(Int32Array::from(vec![
                    Some(0),
                    Some(7 + i),
                    Some(91 + i),
                    None,
                    Some(8 + i),
                ])) as ArrayRef
            })
            .collect();
        let rows = StructArray::new(
            fields.into(),
            children,
            Some(NullBuffer::from(vec![true, true, false, true, true])),
        );
        let input = super::map::list(Arc::new(rows), &[0, 1, 5], None).slice(1, 1);
        let kernel = Fixture::new(&[ty(&input, true)]).kernel();
        let control = RuntimeControl::default();
        let mut expansion = TableExpansion::begin(kernel, 1, vec![input], &control).unwrap();
        assert_eq!(expansion.lengths(), [4]);
        let last = (width - 1) as usize;
        assert!(expansion.source(last, 0, 1).unwrap().is_none());
        assert_eq!(expansion.source(last, 0, 2).unwrap().unwrap().1, 3);
        let first = expansion.expand(&[range(0, 0, 2)], &control).unwrap();
        assert_eq!(first.len(), width as usize);
        assert_eq!(ints(&first[last]), [Some(7 + width - 1), None]);
        let second = expansion.expand(&[range(0, 2, 2)], &control).unwrap();
        for (i, column) in second.iter().enumerate() {
            assert_eq!(ints(column), [None, Some(8 + i as i32)]);
        }
        let repeated = expansion
            .expand(&[range(0, 1, 3), range(0, 0, 1)], &control)
            .unwrap();
        assert_eq!(ints(&repeated[0]), [None, None, Some(8), Some(7)]);
        let stop = RuntimeControl {
            refusal: Some((3, KernelFailure::Cancelled)),
            ..Default::default()
        };
        assert!(matches!(
            expansion.expand(&[range(0, 0, 4)], &stop),
            Err(KernelFailure::Cancelled)
        ));
    }
}

#[test]
fn unnest_of_required_elements_pads_the_root_and_keeps_required_children() {
    let ids: ArrayRef = Arc::new(Int32Array::from(vec![5, 6, 7]));
    let payload: ArrayRef = Arc::new(StructArray::new(
        vec![Field::new("id", DataType::Int32, false)].into(),
        vec![ids.clone()],
        None,
    ));
    let rows: ArrayRef = Arc::new(StructArray::new(
        vec![
            Field::new("id", DataType::Int32, false),
            Field::new("payload", payload.data_type().clone(), false),
        ]
        .into(),
        vec![ids.clone(), payload],
        None,
    ));
    let offsets = OffsetBuffer::new(ScalarBuffer::from(vec![0, 2, 3]));
    let list = |values: ArrayRef| -> ArrayRef {
        Arc::new(ListArray::new(
            Arc::new(Field::new("item", values.data_type().clone(), false)),
            offsets.clone(),
            values,
            None,
        ))
    };
    let (rows, ids) = (list(rows), list(ids));
    let kernel = Fixture::new(&[ty(&rows, false), ty(&ids, false)]).kernel();
    // The longest zip may pad any column, so no element declaration makes a
    // result root required.
    assert!(
        kernel
            .contract()
            .result_types()
            .iter()
            .all(FunctionValueType::nullable)
    );
    let control = RuntimeControl::default();
    let mut expansion = TableExpansion::begin(kernel, 2, vec![rows, ids], &control).unwrap();
    assert_eq!(expansion.lengths(), [2, 1]);
    let page = expansion
        .expand(&[range(0, 0, 2), range(1, 0, 2)], &control)
        .unwrap();
    for column in [&page[0], &page[2]] {
        assert_eq!(ints(column), [Some(5), Some(6), Some(7), None]);
    }
    assert!(page[1].is_null(3));
}
