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
    Array, ArrayRef, DictionaryArray, Int8Array, Int32Array, Int64Array, StringArray,
    StringViewArray, StructArray, types::Int8Type,
};
use arrow_buffer::NullBuffer;
use arrow_schema::{DataType, Field};
use novarocks_failure_types::FailureProjection;
use novarocks_function_types::kernel_failure::INVALID_FUNCTION_ARGUMENT;
use novarocks_functions::kernel_control::{internal, invalid};
use novarocks_functions::testkit::output_contract::assert_window;
use novarocks_functions::*;
use novarocks_scalar_types::{
    ArgumentControl, CallProofScope, CompileControlError, CompilePhase, DecimalOverflowPolicy,
    ExpressionUseId, FunctionInstanceState, FunctionIntrinsicRowError, FunctionNullBehavior,
    PureCompileControl, SemanticParameters,
};
use std::{
    sync::{Arc, Mutex},
    time::Duration,
};

const NAMES: [&str; 2] = ["lead", "lag"];
const ARGUMENT_USES: [Option<ExpressionUseId>; 3] = [
    Some(ExpressionUseId::new(11)),
    Some(ExpressionUseId::new(12)),
    Some(ExpressionUseId::new(13)),
];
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
            Some((stop, cause)) if at == stop => Err(cause),
            _ => Ok(()),
        }
    }
}
#[derive(Default)]
struct Control {
    trace: Mutex<Vec<u32>>,
    refusal: Option<(usize, KernelFailure)>,
}
impl KernelEvaluationControl for Control {
    fn checkpoint(&self, units: u32) -> Result<(), KernelFailure> {
        assert!(units <= 256);
        let mut trace = self.trace.lock().unwrap();
        let at = trace.len();
        if let Some((stop, _)) = &self.refusal {
            assert!(at <= *stop, "runtime callback after primary");
        }
        trace.push(units);
        match &self.refusal {
            Some((stop, cause)) if at == *stop => Err(cause.clone()),
            _ => Ok(()),
        }
    }
    fn wait(&self, _: Duration) -> Result<(), KernelFailure> {
        panic!("LEAD/LAG never waits")
    }
}
fn causes() -> [KernelFailure; 7] {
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
fn context() -> novarocks_scalar_types::RelationEffectContext {
    novarocks_scalar_types::RelationEffectContext::call(
        novarocks_scalar_types::RelationCallId::new(41),
    )
}
struct Fixture {
    catalog: EngineFunctionCatalog,
    function: FunctionId,
    selected: Arc<FunctionBindingSelection>,
    arguments: Vec<FunctionArgument>,
    parameters: SemanticParameters,
    policy: DecimalOverflowPolicy,
}
impl Fixture {
    fn new(name: &str, source: FunctionValueType, policy: DecimalOverflowPolicy) -> Self {
        Self::with_arguments(
            name,
            vec![FunctionArgument::Value {
                value_type: source,
                constant: None,
            }],
            policy,
        )
    }
    fn offset(
        name: &str,
        source: FunctionValueType,
        offset: ConstantValue,
        policy: DecimalOverflowPolicy,
    ) -> Self {
        Self::with_arguments(
            name,
            vec![
                FunctionArgument::Value {
                    value_type: source,
                    constant: None,
                },
                FunctionArgument::Value {
                    value_type: offset.value_type().clone(),
                    constant: Some(offset),
                },
            ],
            policy,
        )
    }
    fn with_arguments(
        name: &str,
        arguments: Vec<FunctionArgument>,
        policy: DecimalOverflowPolicy,
    ) -> Self {
        let catalog = novarocks_functions::testkit::bundle_metadata(&[&crate::WindowFunctions]);
        let resolved = catalog
            .resolve_bound_user(
                name,
                FunctionKind::Window,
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
            arguments,
            parameters: SemanticParameters::try_new([]).unwrap(),
            policy,
        }
    }
    fn input(&self) -> CallEffectInput<'_> {
        CallEffectInput {
            context: (context()).into(),
            argument_uses: novarocks_functions::CallArgumentUses::SelectedChannels(
                &ARGUMENT_USES[..self.arguments.len()],
            ),
            function_id: &self.function,
            kind: FunctionKind::Window,
            selected: &self.selected,
            request: FunctionBindingRequest {
                arguments: &self.arguments,
                logical_argument_count: self.arguments.len(),
                expected_result_type: None,
            },
            environment: &[],
            parameters: &self.parameters,
            decimal_overflow_policy: self.policy,
            proof_scope: CallProofScope::Relation(context().identity),
        }
    }
    fn prepare(
        &self,
        options: WindowCallOptions,
        control: &dyn PureCompileControl,
    ) -> Result<Arc<dyn PreparedWindowKernel>, FunctionSpecializationFailure> {
        let prepared = self.catalog.prepare_fresh_selected(
            self.input(),
            self.selected.clone(),
            PureCallPreparation::Window {
                arguments: ScopedRelationalEffects::pure_value(context()),
                options,
            },
            control,
        )?;
        assert_eq!(prepared.implementation().abi, PureKernelAbi::WindowV1);
        assert!(Arc::ptr_eq(
            prepared.call_contract().selected_owner(),
            &self.selected
        ));
        match prepared.into_prepared() {
            PreparedPureKernel::Window(value) => Ok(value),
            _ => panic!("actual Window attachment"),
        }
    }
}
fn options(ignore: bool) -> WindowCallOptions {
    WindowCallOptions::try_new(None, ignore, &CompileControl::default()).unwrap()
}
fn geometry<'a>(
    prepared: &'a Arc<dyn PreparedWindowKernel>,
    arguments: &'a [EvaluatedArgument<'a>],
    peers: &'a [WindowRowRange],
    frames: &'a [WindowRowRange],
) -> WindowPartitionInput<'a> {
    let full = FullPartitionWindowInput::try_new(
        prepared.contract(),
        frames.len(),
        arguments,
        &[],
        &Control::default(),
    )
    .unwrap();
    WindowPartitionInput::try_new(full, peers, frames, &Control::default()).unwrap()
}
fn ints(output: &SelectedValues<'_>) -> Vec<Option<i32>> {
    assert!(output.errors().is_empty());
    output
        .values()
        .as_any()
        .downcast_ref::<Int32Array>()
        .unwrap()
        .iter()
        .collect()
}
fn ty(array: &ArrayRef, nullable: bool) -> FunctionValueType {
    FunctionValueType::from_legacy_declared_projection(array.data_type().clone(), nullable)
}
fn policy() -> ConstantPolicy {
    // Explicit finite test invoice; not a production profile or a host MEM grant.
    ConstantPolicy {
        max_rows: 1024,
        max_array_nodes: 64,
        max_logical_elements: 65536,
        max_retained_buffer_bytes: 1024 * 1024,
        max_type_depth: 64,
        max_type_nodes: 4096,
        max_dictionary_depth: 16,
        max_metadata_bytes: 65536,
        max_library_validation_work: 4 * 1024 * 1024,
        max_library_validation_bytes: 4 * 1024 * 1024,
    }
}
fn constant(array: ArrayRef, nullable: bool, ordinal: u32) -> ConstantValue {
    let source = ty(&array, nullable);
    ConstantPool::try_new(
        Arc::new(source.try_to_field("original").unwrap()),
        source,
        array.to_data(),
        policy(),
        CompilePhase::Validate,
        &CompileControl::default(),
    )
    .unwrap()
    .value(ordinal)
    .unwrap()
}
fn cv(value: Option<i64>, nullable: bool) -> ConstantValue {
    constant(Arc::new(Int64Array::from(vec![value])), nullable, 0)
}
fn whole_frames(rows: usize) -> Vec<WindowRowRange> {
    vec![
        WindowRowRange {
            start: 0,
            end: rows
        };
        rows
    ]
}
fn hand(name: &str, ignore: bool) -> [Option<i32>; 6] {
    // Input [NULL,10,NULL,30,40,NULL], offset one, in one partition.
    match (name, ignore) {
        ("lead", false) => [Some(10), None, Some(30), Some(40), None, None],
        ("lag", false) => [None, None, Some(10), None, Some(30), Some(40)],
        ("lead", true) => [Some(10), Some(30), Some(30), Some(40), None, None],
        ("lag", true) => [None, None, Some(10), Some(10), Some(30), Some(40)],
        _ => unreachable!("installed names"),
    }
}
fn compile_cause(error: FunctionSpecializationFailure) -> CompileControlError {
    match error {
        FunctionSpecializationFailure::Control(cause)
        | FunctionSpecializationFailure::Kernel(KernelFailure::CompileControl(cause)) => cause,
        FunctionSpecializationFailure::Kernel(KernelFailure::Cancelled) => {
            CompileControlError::Cancelled
        }
        FunctionSpecializationFailure::Kernel(KernelFailure::DeadlineExceeded) => {
            CompileControlError::DeadlineExceeded
        }
        FunctionSpecializationFailure::Kernel(KernelFailure::ResourceExhausted) => {
            CompileControlError::ResourceExhausted
        }
        other => panic!("unexpected original cause {other:?}"),
    }
}

#[test]
fn installed_lead_lag_default_one_preserve_hand_oracles_policies_and_split_selection() {
    let values: ArrayRef = Arc::new(Int32Array::from(vec![
        None,
        Some(10),
        None,
        Some(30),
        Some(40),
        None,
    ]));
    let arguments = [EvaluatedArgument::Column(&values)];
    let peers = [WindowRowRange { start: 0, end: 6 }];
    let frames = whole_frames(6);
    for name in NAMES {
        for policy in [
            DecimalOverflowPolicy::OutputNull,
            DecimalOverflowPolicy::ReportError,
        ] {
            for ignore in [false, true] {
                let fixture = Fixture::new(name, ty(&values, true), policy);
                let prepared = fixture
                    .prepare(options(ignore), &CompileControl::default())
                    .unwrap();
                assert_eq!(prepared.contract().call().decimal_overflow_policy(), policy);
                assert_eq!(
                    prepared.contract().call().effects().argument_control,
                    ArgumentControl::Window
                );
                assert_eq!(
                    prepared.contract().call().effects().instance_state,
                    FunctionInstanceState::WindowPartition
                );
                assert_eq!(
                    prepared.contract().call().effects().null_behavior,
                    FunctionNullBehavior::CalledOnNull
                );
                assert_eq!(
                    prepared.contract().call().effects().own_row_error,
                    FunctionIntrinsicRowError::NotRowEvaluated
                );
                let mut part = WindowEvaluationPartition::begin(
                    prepared.clone(),
                    geometry(&prepared, &arguments, &peers, &frames),
                    &Control::default(),
                )
                .unwrap();
                assert!(part.retained_bytes().unwrap() <= part.retained_upper_bound());
                assert_eq!(
                    ints(
                        &part
                            .evaluate(Selection::all(6), 6, &Control::default())
                            .inspect(|out| assert_window(prepared.contract(), out))
                            .unwrap()
                    ),
                    hand(name, ignore)
                );
                let selected_rows = [1, 4, 5];
                let selection = Selection::try_sparse(6, &selected_rows).unwrap();
                let expected = selected_rows.map(|row| hand(name, ignore)[row]);
                for _ in 0..2 {
                    assert_eq!(
                        ints(
                            &part
                                .evaluate(selection, 3, &Control::default())
                                .inspect(|out| assert_window(prepared.contract(), out))
                                .unwrap()
                        ),
                        expected
                    );
                }
                assert!(
                    part.evaluate(
                        Selection::try_sparse(6, &[]).unwrap(),
                        0,
                        &Control::default()
                    )
                    .inspect(|out| assert_window(prepared.contract(), out))
                    .unwrap()
                    .values()
                    .is_empty()
                );
                part.finish(&Control::default()).unwrap();
                let empty: ArrayRef = Arc::new(Int32Array::from(Vec::<Option<i32>>::new()));
                let empty_args = [EvaluatedArgument::Column(&empty)];
                let mut empty_part = WindowEvaluationPartition::begin(
                    prepared.clone(),
                    geometry(&prepared, &empty_args, &[], &[]),
                    &Control::default(),
                )
                .unwrap();
                assert!(
                    empty_part
                        .evaluate(Selection::all(0), 0, &Control::default())
                        .inspect(|out| assert_window(prepared.contract(), out))
                        .unwrap()
                        .values()
                        .is_empty()
                );
                empty_part.finish(&Control::default()).unwrap();
            }
        }
    }
}

#[test]
fn exact_offset_zero_two_max_and_nullable_non_null_cv_preserve_selected_ordinal() {
    let values: ArrayRef = Arc::new(Int32Array::from(vec![
        None,
        Some(10),
        None,
        Some(30),
        Some(40),
        None,
    ]));
    let frames = whole_frames(6);
    let peers = [WindowRowRange { start: 0, end: 6 }];
    for name in NAMES {
        for ignore in [false, true] {
            for offset in [0, 2, i64::MAX] {
                let offset_cv = constant(
                    Arc::new(Int64Array::from(vec![Some(-1), Some(offset), None])),
                    true,
                    1,
                );
                let fixture = Fixture::offset(
                    name,
                    ty(&values, true),
                    offset_cv.clone(),
                    DecimalOverflowPolicy::ReportError,
                );
                let prepared = fixture
                    .prepare(options(ignore), &CompileControl::default())
                    .unwrap();
                let expected = if ignore {
                    novarocks_functions::WindowAccess::Partition
                } else if name == "lead" {
                    novarocks_functions::WindowAccess::Lead(offset as u64)
                } else {
                    novarocks_functions::WindowAccess::Lag(offset as u64)
                };
                assert_eq!(prepared.access(), expected);
                assert_eq!(
                    prepared.contract().logical_argument_types().nth(1).unwrap(),
                    offset_cv.value_type()
                );
                let arguments = [
                    EvaluatedArgument::Column(&values),
                    EvaluatedArgument::Constant(&offset_cv),
                ];
                let mut part = WindowEvaluationPartition::begin(
                    prepared.clone(),
                    geometry(&prepared, &arguments, &peers, &frames),
                    &Control::default(),
                )
                .unwrap();
                let expected = match (offset, name, ignore) {
                    (0, _, _) => [None, Some(10), None, Some(30), Some(40), None],
                    (2, "lead", false) => [None, Some(30), Some(40), None, None, None],
                    (2, "lag", false) => [None, None, None, Some(10), None, Some(30)],
                    (2, "lead", true) => [Some(30), Some(40), Some(40), None, None, None],
                    (2, "lag", true) => [None, None, None, None, Some(10), Some(30)],
                    (i64::MAX, _, _) => [None; 6],
                    _ => unreachable!("explicit hand oracles"),
                };
                assert_eq!(
                    ints(
                        &part
                            .evaluate(Selection::all(6), 6, &Control::default())
                            .inspect(|out| assert_window(prepared.contract(), out))
                            .unwrap()
                    ),
                    expected
                );
            }
        }
    }
}

#[test]
fn sliced_scalar_nonzero_cv_and_dense_compact_sources_keep_original_addresses() {
    let backing: ArrayRef = Arc::new(Int32Array::from(vec![99, 7, 8, 9, 77]));
    let sliced = backing.slice(1, 3);
    let scalar: ArrayRef = Arc::new(Int32Array::from(vec![42]));
    let source_cv = constant(backing.clone(), false, 2);
    let compact = SelectedValues::try_new(
        Selection::all(3),
        sliced.data_type(),
        sliced.clone(),
        Box::default(),
    )
    .unwrap();
    let frames = whole_frames(3);
    let peers = [WindowRowRange { start: 0, end: 3 }];
    for name in NAMES {
        let fixture = Fixture::new(name, ty(&backing, false), DecimalOverflowPolicy::OutputNull);
        let prepared = fixture
            .prepare(options(false), &CompileControl::default())
            .unwrap();
        for (argument, lead, lag) in [
            (
                EvaluatedArgument::Column(&sliced),
                [Some(8), None],
                [None, Some(8)],
            ),
            (
                EvaluatedArgument::SelectedColumn(&compact),
                [Some(8), None],
                [None, Some(8)],
            ),
            (
                EvaluatedArgument::Scalar(&scalar),
                [Some(42), None],
                [None, Some(42)],
            ),
            (
                EvaluatedArgument::Constant(&source_cv),
                [Some(8), None],
                [None, Some(8)],
            ),
        ] {
            let arguments = [argument];
            let mut part = WindowEvaluationPartition::begin(
                prepared.clone(),
                geometry(&prepared, &arguments, &peers, &frames),
                &Control::default(),
            )
            .unwrap();
            let rows = [0, 2];
            assert_eq!(
                ints(
                    &part
                        .evaluate(
                            Selection::try_sparse(3, &rows).unwrap(),
                            2,
                            &Control::default()
                        )
                        .inspect(|out| assert_window(prepared.contract(), out))
                        .unwrap()
                ),
                if name == "lead" { lead } else { lag }
            );
        }
    }
}

#[test]
fn offset_ignore_nulls_follows_selected_values_after_explicit_plain_ingress() {
    let dictionary: ArrayRef = Arc::new(
        DictionaryArray::<Int8Type>::try_new(
            Int8Array::from(vec![Some(0), Some(1), None, Some(1)]),
            Arc::new(StringArray::from(vec![None, Some("visible")])),
        )
        .unwrap(),
    );
    assert!(!dictionary.is_null(0));
    let frames = whole_frames(4);
    let peers = [WindowRowRange { start: 0, end: 4 }];
    let plain = arrow_cast::cast(dictionary.as_ref(), &DataType::Utf8View).unwrap();
    assert!(plain.is_null(0));
    let arguments = [EvaluatedArgument::Column(&plain)];
    for name in NAMES {
        let fixture = Fixture::new(name, ty(&plain, true), DecimalOverflowPolicy::OutputNull);
        let prepared = fixture
            .prepare(options(true), &CompileControl::default())
            .unwrap();
        let mut part = WindowEvaluationPartition::begin(
            prepared.clone(),
            geometry(&prepared, &arguments, &peers, &frames),
            &Control::default(),
        )
        .unwrap();
        let out = part
            .evaluate(Selection::all(4), 4, &Control::default())
            .inspect(|out| assert_window(prepared.contract(), out))
            .unwrap();
        let array = out
            .values()
            .as_any()
            .downcast_ref::<StringViewArray>()
            .unwrap();
        assert_eq!(
            array.iter().collect::<Vec<_>>(),
            if name == "lead" {
                vec![Some("visible"), Some("visible"), Some("visible"), None]
            } else {
                vec![None, None, Some("visible"), Some("visible")]
            }
        );
    }
}

#[test]
fn exact_nested_source_fresh_and_frozen_keep_same_installed_attachment_and_metadata() {
    let field = Arc::new(
        Field::new("original", DataType::Int32, false).with_metadata(std::collections::HashMap::<
            String,
            String,
        >::from([(
            "long".into(),
            "z".repeat(1300),
        )])),
    );
    let values: ArrayRef = Arc::new(StructArray::new(
        vec![field.clone()].into(),
        vec![Arc::new(Int32Array::from(vec![1, 2, 3]))],
        Some(NullBuffer::from(vec![true, false, true])),
    ));
    let values =
        novarocks_functions::test_value_ingress::array_for_binding(&values, &ty(&values, true))
            .unwrap();
    let offset = cv(Some(0), false);
    let arguments = [
        EvaluatedArgument::Column(&values),
        EvaluatedArgument::Constant(&offset),
    ];
    let frames = whole_frames(3);
    let peers = [WindowRowRange { start: 0, end: 3 }];
    for name in NAMES {
        let fixture = Fixture::offset(
            name,
            ty(&values, true),
            offset.clone(),
            DecimalOverflowPolicy::ReportError,
        );
        let options = options(true);
        let fresh = fixture
            .prepare(options, &CompileControl::default())
            .unwrap();
        let mut builder = EngineFunctionCatalogBuilder::new();
        builder
            .register(
                fixture
                    .catalog
                    .definition(name, FunctionKind::Window)
                    .unwrap()
                    .clone(),
            )
            .unwrap();
        let signatures = [
            "(any<T>)->any<T>",
            "(any<T>,i64)->any<T>",
            "(any<T>,i64,any<D>)->any<T>",
        ];
        let installed = signatures.map(|signature| InstalledPureKernel {
            function: fixture.function.clone(),
            kind: FunctionKind::Window,
            implementation: PureImplementationDeclaration {
                overload: FunctionOverloadId::try_new(format!("builtin.window/{name}/{signature}"))
                    .unwrap(),
                implementation: PureImplementationId::try_new(format!(
                    "builtin.window/{name}/selected-v1"
                ))
                .unwrap(),
                abi: PureKernelAbi::WindowV1,
            },
            aggregate_state_format: None,
        });
        let subset = builder.seal_pure(installed).unwrap();
        let frozen = subset
            .prepare_frozen(
                fixture.input(),
                fixture.selected.clone(),
                fresh.contract().call().effects(),
                PureCallPreparation::Window {
                    arguments: ScopedRelationalEffects::pure_value(context()),
                    options,
                },
                &CompileControl::default(),
            )
            .unwrap();
        assert_eq!(frozen.source(), PurePreparationSource::Frozen);
        let PreparedPureKernel::Window(frozen) = frozen.into_prepared() else {
            panic!("WindowV1")
        };
        assert!(Arc::ptr_eq(
            frozen.contract().call().selected_owner(),
            &fixture.selected
        ));
        assert_eq!(*frozen.contract().options(), options);
        let mut part = WindowEvaluationPartition::begin(
            frozen.clone(),
            geometry(&frozen, &arguments, &peers, &frames),
            &Control::default(),
        )
        .unwrap();
        let output = part
            .evaluate(Selection::all(3), 3, &Control::default())
            .inspect(|out| assert_window(frozen.contract(), out))
            .unwrap();
        let output = output
            .values()
            .as_any()
            .downcast_ref::<StructArray>()
            .unwrap();
        assert!(novarocks_scalar_types::arrow_data_types_exact(
            output.data_type(),
            values.data_type()
        ));
        assert!(output.fields()[0].metadata().is_empty());
        assert_eq!(
            output.nulls().unwrap().iter().collect::<Vec<_>>(),
            [true, false, true]
        );
        let drift = [
            FunctionArgument::Value {
                value_type: FunctionValueType::from_legacy_declared_projection(
                    DataType::Struct(
                        vec![Arc::new(Field::new("drift", DataType::Int32, false))].into(),
                    ),
                    true,
                ),
                constant: None,
            },
            fixture.arguments[1].clone(),
        ];
        let mut input = fixture.input();
        input.request.arguments = &drift;
        assert!(
            fixture
                .catalog
                .prepare_fresh_selected(
                    input,
                    fixture.selected.clone(),
                    PureCallPreparation::Window {
                        arguments: ScopedRelationalEffects::pure_value(context()),
                        options
                    },
                    &CompileControl::default()
                )
                .is_err()
        );
    }
}

#[test]
fn dynamic_offsets_and_typed_parameter_refusals_follow_partition_addresses() {
    let source = FunctionValueType::new(DataType::Int32, true);
    for name in NAMES {
        let dynamic = Fixture::with_arguments(
            name,
            vec![
                FunctionArgument::Value {
                    value_type: source.clone(),
                    constant: None,
                },
                FunctionArgument::Value {
                    value_type: FunctionValueType::new(DataType::Int64, true),
                    constant: None,
                },
            ],
            DecimalOverflowPolicy::OutputNull,
        );
        let prepared = dynamic
            .prepare(options(false), &CompileControl::default())
            .unwrap();
        assert_eq!(
            prepared.access(),
            novarocks_functions::WindowAccess::Partition
        );
        let values: ArrayRef = Arc::new(Int32Array::from(vec![10, 20, 30]));
        let offsets: ArrayRef = Arc::new(Int64Array::from(vec![0, 1, 2]));
        let arguments = [
            EvaluatedArgument::Column(&values),
            EvaluatedArgument::Column(&offsets),
        ];
        let peers = [WindowRowRange { start: 0, end: 3 }];
        let frames = whole_frames(3);
        let mut partition = WindowEvaluationPartition::begin(
            prepared.clone(),
            geometry(&prepared, &arguments, &peers, &frames),
            &Control::default(),
        )
        .unwrap();
        let expected = if name == "lead" {
            [Some(10), Some(30), None]
        } else {
            [Some(10); 3]
        };
        assert_eq!(
            ints(
                &partition
                    .evaluate(Selection::all(3), 3, &Control::default())
                    .inspect(|out| assert_window(prepared.contract(), out))
                    .unwrap()
            ),
            expected
        );
        for offset in [None, Some(-1)] {
            let offsets: ArrayRef = Arc::new(Int64Array::from(vec![Some(0), offset, Some(2)]));
            let arguments = [
                EvaluatedArgument::Column(&values),
                EvaluatedArgument::Column(&offsets),
            ];
            let Err(error) = WindowEvaluationPartition::begin(
                prepared.clone(),
                geometry(&prepared, &arguments, &peers, &frames),
                &Control::default(),
            ) else {
                panic!("invalid dynamic offset must fail");
            };
            assert_eq!(error.failure_fact().reason(), INVALID_FUNCTION_ARGUMENT);
        }

        for offset in [None, Some(-1)] {
            let fixture = Fixture::offset(
                name,
                source.clone(),
                cv(offset, offset.is_none()),
                DecimalOverflowPolicy::OutputNull,
            );
            let prepared = fixture
                .prepare(options(false), &CompileControl::default())
                .unwrap();
            let offset = cv(offset, offset.is_none());
            let arguments = [
                EvaluatedArgument::Column(&values),
                EvaluatedArgument::Constant(&offset),
            ];
            let Err(error) = WindowEvaluationPartition::begin(
                prepared.clone(),
                geometry(&prepared, &arguments, &peers, &frames),
                &Control::default(),
            ) else {
                panic!("invalid constant offset must fail at its runtime row");
            };
            assert_eq!(error.failure_fact().reason(), INVALID_FUNCTION_ARGUMENT);
        }
        for default in [
            FunctionValueType::new(DataType::Boolean, true),
            FunctionValueType::new(DataType::UInt64, false),
            FunctionValueType::new(DataType::Utf8View, true),
        ] {
            let offset = cv(Some(1), false);
            let fixture = Fixture::with_arguments(
                name,
                vec![
                    FunctionArgument::Value {
                        value_type: source.clone(),
                        constant: None,
                    },
                    FunctionArgument::Value {
                        value_type: offset.value_type().clone(),
                        constant: Some(offset),
                    },
                    FunctionArgument::Value {
                        value_type: default,
                        constant: None,
                    },
                ],
                DecimalOverflowPolicy::OutputNull,
            );
            assert!(matches!(
                fixture.prepare(options(false), &CompileControl::default()),
                Err(FunctionSpecializationFailure::Kernel(
                    KernelFailure::InvalidProgram(_)
                ))
            ));
        }
    }
}

#[test]
fn every_compile_callback_keeps_three_primary_causes_for_all_offset_constants() {
    for name in NAMES {
        let source = FunctionValueType::new(DataType::Int32, true);
        for offset in [Some(1), Some(-1), None] {
            let fixture = Fixture::offset(
                name,
                source.clone(),
                cv(offset, true),
                DecimalOverflowPolicy::OutputNull,
            );
            let baseline = CompileControl::default();
            fixture.prepare(options(true), &baseline).unwrap();
            let trace = baseline.trace.lock().unwrap().clone();
            assert!(trace.len() > 2);
            assert_eq!(trace.last().unwrap().1, 0, "successful catalogue exit");
            for at in 0..trace.len() {
                for cause in [
                    CompileControlError::Cancelled,
                    CompileControlError::DeadlineExceeded,
                    CompileControlError::ResourceExhausted,
                ] {
                    let control = CompileControl {
                        trace: Mutex::default(),
                        refusal: Some((at, cause.clone())),
                    };
                    assert_eq!(
                        compile_cause(fixture.prepare(options(true), &control).unwrap_err()),
                        cause
                    );
                    assert_eq!(*control.trace.lock().unwrap(), trace[..=at]);
                }
            }
        }
        // An unsupported default carrier keeps its ordinary error tail and
        // original control rather than publishing a guessed conversion.
        let offset = cv(Some(1), false);
        let fixture = Fixture::with_arguments(
            name,
            vec![
                FunctionArgument::Value {
                    value_type: source.clone(),
                    constant: None,
                },
                FunctionArgument::Value {
                    value_type: offset.value_type().clone(),
                    constant: Some(offset),
                },
                FunctionArgument::Value {
                    value_type: FunctionValueType::new(DataType::UInt64, true),
                    constant: None,
                },
            ],
            DecimalOverflowPolicy::OutputNull,
        );
        let baseline = CompileControl::default();
        assert!(fixture.prepare(options(false), &baseline).is_err());
        let trace = baseline.trace.lock().unwrap().clone();
        for at in 0..trace.len() {
            for cause in [
                CompileControlError::Cancelled,
                CompileControlError::DeadlineExceeded,
                CompileControlError::ResourceExhausted,
            ] {
                let control = CompileControl {
                    trace: Mutex::default(),
                    refusal: Some((at, cause.clone())),
                };
                assert_eq!(
                    compile_cause(fixture.prepare(options(false), &control).unwrap_err()),
                    cause
                );
                assert_eq!(*control.trace.lock().unwrap(), trace[..=at]);
            }
        }
    }
}

#[test]
fn actual_window_wrapper_and_ordinary_leaf_tail_keep_seven_causes_and_failed_latch() {
    let values: ArrayRef = Arc::new(Int32Array::from(vec![
        None,
        Some(10),
        None,
        Some(30),
        Some(40),
        None,
    ]));
    let arguments = [EvaluatedArgument::Column(&values)];
    let peers = [WindowRowRange { start: 0, end: 6 }];
    let frames = whole_frames(6);
    let rows = [1, 4, 5];
    let selection = Selection::try_sparse(6, &rows).unwrap();
    for name in NAMES {
        let fixture = Fixture::new(name, ty(&values, true), DecimalOverflowPolicy::OutputNull);
        let prepared = fixture
            .prepare(options(true), &CompileControl::default())
            .unwrap();
        let input = geometry(&prepared, &arguments, &peers, &frames);
        // Setup, selected output, empty output and finish all run through the
        // real lifecycle owner. Stage four exercises this leaf's ordinary tail.
        for stage in 0..5 {
            let baseline = Control::default();
            if stage == 0 {
                WindowEvaluationPartition::begin(prepared.clone(), input, &baseline).unwrap();
            } else if stage == 4 {
                let mut part = prepared
                    .clone()
                    .begin_partition(input, &Control::default())
                    .unwrap();
                assert!(matches!(
                    part.evaluate(Selection::all(7), 7, &baseline),
                    Err(KernelFailure::InvalidProgram(_))
                ));
            } else {
                let mut part =
                    WindowEvaluationPartition::begin(prepared.clone(), input, &Control::default())
                        .unwrap();
                match stage {
                    1 => {
                        assert_eq!(
                            ints(
                                &part
                                    .evaluate(selection, 3, &baseline)
                                    .inspect(|out| assert_window(prepared.contract(), out))
                                    .unwrap()
                            ),
                            rows.map(|row| hand(name, true)[row])
                        );
                    }
                    2 => {
                        assert!(
                            part.evaluate(Selection::try_sparse(6, &[]).unwrap(), 0, &baseline)
                                .inspect(|out| assert_window(prepared.contract(), out))
                                .unwrap()
                                .values()
                                .is_empty()
                        );
                    }
                    _ => part.finish(&baseline).unwrap(),
                }
            }
            let trace = baseline.trace.lock().unwrap().clone();
            assert!(trace.len() >= 2);
            for at in 0..trace.len() {
                for cause in causes() {
                    let control = Control {
                        trace: Mutex::default(),
                        refusal: Some((at, cause.clone())),
                    };
                    if stage == 0 {
                        assert_eq!(
                            WindowEvaluationPartition::begin(prepared.clone(), input, &control)
                                .map(|_| ())
                                .unwrap_err(),
                            cause
                        );
                    } else if stage == 4 {
                        let mut part = prepared
                            .clone()
                            .begin_partition(input, &Control::default())
                            .unwrap();
                        assert_eq!(
                            part.evaluate(Selection::all(7), 7, &control).unwrap_err(),
                            cause
                        );
                        let clean = Control::default();
                        assert_eq!(part.finish(&clean), Err(KernelFailure::InstanceFailed));
                        assert!(clean.trace.lock().unwrap().is_empty());
                    } else {
                        let mut part = WindowEvaluationPartition::begin(
                            prepared.clone(),
                            input,
                            &Control::default(),
                        )
                        .unwrap();
                        let result = match stage {
                            1 => part.evaluate(selection, 3, &control).map(|_| ()),
                            2 => part
                                .evaluate(Selection::try_sparse(6, &[]).unwrap(), 0, &control)
                                .map(|_| ()),
                            _ => part.finish(&control),
                        };
                        assert_eq!(result.unwrap_err(), cause);
                        let clean = Control::default();
                        assert_eq!(
                            part.evaluate(selection, 3, &clean).unwrap_err(),
                            KernelFailure::InstanceFailed
                        );
                        assert_eq!(part.finish(&clean), Err(KernelFailure::InstanceFailed));
                        assert!(clean.trace.lock().unwrap().is_empty());
                    }
                    assert_eq!(*control.trace.lock().unwrap(), trace[..=at]);
                }
            }
        }
    }
}

#[test]
fn wide_required_null_scan_and_selected_take_cross_real_quantum_with_sampled_causes() {
    let values: ArrayRef = Arc::new(Int32Array::from(
        (0..320)
            .map(|row| (row != 0).then_some(row))
            .collect::<Vec<_>>(),
    ));
    let arguments = [EvaluatedArgument::Column(&values)];
    let peers = [WindowRowRange { start: 0, end: 320 }];
    let frames = whole_frames(320);
    for name in NAMES {
        let fixture = Fixture::new(name, ty(&values, true), DecimalOverflowPolicy::OutputNull);
        let prepared = fixture
            .prepare(options(true), &CompileControl::default())
            .unwrap();
        let input = geometry(&prepared, &arguments, &peers, &frames);
        for setup in [true, false] {
            let baseline = Control::default();
            if setup {
                WindowEvaluationPartition::begin(prepared.clone(), input, &baseline).unwrap();
            } else {
                let mut part =
                    WindowEvaluationPartition::begin(prepared.clone(), input, &Control::default())
                        .unwrap();
                let output = part
                    .evaluate(Selection::all(320), 320, &baseline)
                    .inspect(|out| assert_window(prepared.contract(), out))
                    .unwrap();
                let expected: Vec<_> = (0..320)
                    .map(|row| {
                        if name == "lead" {
                            (row < 319).then_some(row + 1)
                        } else {
                            (row > 1).then_some(row - 1)
                        }
                    })
                    .collect();
                assert_eq!(ints(&output), expected);
            }
            let trace = baseline.trace.lock().unwrap().clone();
            let quantum = trace.iter().position(|units| *units == 256).unwrap();
            for at in [0, quantum, trace.len() - 1] {
                for cause in causes() {
                    let control = Control {
                        trace: Mutex::default(),
                        refusal: Some((at, cause.clone())),
                    };
                    let outcome = if setup {
                        WindowEvaluationPartition::begin(prepared.clone(), input, &control)
                            .map(|_| ())
                    } else {
                        let mut part = WindowEvaluationPartition::begin(
                            prepared.clone(),
                            input,
                            &Control::default(),
                        )
                        .unwrap();
                        part.evaluate(Selection::all(320), 320, &control)
                            .map(|_| ())
                    };
                    assert_eq!(outcome.unwrap_err(), cause);
                    assert_eq!(*control.trace.lock().unwrap(), trace[..=at]);
                }
            }
        }
        assert_eq!(
            prepared.partition_retained_upper_bound(usize::MAX),
            Err(KernelFailure::ResourceExhausted)
        );
    }
}

#[test]
fn original_contract_full_input_capacity_and_unsupported_copy_refuse_without_fallback() {
    use arrow_array::UnionArray;
    use arrow_buffer::ScalarBuffer;
    use arrow_schema::UnionFields;
    let values: ArrayRef = Arc::new(Int32Array::from(vec![1, 2]));
    let fixture = Fixture::new(
        "lead",
        ty(&values, false),
        DecimalOverflowPolicy::OutputNull,
    );
    let a = fixture
        .prepare(options(false), &CompileControl::default())
        .unwrap();
    let b = fixture
        .prepare(options(false), &CompileControl::default())
        .unwrap();
    let args = [EvaluatedArgument::Column(&values)];
    let peers = [WindowRowRange { start: 0, end: 2 }];
    let frames = whole_frames(2);
    assert!(matches!(
        a.clone()
            .begin_partition(geometry(&b, &args, &peers, &frames), &Control::default()),
        Err(KernelFailure::InvalidProgram(_))
    ));
    let mut part = WindowEvaluationPartition::begin(
        a.clone(),
        geometry(&a, &args, &peers, &frames),
        &Control::default(),
    )
    .unwrap();
    assert!(matches!(
        part.evaluate(Selection::all(2), 1, &Control::default()),
        Err(KernelFailure::InvalidProgram(_))
    ));
    assert_eq!(
        part.finish(&Control::default()),
        Err(KernelFailure::InstanceFailed)
    );
    let wrong: ArrayRef = Arc::new(StringArray::from(vec!["x", "y"]));
    assert!(
        FullPartitionWindowInput::try_new(
            a.contract(),
            2,
            &[EvaluatedArgument::Column(&wrong)],
            &[],
            &Control::default()
        )
        .is_err()
    );
    let null: ArrayRef = Arc::new(Int32Array::from(vec![None, Some(1)]));
    assert!(
        FullPartitionWindowInput::try_new(
            a.contract(),
            2,
            &[EvaluatedArgument::Column(&null)],
            &[],
            &Control::default()
        )
        .is_err()
    );
    let error_values: ArrayRef = Arc::new(Int32Array::from(vec![None, Some(1)]));
    let child = SelectedValues::try_new(
        Selection::all(2),
        &DataType::Int32,
        error_values,
        vec![RowDataError::new(0, "required child failure")].into(),
    )
    .unwrap();
    assert!(
        FullPartitionWindowInput::try_new(
            a.contract(),
            2,
            &[EvaluatedArgument::SelectedColumn(&child)],
            &[],
            &Control::default()
        )
        .is_err()
    );
    let fields =
        UnionFields::try_new([0], [Field::new("original", DataType::Int32, true)]).unwrap();
    let union: ArrayRef = Arc::new(
        UnionArray::try_new(
            fields,
            ScalarBuffer::from(vec![0_i8, 0]),
            Some(ScalarBuffer::from(vec![0_i32, 1])),
            vec![Arc::new(Int32Array::from(vec![7, 8]))],
        )
        .unwrap(),
    );
    let fixture = Fixture::new("lead", ty(&union, true), DecimalOverflowPolicy::OutputNull);
    let prepared = fixture
        .prepare(options(false), &CompileControl::default())
        .unwrap();
    let arguments = [EvaluatedArgument::Column(&union)];
    // The original shared take author refuses padding a Union with a null
    // index. Required setup exposes this even before an empty output demand.
    let error = match WindowEvaluationPartition::begin(
        prepared.clone(),
        geometry(&prepared, &arguments, &peers, &frames),
        &Control::default(),
    ) {
        Err(error) => error,
        Ok(_) => panic!("Union null-index copy must be refused before output demand"),
    };
    use novarocks_failure_types::{FailureClass, FailureProjection};
    assert_eq!(error.failure_fact().class(), FailureClass::Invariant);
    assert_eq!(
        error.failure_fact(),
        novarocks_functions::selected_copy::CopyError::Invalid("independent copy contract oracle")
            .failure_fact(),
    );
    assert!(std::error::Error::source(&error).is_some());
}

fn default_fixture(
    name: &str,
    source: FunctionValueType,
    default: FunctionValueType,
    overflow: DecimalOverflowPolicy,
) -> Fixture {
    Fixture::with_arguments(
        name,
        vec![
            FunctionArgument::Value {
                value_type: source,
                constant: None,
            },
            FunctionArgument::Value {
                value_type: FunctionValueType::new(DataType::Int64, false),
                constant: None,
            },
            FunctionArgument::Value {
                value_type: default,
                constant: None,
            },
        ],
        overflow,
    )
}

#[test]
fn installed_lead_lag_text_defaults_keep_bounds_nulls_and_existing_null_targets() {
    let source: ArrayRef = Arc::new(StringViewArray::from(vec![
        Some("a"),
        None,
        Some("c"),
        Some("d"),
    ]));
    let defaults: ArrayRef = Arc::new(StringViewArray::from(vec![
        Some("-2147483648"),
        Some("2147483647"),
        None,
        Some("6"),
    ]));
    let frames = whole_frames(4);
    let peers = [WindowRowRange { start: 0, end: 4 }];
    for name in NAMES {
        for distance in [1, 5] {
            let offset = cv(Some(distance), false);
            let fixture = Fixture::with_arguments(
                name,
                vec![
                    FunctionArgument::Value {
                        value_type: ty(&source, true),
                        constant: None,
                    },
                    FunctionArgument::Value {
                        value_type: offset.value_type().clone(),
                        constant: Some(offset.clone()),
                    },
                    FunctionArgument::Value {
                        value_type: ty(&defaults, true),
                        constant: None,
                    },
                ],
                DecimalOverflowPolicy::OutputNull,
            );
            admit_offset_profile(&fixture, &CompileControl::default()).unwrap();
            let prepared = fixture
                .prepare(options(false), &CompileControl::default())
                .unwrap();
            let args = [
                EvaluatedArgument::Column(&source),
                EvaluatedArgument::Constant(&offset),
                EvaluatedArgument::Column(&defaults),
            ];
            let mut part = WindowEvaluationPartition::begin(
                prepared.clone(),
                geometry(&prepared, &args, &peers, &frames),
                &Control::default(),
            )
            .unwrap();
            let expected = match (name, distance) {
                (_, 5) => [Some("-2147483648"), Some("2147483647"), None, Some("6")],
                ("lead", 1) => [None, Some("c"), Some("d"), Some("6")],
                ("lag", 1) => [Some("-2147483648"), Some("a"), None, Some("c")],
                _ => unreachable!(),
            };
            let out = part
                .evaluate(Selection::all(4), 4, &Control::default())
                .inspect(|out| assert_window(prepared.contract(), out))
                .unwrap();
            assert!(out.errors().is_empty());
            assert_eq!(
                out.values()
                    .as_any()
                    .downcast_ref::<StringViewArray>()
                    .unwrap()
                    .iter()
                    .collect::<Vec<_>>(),
                expected
            );
            let rows = [1, 3];
            let out = part
                .evaluate(
                    Selection::try_sparse(4, &rows).unwrap(),
                    2,
                    &Control::default(),
                )
                .inspect(|out| assert_window(prepared.contract(), out))
                .unwrap();
            assert!(out.errors().is_empty());
            assert_eq!(
                out.values()
                    .as_any()
                    .downcast_ref::<StringViewArray>()
                    .unwrap()
                    .iter()
                    .collect::<Vec<_>>(),
                [expected[1], expected[3]]
            );
            assert!(part.retained_bytes().unwrap() <= part.retained_upper_bound());
            part.finish(&Control::default()).unwrap();
        }
    }
}

#[test]
fn three_arguments_select_current_default_and_never_replace_existing_null_targets() {
    let source: ArrayRef = Arc::new(Int64Array::from(vec![None, Some(10), None, Some(30)]));
    let defaults: ArrayRef = Arc::new(Int64Array::from(vec![
        Some(101),
        None,
        Some(303),
        Some(404),
    ]));
    let offset: ArrayRef = Arc::new(Int64Array::from(vec![1]));
    let peers = [WindowRowRange { start: 0, end: 4 }];
    let frames = whole_frames(4);
    let rows = [1, 3];
    for name in NAMES {
        for ignore in [false, true] {
            for overflow in [
                DecimalOverflowPolicy::OutputNull,
                DecimalOverflowPolicy::ReportError,
            ] {
                let fixture =
                    default_fixture(name, ty(&source, true), ty(&defaults, true), overflow);
                let prepared = fixture
                    .prepare(options(ignore), &CompileControl::default())
                    .unwrap();
                let args = [
                    EvaluatedArgument::Column(&source),
                    EvaluatedArgument::Scalar(&offset),
                    EvaluatedArgument::Column(&defaults),
                ];
                let mut part = WindowEvaluationPartition::begin(
                    prepared.clone(),
                    geometry(&prepared, &args, &peers, &frames),
                    &Control::default(),
                )
                .unwrap();
                let expected = match (name, ignore) {
                    ("lead", false) => vec![Some(10), None, Some(30), Some(404)],
                    ("lead", true) => vec![Some(10), Some(30), Some(30), Some(404)],
                    ("lag", false) => vec![Some(101), None, Some(10), None],
                    ("lag", true) => vec![Some(101), None, Some(10), Some(10)],
                    _ => unreachable!(),
                };
                let all = part
                    .evaluate(Selection::all(4), 4, &Control::default())
                    .inspect(|out| assert_window(prepared.contract(), out))
                    .unwrap();
                assert_eq!(
                    all.values()
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .unwrap()
                        .iter()
                        .collect::<Vec<_>>(),
                    expected
                );
                let sparse = part
                    .evaluate(
                        Selection::try_sparse(4, &rows).unwrap(),
                        2,
                        &Control::default(),
                    )
                    .inspect(|out| assert_window(prepared.contract(), out))
                    .unwrap();
                assert_eq!(
                    sparse
                        .values()
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .unwrap()
                        .iter()
                        .collect::<Vec<_>>(),
                    vec![expected[1], expected[3]]
                );
                assert!(part.retained_bytes().unwrap() <= part.retained_upper_bound());
                assert!(
                    part.evaluate(
                        Selection::try_sparse(4, &[]).unwrap(),
                        0,
                        &Control::default()
                    )
                    .inspect(|out| assert_window(prepared.contract(), out))
                    .unwrap()
                    .values()
                    .is_empty()
                );
                part.finish(&Control::default()).unwrap();
            }
        }
    }
    // String defaults also follow current-row coordinates.
    let text: ArrayRef = Arc::new(StringViewArray::from(vec![
        Some("a"),
        None,
        Some("c"),
        Some("d"),
    ]));
    let text_defaults: ArrayRef = Arc::new(StringViewArray::from(vec![
        "-9223372036854775808",
        "2",
        "3",
        "9223372036854775807",
    ]));
    let fixture = default_fixture(
        "lead",
        ty(&text, true),
        ty(&text_defaults, false),
        DecimalOverflowPolicy::OutputNull,
    );
    let prepared = fixture
        .prepare(options(false), &CompileControl::default())
        .unwrap();
    let args = [
        EvaluatedArgument::Column(&text),
        EvaluatedArgument::Scalar(&offset),
        EvaluatedArgument::Column(&text_defaults),
    ];
    let mut part = WindowEvaluationPartition::begin(
        prepared.clone(),
        geometry(&prepared, &args, &peers, &frames),
        &Control::default(),
    )
    .unwrap();
    let output = part
        .evaluate(Selection::all(4), 4, &Control::default())
        .inspect(|out| assert_window(prepared.contract(), out))
        .unwrap();
    assert_eq!(
        output
            .values()
            .as_any()
            .downcast_ref::<StringViewArray>()
            .unwrap()
            .iter()
            .collect::<Vec<_>>(),
        vec![None, Some("c"), Some("d"), Some("9223372036854775807")]
    );
}

#[test]
fn default_complete_setup_and_selected_copy_preserve_every_original_control_prefix() {
    let source: ArrayRef = Arc::new(Int64Array::from(vec![1, 2, 3]));
    let defaults: ArrayRef = Arc::new(Int64Array::from(vec![5_i64, 0, 9]));
    let offset: ArrayRef = Arc::new(Int64Array::from(vec![1]));
    let args = [
        EvaluatedArgument::Column(&source),
        EvaluatedArgument::Scalar(&offset),
        EvaluatedArgument::Column(&defaults),
    ];
    let peers = [WindowRowRange { start: 0, end: 3 }];
    let frames = whole_frames(3);
    let rows = [0, 2];
    for name in NAMES {
        let fixture = default_fixture(
            name,
            ty(&source, false),
            ty(&defaults, false),
            DecimalOverflowPolicy::OutputNull,
        );
        let compilation = CompileControl::default();
        let prepared = fixture.prepare(options(false), &compilation).unwrap();
        let trace = compilation.trace.lock().unwrap().clone();
        for at in 0..trace.len() {
            for cause in [
                CompileControlError::Cancelled,
                CompileControlError::DeadlineExceeded,
                CompileControlError::ResourceExhausted,
            ] {
                let control = CompileControl {
                    trace: Mutex::default(),
                    refusal: Some((at, cause.clone())),
                };
                assert_eq!(
                    compile_cause(fixture.prepare(options(false), &control).unwrap_err()),
                    cause
                );
                assert_eq!(*control.trace.lock().unwrap(), trace[..=at]);
            }
        }
        for stage in 0..4 {
            let baseline = Control::default();
            let input = geometry(&prepared, &args, &peers, &frames);
            if stage == 0 {
                WindowEvaluationPartition::begin(prepared.clone(), input, &baseline).unwrap();
            } else {
                let mut part =
                    WindowEvaluationPartition::begin(prepared.clone(), input, &Control::default())
                        .unwrap();
                let selection = match stage {
                    1 => Selection::all(3),
                    2 => Selection::try_sparse(3, &rows).unwrap(),
                    _ => Selection::try_sparse(3, &[]).unwrap(),
                };
                part.evaluate(selection, 3, &baseline)
                    .inspect(|out| assert_window(prepared.contract(), out))
                    .unwrap();
            }
            let trace = baseline.trace.lock().unwrap().clone();
            for at in 0..trace.len() {
                for cause in causes() {
                    let control = Control {
                        trace: Mutex::default(),
                        refusal: Some((at, cause.clone())),
                    };
                    let outcome = if stage == 0 {
                        WindowEvaluationPartition::begin(prepared.clone(), input, &control)
                            .map(|_| ())
                    } else {
                        let mut part = WindowEvaluationPartition::begin(
                            prepared.clone(),
                            input,
                            &Control::default(),
                        )
                        .unwrap();
                        let selection = match stage {
                            1 => Selection::all(3),
                            2 => Selection::try_sparse(3, &rows).unwrap(),
                            _ => Selection::try_sparse(3, &[]).unwrap(),
                        };
                        let result = part.evaluate(selection, 3, &control).map(|_| ());
                        assert_eq!(
                            part.finish(&Control::default()),
                            Err(KernelFailure::InstanceFailed)
                        );
                        result
                    };
                    assert_eq!(outcome.unwrap_err(), cause);
                    assert_eq!(*control.trace.lock().unwrap(), trace[..=at]);
                }
            }
        }
    }
}

#[test]
fn complete_default_logical_addresses_and_required_child_errors_remain_original() {
    let source: ArrayRef = Arc::new(Int64Array::from(vec![5, 6, 7, 8]));
    let offset: ArrayRef = Arc::new(Int64Array::from(vec![1]));
    let default_pool: ArrayRef = Arc::new(Int64Array::from(vec![-1_i64, 19, -2]));
    let default_cv = constant(default_pool, false, 1);
    let scalar: ArrayRef = Arc::new(Int64Array::from(vec![27_i64]));
    let sliced: ArrayRef = Arc::new(Int64Array::from(vec![-1_i64, 31, 32, 33, 34, -2]).slice(1, 4));
    let compact_values: ArrayRef = Arc::new(Int64Array::from(vec![41_i64, 42, 43, 44]));
    let compact = SelectedValues::try_new(
        Selection::all(4),
        &DataType::Int64,
        compact_values,
        Box::default(),
    )
    .unwrap();
    let peers = [WindowRowRange { start: 0, end: 4 }];
    let frames = whole_frames(4);
    for (argument, expected) in [
        (EvaluatedArgument::Constant(&default_cv), 19),
        (EvaluatedArgument::Scalar(&scalar), 27),
        (EvaluatedArgument::Column(&sliced), 34),
        (EvaluatedArgument::SelectedColumn(&compact), 44),
    ] {
        let fixture = default_fixture(
            "lead",
            ty(&source, false),
            FunctionValueType::new(DataType::Int64, false),
            DecimalOverflowPolicy::OutputNull,
        );
        let prepared = fixture
            .prepare(options(false), &CompileControl::default())
            .unwrap();
        let args = [
            EvaluatedArgument::Column(&source),
            EvaluatedArgument::Scalar(&offset),
            argument,
        ];
        let mut part = WindowEvaluationPartition::begin(
            prepared.clone(),
            geometry(&prepared, &args, &peers, &frames),
            &Control::default(),
        )
        .unwrap();
        let output = part
            .evaluate(Selection::all(4), 4, &Control::default())
            .inspect(|out| assert_window(prepared.contract(), out))
            .unwrap();
        assert_eq!(
            output
                .values()
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .iter()
                .collect::<Vec<_>>(),
            vec![Some(6), Some(7), Some(8), Some(expected)]
        );
    }
    let nulls: ArrayRef = Arc::new(Int64Array::from(vec![None::<i64>; 4]));
    let fixture = default_fixture(
        "lead",
        ty(&source, false),
        ty(&nulls, true),
        DecimalOverflowPolicy::ReportError,
    );
    let prepared = fixture
        .prepare(options(false), &CompileControl::default())
        .unwrap();
    let args = [
        EvaluatedArgument::Column(&source),
        EvaluatedArgument::Scalar(&offset),
        EvaluatedArgument::Column(&nulls),
    ];
    let mut part = WindowEvaluationPartition::begin(
        prepared.clone(),
        geometry(&prepared, &args, &peers, &frames),
        &Control::default(),
    )
    .unwrap();
    let output = part
        .evaluate(Selection::all(4), 4, &Control::default())
        .inspect(|out| assert_window(prepared.contract(), out))
        .unwrap();
    assert_eq!(
        output
            .values()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .iter()
            .collect::<Vec<_>>(),
        vec![Some(6), Some(7), Some(8), None]
    );

    let bad_values: ArrayRef =
        Arc::new(Int64Array::from(vec![Some(1_i64), Some(2), Some(3), None]));
    let required = SelectedValues::try_new(
        Selection::all(4),
        &DataType::Int64,
        bad_values,
        vec![RowDataError::new(3, "required default child")].into(),
    )
    .unwrap();
    let fixture = default_fixture(
        "lead",
        ty(&source, false),
        FunctionValueType::new(DataType::Int64, true),
        DecimalOverflowPolicy::OutputNull,
    );
    let prepared = fixture
        .prepare(options(false), &CompileControl::default())
        .unwrap();
    // Row three could be absent from every output demand. Required D is still
    // validated over the complete partition before any cursor is published.
    assert!(
        FullPartitionWindowInput::try_new(
            prepared.contract(),
            4,
            &[
                EvaluatedArgument::Column(&source),
                EvaluatedArgument::Scalar(&offset),
                EvaluatedArgument::SelectedColumn(&required)
            ],
            &[],
            &Control::default()
        )
        .is_err()
    );
}

#[test]
fn three_argument_wide_required_setup_and_output_sample_real_quantum_without_type_retag() {
    let source: ArrayRef = Arc::new(StringViewArray::from(vec!["a"; 320]));
    let defaults: ArrayRef = Arc::new(StringViewArray::from_iter_values(
        (0..320).map(|row| row.to_string()),
    ));
    let offset: ArrayRef = Arc::new(Int64Array::from(vec![1]));
    let fixture = default_fixture(
        "lead",
        ty(&source, false),
        ty(&defaults, false),
        DecimalOverflowPolicy::ReportError,
    );
    let prepared = fixture
        .prepare(options(false), &CompileControl::default())
        .unwrap();
    let args = [
        EvaluatedArgument::Column(&source),
        EvaluatedArgument::Scalar(&offset),
        EvaluatedArgument::Column(&defaults),
    ];
    let peers = [WindowRowRange { start: 0, end: 320 }];
    let frames = whole_frames(320);
    let input = geometry(&prepared, &args, &peers, &frames);
    for stage in 0..2 {
        let baseline = Control::default();
        if stage == 0 {
            WindowEvaluationPartition::begin(prepared.clone(), input, &baseline).unwrap();
        } else {
            let mut part =
                WindowEvaluationPartition::begin(prepared.clone(), input, &Control::default())
                    .unwrap();
            let output = part
                .evaluate(Selection::all(320), 320, &baseline)
                .inspect(|out| assert_window(prepared.contract(), out))
                .unwrap();
            let strings = output
                .values()
                .as_any()
                .downcast_ref::<StringViewArray>()
                .unwrap();
            assert_eq!(strings.value(0), "a");
            assert_eq!(strings.value(318), "a");
            assert_eq!(strings.value(319), "319");
            assert_eq!(strings.null_count(), 0);
            assert!(part.retained_bytes().unwrap() <= part.retained_upper_bound());
            let selected = [0, 255, 319];
            let output = part
                .evaluate(
                    Selection::try_sparse(320, &selected).unwrap(),
                    3,
                    &Control::default(),
                )
                .inspect(|out| assert_window(prepared.contract(), out))
                .unwrap();
            assert_eq!(
                output
                    .values()
                    .as_any()
                    .downcast_ref::<StringViewArray>()
                    .unwrap()
                    .iter()
                    .collect::<Vec<_>>(),
                vec![Some("a"), Some("a"), Some("319")]
            );
        }
        let trace = baseline.trace.lock().unwrap().clone();
        let quantum = trace
            .iter()
            .position(|units| *units == 256)
            .expect("actual required setup or selected copy crosses its quantum");
        for at in [0, quantum, trace.len() - 1] {
            for cause in causes() {
                let control = Control {
                    trace: Mutex::default(),
                    refusal: Some((at, cause.clone())),
                };
                let outcome = if stage == 0 {
                    WindowEvaluationPartition::begin(prepared.clone(), input, &control).map(|_| ())
                } else {
                    let mut part = WindowEvaluationPartition::begin(
                        prepared.clone(),
                        input,
                        &Control::default(),
                    )
                    .unwrap();
                    part.evaluate(Selection::all(320), 320, &control)
                        .map(|_| ())
                };
                assert_eq!(outcome.unwrap_err(), cause);
                assert_eq!(*control.trace.lock().unwrap(), trace[..=at]);
            }
        }
    }
}

#[test]
fn installed_numeric_defaults_keep_safe_nulls_float_bits_and_original_window_latch() {
    use arrow_array::Float32Array;
    let source_i64: ArrayRef = Arc::new(Int64Array::from(vec![None, Some(10), None, Some(30)]));
    let defaults_i64: ArrayRef = Arc::new(Int64Array::from(vec![101_i64, 0, 303, 404]));
    let source_f32: ArrayRef = Arc::new(Float32Array::from(vec![
        Some(-0.0),
        None,
        Some(7.5),
        Some(f32::INFINITY),
    ]));
    let defaults_f32: ArrayRef = Arc::new(Float32Array::from(vec![
        f32::from_bits(0x5a80_0001),
        202.0,
        303.0,
        404.0,
    ]));
    let offset: ArrayRef = Arc::new(Int64Array::from(vec![1]));
    let peers = [WindowRowRange { start: 0, end: 4 }];
    let frames = whole_frames(4);
    let rows = [0, 1, 3];
    let selection = Selection::try_sparse(4, &rows).unwrap();
    for name in NAMES {
        for (source, defaults) in [(&source_i64, &defaults_i64), (&source_f32, &defaults_f32)] {
            for policy in [
                DecimalOverflowPolicy::OutputNull,
                DecimalOverflowPolicy::ReportError,
            ] {
                let fixture = default_fixture(name, ty(source, true), ty(defaults, false), policy);
                let prepared = fixture
                    .prepare(options(false), &CompileControl::default())
                    .unwrap();
                let args = [
                    EvaluatedArgument::Column(source),
                    EvaluatedArgument::Scalar(&offset),
                    EvaluatedArgument::Column(defaults),
                ];
                let input = geometry(&prepared, &args, &peers, &frames);
                let mut partition =
                    WindowEvaluationPartition::begin(prepared.clone(), input, &Control::default())
                        .unwrap();
                let out = partition
                    .evaluate(selection, 3, &Control::default())
                    .inspect(|out| assert_window(prepared.contract(), out))
                    .unwrap();
                if source.data_type() == &DataType::Int64 {
                    let array = out.values().as_any().downcast_ref::<Int64Array>().unwrap();
                    let expected = if name == "lead" {
                        vec![Some(10), None, Some(404)]
                    } else {
                        vec![Some(101), None, None]
                    };
                    assert_eq!(array.iter().collect::<Vec<_>>(), expected);
                } else {
                    let array = out
                        .values()
                        .as_any()
                        .downcast_ref::<Float32Array>()
                        .unwrap();
                    let expected = if name == "lead" {
                        vec![None, Some(7.5_f32.to_bits()), Some(404_f32.to_bits())]
                    } else {
                        vec![
                            Some(0x5a80_0001),
                            Some((-0.0_f32).to_bits()),
                            Some(7.5_f32.to_bits()),
                        ]
                    };
                    assert_eq!(
                        array
                            .iter()
                            .map(|v| v.map(f32::to_bits))
                            .collect::<Vec<_>>(),
                        expected
                    );
                }
                partition.finish(&Control::default()).unwrap();
                // Both actual setup and selected output use the original lifecycle.
                for setup in [true, false] {
                    let baseline = Control::default();
                    if setup {
                        WindowEvaluationPartition::begin(prepared.clone(), input, &baseline)
                            .unwrap();
                    } else {
                        let mut part = WindowEvaluationPartition::begin(
                            prepared.clone(),
                            input,
                            &Control::default(),
                        )
                        .unwrap();
                        part.evaluate(selection, 3, &baseline)
                            .inspect(|out| assert_window(prepared.contract(), out))
                            .unwrap();
                    }
                    let trace = baseline.trace.lock().unwrap().clone();
                    for at in 0..trace.len() {
                        for cause in causes() {
                            let control = Control {
                                trace: Mutex::default(),
                                refusal: Some((at, cause.clone())),
                            };
                            if setup {
                                assert_eq!(
                                    WindowEvaluationPartition::begin(
                                        prepared.clone(),
                                        input,
                                        &control
                                    )
                                    .map(|_| ())
                                    .unwrap_err(),
                                    cause
                                );
                            } else {
                                let mut part = WindowEvaluationPartition::begin(
                                    prepared.clone(),
                                    input,
                                    &Control::default(),
                                )
                                .unwrap();
                                assert_eq!(
                                    part.evaluate(selection, 3, &control).unwrap_err(),
                                    cause
                                );
                                let clean = Control::default();
                                assert_eq!(part.finish(&clean), Err(KernelFailure::InstanceFailed));
                                assert!(clean.trace.lock().unwrap().is_empty());
                            }
                            assert_eq!(*control.trace.lock().unwrap(), trace[..=at]);
                        }
                    }
                }
            }
        }
    }
}

fn admit_offset_profile(
    fixture: &Fixture,
    control: &dyn PureCompileControl,
) -> Result<(), FunctionBindingError> {
    let catalog = novarocks_functions::testkit::installed_bundles(&[&crate::WindowFunctions]);
    let declaration = catalog
        .installed_overload_observed(
            &fixture.function,
            FunctionKind::Window,
            &fixture.selected.overload,
            &CompileControl::default(),
        )
        .unwrap();
    let installed = declaration.checked_installation().unwrap().identity();
    assert_eq!(installed.implementation.abi, PureKernelAbi::WindowV1);
    declaration.admit_selected_lifecycle_observed(
        &fixture.selected,
        fixture.arguments.len(),
        PureCallLifecycle::Window,
        control,
    )
}

#[test]
fn installed_three_argument_lag_lead_copy_array_and_decimal_domains() {
    use arrow_array::{Decimal128Array, ListArray, types::Int64Type};

    let lists = |values| ListArray::from_iter_primitive::<Int64Type, _, _>(values);
    let source: ArrayRef = Arc::new(lists([
        Some(vec![Some(1), None]),
        None,
        Some(vec![Some(3)]),
    ]));
    let defaults: ArrayRef = Arc::new(lists([
        Some(vec![Some(-1)]),
        Some(vec![Some(-2)]),
        Some(vec![Some(-3)]),
    ]));
    let offset: ArrayRef = Arc::new(Int64Array::from(vec![0_i64, 1, 1]));
    let peers = [WindowRowRange { start: 0, end: 3 }];
    let frames = whole_frames(3);
    for name in NAMES {
        let fixture = default_fixture(
            name,
            ty(&source, true),
            ty(&defaults, false),
            DecimalOverflowPolicy::ReportError,
        );
        for ignore in [false, true] {
            let prepared = fixture
                .prepare(options(ignore), &CompileControl::default())
                .unwrap();
            let args = [
                EvaluatedArgument::Column(&source),
                EvaluatedArgument::Column(&offset),
                EvaluatedArgument::Column(&defaults),
            ];
            let mut partition = WindowEvaluationPartition::begin(
                prepared.clone(),
                geometry(&prepared, &args, &peers, &frames),
                &Control::default(),
            )
            .unwrap();
            let expected = match (name, ignore) {
                ("lead", _) => lists([
                    Some(vec![Some(1), None]),
                    Some(vec![Some(3)]),
                    Some(vec![Some(-3)]),
                ]),
                ("lag", false) => {
                    lists([Some(vec![Some(1), None]), Some(vec![Some(1), None]), None])
                }
                ("lag", true) => lists([
                    Some(vec![Some(1), None]),
                    Some(vec![Some(1), None]),
                    Some(vec![Some(1), None]),
                ]),
                _ => unreachable!(),
            };
            let all = partition
                .evaluate(Selection::all(3), 3, &Control::default())
                .inspect(|out| assert_window(prepared.contract(), out))
                .unwrap();
            assert_eq!(
                all.values().as_any().downcast_ref::<ListArray>().unwrap(),
                &expected
            );
            let one = partition
                .evaluate(
                    Selection::try_sparse(3, &[2]).unwrap(),
                    1,
                    &Control::default(),
                )
                .inspect(|out| assert_window(prepared.contract(), out))
                .unwrap();
            assert_eq!(
                one.values().as_any().downcast_ref::<ListArray>().unwrap(),
                &expected.slice(2, 1)
            );
            partition.finish(&Control::default()).unwrap();
        }
    }

    let decimal = |values: Vec<Option<i128>>| {
        Arc::new(
            Decimal128Array::from(values)
                .with_precision_and_scale(38, 2)
                .unwrap(),
        ) as ArrayRef
    };
    let wide = 10_i128.pow(32);
    let source = decimal(vec![Some(wide), None, Some(-wide)]);
    let defaults = decimal(vec![Some(101), Some(202), Some(303)]);
    let offset: ArrayRef = Arc::new(Int64Array::from(vec![0_i64, i64::MAX, 1]));
    let fixture = default_fixture(
        "lag",
        ty(&source, true),
        ty(&defaults, false),
        DecimalOverflowPolicy::ReportError,
    );
    let prepared = fixture
        .prepare(options(false), &CompileControl::default())
        .unwrap();
    let arguments = [
        EvaluatedArgument::Column(&source),
        EvaluatedArgument::Column(&offset),
        EvaluatedArgument::Column(&defaults),
    ];
    let mut partition = WindowEvaluationPartition::begin(
        prepared.clone(),
        geometry(&prepared, &arguments, &peers, &frames),
        &Control::default(),
    )
    .unwrap();
    let output = partition
        .evaluate(Selection::all(3), 3, &Control::default())
        .inspect(|out| assert_window(prepared.contract(), out))
        .unwrap();
    let selected = output
        .values()
        .as_any()
        .downcast_ref::<Decimal128Array>()
        .unwrap();
    assert_eq!(selected.data_type(), &DataType::Decimal128(38, 2));
    assert_eq!(
        selected.iter().collect::<Vec<_>>(),
        [Some(wide), Some(202), None]
    );
}

#[test]
fn lead_lag_static_default_admission_requires_common_supported_type() {
    for name in NAMES {
        for (value, default, supported) in [
            (DataType::Int64, DataType::Utf8View, false),
            (DataType::Utf8View, DataType::Int64, false),
            (DataType::Utf8View, DataType::Int32, false),
            (DataType::Int32, DataType::Float64, false),
            (DataType::Int64, DataType::Null, false),
            (DataType::Boolean, DataType::Boolean, true),
            (DataType::Int8, DataType::Int8, true),
            (
                DataType::Decimal128(38, 7),
                DataType::Decimal128(38, 7),
                true,
            ),
            (
                DataType::Decimal128(38, 7),
                DataType::Decimal128(38, 6),
                false,
            ),
        ] {
            let fixture = default_fixture(
                name,
                FunctionValueType::new(value, false),
                FunctionValueType::new(default, true),
                DecimalOverflowPolicy::ReportError,
            );
            let admission = admit_offset_profile(&fixture, &CompileControl::default());
            if supported {
                admission.unwrap();
                fixture
                    .prepare(options(false), &CompileControl::default())
                    .unwrap();
            } else {
                assert!(matches!(admission,
                    Err(FunctionBindingError::UnavailableImplementation(overload))
                        if overload == fixture.selected.overload));
                assert!(matches!(
                    fixture.prepare(options(false), &CompileControl::default()),
                    Err(FunctionSpecializationFailure::Kernel(
                        KernelFailure::InvalidProgram(_)
                    ))
                ));
            }
        }
    }
}

#[test]
fn lead_lag_partial_profile_checks_the_known_default_independently_of_the_offset() {
    let value = FunctionValueType::new(DataType::Int64, false);
    let fixture = default_fixture(
        "lag",
        value.clone(),
        FunctionValueType::new(DataType::Utf8View, true),
        DecimalOverflowPolicy::ReportError,
    );
    let control = CompileControl::default();
    let catalog = novarocks_functions::testkit::installed_bundles(&[&crate::WindowFunctions]);
    let entry = catalog
        .installed_overload_observed(
            &fixture.function,
            FunctionKind::Window,
            &fixture.selected.overload,
            &control,
        )
        .unwrap();
    let admit = |selected: &FunctionBindingSelection, unresolved| {
        entry.admit_selected_partial_lifecycle_observed(
            selected,
            3,
            PureCallLifecycle::Window,
            &|ordinal| ordinal == unresolved,
            &control,
        )
    };
    assert!(matches!(
        admit(&fixture.selected, 1),
        Err(FunctionBindingError::UnavailableImplementation(overload))
            if overload == fixture.selected.overload
    ));
    admit(&fixture.selected, 0).unwrap();
    admit(&fixture.selected, 2).unwrap();

    let compatible = default_fixture(
        "lag",
        value.clone(),
        value,
        DecimalOverflowPolicy::ReportError,
    );
    admit(&compatible.selected, 1).unwrap();
}

#[test]
fn installed_lead_lag_select_json_defaults_and_preserve_sql_null() {
    use arrow_array::LargeBinaryArray;
    use novarocks_functions::testkit::json_array as test_array;
    use novarocks_scalar_types::ValueLogicalType;

    let json = FunctionValueType::try_with_logical_type(
        DataType::LargeBinary,
        true,
        ValueLogicalType::Json,
    )
    .unwrap();
    let values: ArrayRef = Arc::new(test_array(&[Some("1"), None, Some("3"), Some("4")]));
    let defaults: ArrayRef = Arc::new(test_array(&[
        Some("null"),
        Some(r#"{"unused":2}"#),
        Some(r#"{"unused":3}"#),
        Some(r#"{"default":4}"#),
    ]));
    let scalar: ArrayRef = Arc::new(test_array(&[Some("null")]));
    let sql_null: ArrayRef = Arc::new(test_array(&[None]));
    let offset = cv(Some(1), false);
    let peers = [WindowRowRange { start: 0, end: 4 }];
    let frames = whole_frames(4);

    for name in NAMES {
        let forged = default_fixture(
            name,
            json.clone(),
            FunctionValueType::new(DataType::LargeBinary, true),
            DecimalOverflowPolicy::ReportError,
        );
        assert!(matches!(
            admit_offset_profile(&forged, &CompileControl::default()),
            Err(FunctionBindingError::UnavailableImplementation(overload))
                if overload == forged.selected.overload
        ));
        for (default, default_type, first, last) in [
            (
                EvaluatedArgument::Column(&defaults),
                json.clone(),
                Some("null"),
                Some(r#"{"default":4}"#),
            ),
            (
                EvaluatedArgument::Scalar(&scalar),
                json.clone(),
                Some("null"),
                Some("null"),
            ),
            (
                EvaluatedArgument::Scalar(&sql_null),
                json.clone(),
                None,
                None,
            ),
        ] {
            let fixture = default_fixture(
                name,
                json.clone(),
                default_type,
                DecimalOverflowPolicy::ReportError,
            );
            admit_offset_profile(&fixture, &CompileControl::default()).unwrap();
            let prepared = fixture
                .prepare(options(false), &CompileControl::default())
                .unwrap();
            assert_eq!(prepared.contract().result_type(), &json);
            let arguments = [
                EvaluatedArgument::Column(&values),
                EvaluatedArgument::Constant(&offset),
                default,
            ];
            let mut partition = WindowEvaluationPartition::begin(
                prepared.clone(),
                geometry(&prepared, &arguments, &peers, &frames),
                &Control::default(),
            )
            .unwrap();
            assert_eq!(
                partition.retained_bytes().unwrap(),
                partition.retained_upper_bound()
            );
            let expected = if name == "lead" {
                [None, Some("3"), Some("4"), last]
            } else {
                [first, Some("1"), None, Some("3")]
            };
            let all = partition
                .evaluate(Selection::all(4), 4, &Control::default())
                .inspect(|out| assert_window(prepared.contract(), out))
                .unwrap();
            assert!(all.errors().is_empty());
            assert_eq!(
                all.values()
                    .as_any()
                    .downcast_ref::<LargeBinaryArray>()
                    .unwrap(),
                &test_array(&expected),
            );
            let selected = partition
                .evaluate(
                    Selection::try_sparse(4, &[0, 3]).unwrap(),
                    2,
                    &Control::default(),
                )
                .inspect(|out| assert_window(prepared.contract(), out))
                .unwrap();
            assert_eq!(
                selected
                    .values()
                    .as_any()
                    .downcast_ref::<LargeBinaryArray>()
                    .unwrap(),
                &test_array(&[expected[0], expected[3]]),
            );
        }
    }
}

#[test]
fn lead_lag_without_default_keep_nested_source_admission() {
    let nested = FunctionValueType::new(
        DataType::Struct(vec![Arc::new(Field::new("original", DataType::Int32, false))].into()),
        true,
    );
    for name in NAMES {
        for fixture in [
            Fixture::new(name, nested.clone(), DecimalOverflowPolicy::ReportError),
            Fixture::offset(
                name,
                nested.clone(),
                cv(Some(1), false),
                DecimalOverflowPolicy::ReportError,
            ),
        ] {
            admit_offset_profile(&fixture, &CompileControl::default()).unwrap();
            fixture
                .prepare(options(false), &CompileControl::default())
                .unwrap();
        }
    }
}

#[test]
fn lead_lag_static_admission_keeps_every_original_control_refusal() {
    let fixture = default_fixture(
        "lead",
        FunctionValueType::new(DataType::Boolean, false),
        FunctionValueType::new(DataType::Int64, false),
        DecimalOverflowPolicy::ReportError,
    );
    let baseline = CompileControl::default();
    assert!(matches!(
        admit_offset_profile(&fixture, &baseline),
        Err(FunctionBindingError::UnavailableImplementation(_))
    ));
    let trace = baseline.trace.lock().unwrap().clone();
    for stop in 0..trace.len() {
        for cause in [
            CompileControlError::Cancelled,
            CompileControlError::DeadlineExceeded,
            CompileControlError::ResourceExhausted,
        ] {
            let control = CompileControl {
                trace: Mutex::default(),
                refusal: Some((stop, cause.clone())),
            };
            assert!(matches!(admit_offset_profile(&fixture,&control),
                Err(FunctionBindingError::Control(actual)) if actual == cause));
            assert_eq!(*control.trace.lock().unwrap(), trace[..=stop]);
        }
    }
    let declaration = fixture
        .catalog
        .pure_overload_declaration_observed(
            &fixture.function,
            FunctionKind::Window,
            &fixture.selected.overload,
            &CompileControl::default(),
        )
        .unwrap();
    let mut foreign = fixture.selected.as_ref().clone();
    foreign.overload = FunctionOverloadId::try_new("fixture/foreign-window-overload").unwrap();
    assert!(matches!(
        declaration.admit_selected_lifecycle_observed(
            &foreign,
            3,
            PureCallLifecycle::Window,
            &CompileControl::default()
        ),
        Err(FunctionBindingError::InvalidBinding(_))
    ));
}

#[test]
fn three_argument_offset_error_precedes_optional_completion_callback() {
    let values: ArrayRef = Arc::new(Int64Array::from(vec![10, 20]));
    let defaults: ArrayRef = Arc::new(Int64Array::from(vec![-1, -2]));
    let fixture = Fixture::with_arguments(
        "lag",
        vec![
            FunctionArgument::Value {
                value_type: ty(&values, false),
                constant: None,
            },
            FunctionArgument::Value {
                value_type: FunctionValueType::new(DataType::Int64, true),
                constant: None,
            },
            FunctionArgument::Value {
                value_type: ty(&defaults, false),
                constant: None,
            },
        ],
        DecimalOverflowPolicy::ReportError,
    );
    let kernel = fixture
        .prepare(options(false), &CompileControl::default())
        .unwrap();
    let peers = [WindowRowRange { start: 0, end: 2 }];
    let frames = whole_frames(2);
    let fail = |values_for_offset: [Option<i64>; 2], control: &Control| {
        let offset: ArrayRef = Arc::new(Int64Array::from(values_for_offset.to_vec()));
        let arguments = [
            EvaluatedArgument::Column(&values),
            EvaluatedArgument::Column(&offset),
            EvaluatedArgument::Column(&defaults),
        ];
        let input = geometry(&kernel, &arguments, &peers, &frames);
        Arc::clone(&kernel)
            .begin_partition(input, control)
            .err()
            .expect("the original offset must fail during setup")
    };
    for invalid in [None, Some(-1)] {
        let first = Control::default();
        let expected = fail([invalid, Some(0)], &first);
        assert_eq!(expected.failure_fact().reason(), INVALID_FUNCTION_ARGUMENT);
        let trace = first.trace.lock().unwrap().clone();
        let assert_same_data_error = |actual: KernelFailure| {
            assert_eq!(actual.failure_fact(), expected.failure_fact());
            assert_eq!(actual.to_string(), expected.to_string());
        };
        let late = Control::default();
        assert_same_data_error(fail([Some(0), invalid], &late));
        // The first valid offset accrues one work unit without crossing a
        // checkpoint. The later Data error preempts optional completion.
        assert_eq!(*late.trace.lock().unwrap(), trace);
        let later_refusal = Control {
            trace: Mutex::default(),
            refusal: Some((trace.len(), KernelFailure::Cancelled)),
        };
        assert_same_data_error(fail([Some(0), invalid], &later_refusal));
        assert_eq!(*later_refusal.trace.lock().unwrap(), trace);
    }
}
