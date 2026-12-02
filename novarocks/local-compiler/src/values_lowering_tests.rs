// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

use novarocks_expression_contract::ExprKind;

use super::*;
use crate::values::lower_values;
use crate::{
    FragmentCompileError, LocalCompileOptions, compile_fragment, validate_fragment_providers,
};
use arrow_array::{Float32Array, LargeBinaryArray, StringArray};
use novarocks_connector_contract::PureProviderProgramCatalog;
use novarocks_local_program::{
    KernelAbiVersion, LocalProgram, ProgramChannelLayoutRole, ProgramChannelSite, ProgramNodeId,
    ProgramNodeKind,
};
use novarocks_physical_plan::FragmentPackage;
use novarocks_type_contract::{FunctionArgumentType, ValueLogicalType};
use novarocks_types::SlotId;
use std::num::NonZeroUsize;

pub(crate) fn checked_pool(
    array: ArrayRef,
    nullable: bool,
    logical: ValueLogicalType,
) -> ConstantPool {
    let ty = FunctionValueType::try_with_logical_type(array.data_type().clone(), nullable, logical)
        .unwrap();
    ConstantPool::try_new(
        Arc::new(Field::new(
            "source-original",
            array.data_type().clone(),
            nullable,
        )),
        ty,
        array.to_data(),
        policy(),
        CompilePhase::Validate,
        &Control::good(),
    )
    .unwrap()
}
pub(crate) fn compile_options() -> LocalCompileOptions {
    LocalCompileOptions {
        pipeline_dop: NonZeroUsize::new(1).unwrap(),
        root_sink_dop: Some(NonZeroUsize::new(1).unwrap()),
        kernel_abi: KernelAbiVersion::CURRENT,
        constants: policy(),
    }
}
pub(crate) fn providers(package: Arc<FragmentPackage>) -> crate::ProviderValidatedFragment {
    let catalog =
        PureProviderProgramCatalog::<std::io::Error>::try_new(&[], vec![], &Control::good())
            .unwrap();
    validate_fragment_providers(package, &catalog, &Control::good()).unwrap()
}
pub(crate) fn build(
    pools: &[ConstantPool],
    rows: &[Vec<(usize, u32)>],
    column_pools: &[usize],
    chain: bool,
) -> Arc<FragmentPackage> {
    let types: Vec<_> = column_pools
        .iter()
        .map(|&index| pools[index].value_type().clone())
        .collect();
    build_typed(pools, rows, &types, chain)
}
pub(super) fn build_typed(
    pools: &[ConstantPool],
    rows: &[Vec<(usize, u32)>],
    column_types: &[FunctionValueType],
    chain: bool,
) -> Arc<FragmentPackage> {
    let tail = if chain {
        FixtureTail::FilterProject
    } else {
        FixtureTail::Values
    };
    build_with_tail(pools, rows, column_types, tail)
}

enum FixtureTail<'a> {
    Values,
    FilterProject,
    PersistentGroupingHash(&'a [usize]),
}

fn build_with_tail(
    pools: &[ConstantPool],
    rows: &[Vec<(usize, u32)>],
    column_types: &[FunctionValueType],
    tail: FixtureTail<'_>,
) -> Arc<FragmentPackage> {
    let mut constants = ConstantPools::empty();
    for (index, pool) in pools.iter().enumerate() {
        // The real package namespace is closed: empty Values has output types
        // but no selected constants, so do not publish an unused pool.
        if !rows
            .iter()
            .any(|row| row.iter().any(|(source, _)| *source == index))
        {
            continue;
        }
        let id = if index == 0 {
            0
        } else if index == 1 {
            u32::MAX
        } else {
            index as u32
        };
        constants
            .insert(ConstantPoolId::new(id), pool.clone())
            .unwrap();
    }
    let values_node = NodeId::new(u32::MAX);
    let mut builder = FragmentBuilder::new(FragmentId::new(171));
    let mut outputs = Vec::new();
    for (ordinal, ty) in column_types.iter().enumerate() {
        outputs.push(
            builder
                .add_value(
                    ty.clone(),
                    ValueOrigin::NodeOutput {
                        node: values_node,
                        output_ordinal: ordinal as u32,
                    },
                )
                .unwrap(),
        );
    }
    let mut actual_rows = Vec::new();
    for row in rows {
        let mut cells = Vec::new();
        for &(index, ordinal) in row {
            let pool_id = if index == 0 {
                0
            } else if index == 1 {
                u32::MAX
            } else {
                index as u32
            };
            cells.push(
                builder
                    .add_root(
                        values_node,
                        pools[index].value_type().clone(),
                        ExprKind::Constant(ConstantReference {
                            pool: ConstantPoolId::new(pool_id),
                            ordinal,
                        }),
                        RootScope::AllPorts,
                        EvaluationDemand::Value,
                    )
                    .unwrap(),
            );
        }
        actual_rows.push(cells.into_boxed_slice());
    }
    builder
        .add_values(
            values_node,
            actual_rows.into_boxed_slice(),
            outputs.clone().into_boxed_slice(),
        )
        .unwrap();
    let root = if matches!(tail, FixtureTail::FilterProject) {
        let filter = NodeId::new(0);
        let predicate = builder
            .add_root(
                filter,
                FunctionValueType::new(DataType::Boolean, false),
                crate::test_constants::boolean(
                    &mut constants,
                    &FunctionValueType::new(DataType::Boolean, false),
                    true,
                    policy(),
                ),
                RootScope::Port(0),
                EvaluationDemand::TruthOnly,
            )
            .unwrap();
        builder
            .add_filter(filter, values_node, Box::from([predicate]))
            .unwrap();
        let project = NodeId::new(7);
        let mut assignments = Vec::new();
        let mut projected = Vec::new();
        for &input in &outputs {
            let ty = builder.value(input).unwrap().ty.clone();
            let expr = builder
                .add_root(
                    project,
                    ty.clone(),
                    ExprKind::input(input),
                    RootScope::Port(0),
                    EvaluationDemand::Value,
                )
                .unwrap();
            let output = builder
                .add_value(
                    ty,
                    ValueOrigin::Expr {
                        node: project,
                        root: expr,
                    },
                )
                .unwrap();
            assignments.push((expr, output));
            projected.push(output);
        }
        builder
            .add_project(
                project,
                filter,
                assignments.into_boxed_slice(),
                projected.into_boxed_slice(),
            )
            .unwrap();
        project
    } else if let FixtureTail::PersistentGroupingHash(keys) = tail {
        use novarocks_physical_plan::NodeKind;
        use novarocks_type_contract::PartitionHashAlgorithm;
        let root = NodeId::new(7);
        let output_key = builder
            .add_value(
                FunctionValueType::new(DataType::Int64, false),
                ValueOrigin::NodeOutput {
                    node: root,
                    output_ordinal: u32::try_from(outputs.len()).unwrap(),
                },
            )
            .unwrap();
        let key_inputs = keys.iter().map(|&index| outputs[index]).collect();
        let algorithm = PartitionHashAlgorithm::for_grouping_keys(
            keys.iter().map(|&index| column_types[index].data_type()),
        );
        outputs.push(output_key);
        builder
            .add_row_widening(
                root,
                values_node,
                outputs.into_boxed_slice(),
                NodeKind::PersistentGroupingHash {
                    key_inputs,
                    output_key,
                    algorithm,
                },
            )
            .unwrap();
        root
    } else {
        values_node
    };
    let fragment = builder
        .finish_fixture(
            root,
            FragmentSink::Result,
            PipelineDopDomain {
                min: 1,
                max: 1,
                requires_power_of_two: false,
            },
            novarocks_physical_plan::StagePlacementPolicy::Singleton,
        )
        .unwrap();
    let pruning = FrozenFragmentPruning::try_new(fragment.id(), vec![], &Control::good()).unwrap();
    let output = fragment.nodes()[&root].output.clone();
    let persistent_hash = matches!(tail, FixtureTail::PersistentGroupingHash(_));
    // The hash root preserves its child's Values labels and appends the hash label.
    let fields = output
        .columns
        .iter()
        .enumerate()
        .map(|(index, &value)| {
            let (name, alias) = if persistent_hash {
                let name = if index < column_types.len() {
                    format!("local_values_{}_{index}", values_node.get())
                } else {
                    "persistent_group_hash".to_owned()
                };
                (name, None)
            } else {
                (
                    format!("result-{index}"),
                    Some(format!("alias-{index}").into()),
                )
            };
            ResultField {
                domain: novarocks_physical_plan::ResultValueDomain::Plain,
                name: name.into(),
                alias,
                value,
                ty: fragment.values()[&value].ty.clone(),
            }
        })
        .collect();
    let result = ResultPort {
        scalar_schema: None,
        fragment: fragment.id(),
        output,
        fields,
    };
    Arc::new(
        FragmentPackage::try_new(
            FragmentPackageInput {
                version: PlanVersionId::try_new([171; 16]).unwrap(),
                required: RequiredContracts::default(),
                fragment,
                constants,

                cuts: FragmentCuts::default(),
                result: Some(result),
                parameters: SemanticParameters::try_new([]).unwrap(),
                scans: BTreeMap::new(),
                writes: BTreeMap::new(),
                annotations: Box::default(),
                pruning,
                layouts: Default::default(),
            },
            package_admission(),
            &Control::good(),
        )
        .unwrap(),
    )
}
#[test]
fn persistent_grouping_hash_binds_ordered_child_channels_without_a_summary() {
    use novarocks_type_contract::PartitionHashAlgorithm;

    let column_types = [
        FunctionValueType::new(DataType::Int64, false),
        FunctionValueType::new(DataType::Int32, true),
    ];
    for key_indexes in [&[1, 0][..], &[]] {
        // A typed empty Values also verifies the empty grouping-vector case
        // without a declaration or an input row to borrow a key slot from.
        let package = build_with_tail(
            &[],
            &[],
            &column_types,
            FixtureTail::PersistentGroupingHash(key_indexes),
        );
        assert!(package.fragment().summaries().is_empty());
        let program = compile(package, &Control::good()).unwrap();
        let [input, hash] = program.graph().nodes() else {
            panic!("expected a regular Values -> PersistentGroupingHash tree");
        };
        let ProgramNodeKind::PersistentGroupingHash {
            input: child,
            keys,
            algorithm,
        } = hash.kind()
        else {
            panic!("persistent grouping hash must remain a native unary operator");
        };
        let input_slots = input.output_layout().slots();
        assert_eq!(*child, ProgramNodeId::new(0));
        let expected_keys = key_indexes
            .iter()
            .map(|&index| input_slots[index])
            .collect::<Vec<_>>();
        assert_eq!(keys.as_ref(), expected_keys.as_slice());
        assert_eq!(
            *algorithm,
            PartitionHashAlgorithm::for_grouping_keys(
                key_indexes
                    .iter()
                    .map(|&index| column_types[index].data_type()),
            )
        );
        let hash_slots = hash.output_layout().slots();
        assert_eq!(&hash_slots[..input_slots.len()], input_slots);
        assert!(!input_slots.contains(&hash_slots[input_slots.len()]));
    }
}

fn compile(
    package: Arc<FragmentPackage>,
    control: &dyn PureCompileControl,
) -> Result<LocalProgram, FragmentCompileError> {
    compile_fragment(providers(package), &functions(), compile_options(), control)
}
fn values_node_dynamic_refs(
    program: &LocalProgram,
) -> &[novarocks_local_program::StaticValuesCell] {
    let ProgramNodeKind::Values { values } = program.graph().nodes()[0].kind() else {
        panic!("Values")
    };
    values.dynamic_cells()
}
fn batch(program: &LocalProgram) -> &arrow_array::RecordBatch {
    let ProgramNodeKind::Values { values } = program.graph().nodes()[0].kind() else {
        panic!("Values")
    };
    values.batch().unwrap()
}
fn direct(
    package: &FragmentPackage,
    lowered: &LoweredExpressions,
    control: &dyn PureCompileControl,
) -> Result<(ProgramNodeKind, novarocks_local_program::StaticLayout), FragmentCompileError> {
    let node = &package.fragment().nodes()[&NodeId::new(u32::MAX)];
    let slots: Vec<_> = (0..node.output.columns.len())
        .map(|index| SlotId::new(index as u32))
        .collect();
    lower_values(package, node, lowered, &slots, control)
}
fn is_control(error: FragmentCompileError, cause: CompileControlError) {
    assert!(matches!(error, FragmentCompileError::Control(actual) if actual == cause));
}

#[test]
fn repeated_values_cells_keep_flat_source_custody_until_the_last_copy() {
    use novarocks_type_contract::{ValueTypeStorageHold, ValueTypeStorageLifetime};
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct Source(Arc<AtomicUsize>);
    impl ValueTypeStorageHold for Source {}
    impl Drop for Source {
        fn drop(&mut self) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }

    let released = Arc::new(AtomicUsize::new(0));
    let control = Control::good();
    let mut work = CompileCheckpoints::try_new(&control, CompilePhase::Validate).unwrap();
    let ty = FunctionValueType::try_with_logical_type(
        DataType::Int64,
        false,
        ValueLogicalType::Physical,
    )
    .unwrap();
    let pools = [11, 29].map(|value| {
        ConstantPool::try_new_owned_observed_in(
            Arc::new(Field::new("original", DataType::Int64, false)),
            ty.clone(),
            Int64Array::from(vec![value]).to_data(),
            policy(),
            ValueTypeStorageLifetime::held(Arc::new(Source(Arc::clone(&released)))),
            &mut |_| Ok::<(), std::convert::Infallible>(()),
            &mut work,
        )
        .unwrap()
    });
    work.finish().unwrap();
    let rows: Vec<_> = (0..31_100).map(|row| vec![(row % 2, 0)]).collect();
    let program = compile(build(&pools, &rows, &[0], false), &control).unwrap();
    let ProgramNodeKind::Values { values } = program.graph().nodes()[0].kind() else {
        panic!("Values");
    };
    let values = values.clone();
    drop(pools);
    drop(program);
    assert_eq!(released.load(Ordering::SeqCst), 0);
    let column = values.batch().unwrap().column(0);
    let column = column.as_any().downcast_ref::<Int64Array>().unwrap();
    assert_eq!(column.len(), rows.len());
    let (pairs, tail) = column.values().as_chunks::<2>();
    assert!(tail.is_empty());
    assert!(pairs.iter().all(|pair| *pair == [11, 29]));
    drop(values);
    assert_eq!(released.load(Ordering::SeqCst), 2);
}

#[test]
fn values_materialize_real_rows_columns_selected_ordinals_float_bits_and_json() {
    let integers = checked_pool(
        Arc::new(Int64Array::from(vec![Some(900), None, Some(-7), Some(42)])),
        true,
        ValueLogicalType::Physical,
    );
    let bits = [0x7f80_4321, 0x8000_0000, 0x0000_0000, 0x3f80_0000];
    let floats = checked_pool(
        Arc::new(Float32Array::from(bits.map(f32::from_bits).to_vec())),
        false,
        ValueLogicalType::Physical,
    );
    let documents = [
        b"\x02\x80\x01\x00".as_slice(),
        b"\x02\x80\x08\x01\x01x\x4a\x01\x00\x00\x00".as_slice(),
        b"\x02\x20".as_slice(),
        b"\x02\x60\x06\x01\x4a\x02\x00\x00\x00".as_slice(),
    ];
    let json = checked_pool(
        Arc::new(LargeBinaryArray::from(documents.to_vec())),
        false,
        ValueLogicalType::Json,
    );
    let package = build(
        &[integers.clone(), floats.clone(), json.clone()],
        &[
            vec![(0, 3), (1, 0), (2, 1)],
            vec![(0, 1), (1, 1), (2, 2)],
            vec![(0, 2), (1, 2), (2, 3)],
        ],
        &[0, 1, 2],
        false,
    );
    let program = compile(package.clone(), &Control::good()).unwrap();
    let batch = batch(&program);
    assert_eq!((batch.num_rows(), batch.num_columns()), (3, 3));
    let column = batch
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    assert_eq!(
        column.iter().collect::<Vec<_>>(),
        vec![Some(42), None, Some(-7)]
    );
    let column = batch
        .column(1)
        .as_any()
        .downcast_ref::<Float32Array>()
        .unwrap();
    assert_eq!(
        column
            .values()
            .iter()
            .map(|value| value.to_bits())
            .collect::<Vec<_>>(),
        vec![bits[0], bits[1], bits[2]]
    );
    let column = batch
        .column(2)
        .as_any()
        .downcast_ref::<LargeBinaryArray>()
        .unwrap();
    assert_eq!(
        column.iter().collect::<Vec<_>>(),
        vec![Some(documents[1]), Some(documents[2]), Some(documents[3])]
    );
    assert_eq!(batch.schema().field(0).name(), "alias-0");
    assert_eq!(
        match program.graph().nodes()[0]
            .output_layout()
            .value_binding_at(2)
            .unwrap()
            .value_type()
            .kind()
        {
            novarocks_type_contract::ValueKind::Nominal(logical) => *logical,
            _ => panic!("JSON binding is explicit"),
        },
        ValueLogicalType::Json
    );
    assert!(values_node_dynamic_refs(&program).is_empty());
    // Original CV sources remain in the expression owner; output copying never
    // reauthors a pool or changes the selected row/source-field identity.
    for source in program
        .units()
        .iter()
        .flat_map(|unit| unit.definitions().nodes())
    {
        if let StaticExprKind::Constant(value) = source.kind() {
            assert!(
                [
                    integers.backing_identity(),
                    floats.backing_identity(),
                    json.backing_identity()
                ]
                .contains(&value.pool().backing_identity())
            );
            assert_ne!(value.ordinal(), u32::MAX);
        }
    }
}

#[test]
fn values_multiple_backings_use_actual_interleave_choices_and_nulls() {
    let first = checked_pool(
        Arc::new(Int64Array::from(vec![Some(91), Some(12), None])),
        true,
        ValueLogicalType::Physical,
    );
    let second = checked_pool(
        Arc::new(Int64Array::from(vec![Some(81), Some(-4), None])),
        true,
        ValueLogicalType::Physical,
    );
    let package = build(
        &[first, second],
        &[vec![(1, 1)], vec![(0, 1)], vec![(1, 2)], vec![(0, 2)]],
        &[0],
        false,
    );
    let program = compile(package, &Control::good()).unwrap();
    assert_eq!(
        batch(&program)
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .iter()
            .collect::<Vec<_>>(),
        vec![Some(-4), Some(12), None, None]
    );
    let first: ArrayRef = Arc::new(StringArray::from(vec![
        Some("skip"),
        Some("雪"),
        None,
        Some("é"),
    ]));
    let second: ArrayRef = Arc::new(StringArray::from(vec![Some("skip"), Some("λ"), None]));
    let first = checked_pool(first.slice(1, 3), true, ValueLogicalType::Physical);
    let second = checked_pool(second.slice(1, 2), true, ValueLogicalType::Physical);
    let program = compile(
        build(
            &[first, second],
            &[vec![(0, 2)], vec![(1, 0)], vec![(0, 1)]],
            &[0],
            false,
        ),
        &Control::good(),
    )
    .unwrap();
    assert_eq!(
        batch(&program)
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap()
            .iter()
            .collect::<Vec<_>>(),
        vec![Some("é"), Some("λ"), None]
    );
}

#[test]
fn values_nested_fields_nulls_and_empty_rows_preserve_exact_admitted_types() {
    let child = Arc::new(
        Field::new("child-original", DataType::Int64, true)
            .with_metadata(HashMap::from([("nested.unknown".into(), "keep".into())])),
    );
    let nested: ArrayRef = Arc::new(StructArray::new(
        vec![child.clone()].into(),
        vec![Arc::new(Int64Array::from(vec![Some(90), None, Some(7)]))],
        None,
    ));
    let original = checked_pool(nested, false, ValueLogicalType::Physical);
    let package = build(
        std::slice::from_ref(&original),
        &[vec![(0, 2)], vec![(0, 1)]],
        &[0],
        false,
    );
    let program = compile(package, &Control::good()).unwrap();
    let array = batch(&program)
        .column(0)
        .as_any()
        .downcast_ref::<StructArray>()
        .unwrap();
    assert_eq!(
        array
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .iter()
            .collect::<Vec<_>>(),
        vec![Some(7), None]
    );
    let DataType::Struct(fields) = batch(&program).schema().field(0).data_type().clone() else {
        panic!("struct")
    };
    assert_eq!(fields[0].name(), child.name());
    assert_eq!(fields[0].is_nullable(), child.is_nullable());
    assert!(fields[0].metadata().is_empty());
    let DataType::Struct(source_fields) = original.field_ref().data_type() else {
        panic!("source Struct");
    };
    assert_eq!(
        source_fields[0]
            .metadata()
            .get("nested.unknown")
            .map(String::as_str),
        Some("keep")
    );
    let empty = compile(
        build(std::slice::from_ref(&original), &[], &[0], false),
        &Control::good(),
    )
    .unwrap();
    assert_eq!(
        (batch(&empty).num_rows(), batch(&empty).num_columns()),
        (0, 1)
    );
    assert_eq!(
        batch(&empty).column(0).data_type(),
        original.value_type().data_type()
    );
    for rows in [0, 1, 3] {
        let program = compile(
            build(&[], &vec![vec![]; rows], &[], false),
            &Control::good(),
        )
        .unwrap();
        assert_eq!(
            (batch(&program).num_rows(), batch(&program).num_columns()),
            (rows, 0)
        );
    }
}

#[test]
fn values_project_filter_keep_sparse_source_channels_and_remaining_runtime_roots() {
    let source = integer_pool();
    let package = build(
        std::slice::from_ref(&source),
        &[vec![(0, 1)], vec![(0, 2)]],
        &[0],
        true,
    );
    let program = compile(package, &Control::good()).unwrap();
    assert_eq!(
        program
            .graph()
            .nodes()
            .iter()
            .map(|node| node.physical_sources()[0].get())
            .collect::<Vec<_>>(),
        vec![u32::MAX, 0, 7]
    );
    assert!(matches!(
        program.graph().nodes()[1].kind(),
        ProgramNodeKind::Filter { .. }
    ));
    assert!(matches!(
        program.graph().nodes()[2].kind(),
        ProgramNodeKind::Project { .. }
    ));
    let runtime_refs = program
        .graph()
        .nodes()
        .iter()
        .map(|node| match node.kind() {
            ProgramNodeKind::Filter { predicates, .. } => predicates.len(),
            ProgramNodeKind::Project { exprs, .. } => exprs.len(),
            _ => 0,
        })
        .sum::<usize>();
    assert_eq!(runtime_refs, 2);
    let channels = program.channels();
    assert_eq!(
        channels.channel_type(ProgramChannelSite::Layout {
            node: ProgramNodeId::new(0),
            role: ProgramChannelLayoutRole::NodeOutput,
            ordinal: 0
        }),
        Some(source.value_type())
    );
    assert!(
        program
            .units()
            .iter()
            .flat_map(|unit| unit.types().iter())
            .all(|ty| matches!(ty, FunctionArgumentType::Value(_)))
    );
}

#[test]
fn values_original_control_every_materialization_callback_success_and_ordinary_tail() {
    let source = integer_pool();
    let package = build(
        std::slice::from_ref(&source),
        &[vec![(0, 1)], vec![(0, 2)]],
        &[0],
        false,
    );
    let lowered = lower(&package, &Control::good()).unwrap();
    let mut wrong = lower(&package, &Control::good()).unwrap();
    let first = *wrong
        .roots(NodeId::new(u32::MAX))
        .unwrap()
        .values()
        .next()
        .unwrap();
    let ty = FunctionValueType::new(DataType::Int64, true);
    replace_constant(
        &mut wrong,
        first,
        ConstantValue::from_i64(
            Arc::new(ty.try_to_field("wrong").unwrap()),
            ty,
            42,
            policy(),
            CompilePhase::Validate,
            &Control::good(),
        )
        .unwrap(),
    );
    for (lowered, ordinary) in [(&lowered, false), (&wrong, true)] {
        let baseline = Control::good();
        let result = direct(&package, lowered, &baseline);
        if ordinary {
            assert!(matches!(
                result,
                Err(FragmentCompileError::Invalid(
                    "Values cell full type differs from output"
                ))
            ));
        } else {
            assert!(result.is_ok());
        }
        let trace = baseline.trace();
        assert!(trace.last().unwrap().1 > 0 || !ordinary);
        for position in 1..=trace.len() {
            for cause in [
                CompileControlError::Cancelled,
                CompileControlError::DeadlineExceeded,
                CompileControlError::ResourceExhausted,
            ] {
                let refused = Control::refusing(position, cause.clone());
                is_control(direct(&package, lowered, &refused).unwrap_err(), cause);
                assert_eq!(refused.trace(), trace[..position]);
            }
        }
    }
}

#[test]
fn values_wide_real_rows_observe_quantum_and_preserve_all_rows() {
    let source = integer_pool();
    let rows = vec![vec![(0, 1)]; 320];
    let package = build(std::slice::from_ref(&source), &rows, &[0], false);
    let lowered = lower(&package, &Control::good()).unwrap();
    let baseline = Control::good();
    let (kind, _) = direct(&package, &lowered, &baseline).unwrap();
    let ProgramNodeKind::Values { values } = kind else {
        panic!("values")
    };
    assert_eq!(values.batch().unwrap().num_rows(), 320);
    assert!(
        values
            .batch()
            .unwrap()
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .values()
            .iter()
            .all(|value| *value == 42)
    );
    let trace = baseline.trace();
    let positions: Vec<_> = trace
        .iter()
        .enumerate()
        .filter_map(|(index, (_, units))| (*units == 256).then_some(index + 1))
        .collect();
    assert!(!positions.is_empty());
    for position in positions.into_iter().chain([1, trace.len()]) {
        for cause in [
            CompileControlError::Cancelled,
            CompileControlError::DeadlineExceeded,
            CompileControlError::ResourceExhausted,
        ] {
            let refused = Control::refusing(position, cause.clone());
            is_control(direct(&package, &lowered, &refused).unwrap_err(), cause);
            assert_eq!(refused.trace(), trace[..position]);
        }
    }
}

#[test]
fn values_cross_pool_nested_copy_keeps_exact_fields_values_and_control_failures() {
    let field = Arc::new(Field::new("payload", DataType::Int64, false).with_metadata(
        HashMap::from([("nested.unknown".into(), "keep-cross-pool".into())]),
    ));
    let array: ArrayRef = Arc::new(StructArray::new(
        vec![field].into(),
        vec![Arc::new(Int64Array::from(vec![10, 20]))],
        None,
    ));
    let first = checked_pool(array.clone(), false, ValueLogicalType::Physical);
    let second = checked_pool(array, false, ValueLogicalType::Physical);
    assert_ne!(first.backing_identity(), second.backing_identity());
    let package = build(&[first, second], &[vec![(0, 1)], vec![(1, 0)]], &[0], false);
    let lowered = lower(&package, &Control::good()).unwrap();
    let baseline = Control::good();
    let (kind, _) = direct(&package, &lowered, &baseline).unwrap();
    let ProgramNodeKind::Values { values } = kind else {
        panic!("Values");
    };
    let output = values
        .batch()
        .unwrap()
        .column(0)
        .as_any()
        .downcast_ref::<StructArray>()
        .unwrap();
    assert_eq!(
        output.data_type(),
        package
            .fragment()
            .values()
            .values()
            .next()
            .unwrap()
            .ty
            .data_type()
    );
    assert_eq!(
        output
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .values()
            .as_ref(),
        &[20, 10]
    );
    assert_eq!(output.fields()[0].name(), "payload");
    assert!(!output.fields()[0].is_nullable());
    // Values exposes the frozen, metadata-free execution layout. The copy
    // owner preserves source annotations before this sole normalization step.
    assert!(output.fields()[0].metadata().is_empty());
    let trace = baseline.trace();
    for position in 1..=trace.len() {
        for cause in [
            CompileControlError::Cancelled,
            CompileControlError::DeadlineExceeded,
            CompileControlError::ResourceExhausted,
        ] {
            let control = Control::refusing(position, cause.clone());
            is_control(direct(&package, &lowered, &control).unwrap_err(), cause);
            assert_eq!(control.trace(), trace[..position]);
        }
    }
}

#[test]
fn values_empty_union_and_nested_empty_union_refuse_before_arrow_constructor() {
    let empty = DataType::Union(
        arrow_schema::UnionFields::empty(),
        arrow_schema::UnionMode::Sparse,
    );
    for data_type in [
        empty.clone(),
        DataType::List(Arc::new(arrow_schema::Field::new(
            "item",
            empty.clone(),
            true,
        ))),
        DataType::Struct(vec![Arc::new(arrow_schema::Field::new("child", empty, true))].into()),
    ] {
        let ty = FunctionValueType::new(data_type, true);
        let package = build_typed(&[], &[], &[ty], false);
        assert!(package.constants().entries().is_empty());
        let control = Control::good();
        assert!(
            matches!(compile(package, &control), Err(FragmentCompileError::Unsupported {
            node: Some(node), feature: "Values empty Union has no Arrow constructor child",
        }) if node == NodeId::new(u32::MAX))
        );
    }
}

#[test]
fn values_empty_malformed_map_refuses_before_arrow_constructor() {
    assert!(
        FunctionValueType::try_from_legacy_declared_projection(
            DataType::Map(
                Arc::new(arrow_schema::Field::new("entries", DataType::Int64, false)),
                false
            ),
            true,
            ValueLogicalType::Physical,
        )
        .is_err()
    );
}

#[cfg(test)]
#[path = "values_cell_lowering_tests.rs"]
mod values_cell_lowering_tests;

#[test]
fn actual_empty_values_keep_nested_nominal_binding_after_source_and_program_drop() {
    use novarocks_type_contract::{
        ValueField, ValueKind, ValueLayout, ValueTypeRef, ValueTypeStorageHold,
        ValueTypeStorageLifetime,
    };
    use std::sync::atomic::{AtomicUsize, Ordering};
    struct Held(Arc<AtomicUsize>);
    impl ValueTypeStorageHold for Held {}
    impl Drop for Held {
        fn drop(&mut self) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }
    let released = Arc::new(AtomicUsize::new(0));
    let storage = ValueTypeStorageLifetime::held(Arc::new(Held(released.clone())));
    let json = ValueTypeRef::try_new(
        ValueKind::Nominal(ValueLogicalType::Json),
        true,
        storage.clone(),
    )
    .unwrap();
    let list = ValueTypeRef::try_new(ValueKind::List(json), false, storage.clone()).unwrap();
    let semantic = ValueTypeRef::try_new(
        ValueKind::Struct(Box::from([ValueField::new(
            "payload",
            list,
            storage.clone(),
        )])),
        false,
        storage.clone(),
    )
    .unwrap();
    let data_type = DataType::Struct(
        vec![Field::new(
            "payload",
            DataType::LargeList(Arc::new(Field::new("item", DataType::LargeBinary, true))),
            false,
        )]
        .into(),
    );
    let ty = FunctionValueType::try_from_value(
        semantic,
        ValueLayout::try_new(&data_type, storage.clone()).unwrap(),
    )
    .unwrap();
    drop(storage);
    let source = build_typed(&[], &[], std::slice::from_ref(&ty), false);
    let program = compile(source, &Control::good()).unwrap();
    let layout = program.graph().nodes()[0].output_layout();
    assert!(layout.is_typed());
    assert_eq!(layout.schema().field(0).name(), "alias-0");
    assert!(layout.schema().metadata().is_empty());
    assert!(layout.schema().field(0).metadata().is_empty());
    let binding = layout.value_binding_at(0).unwrap().clone();
    assert_eq!(&binding, ty.typed_binding());
    assert_eq!(binding.layout().data_type(), &data_type);
    drop(ty);
    drop(program);
    assert_eq!(released.load(Ordering::SeqCst), 0);
    let ValueKind::Struct(fields) = binding.value_type().kind() else {
        panic!("Struct binding")
    };
    let ValueKind::List(item) = fields[0].value_type().kind() else {
        panic!("List binding")
    };
    assert!(matches!(
        item.kind(),
        ValueKind::Nominal(ValueLogicalType::Json)
    ));
    drop(binding);
    assert_eq!(released.load(Ordering::SeqCst), 1);
}

#[test]
fn values_empty_map64_backing_keeps_complete_type_without_constant_pool_admission() {
    let mut data_type = DataType::Int64;
    for _ in 1..64 {
        data_type = DataType::Map(
            Arc::new(Field::new(
                "entries",
                DataType::Struct(
                    vec![
                        Arc::new(Field::new("key", DataType::Int32, false)),
                        Arc::new(Field::new("value", data_type, false)),
                    ]
                    .into(),
                ),
                false,
            )),
            false,
        );
    }
    let ty = FunctionValueType::new(data_type, false);
    let package = build_typed(&[], &[], std::slice::from_ref(&ty), false);
    assert!(package.constants().entries().is_empty());
    let program = compile(package, &Control::good()).unwrap();
    assert_eq!(batch(&program).num_rows(), 0);
    assert_eq!(batch(&program).num_columns(), 1);
    assert_eq!(batch(&program).column(0).data_type(), ty.data_type());
    assert_eq!(
        program.graph().nodes()[0]
            .output_layout()
            .value_binding_at(0),
        Some(ty.typed_binding())
    );
}
