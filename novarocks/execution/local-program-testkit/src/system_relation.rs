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

//! The same List payload feeds direct compilation and a frozen package round trip.

use arrow::{
    array::{BooleanArray, ListArray, StringArray},
    buffer::{NullBuffer, OffsetBuffer, ScalarBuffer},
    datatypes::{DataType, Field, Schema},
    record_batch::RecordBatch,
};
use novarocks_connector_api::PureConnectorProgramCatalog;
use novarocks_expression_types::{ExprKind, RootScope};
use novarocks_functions::{
    ConstantPolicy, ConstantValidation, PureEngineFunctionCatalog,
    testkit::{bundle_metadata, scalar_subset},
};
use novarocks_local_compiler::{
    LocalCompileOptions, compile_fragment, validate_fragment_connectors,
};
use novarocks_local_program::{KernelAbiVersion, LocalProgram};
use novarocks_numeric_functions::NumericFunctions;
use novarocks_physical_plan::{
    FragmentBuilder, FragmentId, FragmentPackage, FragmentSink, NodeId, NullOrdering,
    PipelineDopDomain, PlanVersionId, ResultField, ResultPort, ResultValueDomain, SortDirection,
    SortExpr, SortMode, StagePlacementPolicy, SystemRelationData, ValueOrigin,
    testkit::{
        constant_fixture::ConstantFixture,
        package::{Control, package_admission, package_input},
        unit_fixture::DefinitionFixture,
    },
};
use novarocks_scalar_types::{EvaluationDemand, FunctionValueType, ValueTypeStorageLifetime};
use novarocks_value_functions::ValueFunctions;
use std::{
    num::NonZeroUsize,
    sync::{Arc, LazyLock},
};

/// Compile either the original SystemRelation package or its decoded form
/// with the same five scalar operators and a single root driver.
pub fn compile_list(package: Arc<FragmentPackage>) -> Arc<LocalProgram> {
    use novarocks_scalar_types::OperatorFunction::*;
    static FUNCTIONS: LazyLock<PureEngineFunctionCatalog> = LazyLock::new(|| {
        scalar_subset(
            &bundle_metadata(&[&NumericFunctions, &ValueFunctions]),
            &[Add, Multiply, Modulo, LessThan, GreaterThan].map(|op| op.catalog_name()),
        )
    });
    let connectors =
        PureConnectorProgramCatalog::<std::io::Error>::try_new(&[], vec![], &Control).unwrap();
    let validated = validate_fragment_connectors(package, &connectors, &Control).unwrap();
    let options = LocalCompileOptions {
        pipeline_dop: NonZeroUsize::new(4).unwrap(),
        root_sink_dop: Some(NonZeroUsize::MIN),
        kernel_abi: KernelAbiVersion::CURRENT,
        constants: ConstantValidation::bounded(ConstantPolicy {
            max_rows: 16,
            max_array_nodes: 128,
            max_logical_elements: 1024,
            max_retained_buffer_bytes: 1 << 20,
            max_type_depth: 64,
            max_type_nodes: 4096,
            max_dictionary_depth: 64,
            max_metadata_bytes: 1 << 20,
            max_library_validation_work: 1 << 20,
            max_library_validation_bytes: 1 << 20,
        }),
    };
    Arc::new(compile_fragment(validated, &FUNCTIONS, options, &Control).unwrap())
}

/// Build the original SystemRelation with optional Filter, Project and Sort nodes.
pub fn list_package(
    sort: bool,
    filter_project: bool,
    separate_batches: bool,
    nullable_row: bool,
) -> Arc<FragmentPackage> {
    let item = Arc::new(Field::new("item", DataType::Utf8, false));
    let types = [
        FunctionValueType::new(DataType::Utf8, false),
        FunctionValueType::new(DataType::List(item.clone()), true),
        FunctionValueType::new(DataType::Boolean, false),
    ];
    let fields: Arc<[Arc<Field>]> = Arc::from([
        Arc::new(types[0].try_to_field("name").unwrap()),
        Arc::new(
            types[1]
                .try_to_field("upstream_materialized_views")
                .unwrap(),
        ),
        Arc::new(types[2].try_to_field("keep_row").unwrap()),
    ]);
    let lists = ListArray::try_new(
        item,
        OffsetBuffer::new(ScalarBuffer::from(vec![0_i32, 0, 0])),
        Arc::new(StringArray::from(Vec::<&str>::new())),
        nullable_row.then(|| NullBuffer::from(vec![true, false])),
    )
    .unwrap();
    let batch = RecordBatch::try_new(
        Arc::new(Schema::new(fields.to_vec())),
        vec![
            Arc::new(StringArray::from(vec!["state_manual", "state_interval"])),
            Arc::new(lists),
            Arc::new(BooleanArray::from(vec![true, true])),
        ],
    )
    .unwrap();
    let batches = if separate_batches {
        vec![batch.slice(0, 1), batch.slice(1, 1)]
    } else {
        vec![batch]
    };
    let mut builder = FragmentBuilder::new(FragmentId::new(94));
    let source = NodeId::new(0);
    let sort_node = NodeId::new(1);
    let mut values = types
        .iter()
        .cloned()
        .enumerate()
        .map(|(ordinal, ty)| {
            builder
                .add_value(
                    ty,
                    ValueOrigin::NodeOutput {
                        node: source,
                        output_ordinal: ordinal as u32,
                    },
                )
                .unwrap()
        })
        .collect::<Vec<_>>();
    builder
        .add_system_relation(
            source,
            values.clone().into_boxed_slice(),
            fields,
            SystemRelationData::Batches {
                batches: batches.into(),
                storage: ValueTypeStorageLifetime::pure(),
            },
        )
        .unwrap();
    let input = if filter_project {
        let filter = NodeId::new(2);
        let project = NodeId::new(3);
        let predicate = builder
            .unit(filter)
            .unwrap()
            .add(
                None,
                FunctionValueType::new(DataType::Boolean, false),
                ExprKind::input(values[2]),
            )
            .unwrap();
        let predicate = builder
            .unit(filter)
            .unwrap()
            .root(predicate, EvaluationDemand::TruthOnly, RootScope::Port(0))
            .unwrap();
        builder
            .add_filter(filter, source, Box::from([predicate]))
            .unwrap();
        let mut assignments = Vec::new();
        let mut outputs = Vec::new();
        for (source_value, ty) in values.iter().zip(&types).take(2) {
            let expression = builder
                .unit(project)
                .unwrap()
                .add(None, ty.clone(), ExprKind::input(*source_value))
                .unwrap();
            let expression = builder
                .unit(project)
                .unwrap()
                .root(expression, EvaluationDemand::Value, RootScope::Port(0))
                .unwrap();
            let output = builder
                .add_value(
                    ty.clone(),
                    ValueOrigin::Expr {
                        node: project,
                        root: expression,
                    },
                )
                .unwrap();
            assignments.push((expression, output));
            outputs.push(output);
        }
        builder
            .add_project(
                project,
                filter,
                assignments.into_boxed_slice(),
                outputs.clone().into_boxed_slice(),
            )
            .unwrap();
        values = outputs;
        project
    } else {
        source
    };
    let root = if sort {
        let key = builder
            .unit(sort_node)
            .unwrap()
            .add(
                None,
                FunctionValueType::new(DataType::Utf8, false),
                ExprKind::input(values[0]),
            )
            .unwrap();
        let key = builder
            .unit(sort_node)
            .unwrap()
            .root(key, EvaluationDemand::Value, RootScope::Port(0))
            .unwrap();
        builder
            .add_sort(
                sort_node,
                input,
                Box::from([SortExpr {
                    expr: key,
                    direction: SortDirection::Ascending,
                    null_ordering: NullOrdering::Last,
                }]),
                SortMode::Global,
            )
            .unwrap();
        sort_node
    } else {
        input
    };
    let fragment = builder
        .finish_fixture_definition(
            root,
            FragmentSink::Result,
            PipelineDopDomain {
                min: 1,
                max: 4,
                requires_power_of_two: false,
            },
            StagePlacementPolicy::Singleton,
        )
        .unwrap();
    let output = fragment.nodes()[&root].output.clone();
    let fields = output
        .columns
        .iter()
        .enumerate()
        .map(|(ordinal, value)| {
            let ty = fragment.values()[value].ty.clone();
            ResultField {
                domain: ResultValueDomain::from_logical_type(ty.logical_type()),
                name: format!("c{ordinal}").into_boxed_str(),
                alias: None,
                value: *value,
                ty,
            }
        })
        .collect();
    let result = ResultPort {
        fragment: fragment.id(),
        output,
        fields,
    };
    let mut input = package_input(fragment, &mut ConstantFixture::new());
    input.version = PlanVersionId::try_new([91; 16]).unwrap();
    input.result = Some(result);
    Arc::new(FragmentPackage::try_new(input, package_admission(), &Control).unwrap())
}
