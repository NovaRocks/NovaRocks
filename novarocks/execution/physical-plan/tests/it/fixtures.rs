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

//! Checked inputs shared by the public plan and fragment rejection tests.
use arrow_array::{Array, ListArray};
use arrow_schema::{DataType, Field};
use novarocks_constant_types::ConstantValidation;
use novarocks_expression_types::{ExprKind, RootOrdinal, RootScope};
use novarocks_physical_plan::{
    testkit::{
        constant_fixture::ConstantFixture,
        unit_fixture::{DefinitionFixture, seal_pure_unit},
    },
    *,
};
use novarocks_scalar_types::{
    CompileControlError, CompilePhase, EvaluationDemand, PureCompileControl, SemanticParameters,
};
use std::{collections::BTreeMap, sync::Arc};

pub(super) struct Control;
impl PureCompileControl for Control {
    fn checkpoint(&self, _: CompilePhase, _: u32) -> Result<(), CompileControlError> {
        Ok(())
    }
}

pub(super) fn admission() -> FragmentPackageAdmission {
    // Explicit small-fixture invoice and independent projection ceilings.
    FragmentPackageAdmission {
        plan_limits: PlanLimits::FROZEN,
        source_retained_bytes: 64 * 1024 * 1024,
        property_projection_limits: PropertyProofProjectionLimits {
            max_request_bytes: 16 * 1024 * 1024,
            max_coexisting_bytes: 256 * 1024 * 1024,
            max_projection_work: 16 * 1024 * 1024,
        },
    }
}

pub(super) fn validation() -> ConstantValidation {
    ConstantValidation::bounded(ConstantPolicy {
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
    })
}

pub(super) fn value_root(
    builder: &mut FragmentBuilder,
    node: NodeId,
    ty: ValueType,
    kind: ExprKind,
) -> RootOrdinal {
    let definition = builder.define(node, ty, kind).unwrap();
    builder.root_definition(
        node,
        definition,
        EvaluationDemand::Value,
        RootScope::Port(0),
    )
}

const EMPTY: NodeId = NodeId::new(u32::MAX);
pub(super) const INITIAL: NodeId = NodeId::new(0);
pub(super) const DUPLICATE: NodeId = NodeId::new(43);

pub(super) fn projection(
    builder: &mut FragmentBuilder,
    items: [(ExprKind, ValueType); 3],
) -> Vec<ValueId> {
    builder
        .add_values(EMPTY, Box::from([Box::default()]), Box::default())
        .unwrap();
    let mut roots = Vec::new();
    let mut output = Vec::new();
    for (kind, ty) in items {
        let root = value_root(builder, INITIAL, ty.clone(), kind);
        let value = builder
            .add_value(
                ty,
                ValueOrigin::Expr {
                    node: INITIAL,
                    root,
                },
            )
            .unwrap();
        roots.push((root, value));
        output.push(value);
    }
    builder
        .add_project(
            INITIAL,
            EMPTY,
            roots.into_boxed_slice(),
            output.clone().into_boxed_slice(),
        )
        .unwrap();
    seal_pure_unit(builder, INITIAL);
    output
}

/// Two occurrences of the first definition name the same child value.
pub(super) fn repeat_first(
    builder: &mut FragmentBuilder,
    values: &[ValueId],
    types: [ValueType; 3],
) -> Vec<ValueId> {
    let mut roots = Vec::new();
    let mut output = Vec::new();
    for (index, (&source, ty)) in values.iter().zip(types).enumerate() {
        let definition = builder
            .define(DUPLICATE, ty.clone(), ExprKind::input(source))
            .unwrap();
        let root = builder.root_definition(
            DUPLICATE,
            definition,
            EvaluationDemand::Value,
            RootScope::Port(0),
        );
        let value = builder
            .add_value(
                ty,
                ValueOrigin::Expr {
                    node: DUPLICATE,
                    root,
                },
            )
            .unwrap();
        roots.push((root, value));
        output.push(value);
        if index == 0 {
            let other = builder.root_definition(
                DUPLICATE,
                definition,
                EvaluationDemand::Value,
                RootScope::Port(0),
            );
            roots.push((other, value));
            output.push(value);
        }
    }
    builder
        .add_project(
            DUPLICATE,
            INITIAL,
            roots.into_boxed_slice(),
            output.clone().into_boxed_slice(),
        )
        .unwrap();
    seal_pure_unit(builder, DUPLICATE);
    output
}

pub(super) struct NestedInput {
    pub builder: FragmentBuilder,
    pub constants: ConstantPools,
    pub values: Vec<ValueId>,
    pub types: [ValueType; 3],
}

pub(super) fn nested_input(fid: FragmentId, mut scalars: ConstantFixture) -> NestedInput {
    let mut builder = FragmentBuilder::new(fid);
    let field = Arc::new(
        Field::new("original-child", DataType::Int32, true).with_metadata(
            std::collections::HashMap::<String, String>::from([(
                "source-key".to_owned(),
                "kept-λ".to_owned(),
            )]),
        ),
    );
    let list = ListArray::from_iter_primitive::<arrow_array::types::Int32Type, _, _>([
        Some(vec![Some(99)]),
        Some(vec![Some(2), None]),
        None,
    ]);
    let list = ListArray::try_new(
        field.clone(),
        list.offsets().clone(),
        list.values().clone(),
        list.nulls().cloned(),
    )
    .unwrap();
    let nested = ValueType::new(DataType::List(field), true);
    let pool_id = ConstantPoolId::new(u32::MAX);
    let pool = ConstantPool::try_new(
        Arc::new(Field::new(
            "original-pool",
            list.data_type().clone(),
            nested.nullable(),
        )),
        nested.clone(),
        list.to_data(),
        validation(),
        CompilePhase::Validate,
        &Control,
    )
    .unwrap();
    let selected = ConstantReference {
        pool: pool_id,
        ordinal: 1,
    };
    let integer = ValueType::new(DataType::Int64, false);

    let text = ValueType::new(DataType::Utf8, true);
    let values = projection(
        &mut builder,
        [
            (scalars.i64(11, &integer), integer.clone()),
            (ExprKind::Constant(selected), nested.clone()),
            (scalars.null(&text), text.clone()),
        ],
    );
    let mut constants = scalars.into_pools();
    constants.insert(pool_id, pool).unwrap();
    NestedInput {
        builder,
        constants,
        values,
        types: [integer, nested, text],
    }
}

pub(super) type PackageResult = Result<FragmentPackage, Box<dyn std::error::Error>>;

pub(super) fn result_package(
    builder: FragmentBuilder,
    fid: FragmentId,
    root: NodeId,
    constants: ConstantPools,
    max_dop: u32,
    version: u8,
) -> PackageResult {
    let fragment = builder.finish_structure(
        root,
        FragmentSink::Result,
        PipelineDopDomain {
            min: 1,
            max: max_dop,
            requires_power_of_two: false,
        },
        PlanLimits::FROZEN,
        &Control,
        StagePlacementPolicy::Singleton,
    )?;
    let result = ResultPort {
        fragment: fid,
        output: fragment.nodes()[&root].output.clone(),
        fields: fragment.nodes()[&root]
            .output
            .columns
            .iter()
            .enumerate()
            .map(|(ordinal, value)| ResultField {
                domain: ResultValueDomain::Plain,
                name: format!("original_{ordinal}").into_boxed_str(),
                alias: Some(format!("selected_{ordinal}").into_boxed_str()),
                value: *value,
                ty: fragment.values()[value].ty.clone(),
            })
            .collect::<Vec<_>>()
            .into_boxed_slice(),
    };
    let package = FragmentPackage::try_new(
        FragmentPackageInput {
            constants,
            version: PlanVersionId::try_new([version; 16]).unwrap(),
            fragment,
            pruning: FrozenFragmentPruning::try_new(fid, vec![], &Control)?,
            cuts: FragmentCuts::default(),
            result: Some(result),
            parameters: SemanticParameters::try_new([])?,
            scans: BTreeMap::new(),
            writes: BTreeMap::new(),
            annotations: Box::default(),
            layouts: Default::default(),
        },
        admission(),
        &Control,
    )?;
    Ok(package)
}

pub(super) const PRODUCER: FragmentId = FragmentId::new(1);
pub(super) const CONSUMER: FragmentId = FragmentId::new(2);
const EDGE: EdgeId = EdgeId::new(5);
pub(super) const RECEIVER: NodeId = NodeId::new(20);
pub(super) fn int64() -> ValueType {
    ValueType::new(DataType::Int64, false)
}

/// Gather exactly the two projected columns in their declared order.
pub(super) fn gather(
    producer: FragmentBuilder,
    producer_root: NodeId,
    provider: [ValueId; 2],
    constants: ConstantPools,
    fields: [(&str, Option<&str>); 2],
    append: impl FnOnce(&mut FragmentBuilder, &[ValueId]) -> NodeId,
) -> PlanBuilder {
    let dop = PipelineDopDomain {
        min: 1,
        max: 1,
        requires_power_of_two: false,
    };
    let producer = producer
        .finish_fixture_definition(
            producer_root,
            FragmentSink::Stream { edge: EDGE },
            dop,
            StagePlacementPolicy::Singleton,
        )
        .unwrap();

    let mut consumer = FragmentBuilder::new(CONSUMER);
    let imports = provider
        .iter()
        .map(|&source| {
            let imported = consumer
                .add_value(
                    int64(),
                    ValueOrigin::ExchangeImport {
                        edge: EDGE,
                        source_value: source,
                    },
                )
                .unwrap();
            (source, imported)
        })
        .collect::<Vec<_>>();
    let received = imports
        .iter()
        .map(|(_, imported)| *imported)
        .collect::<Box<[_]>>();
    consumer
        .add_exchange_source(
            RECEIVER,
            EDGE,
            imports.clone().into_boxed_slice(),
            received.clone(),
            Distribution::Singleton,
            RowMultiplicity::SingleCopy,
        )
        .unwrap();

    let root = append(&mut consumer, &received);
    let consumer = consumer
        .finish_fixture_definition(
            root,
            FragmentSink::Result,
            dop,
            StagePlacementPolicy::Singleton,
        )
        .unwrap();

    let mut plan = PlanBuilder::new(PlanVersionId::try_new([7; 16]).unwrap());
    for (&id, pool) in constants.entries() {
        plan.insert_constant_pool(id, pool.clone()).unwrap();
    }
    plan.add_fragment(producer).unwrap();
    plan.add_fragment(consumer).unwrap();
    plan.add_edge(Edge {
        role: OutputRole::Relational,
        delivery: DeliveryRequirement::DemandDriven,
        id: EDGE,
        kind: EdgeKind::Stream,
        source: EdgeSource {
            port: FragmentOutputPort::Root,
            fragment: PRODUCER,
            projection: Box::from(provider),
        },
        destination: EdgeDestination {
            fragment: CONSUMER,
            node: RECEIVER,
            receive_mapping: imports.into_boxed_slice(),
        },
        partitioning: EdgePartitioning {
            source: Distribution::Singleton,
            source_multiplicity: RowMultiplicity::SingleCopy,
            destination: Distribution::Singleton,
            destination_multiplicity: RowMultiplicity::SingleCopy,
            routing_only: Box::default(),
        },
    })
    .unwrap();
    plan.set_result_port(ResultPort {
        fragment: CONSUMER,
        output: OutputPort {
            node: root,
            columns: received.clone(),
        },
        fields: fields
            .into_iter()
            .zip(received.iter())
            .map(|((name, alias), value)| ResultField {
                domain: ResultValueDomain::Plain,
                name: name.into(),
                alias: alias.map(Into::into),
                value: *value,
                ty: int64(),
            })
            .collect(),
    })
    .unwrap();
    plan
}
