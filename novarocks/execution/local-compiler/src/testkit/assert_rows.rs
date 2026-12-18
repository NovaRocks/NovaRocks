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

use crate::testkit::units::PureUnitFixture;
use crate::{FragmentCompileError, compile_fragment, validate_fragment_providers};
use arrow_array::{Array, ListArray};
use arrow_schema::{DataType, Field};
use novarocks_connector_api::PureProviderProgramCatalog;
use novarocks_expression_types::ExprKind;
use novarocks_functions::{ConstantPool, PureEngineFunctionCatalog};
use novarocks_physical_plan::{
    ConstantPoolId, ConstantPools, ConstantReference, FragmentBuilder, FragmentCuts, FragmentId,
    FragmentPackage, FragmentPackageInput, FragmentSink, FrozenFragmentPruning, NodeId,
    PipelineDopDomain, PlanLimits, PlanVersionId, ResultField, ResultPort, RowCountAssertion,
    RowCountAssertionSpec, ValueId, ValueOrigin,
};
use novarocks_scalar_types::{
    CompileControlError, CompilePhase, FunctionValueType, PureCompileControl, SemanticParameters,
};
use std::collections::BTreeMap;

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

pub struct Control;
impl PureCompileControl for Control {
    fn checkpoint(&self, _: CompilePhase, _: u32) -> Result<(), CompileControlError> {
        Ok(())
    }
}

#[derive(Clone, Copy)]
pub enum Shape {
    Global(RowCountAssertion, u64),
    Keyed(usize),
    Conditional,
    ForeignMask,
    WrongMaskType,
}
pub struct Fixture {
    pub package: Arc<FragmentPackage>,
    pub assertion: NodeId,
    pub selected: ConstantReference,
}
fn project(
    builder: &mut FragmentBuilder,
    node: NodeId,
    input: NodeId,
    items: Vec<(ExprKind, FunctionValueType)>,
) -> Vec<ValueId> {
    let mut definitions = Vec::new();
    let mut output = Vec::new();
    for (kind, ty) in items {
        let expr = builder.fixture_value_root(node, ty.clone(), kind).unwrap();
        let value = builder
            .add_value(ty, ValueOrigin::Expr { node, root: expr })
            .unwrap();
        definitions.push((expr, value));
        output.push(value);
    }
    builder
        .add_project(
            node,
            input,
            definitions.into_boxed_slice(),
            output.clone().into_boxed_slice(),
        )
        .unwrap();
    builder.finish_fixture_unit(node, &Control).unwrap();
    output
}
pub fn fixture(shape: Shape, downstream: bool) -> Result<Fixture, Box<dyn std::error::Error>> {
    let fid = FragmentId::new(81);
    let empty = NodeId::new(u32::MAX);
    let initial = NodeId::new(0);
    let duplicate = NodeId::new(43);
    let assertion = NodeId::new(901);
    let mut constants = ConstantPools::empty();
    let mut builder = FragmentBuilder::new(fid);
    builder
        .add_values(empty, Box::from([Box::default()]), Box::default())
        .unwrap();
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
    let nested = FunctionValueType::new(DataType::List(field), true);
    let pool_id = ConstantPoolId::new(u32::MAX);
    let pool = ConstantPool::try_new(
        Arc::new(Field::new(
            "original-pool",
            list.data_type().clone(),
            nested.nullable(),
        )),
        nested.clone(),
        list.to_data(),
        crate::testkit::options().constants,
        CompilePhase::Validate,
        &Control,
    )?;
    let selected = ConstantReference {
        pool: pool_id,
        ordinal: 1,
    };
    let integer = FunctionValueType::new(DataType::Int64, false);
    let text = FunctionValueType::new(
        if matches!(shape, Shape::Conditional | Shape::ForeignMask) {
            DataType::Boolean
        } else {
            DataType::Utf8
        },
        true,
    );
    let initial_values = project(
        &mut builder,
        initial,
        empty,
        vec![
            (
                crate::testkit::constants::i64(
                    &mut constants,
                    &integer,
                    11,
                    crate::testkit::options().constants,
                ),
                integer.clone(),
            ),
            (ExprKind::Constant(selected), nested.clone()),
            (
                crate::testkit::constants::null(
                    &mut constants,
                    &text,
                    crate::testkit::options().constants,
                ),
                text.clone(),
            ),
        ],
    );
    let mut projected = Vec::new();
    let mut child = Vec::new();
    for (index, (value, ty)) in initial_values
        .iter()
        .copied()
        .zip([integer.clone(), nested, text.clone()])
        .enumerate()
    {
        let expr = builder
            .fixture_value_root(duplicate, ty.clone(), ExprKind::input(value))
            .unwrap();
        let output = builder
            .add_value(
                ty,
                ValueOrigin::Expr {
                    node: duplicate,
                    root: expr,
                },
            )
            .unwrap();
        projected.push((expr, output));
        child.push(output);
        if index == 0 {
            let duplicate_root = builder.fixture_repeated_root(duplicate, expr).unwrap();
            projected.push((duplicate_root, output));
            child.push(output);
        }
    }
    builder
        .add_project(
            duplicate,
            initial,
            projected.into_boxed_slice(),
            child.clone().into_boxed_slice(),
        )
        .unwrap();
    builder.finish_fixture_unit(duplicate, &Control)?;
    let spec = match shape {
        Shape::Global(comparison, desired_rows) => RowCountAssertionSpec::Global {
            subject: "actual scalar query\0λ".into(),
            desired_rows,
            comparison,
        },
        shape => {
            let count = match shape {
                Shape::Keyed(count) => count,
                _ => 4,
            };
            let keys = (0..count)
                .map(|index| [child[2], child[0], child[3], child[0]][index % 4])
                .collect::<Vec<_>>();
            let labels = (0..count)
                .map(|index| {
                    if count == 320 && index == 0 {
                        format!("{}λ\0end", "a".repeat(255)).into_boxed_str()
                    } else {
                        format!("label_{index}_λ\0").into_boxed_str()
                    }
                })
                .collect::<Vec<_>>();
            RowCountAssertionSpec::PerKeyAtMostOne {
                declared_violation: None,
                applicability: match shape {
                    Shape::Conditional | Shape::WrongMaskType => {
                        novarocks_physical_plan::AssertionApplicability::WhenTrue(child[3])
                    }
                    Shape::ForeignMask => {
                        novarocks_physical_plan::AssertionApplicability::WhenTrue(initial_values[2])
                    }
                    _ => novarocks_physical_plan::AssertionApplicability::AllRows,
                },
                keys: keys.into_boxed_slice(),
                labels: labels.into_boxed_slice(),
                message: "actual duplicate key: λ\0".into(),
            }
        }
    };
    builder
        .add_assert_one_row(assertion, duplicate, spec)
        .unwrap();
    let (root, output) = if downstream {
        let root = NodeId::new(7);
        let output = project(
            &mut builder,
            root,
            assertion,
            vec![
                (ExprKind::input(child[0]), integer),
                (ExprKind::input(child[3]), text),
            ],
        );
        (root, output)
    } else {
        (assertion, child)
    };
    let fragment = builder.finish_structure(
        root,
        FragmentSink::Result,
        PipelineDopDomain {
            min: 1,
            max: if matches!(shape, Shape::Conditional) {
                4
            } else {
                1
            },
            requires_power_of_two: false,
        },
        PlanLimits::FROZEN,
        &Control,
        novarocks_physical_plan::StagePlacementPolicy::Singleton,
    )?;
    let result = ResultPort {
        fragment: fid,
        output: fragment.nodes()[&root].output.clone(),
        fields: output
            .iter()
            .enumerate()
            .map(|(ordinal, value)| ResultField {
                domain: novarocks_physical_plan::ResultValueDomain::Plain,
                name: format!("original_{ordinal}").into_boxed_str(),
                alias: Some(format!("selected_{ordinal}").into_boxed_str()),
                value: *value,
                ty: fragment.values()[value].ty.clone(),
            })
            .collect::<Vec<_>>()
            .into_boxed_slice(),
    };
    constants.insert(pool_id, pool)?;
    let package = FragmentPackage::try_new(
        FragmentPackageInput {
            constants,
            version: PlanVersionId::try_new([81; 16]).unwrap(),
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
        crate::testkit::ADMISSION,
        &Control,
    )?;
    Ok(Fixture {
        package: Arc::new(package),
        assertion,
        selected,
    })
}
pub fn compile(
    source: &Fixture,
    functions: &PureEngineFunctionCatalog,
    control: &dyn PureCompileControl,
) -> Result<novarocks_local_program::LocalProgram, FragmentCompileError> {
    let providers =
        PureProviderProgramCatalog::<std::io::Error>::try_new(&[], vec![], &Control).unwrap();
    let checked =
        validate_fragment_providers(source.package.clone(), &providers, &Control).unwrap();
    compile_fragment(checked, functions, crate::testkit::options(), control)
}

pub struct Trace {
    pub events: Mutex<Vec<(CompilePhase, u32)>>,
    pub at: Option<usize>,
    pub cause: CompileControlError,
    pub refused: AtomicBool,
}
impl Trace {
    pub fn new(at: Option<usize>, cause: CompileControlError) -> Self {
        Self {
            events: Mutex::new(vec![]),
            at,
            cause,
            refused: AtomicBool::new(false),
        }
    }
}
impl PureCompileControl for Trace {
    fn checkpoint(&self, phase: CompilePhase, units: u32) -> Result<(), CompileControlError> {
        assert!(
            !self.refused.load(Ordering::SeqCst),
            "no callback after original refusal"
        );
        let mut events = self.events.lock().unwrap();
        let at = events.len();
        events.push((phase, units));
        if self.at == Some(at) {
            self.refused.store(true, Ordering::SeqCst);
            Err(self.cause.clone())
        } else {
            Ok(())
        }
    }
}
