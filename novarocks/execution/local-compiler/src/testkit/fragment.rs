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

use arrow_array::{Array, ArrayRef, Int64Array};
use arrow_schema::Field;
use novarocks_expression_types::{ExprId, ExprKind, RootOrdinal, RootScope};
use novarocks_functions::ConstantPool;
use novarocks_functions::ConstantValidation;
use novarocks_local_program::ProgramRootRef;
use novarocks_physical_plan::{
    Fragment, FragmentBuilder, FragmentSink, NodeId, PipelineDopDomain, StagePlacementPolicy,
    ValidationErrors,
};
use novarocks_scalar_types::{
    CompileCheckpoints, CompileControlError, CompilePhase, EvaluationDemand, FunctionValueType,
    PureCompileControl,
};
use std::{collections::BTreeMap, sync::Arc};
use std::{collections::HashMap, sync::Mutex};
pub struct Control {
    trace: Mutex<Vec<(CompilePhase, u32)>>,
    refusal: Option<(usize, CompileControlError)>,
}
impl Control {
    pub fn good() -> Self {
        Self {
            trace: Mutex::new(vec![]),
            refusal: None,
        }
    }
    pub fn refusing(at: usize, cause: CompileControlError) -> Self {
        Self {
            trace: Mutex::new(vec![]),
            refusal: Some((at, cause)),
        }
    }
    pub fn trace(&self) -> Vec<(CompilePhase, u32)> {
        self.trace.lock().unwrap().clone()
    }
}
impl PureCompileControl for Control {
    fn checkpoint(&self, phase: CompilePhase, units: u32) -> Result<(), CompileControlError> {
        assert!(units <= 256);
        let mut trace = self.trace.lock().unwrap();
        if let Some((at, _)) = self.refusal {
            assert!(trace.len() < at, "no callback after the primary refusal");
        }
        trace.push((phase, units));
        match self.refusal.clone() {
            Some((at, cause)) if trace.len() == at => Err(cause),
            _ => Ok(()),
        }
    }
}
pub fn policy() -> ConstantValidation {
    novarocks_functions::ConstantValidation::bounded(novarocks_functions::ConstantPolicy {
        max_rows: 1024,
        max_array_nodes: 4096,
        max_logical_elements: 1_000_000,
        max_retained_buffer_bytes: 16_777_216,
        max_type_depth: 64,
        max_type_nodes: 4096,
        max_dictionary_depth: 16,
        max_metadata_bytes: 1_048_576,
        max_library_validation_work: 67_108_864,
        max_library_validation_bytes: 67_108_864,
    })
}
pub fn pool(array: ArrayRef) -> ConstantPool {
    let ty = FunctionValueType::new(array.data_type().clone(), false);
    let field = Arc::new(
        Field::new("authored-source", array.data_type().clone(), false).with_metadata(
            HashMap::from([("provider.unknown".into(), "keep-root-facts".into())]),
        ),
    );
    ConstantPool::try_new(
        field,
        ty,
        array.to_data(),
        policy(),
        CompilePhase::Validate,
        &Control::good(),
    )
    .unwrap()
}
pub fn integer_pool() -> ConstantPool {
    pool(Arc::new(Int64Array::from(vec![9, 42, -7])))
}
pub trait UnitFixture {
    fn define(
        &mut self,
        node: NodeId,
        ty: FunctionValueType,
        kind: ExprKind,
    ) -> Result<ExprId, novarocks_expression_types::UnitError>;
    fn add_root(
        &mut self,
        node: NodeId,
        ty: FunctionValueType,
        kind: ExprKind,
        scope: RootScope,
        demand: EvaluationDemand,
    ) -> Result<RootOrdinal, novarocks_expression_types::UnitError>;
    fn root_definition(
        &mut self,
        node: NodeId,
        definition: ExprId,
        scope: RootScope,
        demand: EvaluationDemand,
    ) -> RootOrdinal;
    fn repeat_root(&mut self, node: NodeId, root: RootOrdinal) -> RootOrdinal;
    fn finish_fixture(
        self,
        root: NodeId,
        sink: FragmentSink,
        dop: PipelineDopDomain,
        placement: StagePlacementPolicy,
    ) -> Result<Fragment, ValidationErrors>;
}
impl UnitFixture for FragmentBuilder {
    fn define(
        &mut self,
        node: NodeId,
        ty: FunctionValueType,
        kind: ExprKind,
    ) -> Result<ExprId, novarocks_expression_types::UnitError> {
        self.unit(node)
            .expect("fixture original draft")
            .add(None, ty, kind)
    }
    fn add_root(
        &mut self,
        node: NodeId,
        ty: FunctionValueType,
        kind: ExprKind,
        scope: RootScope,
        demand: EvaluationDemand,
    ) -> Result<RootOrdinal, novarocks_expression_types::UnitError> {
        let d = self.define(node, ty, kind)?;
        self.unit(node).unwrap().root(d, demand, scope)
    }
    fn root_definition(
        &mut self,
        node: NodeId,
        definition: ExprId,
        scope: RootScope,
        demand: EvaluationDemand,
    ) -> RootOrdinal {
        self.unit(node)
            .unwrap()
            .root(definition, demand, scope)
            .unwrap()
    }
    fn repeat_root(&mut self, node: NodeId, root: RootOrdinal) -> RootOrdinal {
        let r = self.unit(node).unwrap().roots()[root.get() as usize];
        self.unit(node)
            .unwrap()
            .root(r.definition, r.demand, r.scope)
            .unwrap()
    }
    fn finish_fixture(
        mut self,
        root: NodeId,
        sink: FragmentSink,
        dop: PipelineDopDomain,
        placement: StagePlacementPolicy,
    ) -> Result<Fragment, ValidationErrors> {
        let nodes = self
            .construction_nodes()
            .map(|(id, _)| *id)
            .collect::<Vec<_>>();
        for node in nodes {
            if self.construction_unit(node).is_some() {
                let ports = self.node_ports(node).unwrap();
                let d = self.take_unit_builder(node).unwrap();
                let control = Control::good();
                let mut work =
                    CompileCheckpoints::try_new(&control, CompilePhase::Validate).unwrap();
                let unit = d
                    .seal(ports, &mut work)
                    .unwrap()
                    .finish(BTreeMap::new(), &mut work)
                    .unwrap();
                work.finish().unwrap();
                self.install_unit(node, Arc::new(unit)).unwrap();
            }
        }
        self.finish_definition(root, sink, dop, placement)
    }
}
pub fn root_definition(
    program: &novarocks_local_program::LocalProgram,
    reference: ProgramRootRef,
) -> novarocks_expression::CompiledExprId {
    program
        .unit(reference.unit)
        .unwrap()
        .root(reference.root)
        .unwrap()
        .definition
}
pub fn root_use(
    program: &novarocks_local_program::LocalProgram,
    reference: ProgramRootRef,
) -> novarocks_scalar_types::ExpressionUseId {
    program
        .unit(reference.unit)
        .unwrap()
        .root(reference.root)
        .unwrap()
        .use_id
}
