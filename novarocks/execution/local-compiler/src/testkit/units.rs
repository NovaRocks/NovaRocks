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

//! Construct pure expression units on a physical fragment builder.
use novarocks_expression_types::{ExprId, ExprKind, RootOrdinal, RootScope, UnitError};
use novarocks_physical_plan::{FragmentBuilder, NodeId};
use novarocks_physical_plan::{ValueId, ValueOrigin};
use novarocks_scalar_types::{
    CompileCheckpoints, CompilePhase, EvaluationDemand, FunctionValueType, PureCompileControl,
};
use std::{collections::BTreeMap, sync::Arc};

pub trait PureUnitFixture {
    fn fixture_definition(
        &mut self,
        node: NodeId,
        ty: FunctionValueType,
        kind: ExprKind,
    ) -> Result<ExprId, UnitError>;
    fn fixture_occurrence(
        &mut self,
        node: NodeId,
        definition: ExprId,
        demand: EvaluationDemand,
        scope: RootScope,
    ) -> Result<RootOrdinal, UnitError>;

    fn fixture_root(
        &mut self,
        node: NodeId,
        ty: FunctionValueType,
        kind: ExprKind,
        scope: RootScope,
        demand: EvaluationDemand,
    ) -> Result<RootOrdinal, UnitError> {
        let definition = self.fixture_definition(node, ty, kind)?;
        self.fixture_occurrence(node, definition, demand, scope)
    }
    fn scoped_value_root(
        &mut self,
        node: NodeId,
        ty: FunctionValueType,
        kind: ExprKind,
        scope: RootScope,
    ) -> Result<RootOrdinal, UnitError> {
        self.fixture_root(node, ty, kind, scope, EvaluationDemand::Value)
    }
    fn fixture_value_root(
        &mut self,
        node: NodeId,
        ty: FunctionValueType,
        kind: ExprKind,
    ) -> Result<RootOrdinal, UnitError> {
        self.scoped_value_root(node, ty, kind, RootScope::Port(0))
    }
    fn fixture_repeated_root(
        &mut self,
        node: NodeId,
        root: RootOrdinal,
    ) -> Result<RootOrdinal, UnitError>;
    fn finish_fixture_unit(
        &mut self,
        node: NodeId,
        control: &dyn PureCompileControl,
    ) -> Result<(), Box<dyn std::error::Error>>;
}
impl PureUnitFixture for FragmentBuilder {
    fn fixture_definition(
        &mut self,
        node: NodeId,
        ty: FunctionValueType,
        kind: ExprKind,
    ) -> Result<ExprId, UnitError> {
        self.unit(node)
            .expect("test owns this node's actual draft")
            .add(None, ty, kind)
    }
    fn fixture_occurrence(
        &mut self,
        node: NodeId,
        definition: ExprId,
        demand: EvaluationDemand,
        scope: RootScope,
    ) -> Result<RootOrdinal, UnitError> {
        self.unit(node)
            .expect("test owns this node's actual draft")
            .root(definition, demand, scope)
    }
    fn fixture_repeated_root(
        &mut self,
        node: NodeId,
        root: RootOrdinal,
    ) -> Result<RootOrdinal, UnitError> {
        let unit = self.unit(node).expect("test owns the original draft");
        let source = &unit.roots()[root.get() as usize];
        let (definition, demand, scope) = (source.definition, source.demand, source.scope);
        unit.root(definition, demand, scope)
    }
    fn finish_fixture_unit(
        &mut self,
        node: NodeId,
        control: &dyn PureCompileControl,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let ports = self.node_ports(node)?;
        let draft = self.take_unit_builder(node)?;
        let mut work = CompileCheckpoints::try_new(control, CompilePhase::Validate)?;
        let unit = draft
            .seal(ports, &mut work)?
            .finish(BTreeMap::new(), &mut work)?;
        self.install_unit(node, Arc::new(unit))?;
        Ok(())
    }
}

pub fn project(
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
    builder
        .finish_fixture_unit(node, &novarocks_expression::testkit::HarnessControl)
        .unwrap();
    output
}

/// Seal an optional unit and flush the final validation callback before installation.
pub(super) fn install_pure_unit(builder: &mut FragmentBuilder, node: NodeId) {
    if builder.construction_unit(node).is_none() {
        return;
    }
    let ports = builder.node_ports(node).unwrap();
    let draft = builder.take_unit_builder(node).unwrap();
    let mut work = CompileCheckpoints::try_new(
        &novarocks_expression::testkit::HarnessControl,
        CompilePhase::Validate,
    )
    .unwrap();
    let unit = draft
        .seal(ports, &mut work)
        .unwrap()
        .finish(BTreeMap::new(), &mut work)
        .unwrap();
    work.finish().unwrap();
    builder.install_unit(node, Arc::new(unit)).unwrap();
}
