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

//! The sole local invocation/region expansion from authenticated definition facts.
use crate::unit_creation::{UnitValidationCreation, ValidationFailure};
use crate::{DefinitionControl, ExprId, ExprKind, ExprNode, ExprRoot};
use novarocks_scalar_types::{
    CompileCheckpoints, ControlShape, EvaluationDemand, EvaluationRegionId, ExpressionControlFlow,
    ExpressionControlFlowError, ExpressionDefinitionMembership, ExpressionEffectContext,
    ExpressionEvaluationRegion, ExpressionInvocation, ExpressionUseId, RegionGuard,
    control_argument_semantics,
};
use std::collections::BTreeMap;

struct Membership<'a>(&'a [ExprNode]);
impl ExpressionDefinitionMembership<ExprId> for Membership<'_> {
    fn contains_definition(&self, id: ExprId) -> bool {
        self.0
            .get(id.get() as usize)
            .is_some_and(|node| node.id == id)
    }
}
pub(crate) struct DerivedControl {
    pub(crate) flow: ExpressionControlFlow<ExprId>,
    pub(crate) root_uses: Box<[ExpressionUseId]>,
}
struct Author<'s, 'w, 'c, 'a, 'scope, H> {
    definitions: &'s [ExprNode],
    controls: &'s BTreeMap<ExprId, DefinitionControl>,
    work: &'w mut CompileCheckpoints<'c>,
    creation: &'a mut UnitValidationCreation<'scope, H>,
    regions: Vec<ExpressionEvaluationRegion>,
    uses: Vec<ExpressionInvocation<ExprId>>,
}
fn next_id(count: usize) -> Result<u32, ExpressionControlFlowError> {
    u32::try_from(count).map_err(|_| ExpressionControlFlowError::TooManyItems)
}
impl<'s, H> Author<'s, '_, '_, '_, '_, H> {
    fn region(
        &mut self,
        parent: Option<EvaluationRegionId>,
        guard: Option<RegionGuard>,
    ) -> Result<EvaluationRegionId, ValidationFailure<'s, H>> {
        let id = EvaluationRegionId::new(next_id(self.regions.len())?);
        self.creation.reserve_push(&mut self.regions, self.work)?;
        self.regions
            .push(ExpressionEvaluationRegion { id, parent, guard });
        self.work.step()?;
        Ok(id)
    }
    // The expansion follows the expression itself, which has no depth bound.
    #[recursive::recursive]
    fn invocation(
        &mut self,
        definition: ExprId,
        region: EvaluationRegionId,
        demand: EvaluationDemand,
    ) -> Result<ExpressionUseId, ValidationFailure<'s, H>> {
        self.work.step()?;
        let node = self
            .definitions
            .get(definition.get() as usize)
            .ok_or_else(|| {
                ValidationFailure::invalid(
                    Some(definition),
                    None,
                    "invocation definition is absent",
                )
            })?;
        self.work.step()?;
        let shape = if let Some(shape) = node.kind.intrinsic_control_shape()? {
            shape
        } else {
            let facts = self.controls.get(&definition).ok_or_else(|| {
                ValidationFailure::invalid(
                    Some(definition),
                    None,
                    "invoked function lacks authenticated definition control",
                )
            })?;
            if !matches!(node.kind, ExprKind::FunctionCall { .. }) {
                return Err(ValidationFailure::invalid(
                    Some(definition),
                    None,
                    "definition control names a non-call",
                ));
            }
            facts.shape
        };
        let id = ExpressionUseId::new(next_id(self.uses.len())?);
        self.creation.reserve_push(&mut self.uses, self.work)?;
        self.uses.push(ExpressionInvocation {
            context: ExpressionEffectContext {
                use_id: id,
                region,
                demand,
            },
            definition,
            control: shape,
            arguments: Box::default(),
        });
        self.work.step()?;
        let mut children = Vec::new();
        if !matches!(shape, ControlShape::TypeOnly | ControlShape::NoArguments) {
            node.kind.invocation_references_observed(|child| {
                self.work.step()?;
                self.creation.reserve_push(&mut children, self.work)?;
                children.push(child);
                Ok::<_, ValidationFailure<'s, H>>(())
            })?;
        }
        let mut arguments = Vec::new();
        self.creation
            .reserve_retained(&mut arguments, children.len(), self.work)?;
        for (ordinal, child) in children.iter().enumerate() {
            let (child_demand, guard) =
                control_argument_semantics(shape, children.len(), ordinal, demand)?;
            let child_region = if let Some(kind) = guard {
                self.region(Some(region), Some(RegionGuard { owner: id, kind }))?
            } else {
                region
            };
            let child_use = self.invocation(*child, child_region, child_demand)?;
            arguments.push(child_use);
            self.work.step()?;
        }
        self.uses[id.get() as usize].arguments =
            self.creation.boxed_retained(arguments, self.work)?;
        self.work.step()?;
        Ok(id)
    }
}
/// The single expansion author accepts either no creator or the enclosing
/// caller's actual scopes. Input definitions/facts remain borrowed sources.
pub(crate) fn derive_created_in<'source, H>(
    definitions: &'source [ExprNode],
    roots: &[ExprRoot],
    controls: &'source BTreeMap<ExprId, DefinitionControl>,
    creation: &mut UnitValidationCreation<'_, H>,
    work: &mut CompileCheckpoints<'_>,
) -> Result<DerivedControl, ValidationFailure<'source, H>> {
    for &id in controls.keys() {
        work.step()?;
        if !definitions
            .get(id.get() as usize)
            .is_some_and(|node| matches!(node.kind, ExprKind::FunctionCall { .. }))
        {
            return Err(ValidationFailure::invalid(
                Some(id),
                None,
                "definition control is not attached to a function definition",
            ));
        }
    }
    let mut author = Author {
        definitions,
        controls,
        work,
        creation,
        regions: Vec::new(),
        uses: Vec::new(),
    };
    let mut root_uses = Vec::new();
    for root in roots {
        let region = author.region(None, None)?;
        let use_id = author.invocation(root.definition, region, root.demand)?;
        author
            .creation
            .reserve_push_retained(&mut root_uses, author.work)?;
        root_uses.push(use_id);
        author.work.step()?;
    }
    let Author { regions, uses, .. } = author;
    let flow = creation.flow(regions, uses, &Membership(definitions), work)?;
    work.flush()?;
    let root_uses = creation.boxed_retained(root_uses, work)?;
    work.flush()?;
    Ok(DerivedControl { flow, root_uses })
}
