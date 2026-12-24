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

//! Exact lambda body occurrences and free references in their original flow.

// Design: ADR-0272 (docs/adr/ADR-0272-collection-lambdas-use-bound-body-requests.md)
use super::{ExprCompileError, ExprCompileFailure};
use crate::creation::ProgramCreation;
use novarocks_expression_types::{ExprId, ExprKind, ExprNode, ValueId};
use novarocks_functions::{LambdaBodyContract, LambdaBodyPreparation, ScopedExpressionEffects};
use novarocks_scalar_types::{
    CompileCheckpoints, ControlShape, ExpressionControlFlow, ExpressionInvocation, ExpressionUseId,
};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
enum LambdaCaptureSource {
    Input(ValueId),
    Parameter { lambda: ExprId, ordinal: u32 },
}

#[derive(Debug)]
pub struct CompiledLambdaBody {
    pub body_use: ExpressionUseId,
    pub lambda_definition: ExprId,
    pub contract: Arc<LambdaBodyContract>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum LambdaReuseScope {
    TopLevel,
    Ancestor(ExprId),
}

#[derive(Debug, Default)]
pub(crate) struct CompiledLambdas {
    pub(crate) bodies: BTreeMap<(ExpressionUseId, usize), CompiledLambdaBody>,
    pub(crate) reuse: BTreeMap<ExpressionUseId, LambdaReuseScope>,
}

pub(crate) struct BodyEdge<'a> {
    pub(crate) lambda_definition: ExprId,
    pub(crate) wrapper_use: ExpressionUseId,
    pub(crate) root: &'a ExpressionInvocation<ExprId>,
}

pub(crate) fn body_edge<'a>(
    definition: impl Fn(ExprId) -> Option<&'a ExprNode>,
    flow: &'a ExpressionControlFlow<ExprId>,
    call: &ExpressionInvocation<ExprId>,
    ordinal: usize,
) -> Result<BodyEdge<'a>, &'static str> {
    let wrapper = call
        .arguments
        .get(ordinal)
        .and_then(|id| flow.uses().get(id))
        .ok_or("higher-order call has no actual lambda edge")?;
    let Some(ExprNode {
        id,
        kind: ExprKind::Lambda { body, .. },
        ..
    }) = definition(wrapper.definition)
    else {
        return Err("higher-order call does not own the named lambda wrapper");
    };
    let [body_use] = wrapper.arguments.as_ref() else {
        return Err("lambda wrapper does not have one actual body edge");
    };
    let root = flow
        .uses()
        .get(body_use)
        .ok_or("lambda body use is absent")?;
    if wrapper.control != ControlShape::LambdaBody
        || root.definition != *body
        || definition(*body).is_none_or(|body| body.lambda_scope != Some(*id))
        || root.context.region != wrapper.context.region
        || root.context.demand != wrapper.context.demand
    {
        return Err("lambda wrapper and body differ from the original guarded use");
    }
    Ok(BodyEdge {
        lambda_definition: *id,
        wrapper_use: wrapper.context.use_id,
        root,
    })
}

#[derive(Default)]
struct FreeReferences {
    // Each entry names a caller-owned origin by identity, never by an
    // approximate carrier or a parameter name.
    sources: BTreeSet<LambdaCaptureSource>,
    insertions: usize,
    contains_local: bool,
}
impl FreeReferences {
    fn insert<H>(
        &mut self,
        source: LambdaCaptureSource,
        owner: &mut ProgramCreation<'_, H>,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<(), ExprCompileFailure<H>> {
        work.step()?;
        if !self.sources.contains(&source) {
            owner.before_tree_insert::<ExprCompileError, LambdaCaptureSource, ()>(
                self.insertions,
                work,
            )?;
            self.sources.insert(source);
            self.insertions += 1;
        }
        Ok(())
    }

    fn merge<H>(
        &mut self,
        mut child: Self,
        owner: &mut ProgramCreation<'_, H>,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<(), ExprCompileFailure<H>> {
        if self.sources.len() < child.sources.len() {
            std::mem::swap(self, &mut child);
        }
        self.contains_local |= child.contains_local;
        for source in child.sources {
            self.insert(source, owner, work)?;
        }
        Ok(())
    }

    fn remove_binder(
        &mut self,
        lambda: ExprId,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<(), ExprCompileError> {
        let start = LambdaCaptureSource::Parameter { lambda, ordinal: 0 };
        let end = LambdaCaptureSource::Parameter {
            lambda,
            ordinal: u32::MAX,
        };
        while let Some(source) = self.sources.range(start..=end).next().copied() {
            work.step()?;
            self.sources.remove(&source);
        }
        Ok(())
    }

    fn uses_binder(&self, lambda: ExprId) -> bool {
        let start = LambdaCaptureSource::Parameter { lambda, ordinal: 0 };
        let end = LambdaCaptureSource::Parameter {
            lambda,
            ordinal: u32::MAX,
        };
        self.sources.range(start..=end).next().is_some()
    }
}

/// Postorder folding consumes each reference set once per actual parent. The
/// checked flow prohibits a shared use, even when several uses share a source
/// definition. A nested wrapper subtracts only the binder it introduces.
#[derive(Default)]
pub(crate) struct LexicalReferences {
    pending: BTreeMap<ExpressionUseId, FreeReferences>,
    insertions: usize,
}

impl LexicalReferences {
    pub(crate) fn record<H>(
        &mut self,
        source: &ExprNode,
        invocation: &ExpressionInvocation<ExprId>,
        owner: &mut ProgramCreation<'_, H>,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<(), ExprCompileFailure<H>> {
        let wrapper = matches!(source.kind, ExprKind::Lambda { .. });
        let track_references = source.lambda_scope.is_some() || wrapper;
        let mut references = FreeReferences::default();
        for child in &invocation.arguments {
            if let Some(child) = self.pending.remove(child)
                && track_references
            {
                references.merge(child, owner, work)?;
            }
            if track_references {
                work.step()?;
            }
        }
        if !track_references {
            return Ok(());
        }
        let use_id = invocation.context.use_id;
        match &source.kind {
            ExprKind::Lambda { .. } => references.remove_binder(source.id, work)?,
            ExprKind::Value(novarocks_expression_types::ValueAddress::Input(value)) => {
                references.insert(LambdaCaptureSource::Input(*value), owner, work)?
            }
            ExprKind::Value(novarocks_expression_types::ValueAddress::Local(_)) => {
                references.contains_local = true;
            }
            ExprKind::LambdaParameter { lambda, ordinal } => references.insert(
                LambdaCaptureSource::Parameter {
                    lambda: *lambda,
                    ordinal: *ordinal,
                },
                owner,
                work,
            )?,
            _ => {}
        }
        if !references.sources.is_empty() || references.contains_local {
            owner.before_tree_insert::<ExprCompileError, ExpressionUseId, FreeReferences>(
                self.insertions,
                work,
            )?;
            self.pending.insert(use_id, references);
            self.insertions += 1;
        }
        Ok(())
    }

    pub(crate) fn reuse_scope<'a>(
        &self,
        source: &ExprNode,
        use_id: ExpressionUseId,
        effects: ScopedExpressionEffects,
        definition: impl Fn(ExprId) -> Option<&'a ExprNode>,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<Option<LambdaReuseScope>, ExprCompileError> {
        let Some(current) = source.lambda_scope else {
            return Ok(None);
        };
        // Direct sources already borrow their backing. Demand is unchanged;
        // reuse applies only to the same source row in its lexical scope.
        if matches!(
            source.kind,
            ExprKind::Lambda { .. }
                | ExprKind::LambdaParameter { .. }
                | ExprKind::Value(_)
                | ExprKind::Constant(_)
        ) || !effects
            .for_use(effects.context())?
            .permits_same_row_kernel_replay()
        {
            return Ok(None);
        }
        let references = self.pending.get(&use_id);
        if references.is_some_and(|refs| refs.contains_local) {
            // The active Let frame owns these values. A replay in an outer
            // lambda domain has no authority to borrow that activation.
            return Ok(None);
        }
        let mut scope = Some(current);
        while let Some(lambda) = scope {
            work.step()?;
            if references.is_some_and(|refs| refs.uses_binder(lambda)) {
                return Ok((lambda != current).then_some(LambdaReuseScope::Ancestor(lambda)));
            }
            scope = definition(lambda)
                .ok_or(ExprCompileError::Invalid(
                    "actual lexical ancestor is absent",
                ))?
                .lambda_scope;
        }
        Ok(Some(LambdaReuseScope::TopLevel))
    }
}

pub(crate) fn body_preparation(
    edge: &BodyEdge<'_>,
    effects: &BTreeMap<ExpressionUseId, ScopedExpressionEffects>,
    ordinal: usize,
) -> Result<LambdaBodyPreparation, &'static str> {
    let body_context = edge.root.context;
    let body_effects = *effects
        .get(&body_context.use_id)
        .ok_or("actual lambda body effects are absent")?;
    Ok(LambdaBodyPreparation {
        ordinal,
        body_context,
        body_effects,
    })
}
