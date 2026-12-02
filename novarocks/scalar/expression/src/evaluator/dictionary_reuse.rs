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

//! Prove that selected rows of a local expression occurrence depend on one
//! dictionary input coordinate and the frozen evaluation environment.

use super::{Work, internal, mapped::StringDictionary, scalar_invocation::PreparedCall};
use crate::{CompiledExprSet, ScopeLayout, StaticExprKind};
use novarocks_expression_types::{ExprId, RootScope};
use novarocks_functions::{KernelFailure, PreparedPureKernel};
use novarocks_type_contract::{ControlShape, ExpressionUseId};
use std::collections::BTreeMap;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) struct DictionaryDependency {
    pub(super) input_ordinal: usize,
    pub(super) may_raise_row_error: bool,
}

#[derive(Clone, Copy)]
enum Source {
    Constant,
    Input(usize),
    Unproved,
}

impl Source {
    fn join(self, other: Self) -> Self {
        match (self, other) {
            (Self::Constant, source) | (source, Self::Constant) => source,
            (Self::Input(left), Self::Input(right)) if left == right => Self::Input(left),
            _ => Self::Unproved,
        }
    }
}

#[derive(Clone, Copy)]
struct Proof {
    source: Source,
    may_raise_row_error: bool,
}

impl Proof {
    const CONSTANT: Self = Self {
        source: Source::Constant,
        may_raise_row_error: false,
    };
    const UNPROVED: Self = Self {
        source: Source::Unproved,
        may_raise_row_error: false,
    };

    fn join(self, other: Self) -> Self {
        Self {
            source: self.source.join(other.source),
            may_raise_row_error: self.may_raise_row_error || other.may_raise_row_error,
        }
    }
}

enum Visit {
    Enter(ExpressionUseId),
    Finish(ExpressionUseId),
    Bind(ExprId, ExpressionUseId),
    Unbind(ExprId),
}

/// Walk the checked occurrence tree, respecting the same lexical initializer
/// and body edges as evaluation. A control region may contain an eligible use
/// even if its owning invocation cannot itself be narrowed.
pub(super) fn classify(
    program: &CompiledExprSet,
    root: ExpressionUseId,
    input_scope: RootScope,
    work: &mut Work<'_, '_, impl Sized>,
) -> Result<BTreeMap<ExpressionUseId, DictionaryDependency>, KernelFailure> {
    let uses = program.control_flow().uses();
    let mut bindings = BTreeMap::<ExprId, Proof>::new();
    let mut proofs = BTreeMap::<ExpressionUseId, Proof>::new();
    let mut eligible = BTreeMap::new();
    let mut pending = vec![Visit::Enter(root)];

    while let Some(visit) = pending.pop() {
        work.step()?;
        let (occurrence, entering) = match visit {
            Visit::Enter(id) => (id, true),
            Visit::Finish(id) => (id, false),
            Visit::Bind(binder, initializer) => {
                let initialization = proofs[&initializer];
                // A local read only runs for successful initializer rows.
                bindings.insert(
                    binder,
                    Proof {
                        may_raise_row_error: false,
                        ..initialization
                    },
                );
                continue;
            }
            Visit::Unbind(binder) => {
                bindings.remove(&binder);
                continue;
            }
        };
        let invocation = &uses[&occurrence];
        let node = program
            .definitions()
            .node(invocation.definition)
            .ok_or_else(|| internal("checked dictionary occurrence has no definition"))?;
        if entering {
            pending.push(Visit::Finish(occurrence));
            if let StaticExprKind::Let { binder, .. } = node.kind() {
                let [initializer, body] = invocation.arguments.as_ref() else {
                    return Err(internal(
                        "checked dictionary Let has no initializer or body",
                    ));
                };
                pending.push(Visit::Unbind(*binder));
                pending.push(Visit::Enter(*body));
                pending.push(Visit::Bind(*binder, *initializer));
                pending.push(Visit::Enter(*initializer));
            } else {
                for &child in invocation.arguments.iter().rev() {
                    pending.push(Visit::Enter(child));
                    work.step()?;
                }
            }
            continue;
        }

        let proof = match node.kind() {
            StaticExprKind::Constant(_) => Proof::CONSTANT,
            StaticExprKind::Input => program
                .input(occurrence)
                .filter(|binding| binding.scope == input_scope)
                .map_or(Proof::UNPROVED, |binding| Proof {
                    source: Source::Input(binding.ordinal as usize),
                    may_raise_row_error: false,
                }),
            StaticExprKind::LocalValue { binder } => {
                bindings.get(binder).copied().unwrap_or(Proof::UNPROVED)
            }
            kind => {
                if let Some(own) = occurrence_proof(program, occurrence, invocation.control, kind)?
                {
                    let mut proof = Proof {
                        source: Source::Constant,
                        may_raise_row_error: own,
                    };
                    for child in &invocation.arguments {
                        proof = proof.join(proofs[child]);
                        work.step()?;
                    }
                    if let Source::Input(input_ordinal) = proof.source {
                        eligible.insert(
                            occurrence,
                            DictionaryDependency {
                                input_ordinal,
                                may_raise_row_error: proof.may_raise_row_error,
                            },
                        );
                    }
                    proof
                } else {
                    Proof::UNPROVED
                }
            }
        };
        proofs.insert(occurrence, proof);
    }
    Ok(eligible)
}

fn occurrence_proof(
    program: &CompiledExprSet,
    occurrence: ExpressionUseId,
    control: ControlShape,
    kind: &StaticExprKind,
) -> Result<Option<bool>, KernelFailure> {
    let installed_row_proof = match kind {
        StaticExprKind::Let { .. }
        | StaticExprKind::NaryAnd { .. }
        | StaticExprKind::NaryOr { .. }
        | StaticExprKind::IsNull(_)
        | StaticExprKind::IsNotNull(_) => true,
        // Searched CASE uses row-local Boolean guards with no comparison
        // owner. The simple CASE comparison requires a separate proof.
        StaticExprKind::Case { .. } => {
            matches!(control, ControlShape::Case { simple: false, .. })
        }
        StaticExprKind::PreparedCast { .. } => program
            .recipes()
            .cast(occurrence)
            .is_some_and(|recipe| recipe.is_identity()),
        StaticExprKind::BoundCall { .. } => {
            let call = program
                .calls()
                .get(&occurrence)
                .ok_or_else(|| internal("dictionary occurrence has no installed call"))?;
            match call.prepared() {
                PreparedPureKernel::Scalar(kernel) => {
                    PreparedCall::Kernel(kernel).permits_selected_row_reuse()
                }
                PreparedPureKernel::ControlIntrinsic(_) => {
                    matches!(control, ControlShape::If | ControlShape::Coalesce)
                }
                // In particular, TRY must not cache the NULL which masks a
                // failing child key. SQL/JSON and higher-order owners still
                // decide where each child is demanded.
                _ => false,
            }
        }
        _ => false,
    };
    if !installed_row_proof {
        return Ok(None);
    }
    let invocation = &program.control_flow().uses()[&occurrence];
    let effects = program.effects()[&occurrence]
        .for_use(invocation.context)
        .map_err(|_| internal("dictionary occurrence has mismatched scoped effects"))?;
    Ok(effects
        .permits_same_row_kernel_replay()
        .then_some(effects.may_raise_row_error))
}

/// Read the same original coordinate as Slot initialization, before any
/// projection of the demanded bottom values.
pub(super) fn from_input<'a>(
    input: super::input_source::FrameInput<'a>,
    layout: &ScopeLayout,
    ordinal: usize,
) -> Result<Option<StringDictionary<'a>>, KernelFailure> {
    let Some(array) = input.original_column(ordinal) else {
        return Ok(None);
    };
    let declared = layout
        .ordinal_type(ordinal)
        .ok_or_else(|| internal("dictionary input has no declared ordinal"))?;
    StringDictionary::from_array(declared.data_type(), array)
}
