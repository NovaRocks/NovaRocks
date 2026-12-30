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

//! A keyed write consumes one event per chosen action. The original key and
//! clause ordinal remain independent of the new target values.

use super::{
    DmlMatchLayout, DmlMergeClause, build_change_expand, clone_scalar_arena,
    max_physical_column_id, merge_action_predicate, nullable_change_value, output_expr,
    project_merge_assertion_applicability,
};
use crate::analysis::{LiteralValue, OutputColumn};
use crate::column_id::ColumnId;
use crate::compiler::{SqlCompileError, SqlFunctionCatalog};
use crate::optimizer::{
    OptimizedOperatorNode,
    operator::{ChangeEventOutputExpr, ChangeEventSpec},
    scalar::{HashableLiteral, ScalarNode},
};
use arrow::datatypes::DataType;
use novarocks_catalog_types::schema::ColumnDef;
use novarocks_connector_types::ConnectorRowMutationEffect as Effect;
use novarocks_scalar_types::{CompilePhase, FunctionValueType, PureCompileControl};

pub(super) fn expand(
    tree: OptimizedOperatorNode,
    targets: &[ColumnDef],
    keys: usize,
    clauses: Vec<DmlMergeClause>,
    control: &dyn PureCompileControl,
    layout: DmlMatchLayout,
    functions: &dyn SqlFunctionCatalog,
) -> Result<(OptimizedOperatorNode, Option<usize>), SqlCompileError> {
    control.checkpoint(CompilePhase::Validate, 0)?;
    if keys == 0 || clauses.is_empty() || (layout.action.is_none() && clauses.len() != 1) {
        return Err("Keyed mutation requires an old key and an unambiguous action".into());
    }
    let mut arena = clone_scalar_arena(&tree, "Keyed mutation")?;
    let (child, applicability) = if layout.action.is_some() {
        // Primary keys are non-null. The source side of the LEFT JOIN can
        // lack a target, so only a non-null first key enters the assertion.
        let (child, ordinal) = project_merge_assertion_applicability(tree, &mut arena, 0, control)?;
        (child, Some(ordinal))
    } else {
        (tree, None)
    };
    let old_keys = child
        .output_columns
        .get(..keys)
        .ok_or("Incomplete old key projection")?;
    let mut next = max_physical_column_id(&child);
    let mut allocate = |name: String, value_type: FunctionValueType, is_internal: bool| {
        next = next
            .checked_add(1)
            .ok_or("Keyed mutation output column id exhausted")?;
        Ok::<_, SqlCompileError>(OutputColumn {
            column_id: ColumnId(next),
            name,
            value_type,
            is_internal,
        })
    };
    let mut outputs = Vec::new();
    for target in targets {
        outputs.push(allocate(
            target.name.clone(),
            nullable_change_value(target, control)?,
            false,
        )?);
    }
    for key in old_keys {
        control.checkpoint(CompilePhase::Validate, 1)?;
        let ty = key
            .value_type
            .with_nullable(true)
            .map_err(|e| super::final_lowering_error(e.into()))?;
        outputs.push(allocate(key.name.clone(), ty, true)?);
    }
    let mut action_name = "__nr_clause".to_owned();
    while outputs
        .iter()
        .any(|column| column.name.eq_ignore_ascii_case(&action_name))
    {
        action_name.push('_');
    }
    let clause_type = FunctionValueType::new(DataType::Int64, false);
    let action = allocate(
        action_name,
        FunctionValueType::new(DataType::Int64, true),
        true,
    )?;
    let effect = allocate(
        crate::common::change_stream::ROW_MUTATION_EFFECT_COLUMN.to_owned(),
        FunctionValueType::new(DataType::Int8, false),
        true,
    )?;
    let mut events = Vec::with_capacity(clauses.len());
    for (index, clause) in clauses.into_iter().enumerate() {
        control.checkpoint(CompilePhase::Validate, 1)?;
        let ordinal =
            i64::try_from(index + 1).map_err(|_| "Keyed mutation clause ordinal overflow")?;
        let predicate = layout
            .action
            .map(|selected| {
                merge_action_predicate(
                    &mut arena,
                    &child.output_columns,
                    selected,
                    ordinal,
                    control,
                    functions,
                )
            })
            .transpose()?;
        let mut assignments = Vec::new();
        // An omitted global target slot is NULL. UPDATE binds exactly its
        // assigned slots, whereas INSERT has already been expanded to a row.
        let mut assign = |target: usize, source: usize| -> Result<(), SqlCompileError> {
            let output = outputs[..targets.len()]
                .get(target)
                .ok_or("Keyed mutation assignment is outside its target")?;
            assignments.push(output_expr(
                &mut arena,
                &child.output_columns,
                source,
                "Keyed mutation value",
                output.column_id,
                control,
            )?);
            Ok(())
        };
        if layout.action.is_none() && clause.effect == Effect::Replace {
            for (target, column) in layout.columns.iter().enumerate() {
                if let Some(source) = column.update {
                    assign(target, source)?;
                }
            }
        } else {
            for (target, source) in clause.values {
                assign(target, source)?;
            }
        }
        if clause.effect != Effect::Insert {
            for (source, output) in outputs[targets.len()..].iter().enumerate() {
                assignments.push(output_expr(
                    &mut arena,
                    &child.output_columns,
                    source,
                    "Keyed mutation old key",
                    output.column_id,
                    control,
                )?);
            }
        }
        assignments.push(ChangeEventOutputExpr {
            output_column_id: action.column_id,
            expr: Some(arena.intern_observed(
                ScalarNode::Literal(HashableLiteral(LiteralValue::Int(ordinal))),
                clause_type.clone(),
                control,
            )?),
            write_input: None,
        });
        events.push(ChangeEventSpec {
            predicate,
            effect: clause.effect,
            assignments,
        });
    }
    let effect_column = effect.column_id;
    outputs.extend([action, effect]);
    let producer = build_change_expand(child, arena, outputs, effect_column, events)
        .map_err(SqlCompileError::Compilation)?;
    Ok((producer, applicability))
}
