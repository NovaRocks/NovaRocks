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

use crate::column_id::ColumnId;
use crate::planner::payload::PlanAssertOneRowNode;
use crate::planner::physical::{PhysicalPlanKind, PhysicalPlanNode, PreExpandKeyedAssertSpec};

pub(crate) fn insert_pre_expand_keyed_assert(
    physical: &mut PhysicalPlanNode,
    keyed_assert: &PreExpandKeyedAssertSpec,
) -> Result<(), String> {
    if keyed_assert.key_columns.is_empty() {
        return Err("DML change-stream keyed assert requires at least one key".to_string());
    }
    if let Some(width)=keyed_assert.partition_key_count && (width==0||width>keyed_assert.key_columns.len()){
        return Err("DML partition keys must be a nonempty prefix of the uniqueness key".into());
    }
    let mut expand_count = 0usize;
    let mut key_column_ids = None;
    let mut applicability_column_id = None;
    validate_pre_expand_keyed_assert_in_node(
        physical,
        keyed_assert,
        &mut expand_count,
        &mut key_column_ids,
        &mut applicability_column_id,
    )?;
    if expand_count != 1 {
        return Err(format!(
            "DML change-stream keyed assert requires exactly one ChangeEventExpand node, found {expand_count}"
        ));
    }
    let key_column_ids = key_column_ids.expect("one validated ChangeEventExpand has keys");
    apply_pre_expand_keyed_assert_in_node(
        physical,
        keyed_assert,
        &key_column_ids,
        applicability_column_id,
    );
    Ok(())
}

fn validate_pre_expand_keyed_assert_in_node(
    node: &PhysicalPlanNode,
    keyed_assert: &PreExpandKeyedAssertSpec,
    expand_count: &mut usize,
    key_column_ids: &mut Option<Vec<ColumnId>>,
    applicability_column_id: &mut Option<ColumnId>,
) -> Result<(), String> {
    for child in &node.children {
        validate_pre_expand_keyed_assert_in_node(
            child,
            keyed_assert,
            expand_count,
            key_column_ids,
            applicability_column_id,
        )?;
    }

    let PhysicalPlanKind::ChangeEventExpand(_) = &node.kind else {
        return Ok(());
    };
    *expand_count += 1;
    let [child] = node.children.as_slice() else {
        return Err(format!(
            "DML change-stream ChangeEventExpand expected one child, got {}",
            node.children.len()
        ));
    };
    *key_column_ids = Some(
        keyed_assert
            .key_columns
            .iter()
            .map(|(ordinal, label)| {
                effective_physical_output_columns(child)
                    .get(*ordinal)
                    .map(|column| column.column_id)
                    .ok_or_else(|| {
                        format!(
                            "DML key {label} at output {ordinal} is outside the match projection"
                        )
                    })
            })
            .collect::<Result<Vec<_>, _>>()?,
    );
    *applicability_column_id = keyed_assert
        .applicability_output_ordinal
        .map(|ordinal| {
            let column = effective_physical_output_columns(child).get(ordinal).ok_or_else(|| {
            format!("DML change-stream applicability output ordinal {ordinal} is outside the child")
        })?;
            if column.value_type.data_type() != &arrow::datatypes::DataType::Boolean {
                return Err("DML change-stream applicability output must be Boolean".to_string());
            }
            Ok(column.column_id)
        })
        .transpose()?;
    Ok(())
}

fn apply_pre_expand_keyed_assert_in_node(
    node: &mut PhysicalPlanNode,
    keyed_assert: &PreExpandKeyedAssertSpec,
    key_column_ids: &[ColumnId],
    applicability_column_id: Option<ColumnId>,
) -> bool {
    for child in &mut node.children {
        if apply_pre_expand_keyed_assert_in_node(
            child,
            keyed_assert,
            key_column_ids,
            applicability_column_id,
        ) {
            return true;
        }
    }

    if !matches!(node.kind, PhysicalPlanKind::ChangeEventExpand(_)) {
        return false;
    }
    let child = node.children.pop().expect("validated single child");
    let output_columns = child.output_columns.clone();
    let mut assertion = PlanAssertOneRowNode::per_key_at_most_one(
                "DML change-stream matched row uniqueness",
                key_column_ids.to_vec(),
                keyed_assert
                    .key_columns
                    .iter()
                    .map(|(_, label)| label.clone())
                    .collect(),
                keyed_assert.message_prefix.clone(),
                applicability_column_id,
            )
            .with_declared_violation(keyed_assert.declared_violation);
    assertion.partition_keys=keyed_assert.partition_key_count.map(|width| key_column_ids[..width].to_vec());
    node.children.push(PhysicalPlanNode {
        kind: PhysicalPlanKind::AssertOneRow(assertion),
        children: vec![child],
        output_columns,
        stats: node.stats.clone(),
        probe_runtime_filters: vec![],
    });
    true
}

fn effective_physical_output_columns(node: &PhysicalPlanNode) -> &[crate::analysis::OutputColumn] {
    // Bridge 2a intentionally keeps Sort's materialized child contract on the
    // generic node while the payload carries its visible reordered/pruned
    // Output. The Sort lowering follows the payload when it is non-empty
    // and treats an empty payload as passthrough. Other physical payload output
    // fields currently mirror the generic node contract at this boundary.
    match &node.kind {
        PhysicalPlanKind::Sort(sort) if !sort.output_columns.is_empty() => &sort.output_columns,
        _ => &node.output_columns,
    }
}
