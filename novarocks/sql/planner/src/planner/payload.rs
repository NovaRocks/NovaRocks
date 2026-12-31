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

//! Stage-neutral leaf payloads shared by logical and physical planner IR.

use std::sync::Arc;

use arrow::datatypes::DataType;

use crate::analysis::{OutputColumn, ProjectItem, SortItem, TypedExpr};
use crate::binding::SqlTableBindingId;
use crate::column_id::ColumnId;
use crate::common::SqlTopNType;
use crate::planner::table::TableDef;

/// SQL-optimizer identity of one pre-rewrite scan occurrence.
///
/// The anchor column is allocated uniquely for that scan by one planning
/// session, so two aliases of the same binding remain distinct.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct SqlScanOccurrence {
    binding: SqlTableBindingId,
    anchor: ColumnId,
}

impl SqlScanOccurrence {
    pub(crate) fn from_scan(
        binding: SqlTableBindingId,
        columns: &[crate::common::OutputColumn],
    ) -> Option<Self> {
        let anchor = columns.iter().map(|column| column.column_id).min()?;
        (anchor != ColumnId::UNSET).then_some(Self { binding, anchor })
    }

    pub const fn binding(self) -> SqlTableBindingId {
        self.binding
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct MvRewriteInputSelection {
    occurrence: SqlScanOccurrence,
    definition_occurrence_id: crate::compiler::SqlMvRelationOccurrenceId,
}

impl MvRewriteInputSelection {
    pub(crate) const fn occurrence(self) -> SqlScanOccurrence {
        self.occurrence
    }

    #[cfg(test)]
    pub const fn binding(self) -> SqlTableBindingId {
        self.occurrence.binding()
    }

    pub const fn definition_occurrence_id(self) -> crate::compiler::SqlMvRelationOccurrenceId {
        self.definition_occurrence_id
    }
}

/// Opaque evidence emitted only when the optimizer actually selects one MV
/// candidate. Public consumers may inspect the selected facts but cannot
/// construct or alter this marker.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct MvRewriteSelection {
    name: String,
    publication_id: Option<[u8; 16]>,
    definition_fingerprint: Option<[u8; 32]>,
    definition_revision: Option<[u8; 32]>,
    interpretation_revision: Option<[u8; 32]>,
    publication_provenance: Option<Arc<str>>,
    input_mapping: Vec<MvRewriteInputSelection>,
    publication_inputs: Vec<crate::compiler::SqlMvRewritePublicationInput>,
    publication_target: Option<crate::compiler::SqlMvRewritePublicationRelation>,
}

impl MvRewriteSelection {
    #[cfg(test)]
    pub(crate) fn unverified(name: String) -> Self {
        Self {
            name,
            publication_id: None,
            definition_fingerprint: None,
            definition_revision: None,
            interpretation_revision: None,
            publication_provenance: None,
            input_mapping: Vec::new(),
            publication_inputs: Vec::new(),
            publication_target: None,
        }
    }

    pub(crate) fn selected(
        name: String,
        publication_id: [u8; 16],
        definition_fingerprint: [u8; 32],
        definition_revision: [u8; 32],
        interpretation_revision: [u8; 32],
        publication_provenance: Arc<str>,
        input_mapping: Vec<(
            SqlScanOccurrence,
            crate::compiler::SqlMvRelationOccurrenceId,
        )>,
        publication_inputs: Vec<crate::compiler::SqlMvRewritePublicationInput>,
        publication_target: crate::compiler::SqlMvRewritePublicationRelation,
    ) -> Self {
        Self {
            name,
            publication_id: Some(publication_id),
            definition_fingerprint: Some(definition_fingerprint),
            definition_revision: Some(definition_revision),
            interpretation_revision: Some(interpretation_revision),
            publication_provenance: Some(publication_provenance),
            input_mapping: input_mapping
                .into_iter()
                .map(
                    |(occurrence, definition_occurrence_id)| MvRewriteInputSelection {
                        occurrence,
                        definition_occurrence_id,
                    },
                )
                .collect(),
            publication_inputs,
            publication_target: Some(publication_target),
        }
    }

    pub fn name(&self) -> &str {
        &self.name
    }

    pub(crate) const fn publication_id(&self) -> Option<[u8; 16]> {
        self.publication_id
    }

    pub(crate) const fn definition_fingerprint(&self) -> Option<[u8; 32]> {
        self.definition_fingerprint
    }

    pub(crate) const fn definition_revision(&self) -> Option<[u8; 32]> {
        self.definition_revision
    }

    pub(crate) const fn interpretation_revision(&self) -> Option<[u8; 32]> {
        self.interpretation_revision
    }

    pub(crate) fn publication_provenance(&self) -> Option<&str> {
        self.publication_provenance.as_deref()
    }

    pub(crate) fn input_mapping(&self) -> &[MvRewriteInputSelection] {
        &self.input_mapping
    }

    pub(crate) fn publication_inputs(&self) -> &[crate::compiler::SqlMvRewritePublicationInput] {
        &self.publication_inputs
    }

    pub(crate) fn publication_target(
        &self,
    ) -> Option<&crate::compiler::SqlMvRewritePublicationRelation> {
        self.publication_target.as_ref()
    }
}

impl std::ops::Deref for MvRewriteSelection {
    type Target = str;

    fn deref(&self) -> &Self::Target {
        self.name()
    }
}

impl std::fmt::Display for MvRewriteSelection {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(self.name())
    }
}

#[allow(dead_code)]
#[derive(Clone, Debug)]
pub struct PlanScanNode {
    pub database: String,
    pub table: TableDef,
    pub alias: Option<String>,
    pub columns: Vec<OutputColumn>,
    pub predicates: Vec<TypedExpr>,
    pub required_columns: Option<Vec<ColumnId>>,
    pub mv_rewritten_from: Option<MvRewriteSelection>,
}

#[allow(dead_code)]
#[derive(Clone, Debug)]
pub(crate) struct PlanFilterNode {
    pub predicate: TypedExpr,
}

#[allow(dead_code)]
#[derive(Clone, Debug)]
pub(crate) struct PlanProjectNode {
    pub items: Vec<ProjectItem>,
    pub output_qualifier: Option<String>,
}

#[allow(dead_code)]
#[derive(Clone, Debug)]
pub(crate) struct PlanSortNode {
    /// Distinguishes a window's ordering requirement (even for empty P)
    /// from a semantic ORDER BY that survives local planning.
    pub for_window: bool,
    pub items: Vec<SortItem>,
    pub analytic_partition_by: Vec<TypedExpr>,
    pub output_columns: Vec<OutputColumn>,
    pub offset: Option<i64>,
    pub partition_limit: Option<usize>,
    pub topn_type: Option<SqlTopNType>,
    /// The selected plan lets every producer sort its own rows. Only the
    /// physical form of a global sort sets it.
    pub distributed: bool,
}

#[allow(dead_code)]
#[derive(Clone, Debug)]
pub(crate) struct PlanLimitNode {
    pub requires_order: bool,
    pub limit: Option<i64>,
    /// The limit also keeps every row equal to its last row. The input is the
    /// Sort whose keys define that equality.
    pub with_ties: bool,
    pub offset: Option<i64>,
}

#[allow(dead_code)]
#[derive(Clone, Debug)]
pub(crate) struct PlanValuesNode {
    pub rows: Vec<Vec<TypedExpr>>,
    pub columns: Vec<OutputColumn>,
}

#[allow(dead_code)]
#[derive(Clone, Debug)]
pub(crate) struct PlanRepeatNode {
    pub repeat_column_ref_list: Vec<Vec<String>>,
    pub repeat_column_ref_ids: Vec<Vec<ColumnId>>,
    pub all_rollup_columns: Vec<String>,
    pub all_rollup_column_ids: Vec<ColumnId>,
    pub grouping_key_aliases: Vec<(String, String)>,
    pub grouping_fn_args: Vec<(String, Vec<String>)>,
    pub grouping_fn_arg_ids: Vec<Vec<ColumnId>>,
    pub grouping_fn_ids: Vec<(String, ColumnId)>,
    pub virtual_tuple_id: Option<i32>,
}

#[allow(dead_code)]
#[derive(Clone, Debug)]
pub(crate) struct PlanWindowNode {
    pub planning: WindowPlanning,
    pub local: Option<Box<crate::planner::physical::LocalWindowPlan>>,
    /// The immediate Sort was introduced for this group, not reused
    /// from an independently ordered input.
    pub owns_sort: bool,
    pub window_exprs: Vec<WindowExpr>,
    pub output_columns: Vec<OutputColumn>,
}

/// Finds the matches of one row pattern in each ordered partition.
#[derive(Clone, Debug)]
pub(crate) struct PlanRowPatternNode {
    pub spec: crate::common::TypedRowPattern,
    /// Partition columns that decide which instance receives a row.
    pub effective_keys: Vec<ColumnId>,
    pub local: Option<Box<crate::planner::physical::LocalWindowPlan>>,
    /// Input columns of the first matched row, then the measures.
    pub output_columns: Vec<OutputColumn>,
}

#[allow(dead_code)]
#[derive(Clone, Debug)]
pub(crate) struct PlanGenerateSeriesNode {
    pub start: i64,
    pub end: i64,
    pub step: i64,
    pub column_name: String,
    pub alias: Option<String>,
    pub output_column_id: ColumnId,
}

#[allow(dead_code)]
#[derive(Clone, Debug)]
pub(crate) struct PlanTableFunctionNode {
    pub function_name: String,
    pub args: Vec<TypedExpr>,
    pub binding: crate::binding::SqlFunctionBinding,
    pub output_columns: Vec<OutputColumn>,
    pub alias: Option<String>,
    pub ordinality: Option<ColumnId>,
    pub is_left_join: bool,
}

#[allow(dead_code)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PlanRowCountAssertion {
    /// A scalar subquery permits at most one row and owns a distinct SQL error.
    ScalarSubquery,
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
}

#[allow(dead_code)]
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct PlanAssertOneRowNode {
    pub recursion_probe_depth: Option<std::num::NonZeroU32>,
    pub declared_violation: Option<novarocks_failure_types::FailureReason>,
    pub subquery_text: String,
    pub desired_num_rows: Option<i64>,
    pub assertion: PlanRowCountAssertion,
    pub group_key_column_ids: Vec<ColumnId>,
    pub partition_keys: Option<Vec<ColumnId>>,
    pub group_key_labels: Vec<String>,
    pub keyed_message_prefix: Option<String>,
    /// Exact identity of the already materialized Boolean applicability mask.
    pub applicability_column_id: Option<ColumnId>,
}

impl PlanAssertOneRowNode {
    pub(crate) fn recursion_probe(max_depth: std::num::NonZeroU32) -> Self {
        Self {
            recursion_probe_depth: Some(max_depth),
            declared_violation: None,
            subquery_text: String::new(),
            desired_num_rows: Some(0),
            assertion: PlanRowCountAssertion::Eq,
            group_key_column_ids: Vec::new(),
            partition_keys: None,
            group_key_labels: Vec::new(),
            keyed_message_prefix: None,
            applicability_column_id: None,
        }
    }

    pub(crate) fn with_declared_violation(
        mut self,
        reason: Option<novarocks_failure_types::FailureReason>,
    ) -> Self {
        self.declared_violation = reason;
        self
    }
    pub(crate) fn global_at_most_one(subquery_text: impl Into<String>) -> Self {
        Self {
            recursion_probe_depth: None,
            declared_violation: None,
            subquery_text: subquery_text.into(),
            desired_num_rows: Some(1),
            assertion: PlanRowCountAssertion::ScalarSubquery,
            group_key_column_ids: Vec::new(),
            partition_keys: None,
            group_key_labels: Vec::new(),
            keyed_message_prefix: None,
            applicability_column_id: None,
        }
    }

    pub(crate) fn per_key_at_most_one(
        subquery_text: impl Into<String>,
        group_key_column_ids: Vec<ColumnId>,
        group_key_labels: Vec<String>,
        keyed_message_prefix: impl Into<String>,
        applicability_column_id: Option<ColumnId>,
    ) -> Self {
        Self {
            recursion_probe_depth: None,
            declared_violation: None,
            subquery_text: subquery_text.into(),
            desired_num_rows: Some(1),
            assertion: PlanRowCountAssertion::Le,
            group_key_column_ids,
            partition_keys: None,
            group_key_labels,
            keyed_message_prefix: Some(keyed_message_prefix.into()),
            applicability_column_id,
        }
    }
}

#[allow(dead_code)]
#[derive(Clone, Debug)]
pub(crate) struct PlanCTEAnchorNode {
    pub cte_id: crate::analysis::cte::CteId,
}

#[allow(dead_code)]
#[derive(Clone, Debug)]
pub(crate) struct PlanCTEProduceNode {
    pub cte_id: crate::analysis::cte::CteId,
    pub output_columns: Vec<crate::analysis::OutputColumn>,
}

#[allow(dead_code)]
#[derive(Clone, Debug)]
pub(crate) struct PlanCTEConsumeNode {
    pub cte_id: crate::analysis::cte::CteId,
    pub alias: String,
    pub output_columns: Vec<crate::analysis::OutputColumn>,
    pub producer_column_ids: Vec<crate::column_id::ColumnId>,
}

/// Shared across the logical and physical bridges. The first original result
/// identifies the SELECT even if pruning later removes that call.
#[derive(Clone, Debug, Default, PartialEq)]
pub(crate) struct WindowPlanning {
    pub layer: Option<ColumnId>,
    pub unordered_row_number: bool,
    pub row_number_limit: Option<std::num::NonZeroU64>,
    pub effective_keys: Vec<ColumnId>,
    /// Keys that follow this window's own order because a later window of the
    /// same SELECT needs them. They never change peers or frames.
    pub shared_order: Vec<crate::optimizer::property::SortKey>,
}

/// A single window function expression with its OVER specification.
#[derive(Clone, Debug)]
pub(crate) struct WindowExpr {
    pub name: String,
    pub args: Vec<TypedExpr>,
    pub distinct: bool,
    pub binding: crate::binding::SqlFunctionBinding,
    pub function_order_by: Vec<SortItem>,
    pub aggregate_binding: Option<crate::binding::SqlFunctionBinding>,
    pub partition_by: Vec<TypedExpr>,
    pub order_by: Vec<SortItem>,
    pub window_frame: Option<crate::analysis::WindowFrame>,
    pub result_type: DataType,
    /// Display label only (EXPLAIN / output schema). Identity is now
    /// `output_column_id`. (G1: `output_name` downgraded from a binding key.)
    pub output_name: String,
    /// G1: globally-unique id of this window function's output column.
    /// TODO(G1 P2/P3): remove this allow once parent Project/window references
    /// are rebound by id and downstream binding consumes the populated field.
    #[allow(dead_code)]
    pub output_column_id: crate::column_id::ColumnId,
    /// `IGNORE NULLS` modifier for value window functions.
    pub ignore_nulls: bool,
}

#[derive(Clone, Debug)]
pub(crate) struct AggregateCall {
    pub name: String,
    pub distinct: bool,
    pub result_type: novarocks_scalar_types::FunctionValueType,
    pub source: crate::binding::AggregateArgumentSource<TypedExpr, SortItem>,
    /// G1: id of THIS aggregate's output column. Planner-created calls are
    /// minted by `collect_aggregates`; rewrite paths should preserve existing
    /// ids or allocate ids for newly-defined aggregate outputs. Fixtures and
    /// transient adapters may use `UNSET` until they become executable
    /// bindings.
    pub output_column_id: crate::column_id::ColumnId,
}
