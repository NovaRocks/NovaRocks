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
use crate::compiler::SqlCompileError;
use crate::planner::table::TableDef;
use novarocks_type_contract::CompileControlError;

/// SQL-optimizer identity of one pre-rewrite scan occurrence.
///
/// The anchor column is allocated uniquely for that scan by one planning
/// session, so two aliases of the same binding remain distinct.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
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

    #[cfg(test)]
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
    #[cfg(test)]
    pub const fn binding(self) -> SqlTableBindingId {
        self.occurrence.binding()
    }

    #[cfg(test)]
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

    #[cfg(test)]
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
pub(crate) struct PlanUnpivotNode {
    pub passthrough_columns: Vec<PlanUnpivotPassthroughColumn>,
    pub value_output_column_id: ColumnId,
    pub literal_output_column_ids: Vec<ColumnId>,
    pub value_mappings: Vec<PlanUnpivotValueMapping>,
    pub output_columns: Vec<OutputColumn>,
    pub max_output_rows: usize,
    pub max_output_bytes: usize,
}

#[allow(dead_code)]
#[derive(Clone, Debug)]
pub(crate) struct PlanUnpivotPassthroughColumn {
    pub input_column_id: ColumnId,
    pub output_column_id: ColumnId,
}

#[allow(dead_code)]
#[derive(Clone, Debug)]
pub(crate) struct PlanUnpivotValueMapping {
    pub input_value_column_id: ColumnId,
    pub constants: Vec<crate::analysis::UnpivotConstant>,
}

#[derive(Debug)]
pub(crate) enum UnpivotValidationError {
    Control(CompileControlError),
    Invalid(SqlCompileError),
}

impl From<CompileControlError> for UnpivotValidationError {
    fn from(error: CompileControlError) -> Self {
        Self::Control(error)
    }
}

impl UnpivotValidationError {
    fn invalid_request(detail: impl Into<String>) -> Self {
        Self::Invalid(SqlCompileError::InvalidRequest(detail.into()))
    }
}

impl From<String> for UnpivotValidationError {
    fn from(detail: String) -> Self {
        Self::Invalid(detail.into())
    }
}

impl From<novarocks_functions::FunctionBindingError> for UnpivotValidationError {
    fn from(error: novarocks_functions::FunctionBindingError) -> Self {
        match error {
            novarocks_functions::FunctionBindingError::Control(error) => Self::Control(error),
            error => Self::Invalid(error.into()),
        }
    }
}

impl From<UnpivotValidationError> for SqlCompileError {
    fn from(error: UnpivotValidationError) -> Self {
        match error {
            UnpivotValidationError::Control(error) => error.into(),
            UnpivotValidationError::Invalid(error) => error,
        }
    }
}

#[cfg(test)]
impl std::fmt::Display for UnpivotValidationError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Control(error) => formatter.write_str(error.detail()),
            Self::Invalid(error) => std::fmt::Display::fmt(error, formatter),
        }
    }
}

impl PlanUnpivotNode {
    #[allow(dead_code)]
    pub(crate) fn try_new(
        input_columns: &[OutputColumn],
        passthrough_columns: Vec<PlanUnpivotPassthroughColumn>,
        value_output_column_id: ColumnId,
        literal_output_column_ids: Vec<ColumnId>,
        value_mappings: Vec<PlanUnpivotValueMapping>,
        output_columns: Vec<OutputColumn>,
        max_output_rows: usize,
        max_output_bytes: usize,
        constant_policy: novarocks_functions::ConstantValidation,
        control: &dyn novarocks_type_contract::PureCompileControl,
    ) -> Result<Self, crate::compiler::SqlCompileError> {
        let node = Self {
            passthrough_columns,
            value_output_column_id,
            literal_output_column_ids,
            value_mappings,
            output_columns,
            max_output_rows,
            max_output_bytes,
        };
        node.validate_against(input_columns, constant_policy, control)?;
        Ok(node)
    }

    pub(crate) fn validate_against(
        &self,
        input_columns: &[OutputColumn],
        constant_policy: novarocks_functions::ConstantValidation,
        control: &dyn novarocks_type_contract::PureCompileControl,
    ) -> Result<(), UnpivotValidationError> {
        use novarocks_type_contract::{CompileCheckpoints, CompilePhase};
        let mut work = CompileCheckpoints::try_new(control, CompilePhase::Validate)?;
        let result = self.validate_unpivot_core(input_columns, constant_policy, &mut work);
        if matches!(&result, Err(UnpivotValidationError::Control(_))) {
            return result;
        }
        work.finish()?;
        result
    }

    fn validate_unpivot_core(
        &self,
        input_columns: &[OutputColumn],
        constant_policy: novarocks_functions::ConstantValidation,
        work: &mut novarocks_type_contract::CompileCheckpoints<'_>,
    ) -> Result<(), UnpivotValidationError> {
        use std::collections::{HashMap, HashSet};

        if self.max_output_rows == 0 {
            return Err(UnpivotValidationError::invalid_request(
                "Unpivot max_output_rows must be greater than zero".to_string(),
            ));
        }
        if self.max_output_bytes == 0 {
            return Err(UnpivotValidationError::invalid_request(
                "Unpivot max_output_bytes must be greater than zero".to_string(),
            ));
        }
        if self.value_mappings.is_empty() {
            return Err(UnpivotValidationError::invalid_request(
                "Unpivot requires at least one value mapping".to_string(),
            ));
        }
        for (mapping_index, mapping) in self.value_mappings.iter().enumerate() {
            work.step()?;
            for (constant_index, constant) in mapping.constants.iter().enumerate() {
                work.step()?;
                match constant {
                    crate::analysis::UnpivotConstant::Scalar(expression) => {
                        work.flush()?;
                        validate_unpivot_scalar_observed(
                            expression,
                            constant_policy,
                            work.control(),
                        )?;
                        work.flush()?;
                        work.step()?;
                    }
                    crate::analysis::UnpivotConstant::Int32List(_) => {}
                    crate::analysis::UnpivotConstant::Utf8Map(entries) => {
                        let mut previous = None;
                        for (entry_index, (key, _)) in entries.iter().enumerate() {
                            work.step()?;
                            if key.is_empty() {
                                return Err(UnpivotValidationError::invalid_request(format!(
                                    "Unpivot mapping {mapping_index} map constant {constant_index} entry {entry_index} has an empty key"
                                )));
                            }
                            if previous.is_some_and(|previous: &str| previous >= key.as_str()) {
                                return Err(UnpivotValidationError::invalid_request(format!(
                                    "Unpivot mapping {mapping_index} map constant {constant_index} keys must be strictly increasing"
                                )));
                            }
                            previous = Some(key.as_str());
                        }
                    }
                }
            }
        }

        work.flush()?;
        let mut input_by_id = HashMap::new();
        input_by_id
            .try_reserve(input_columns.len())
            .map_err(|_| CompileControlError::ResourceExhausted)?;
        for column in input_columns {
            work.step()?;
            if input_by_id.insert(column.column_id, column).is_some() {
                return Err(UnpivotValidationError::invalid_request(format!(
                    "Unpivot input contains duplicate column id {}",
                    column.column_id
                )));
            }
        }
        work.flush()?;
        let mut output_by_id = HashMap::new();
        output_by_id
            .try_reserve(self.output_columns.len())
            .map_err(|_| CompileControlError::ResourceExhausted)?;
        for column in &self.output_columns {
            work.step()?;
            if output_by_id.insert(column.column_id, column).is_some() {
                return Err(UnpivotValidationError::invalid_request(format!(
                    "Unpivot output contains duplicate column id {}",
                    column.column_id
                )));
            }
        }

        work.flush()?;
        let mut assigned_outputs = HashSet::new();
        assigned_outputs
            .try_reserve(self.output_columns.len())
            .map_err(|_| CompileControlError::ResourceExhausted)?;
        for mapping in &self.passthrough_columns {
            work.step()?;
            if !assigned_outputs.insert(mapping.output_column_id) {
                return Err(UnpivotValidationError::invalid_request(format!(
                    "Unpivot output column id {} has multiple producers",
                    mapping.output_column_id
                )));
            }
            let input = input_by_id.get(&mapping.input_column_id).ok_or_else(|| {
                format!(
                    "Unpivot passthrough input column id {} is not produced by its child",
                    mapping.input_column_id
                )
            })?;
            let output = output_by_id.get(&mapping.output_column_id).ok_or_else(|| {
                format!(
                    "Unpivot passthrough output column id {} is missing from output columns",
                    mapping.output_column_id
                )
            })?;
            work.flush()?;
            require_exact_column_shape("passthrough", input, output, work)?;
            work.step()?;
            work.flush()?;
        }

        if !assigned_outputs.insert(self.value_output_column_id) {
            return Err(UnpivotValidationError::invalid_request(format!(
                "Unpivot value output column id {} has multiple producers",
                self.value_output_column_id
            )));
        }
        let value_output = output_by_id
            .get(&self.value_output_column_id)
            .ok_or_else(|| {
                format!(
                    "Unpivot value output column id {} is missing from output columns",
                    self.value_output_column_id
                )
            })?;
        let mut value_nullable = false;
        for (index, mapping) in self.value_mappings.iter().enumerate() {
            work.step()?;
            let input = input_by_id
                .get(&mapping.input_value_column_id)
                .ok_or_else(|| {
                    format!(
                        "Unpivot value mapping {index} input column id {} is not produced by its child",
                        mapping.input_value_column_id
                    )
                })?;
            if !same_unpivot_value_domain_observed(
                &input.value_type,
                &value_output.value_type,
                work,
            )? {
                return Err(UnpivotValidationError::invalid_request(format!(
                    "Unpivot value mapping {index} type mismatch: input {:?}, output {:?}",
                    input.value_type.data_type(),
                    value_output.value_type.data_type()
                )));
            }
            value_nullable |= input.value_type.nullable();
            if mapping.constants.len() != self.literal_output_column_ids.len() {
                return Err(UnpivotValidationError::invalid_request(format!(
                    "Unpivot value mapping {index} literal count mismatch: expected {}, got {}",
                    self.literal_output_column_ids.len(),
                    mapping.constants.len()
                )));
            }
        }
        if value_output.value_type.nullable() != value_nullable {
            return Err(UnpivotValidationError::invalid_request(format!(
                "Unpivot value output column id {} nullability mismatch: expected {}, got {}",
                self.value_output_column_id,
                value_nullable,
                value_output.value_type.nullable()
            )));
        }

        work.flush()?;
        let mut literal_outputs = HashSet::new();
        literal_outputs
            .try_reserve(self.literal_output_column_ids.len())
            .map_err(|_| CompileControlError::ResourceExhausted)?;
        for (literal_index, output_id) in self.literal_output_column_ids.iter().enumerate() {
            work.step()?;
            if !literal_outputs.insert(*output_id) {
                return Err(UnpivotValidationError::invalid_request(format!(
                    "Unpivot has duplicate literal output column id {output_id}"
                )));
            }
            if !assigned_outputs.insert(*output_id) {
                return Err(UnpivotValidationError::invalid_request(format!(
                    "Unpivot output column id {output_id} has multiple producers"
                )));
            }
            let output = output_by_id.get(output_id).ok_or_else(|| {
                format!(
                    "Unpivot literal output column id {output_id} is missing from output columns"
                )
            })?;
            let mut nullable = false;
            for (mapping_index, mapping) in self.value_mappings.iter().enumerate() {
                let constant = &mapping.constants[literal_index];
                work.step()?;
                let same_domain = match constant {
                    crate::analysis::UnpivotConstant::Scalar(expression) => {
                        same_unpivot_value_domain_observed(
                            &expression.value_type,
                            &output.value_type,
                            work,
                        )?
                    }
                    // The collection authority and its legacy closed grammar
                    // remain unchanged in this scalar-only migration.
                    _ => {
                        work.flush()?;
                        let equal = constant.data_type() == *output.value_type.data_type();
                        work.step()?;
                        work.flush()?;
                        equal
                    }
                };
                if !same_domain {
                    return Err(UnpivotValidationError::invalid_request(format!(
                        "Unpivot value mapping {mapping_index} constant {literal_index} type mismatch: constant {:?}, output {:?}",
                        constant.data_type(),
                        output.value_type.data_type()
                    )));
                }
                nullable |= constant.nullable();
            }
            if output.value_type.nullable() != nullable {
                return Err(UnpivotValidationError::invalid_request(format!(
                    "Unpivot literal output column id {output_id} nullability mismatch: expected {nullable}, got {}",
                    output.value_type.nullable()
                )));
            }
        }

        if assigned_outputs.len() != output_by_id.len() {
            work.flush()?;
            let extras = output_by_id
                .keys()
                .filter(|id| !assigned_outputs.contains(id))
                .map(ToString::to_string)
                .collect::<Vec<_>>()
                .join(", ");
            work.step()?;
            work.flush()?;
            return Err(UnpivotValidationError::invalid_request(format!(
                "Unpivot output columns contain unassigned column ids [{extras}]"
            )));
        }
        Ok(())
    }
}

fn validate_unpivot_scalar_observed(
    expression: &TypedExpr,
    policy: novarocks_functions::ConstantValidation,
    control: &dyn novarocks_type_contract::PureCompileControl,
) -> Result<(), UnpivotValidationError> {
    if !matches!(
        expression.kind,
        crate::analysis::ExprKind::Literal(_) | crate::analysis::ExprKind::Constant(_)
    ) {
        return Err(UnpivotValidationError::invalid_request(
            "Unpivot scalar constant is not a syntax or checked constant expression",
        ));
    }
    let argument = crate::analysis::function_argument(expression, policy, control)?;
    if !matches!(
        argument,
        novarocks_functions::FunctionArgument::Value {
            constant: Some(_),
            ..
        }
    ) {
        return Err(UnpivotValidationError::invalid_request(
            "Unpivot scalar constant has no checked value",
        ));
    }
    Ok(())
}

fn same_unpivot_value_domain_observed(
    input: &novarocks_type_contract::FunctionValueType,
    output: &novarocks_type_contract::FunctionValueType,
    work: &mut novarocks_type_contract::CompileCheckpoints<'_>,
) -> Result<bool, UnpivotValidationError> {
    input.same_physical_binding_ignoring_root_nullability_observed(output, || {
        work.step().map_err(UnpivotValidationError::from)
    })
}

fn require_exact_column_shape(
    role: &str,
    input: &OutputColumn,
    output: &OutputColumn,
    work: &mut novarocks_type_contract::CompileCheckpoints<'_>,
) -> Result<(), UnpivotValidationError> {
    if !input
        .value_type
        .exactly_equals_observed::<novarocks_functions::FunctionBindingError>(
            &output.value_type,
            || work.step().map_err(Into::into),
        )?
    {
        Err(UnpivotValidationError::invalid_request(format!(
            "Unpivot {role} column shape mismatch: input id {} is {:?} nullable={}, output id {} is {:?} nullable={}",
            input.column_id,
            input.value_type.data_type(),
            input.value_type.nullable(),
            output.column_id,
            output.value_type.data_type(),
            output.value_type.nullable()
        )))
    } else {
        Ok(())
    }
}

#[cfg(test)]
mod unpivot_tests {
    use super::*;
    use crate::analysis::{ExprKind, LiteralValue};

    fn column(id: u32, name: &str, data_type: DataType, nullable: bool) -> OutputColumn {
        OutputColumn {
            column_id: ColumnId(id),
            name: name.to_string(),
            value_type: novarocks_type_contract::FunctionValueType::new(data_type, nullable),

            is_internal: false,
        }
    }

    fn string_literal(value: &str) -> TypedExpr {
        TypedExpr {
            kind: ExprKind::Literal(LiteralValue::String(value.to_string())),
            value_type: novarocks_type_contract::FunctionValueType::new(DataType::Utf8, false),
        }
    }

    fn valid_node() -> Result<PlanUnpivotNode, crate::compiler::SqlCompileError> {
        PlanUnpivotNode::try_new(
            &[
                column(1, "group", DataType::Utf8, false),
                column(2, "v1", DataType::Int64, true),
                column(3, "v2", DataType::Int64, false),
            ],
            vec![PlanUnpivotPassthroughColumn {
                input_column_id: ColumnId(1),
                output_column_id: ColumnId(11),
            }],
            ColumnId(13),
            vec![ColumnId(12)],
            vec![
                PlanUnpivotValueMapping {
                    input_value_column_id: ColumnId(2),
                    constants: vec![crate::analysis::UnpivotConstant::Scalar(string_literal(
                        "first",
                    ))],
                },
                PlanUnpivotValueMapping {
                    input_value_column_id: ColumnId(3),
                    constants: vec![crate::analysis::UnpivotConstant::Scalar(string_literal(
                        "second",
                    ))],
                },
            ],
            vec![
                column(11, "group", DataType::Utf8, false),
                column(12, "label", DataType::Utf8, false),
                column(13, "value", DataType::Int64, true),
            ],
            1024,
            1024 * 1024,
            crate::constant::test_constant_policy(),
            crate::optimizer::test_optimizer_control(),
        )
    }

    #[test]
    fn validates_typed_unpivot_contract() {
        let node = valid_node().unwrap();
        assert_eq!(node.value_mappings.len(), 2);
    }

    #[test]
    fn rejects_value_type_drift() {
        let error = PlanUnpivotNode::try_new(
            &[column(1, "v", DataType::Int64, false)],
            Vec::new(),
            ColumnId(2),
            Vec::new(),
            vec![PlanUnpivotValueMapping {
                input_value_column_id: ColumnId(1),
                constants: Vec::new(),
            }],
            vec![column(2, "value", DataType::Utf8, false)],
            1,
            1024,
            crate::constant::test_constant_policy(),
            crate::optimizer::test_optimizer_control(),
        )
        .unwrap_err();
        assert!(error.to_string().contains("type mismatch"), "{error}");
    }

    #[test]
    fn rejects_constant_type_drift() {
        let mut node = valid_node().unwrap();
        node.value_mappings[0].constants[0] = crate::analysis::UnpivotConstant::Int32List(vec![1]);
        let input = [
            column(1, "group", DataType::Utf8, false),
            column(2, "v1", DataType::Int64, true),
            column(3, "v2", DataType::Int64, false),
        ];
        let error = node
            .validate_against(
                &input,
                crate::constant::test_constant_policy(),
                crate::optimizer::test_optimizer_control(),
            )
            .unwrap_err();
        assert!(
            error.to_string().contains("constant 0 type mismatch"),
            "{error}"
        );
    }

    #[test]
    fn accepts_4097_mappings_with_three_constants_each() {
        let list_type = crate::analysis::UnpivotConstant::Int32List(Vec::new()).data_type();
        let map_type = crate::analysis::UnpivotConstant::Utf8Map(Vec::new()).data_type();
        let mappings = (0..4_097)
            .map(|_| PlanUnpivotValueMapping {
                input_value_column_id: ColumnId(1),
                constants: vec![
                    crate::analysis::UnpivotConstant::Int32List(Vec::new()),
                    crate::analysis::UnpivotConstant::Scalar(string_literal("x")),
                    crate::analysis::UnpivotConstant::Utf8Map(Vec::new()),
                ],
            })
            .collect();
        let node = PlanUnpivotNode::try_new(
            &[column(1, "value", DataType::Binary, false)],
            Vec::new(),
            ColumnId(5),
            vec![ColumnId(2), ColumnId(3), ColumnId(4)],
            mappings,
            vec![
                column(2, "input_fields", list_type, false),
                column(3, "blob_type", DataType::Utf8, false),
                column(4, "properties", map_type, false),
                column(5, "body", DataType::Binary, false),
            ],
            4_096,
            32 * 1024 * 1024,
            crate::constant::test_constant_policy(),
            crate::optimizer::test_optimizer_control(),
        )
        .expect("4,097 ordered mappings fit the admitted SQL payload");

        assert_eq!(node.value_mappings.len(), 4_097);
        assert_eq!(
            node.value_mappings
                .iter()
                .map(|mapping| mapping.constants.len())
                .sum::<usize>(),
            12_291
        );
    }
}

#[allow(dead_code)]
#[derive(Clone, Debug)]
pub(crate) struct PlanSortNode {
    pub items: Vec<SortItem>,
    pub analytic_partition_by: Vec<TypedExpr>,
    pub output_columns: Vec<OutputColumn>,
    pub offset: Option<i64>,
    pub partition_limit: Option<usize>,
    pub topn_type: Option<SqlTopNType>,
}

#[allow(dead_code)]
#[derive(Clone, Debug)]
pub(crate) struct PlanLimitNode {
    pub limit: Option<i64>,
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
    pub grouping_ids: Vec<u64>,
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
    pub window_exprs: Vec<WindowExpr>,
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
    pub is_left_join: bool,
}

#[allow(dead_code)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PlanRowCountAssertion {
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
}

#[allow(dead_code)]
#[derive(Clone, Debug)]
pub(crate) struct PlanAssertOneRowNode {
    pub declared_violation: Option<novarocks_failure_contract::FailureReason>,
    pub subquery_text: String,
    pub desired_num_rows: Option<i64>,
    pub assertion: PlanRowCountAssertion,
    pub group_key_column_ids: Vec<ColumnId>,
    pub group_key_labels: Vec<String>,
    pub keyed_message_prefix: Option<String>,
    /// Exact identity of the already materialized Boolean applicability mask.
    pub applicability_column_id: Option<ColumnId>,
}

impl PlanAssertOneRowNode {
    pub(crate) fn with_declared_violation(
        mut self,
        reason: Option<novarocks_failure_contract::FailureReason>,
    ) -> Self {
        self.declared_violation = reason;
        self
    }
    pub(crate) fn global_at_most_one(subquery_text: impl Into<String>) -> Self {
        Self {
            declared_violation: None,
            subquery_text: subquery_text.into(),
            desired_num_rows: Some(1),
            assertion: PlanRowCountAssertion::Le,
            group_key_column_ids: Vec::new(),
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
            declared_violation: None,
            subquery_text: subquery_text.into(),
            desired_num_rows: Some(1),
            assertion: PlanRowCountAssertion::Le,
            group_key_column_ids,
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
    /// `IGNORE NULLS` modifier. Currently honored by first_value / last_value
    /// / lead / lag; ignored for other window functions.
    pub ignore_nulls: bool,
}

#[derive(Clone, Debug)]
pub(crate) struct AggregateCall {
    pub name: String,
    pub distinct: bool,
    pub result_type: novarocks_type_contract::FunctionValueType,
    pub source: crate::binding::AggregateArgumentSource<TypedExpr, SortItem>,
    /// G1: id of THIS aggregate's output column. Planner-created calls are
    /// minted by `collect_aggregates`; rewrite paths should preserve existing
    /// ids or allocate ids for newly-defined aggregate outputs. Fixtures and
    /// transient adapters may use `UNSET` until they become executable
    /// bindings.
    pub output_column_id: crate::column_id::ColumnId,
}

#[cfg(test)]
#[path = "payload/unpivot_constant_tests.rs"]
mod unpivot_constant_tests;
