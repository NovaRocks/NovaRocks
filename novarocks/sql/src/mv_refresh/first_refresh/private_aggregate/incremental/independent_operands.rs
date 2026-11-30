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

//! Share one signed scan while cancelling each original operand independently.

use super::*;

pub(super) struct OperandBindings {
    operands: Vec<BoundOperand>,
    pub(super) call_operands: Vec<Option<usize>>,
}

struct BoundOperand {
    id: ColumnId,
    value: TypedExpr,
    numeric_marker: Option<TypedExpr>,
}

impl OperandBindings {
    pub(super) fn new(call_count: usize) -> Self {
        Self {
            operands: Vec::new(),
            call_operands: vec![None; call_count],
        }
    }

    pub(super) fn insert(
        &mut self,
        ordinal: usize,
        id: ColumnId,
        value: &TypedExpr,
        call: &SqlMvAggregateStateCall,
    ) -> Result<(), SqlCompileError> {
        let marker = if SignedNumericCall::for_call(call).is_some()
            || is_boolean_call(call)
            || AppendExtremum::for_call(call).is_some()
        {
            let marker = numeric_input_witness(call)?;
            if marker.value_type != value.value_type {
                return Err(invalid(
                    "private signed state operand differs from its original function declaration",
                ));
            }
            Some(marker)
        } else {
            None
        };
        let retained = self.operands.iter().position(|operand| operand.id == id);
        let index = if let Some(index) = retained {
            let operand = &mut self.operands[index];
            if operand.value.value_type != value.value_type {
                return Err(invalid(
                    "private signed state reuses a differently typed operand",
                ));
            }
            if operand.numeric_marker.is_none() {
                operand.numeric_marker = marker;
            }
            index
        } else {
            let index = self.operands.len();
            self.operands.push(BoundOperand {
                id,
                value: value.clone(),
                numeric_marker: marker,
            });
            index
        };
        self.call_operands[ordinal] = Some(index);
        Ok(())
    }

    pub(super) fn normalized(
        &self,
        author: &mut Author<'_>,
        raw: LogicalPlanNode,
        fields: Vec<(String, TypedExpr)>,
        action: &OutputColumn,
    ) -> Result<NormalizedDelta, SqlCompileError> {
        self.normalize(author, raw, fields, action, false)
    }

    pub(super) fn normalized_append_only(
        &self,
        author: &mut Author<'_>,
        raw: LogicalPlanNode,
        fields: Vec<(String, TypedExpr)>,
        action: &OutputColumn,
    ) -> Result<NormalizedDelta, SqlCompileError> {
        self.normalize(author, raw, fields, action, true)
    }

    fn normalize(
        &self,
        author: &mut Author<'_>,
        mut raw: LogicalPlanNode,
        mut fields: Vec<(String, TypedExpr)>,
        action: &OutputColumn,
        require_append: bool,
    ) -> Result<NormalizedDelta, SqlCompileError> {
        let key_count = fields.len();
        let raw_output = crate::planner::plan_output_columns(&raw)?;
        let discriminator = if self.operands.len() > 1 {
            let tag = author.output("_mv_delta_operand_id", bigint());
            let tags = self
                .operands
                .iter()
                .enumerate()
                .map(|(index, _)| Ok(vec![int(index_as_bigint(index)?)]))
                .collect::<Result<Vec<_>, SqlCompileError>>()?;
            let tags = LogicalPlanNode::new(
                LogicalPlanKind::Values(PlanValuesNode {
                    rows: tags,
                    columns: vec![tag.clone()],
                }),
                Vec::new(),
                None,
            );
            raw = LogicalPlanNode::new(
                LogicalPlanKind::Join(LogicalJoinNode {
                    naa_author: None,
                    join_type: JoinKind::Cross,
                    condition: None,
                }),
                vec![raw, tags],
                None,
            );
            fields.push((tag.name.clone(), column(&tag)));
            Some(tag)
        } else {
            None
        };
        for (index, operand) in self.operands.iter().enumerate() {
            let value = lookup(&raw_output, operand.id)
                .map(column)
                .unwrap_or_else(|_| operand.value.clone());
            let expr = if let Some(tag) = &discriminator {
                let marker = inactive_marker(operand)?;
                let guard = tag_matches(author, tag, index)?;
                // The type stays required for original required SUM and AVG
                // operands. The foreign value only contributes weight zero.
                case(guard, value, marker.clone(), marker.value_type)
            } else {
                value
            };
            let name = if discriminator.is_some() {
                format!("_mv_delta_operand_{index}")
            } else {
                "_mv_delta_operand".into()
            };
            fields.push((name, expr));
        }
        let mut sign = TypedExpr {
            kind: ExprKind::Cast {
                cast_mode: None,
                expr: ast::AstBox::new(column(action)),
                target: DataType::Int64,
                decimal_overflow_policy: author.overflow,
            },
            value_type: bigint(),
        };
        if require_append {
            // Validate each provider event before cancellation can hide a
            // negative weight. This transition has zero old rows and takes
            // the physical action as insertion multiplicity.
            let absent = TypedExpr {
                kind: ExprKind::Literal(LiteralValue::Null),
                value_type: FunctionValueType::new(DataType::Int64, true),
            };
            let args = vec![absent, sign, int(0)];
            let kernel = MvNumericKernel::GroupCountApply;
            sign = scalar(
                author.typed_kernel(kernel, &args)?,
                kernel.name(),
                args,
                author.overflow,
            )?;
        }
        fields.push(("_mv_delta_sign".into(), sign));
        let raw = project(raw, fields, author.factory);
        let raw_columns = crate::planner::plan_output_columns(&raw)?;
        let (sign, group) = raw_columns.split_last().expect("authored source sign");
        let (net_call, net_column) = author.sum("sum", column(sign))?;
        let net = author.group(raw, group, vec![(net_call, net_column.clone())]);
        let weight = author.coalesce(column(&net_column))?;
        let predicate =
            author.operator(OperatorFunction::NotEqual, vec![weight.clone(), int(0)])?;
        let net = filter(net, predicate);
        let mut normalized = group
            .iter()
            .map(|col| (col.name.clone(), column(col)))
            .collect::<Vec<_>>();
        normalized.push(("_mv_net_weight".into(), weight));
        let plan = project(net, normalized, author.factory);
        let output = crate::planner::plan_output_columns(&plan)?;
        let (weight, group) = output.split_last().expect("authored net weight");
        let (keys, columns) = group.split_at(key_count);
        let (discriminator, operands) = if discriminator.is_some() {
            let (id, operands) = columns
                .split_first()
                .expect("authored operand discriminator");
            (Some(id.clone()), operands)
        } else {
            (None, columns)
        };
        Ok(NormalizedDelta {
            plan,
            keys: keys.to_vec(),
            weight: weight.clone(),
            discriminator,
            operands: operands.to_vec(),
        })
    }
}

fn inactive_marker(operand: &BoundOperand) -> Result<TypedExpr, SqlCompileError> {
    if let Some(marker) = &operand.numeric_marker {
        return Ok(marker.clone());
    }
    let value_type = operand
        .value
        .value_type
        .with_nullable(true)
        .map_err(|cause| invalid(cause.to_string()))?;
    Ok(TypedExpr {
        kind: ExprKind::Literal(LiteralValue::Null),
        value_type,
    })
}

fn bigint() -> FunctionValueType {
    FunctionValueType::new(DataType::Int64, false)
}

fn index_as_bigint(index: usize) -> Result<i64, SqlCompileError> {
    i64::try_from(index).map_err(|_| invalid("private signed state operand index overflow"))
}

fn tag_matches(
    author: &Author<'_>,
    tag: &OutputColumn,
    index: usize,
) -> Result<TypedExpr, SqlCompileError> {
    author.operator(
        OperatorFunction::Equal,
        vec![column(tag), int(index_as_bigint(index)?)],
    )
}

pub(super) struct NormalizedDelta {
    pub(super) plan: LogicalPlanNode,
    pub(super) keys: Vec<OutputColumn>,
    weight: OutputColumn,
    discriminator: Option<OutputColumn>,
    operands: Vec<OutputColumn>,
}

impl NormalizedDelta {
    pub(super) fn value(&self, index: usize) -> &OutputColumn {
        &self.operands[index]
    }

    pub(super) fn gate(
        &self,
        author: &Author<'_>,
        index: usize,
    ) -> Result<Option<TypedExpr>, SqlCompileError> {
        self.discriminator
            .as_ref()
            .map(|tag| tag_matches(author, tag, index))
            .transpose()
    }

    pub(super) fn row_weights(
        &self,
        author: &Author<'_>,
    ) -> Result<(TypedExpr, TypedExpr), SqlCompileError> {
        // Each operand tag contains the same entire input sign bag. The count
        // of group rows must consume one of those bags exactly once.
        author.weights(&self.weight, self.gate(author, 0)?)
    }

    pub(super) fn value_weights(
        &self,
        author: &Author<'_>,
        index: usize,
        predicate: TypedExpr,
    ) -> Result<(TypedExpr, TypedExpr), SqlCompileError> {
        let gate = self
            .gate(author, index)?
            .map_or_else(|| predicate.clone(), |gate| and(gate, predicate.clone()));
        author.weights(&self.weight, Some(gate))
    }

    pub(super) fn signed_arguments(
        &self,
        author: &Author<'_>,
        index: usize,
    ) -> Result<Vec<TypedExpr>, SqlCompileError> {
        let weight = column(&self.weight);
        let selected_weight = match self.gate(author, index)? {
            Some(gate) => case(gate, weight, int(0), bigint()),
            None => weight,
        };
        Ok(vec![column(self.value(index)), selected_weight])
    }
}

pub(super) struct ReducedOperands {
    pub(super) plan: LogicalPlanNode,
    pub(super) keys: Vec<OutputColumn>,
    pub(super) plus: OutputColumn,
    pub(super) minus: OutputColumn,
    pub(super) count_bounds: HashMap<usize, (OutputColumn, OutputColumn)>,
    pub(super) boolean_bounds: HashMap<usize, [OutputColumn; 4]>,
    pub(super) numeric_deltas: HashMap<(usize, SignedNumericCall), OutputColumn>,
    pub(super) extrema_deltas: HashMap<(usize, AppendExtremum), OutputColumn>,
    pub(super) sketch_delta: Option<OutputColumn>,
}

impl NormalizedDelta {
    pub(super) fn reduce(
        self,
        author: &mut Author<'_>,
        declarations: &[SqlMvAggregateStateCall],
        operands: &[Option<usize>],
    ) -> Result<ReducedOperands, SqlCompileError> {
        let (positive, negative) = self.row_weights(author)?;
        let (rows_plus, rows_minus) = (author.sum("sum", positive)?, author.sum("sum", negative)?);
        let plus = rows_plus.1.clone();
        let minus = rows_minus.1.clone();
        let mut calls = vec![rows_plus, rows_minus];
        let mut count_bounds = HashMap::new();
        let mut boolean_bounds = HashMap::new();
        let mut numeric_deltas = HashMap::new();
        let mut extrema_deltas = HashMap::new();
        let mut sketch_delta = None;

        for (declaration, operand) in declarations.iter().zip(operands) {
            let Some(value) = *operand else { continue };
            if declaration.ordinary.function.as_str() == "builtin.aggregate/count/v1" {
                if let Entry::Vacant(entry) = count_bounds.entry(value) {
                    let predicate = is_null(column(self.value(value)), true);
                    let (positive, negative) = self.value_weights(author, value, predicate)?;
                    let added = author.sum("sum", positive)?;
                    let removed = author.sum("sum", negative)?;
                    entry.insert((added.1.clone(), removed.1.clone()));
                    calls.extend([added, removed]);
                }
            } else if is_boolean_call(declaration) {
                if let Entry::Vacant(entry) = boolean_bounds.entry(value) {
                    let mut columns = Vec::with_capacity(4);
                    for expected in [true, false] {
                        let gate = author.operator(
                            OperatorFunction::Identical,
                            vec![column(self.value(value)), boolean(expected)],
                        )?;
                        let (positive, negative) = self.value_weights(author, value, gate)?;
                        let positive = author.sum("sum", positive)?;
                        let negative = author.sum("sum", negative)?;
                        columns.extend([positive.1.clone(), negative.1.clone()]);
                        calls.extend([positive, negative]);
                    }
                    let shaped = columns.try_into().map_err(|_| {
                        invalid("private Boolean state could not author four exact signed bounds")
                    })?;
                    entry.insert(shaped);
                }
            } else if let Some(family) = SignedNumericCall::for_call(declaration) {
                if let Entry::Vacant(entry) = numeric_deltas.entry((value, family)) {
                    let args = self.signed_arguments(author, value)?;
                    let (name, kernel) = family.delta();
                    let binding = author.typed_kernel(kernel, &args)?;
                    let (call, row) = author.aggregate(name, args, binding)?;
                    entry.insert(row.clone());
                    calls.push((call, row));
                }
            } else if sketch::supports(declaration) {
                if sketch_delta.is_some() {
                    return Err(invalid("signed sketch requires one exact precision call"));
                }
                let mut args = self.signed_arguments(author, value)?;
                if let Some(accuracy) = &declaration.sketch_accuracy {
                    args.insert(1, sketch::accuracy_expression(accuracy));
                }
                let kernel = MvSketchKernel::TrinoDelta;
                let binding = author.sketch_kernel(kernel, declaration, &args)?;
                let (call, row) = author.aggregate(kernel.name(), args, binding)?;
                sketch_delta = Some(row.clone());
                calls.push((call, row));
            } else if let Some(family) = AppendExtremum::for_call(declaration) {
                if let Entry::Vacant(entry) = extrema_deltas.entry((value, family)) {
                    let args = self.signed_arguments(author, value)?;
                    let kernel = family.delta();
                    let binding = author.typed_extremum(kernel, &args)?;
                    let (call, row) = author.aggregate(kernel.name(), args, binding)?;
                    entry.insert(row.clone());
                    calls.push((call, row));
                }
            }
        }
        let plan = author.group(self.plan, &self.keys, calls);
        Ok(ReducedOperands {
            plan,
            keys: self.keys,
            plus,
            minus,
            count_bounds,
            boolean_bounds,
            numeric_deltas,
            extrema_deltas,
            sketch_delta,
        })
    }
}
