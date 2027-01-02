// SPDX-License-Identifier: Apache-2.0

// Design: ADR-0502 (docs/adr/ADR-0502-opt-in-to-complete-partition-tuples-for-metadata-aggregations.md)
//! Mark an aggregation input during the existing partition-selection walk.
//! The flag belongs to a path, since two scans of one table can have different
//! filters, projections, sampling and access policies.
use super::*;
use novarocks_connector_types::ConnectorValue;

pub(super) type Residuals = BTreeMap<CompileNeedId, Vec<ScalarId>>;

fn insensitive(name: &str, distinct: bool) -> bool {
    distinct
        || ["min", "max", "approx_distinct"]
            .iter()
            .any(|allowed| name.eq_ignore_ascii_case(allowed))
}

/// A new aggregation starts its own search, even below an ineligible parent.
/// Plain DISTINCT is a grouping with no calls. DISTINCT LIMIT keeps its Limit.
pub(super) fn eligible(op: &Op, parent: bool, arena: &ScalarArena) -> bool {
    let deterministic = |&id: &ScalarId| {
        let effects = arena.effects(id);
        effects.is_deterministic() && !effects.has_internal_assertion
    };
    let ordered = |items: &[SortKey]| items.iter().all(|key| deterministic(&key.expr));
    match op {
        Op::LogicalAggregate(agg) => {
            agg.stage == AggStage::Single
                && agg.group_by.iter().all(deterministic)
                && agg.aggregates.iter().all(|call| {
                    insensitive(&call.name, call.distinct)
                        && call.source.arguments().iter().all(deterministic)
                        && ordered(call.source.order_by())
                })
        }
        _ if !parent => false,
        Op::LogicalProject(project) => project.items.iter().all(|item| deterministic(&item.expr)),
        // BERNOULLI is a volatile filter. SYSTEM lives on the scan itself.
        Op::LogicalFilter(filter) => deterministic(&filter.predicate),
        Op::LogicalSort(sort) => sort.partition_limit.is_none() && ordered(&sort.items),
        Op::LogicalTopN(top) => ordered(&top.items),
        Op::LogicalLimit(_) => true,
        Op::LogicalScan(scan) => {
            let ScanSource::Sql(source) = &scan.table.source;
            source.system_samples().is_empty() && scan.predicates.iter().all(deterministic)
        }
        _ => false,
    }
}

/// Keep the original symbols. Scan pruning already adds each predicate input
/// to the ordered required columns. No synthetic aliases or untyped NULLs
/// are needed, including on an empty selection.
pub(super) fn replace(
    node: &mut OptExpr,
    arena: &mut ScalarArena,
    residuals: &mut Residuals,
    answers: &mut Answers,
    control: &SqlCompileControl,
) -> ResultOf<()> {
    control.check()?;
    if let Op::LogicalScan(scan) = &node.op {
        let ScanSource::Sql(source) = &scan.table.source;
        let Some(id) = source.partition_selection else {
            return Ok(());
        };
        let Some(residual) = residuals.remove(&id) else {
            return Ok(());
        };
        let Some(discrete) = answers
            .get_mut(&id)
            .and_then(|fact| fact.discrete_predicates.take())
        else {
            return Ok(());
        };
        let columns = scan
            .output_columns()
            .map_err(SqlCompileError::Compilation)?;
        let mut rows = Vec::with_capacity(discrete.rows.len());
        for tuple in discrete.rows {
            control.check()?;
            if tuple.len() != columns.len() {
                return Err(SqlCompileError::Compilation(
                    "Discrete partition tuple width does not match the scan".into(),
                ));
            }
            let row = tuple
                .into_iter()
                .zip(&columns)
                .map(|(value, column)| cell(value, &column.value_type, arena, control))
                .collect::<ResultOf<_>>()?;
            rows.push(row);
        }
        let mut input = OptExpr::leaf(Op::LogicalValues(ValuesOp { columns, rows }));
        // Each new filter consumes the preceding filter's survivors. Preserve
        // guard order even when the connector received no static predicates.
        for predicate in residual {
            input = OptExpr::new(Op::LogicalFilter(FilterOp { predicate }), vec![input]);
        }
        *node = input;
        return Ok(());
    }
    for child in &mut node.children {
        replace(child, arena, residuals, answers, control)?;
    }
    Ok(())
}

fn cell(
    value: Option<ConnectorValue>,
    ty: &FunctionValueType,
    arena: &mut ScalarArena,
    control: &SqlCompileControl,
) -> ResultOf<ScalarId> {
    use crate::common::LiteralValue as L;
    use crate::optimizer::scalar::HashableLiteral;
    use novarocks_connector_types::ConnectorValue as V;
    if let Some(value) = &value
        && !novarocks_connector_types::connector_type_accepts_value_type(value.value_type(), ty)
    {
        return Err(SqlCompileError::Compilation(
            "Discrete partition key type does not match the scan".into(),
        ));
    }
    let literal = match value {
        None => L::Null,
        Some(V::Boolean(value)) => L::Bool(value),
        Some(V::TinyInt(value)) => L::Int(i64::from(value)),
        Some(V::SmallInt(value)) => L::Int(i64::from(value)),
        Some(V::Integer(value) | V::Date(value)) => L::Int(i64::from(value)),
        Some(V::BigInt(value)) => L::Int(value),
        Some(V::Real(value)) => L::Float(f64::from(value)),
        Some(V::Double(value)) => L::Float(value),
        Some(V::Decimal {
            unscaled, scale, ..
        }) => L::Decimal(
            crate::literal::format_decimal128_value(unscaled, scale)
                .map_err(SqlCompileError::Compilation)?,
        ),
        Some(V::Varchar(value)) => L::String(value.to_string()),
        Some(V::Varbinary(value)) => L::Binary(value.to_vec()),
        Some(V::Temporal { value, .. }) => {
            let constant = novarocks_functions::ConstantValue::from_temporal(
                Arc::new(arrow::datatypes::Field::new(
                    "partition",
                    ty.data_type().clone(),
                    ty.nullable(),
                )),
                ty.clone(),
                value,
                arena.constant_policy(),
                novarocks_scalar_types::CompilePhase::Validate,
                control,
            )?;
            return arena.intern_observed(ScalarNode::Constant(constant), ty.clone(), control);
        }
        Some(_) => {
            return Err(SqlCompileError::Compilation(
                "Unsupported discrete partition key type".into(),
            ));
        }
    };
    arena.intern_observed(
        ScalarNode::Literal(HashableLiteral(literal)),
        ty.clone(),
        control,
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_call_must_be_independent_of_row_multiplicity() {
        for name in ["min", "MAX", "approx_distinct"] {
            assert!(insensitive(name, false));
        }
        for name in ["count", "sum", "avg", "count_if", "max_by"] {
            assert!(!insensitive(name, false));
            assert!(insensitive(name, true));
        }
    }
}
