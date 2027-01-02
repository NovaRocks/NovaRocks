// SPDX-License-Identifier: Apache-2.0

// Design: ADR-0490 (docs/adr/ADR-0490-select-hive-partitions-for-each-logical-scan.md)
//! Selection is a property of the scan, never of a table binding. The pure
//! optimizer resumes with a reference to an already prepared base relation.
use super::*;
use crate::analysis::{
    ExprKind, LiteralValue, TypedExpr, scalar_effects::ScalarEffectQuery, walk::rewrite_expression,
};
use crate::planner::optimizer_bridge::scalar;
use novarocks_connector_types::{
    ConnectorError, ConnectorErrorKind, ConnectorValue, PartitionFilter, PartitionPredicate,
    SplitPredicate,
};
use novarocks_scalar_types::{CompileCheckpoints, CompilePhase, DecimalOverflowPolicy};

impl Batch {
    pub(super) fn partitions(
        &mut self,
        node: &mut OptExpr,
        arena: &ScalarArena,
        common: &FinalPlanCommon,
        policy: DecimalOverflowPolicy,
        parent_eligible: bool,
        control: &SqlCompileControl,
    ) -> ResultOf<()> {
        control.check()?;
        let eligible = common.session.optimizer_settings.metadata_queries_enabled()
            && metadata::eligible(&node.op, parent_eligible, arena);
        for child in &mut node.children {
            self.partitions(child, arena, common, policy, eligible, control)?;
        }
        let Op::LogicalScan(scan) = &mut node.op else {
            return Ok(());
        };
        let ScanSource::Sql(source) = &scan.table.source;
        if source.pushdown != RelationPushdown::PartitionSelection {
            return Ok(());
        }
        let outputs = scan
            .output_columns()
            .map_err(SqlCompileError::Compilation)?;
        // A leading FALSE or NULL eliminates the need for a scan. Do not
        // evaluate across an earlier predicate that might fail on some row.
        if let Some(&first) = scan.predicates.first()
            && scalar_expr::literal_cannot_match(arena, first, control)?
        {
            node.op = Op::LogicalValues(ValuesOp {
                columns: outputs,
                rows: Vec::new(),
            });
            return Ok(());
        }
        let eligible = eligible
            && !outputs.is_empty()
            && !node
                .required_output_columns
                .as_ref()
                .is_some_and(|needed| needed.is_empty())
            && scan.predicates.iter().all(|&predicate| {
                scalar_expr::all_column_refs_match(arena, predicate, |id, ty| {
                    outputs
                        .iter()
                        .any(|column| column.column_id == id && column.value_type == *ty)
                })
            });
        let id = CompileNeedId::new(self.next);
        let relation = connector_relation_need_from_sql_scan(
            id,
            novarocks_catalog_types::naming::TableIdentity::new(
                &source.table.catalog,
                &source.table.namespace,
                &source.table.table,
            ),
            &source.kind,
        )
        .map_err(|e| SqlCompileError::Compilation(e.to_string()))?;
        let scan_node = crate::planner::payload::PlanScanNode {
            table: scan.table.clone(),
            database: scan.database.clone(),
            alias: scan.alias.clone(),
            columns: scan.columns.clone(),
            predicates: if common
                .session
                .optimizer_settings
                .connector_static_predicate_pushdown_enabled()
            {
                scalar::materialize_exprs(arena, &scan.predicates, control)?
            } else {
                Vec::new()
            },
            required_columns: scan.required_columns.clone(),
            mv_rewritten_from: None,
        };
        let mut work = CompileCheckpoints::try_new(control, CompilePhase::ConnectorValidation)?;
        let (columns, slots) = connector_columns(&outputs, &scan_node, &mut work)?;
        let effects = ScalarEffectQuery {
            functions: Some(common.functions.as_ref()),
            control,
        };
        let predicates = lower_connector_predicates(&scan_node, &slots, &effects, &mut work)?;
        let mut read = ConnectorReadNeed::try_new(
            id,
            ConnectorReadOccurrenceId::new(self.next),
            source.binding,
            relation,
            columns,
            predicates,
            None,
        )
        .map_err(|e| SqlCompileError::Compilation(e.to_string()))?;

        // A complete domain already tests its SQL TRUE set. Try the engine's
        // ordinary pure evaluator only for the remaining deterministic roots.
        let mut residual = Vec::new();
        for (index, expr) in scan_node.predicates.into_iter().enumerate() {
            work.step()?;
            if !read
                .predicates()
                .iter()
                .any(|p| p.occurrence().get() as usize == index && p.extraction_exact())
                && effects.typed(&expr)?.is_deterministic()
            {
                residual.push(expr);
            }
        }
        work.finish()?;
        let summary = read
            .filter()
            .summary()
            .transform_keys(|slot| Some(read.columns()[*slot as usize].name().to_owned()));
        let (predicate, split_predicate) = if residual.is_empty() {
            (None, None)
        } else {
            let (plan, split) = evaluators(residual, outputs, common, policy, control.clone());
            (Some(plan), Some(split))
        };
        read.partition_filter = Some(PartitionFilter {
            summary,
            predicate,
            split_predicate,
        });
        if eligible {
            // A complete set covers the exact partition domains on this
            // request. Pruning-only offers still need their SQL predicate.
            let mut residuals = Vec::new();
            for (index, &predicate) in scan.predicates.iter().enumerate() {
                if !read
                    .predicates()
                    .iter()
                    .any(|p| p.occurrence().get() as usize == index && p.exact_eligible())
                {
                    residuals.push(predicate);
                }
            }
            self.residuals.insert(id, residuals);
        }
        read.selection_statistics = source.request_selection_statistics;
        let applied = read
            .predicates()
            .iter()
            .filter(|p| p.extraction_exact())
            .map(|p| {
                let names = p
                    .constraint()
                    .summary()
                    .columns()
                    .map(|&slot| read.columns()[slot as usize].name().to_owned())
                    .collect();
                (scan.predicates[p.occurrence().get() as usize], names)
            })
            .collect();
        self.partitions.insert(id, applied);
        self.issue(RelationRequest::Base {
            discrete_predicates: eligible,
            read: Box::new(read),
            estimate: RelationEstimate::default(),
        })?;
        let ScanSource::Sql(source) = &mut scan.table.source;
        source.partition_selection = Some(id);
        Ok(())
    }
}

pub(super) type Selections = BTreeMap<CompileNeedId, Vec<(ScalarId, Vec<String>)>>;

/// Rewrites such as CTE inlining may copy an earlier StatsRef. Give each
/// surviving scan its own slot, even when two estimates share an observation.
pub(super) fn restore(
    node: &mut OptExpr,
    stats: &mut optimizer::stats_input::OptimizerStatsInput,
    selections: &mut Selections,
    answers: &mut Answers,
    control: &SqlCompileControl,
) -> ResultOf<()> {
    use novarocks_connector_types::SelectionStatistics;
    control.check()?;
    if let Op::LogicalScan(scan) = &mut node.op {
        let ScanSource::Sql(source) = &scan.table.source;
        if let Some(id) = source.partition_selection {
            let fact = answers.remove(&id).ok_or_else(|| {
                SqlCompileError::Compilation("Missing partition selection".into())
            })?;
            let mut applied = Vec::new();
            if let SelectionStatistics::Estimated(estimate) = &fact.statistics {
                for (predicate, columns) in selections.remove(&id).unwrap_or_default() {
                    if !columns.is_empty()
                        && columns
                            .iter()
                            .all(|c| estimate.enforced_columns.contains(c))
                    {
                        applied.push(predicate);
                    }
                }
            }
            scan.stats_ref = Some(stats.insert_selection(fact.statistics, applied)?);
        }
    }
    for child in &mut node.children {
        restore(child, stats, selections, answers, control)?;
    }
    Ok(())
}

struct SplitCancellation(Arc<dyn Fn() -> bool + Send + Sync>);
impl crate::compiler::SqlCancellationObservation for SplitCancellation {
    fn is_cancelled(&self) -> bool {
        (self.0)()
    }
}

// Share the immutable expressions, never the planning deadline or observers.
fn evaluators(
    residual: Vec<TypedExpr>,
    outputs: Vec<OutputColumn>,
    common: &FinalPlanCommon,
    policy: DecimalOverflowPolicy,
    control: SqlCompileControl,
) -> (Arc<PartitionPredicate>, Arc<SplitPredicate>) {
    let functions = common.functions.clone();
    let sealed = common.sealed_functions.clone();
    let settings = common.session.optimizer_settings.clone();
    let constants = common.constant_policy;
    let names = outputs
        .into_iter()
        .map(|c| (c.column_id, c.name))
        .collect::<BTreeMap<_, _>>();
    let evaluate_values = Arc::new(
        move |values: &BTreeMap<String, Option<ConnectorValue>>, control: &SqlCompileControl| {
            let evaluate = || -> ResultOf<bool> {
                control.check()?;
                let mut ctx = optimizer::rewrite::context::RewriteContext::for_query_with_settings(
                    settings.clone(),
                    policy,
                    control,
                );
                ctx.set_function_catalog(functions.clone());
                ctx.set_sealed_functions(sealed.clone());
                ctx.set_fold_dependency_observer(control.fold_dependency_observer().cloned());
                let mut arena = ScalarArena::with_constant_policy(constants);
                arena.bind_effect_environment(functions.clone(), control)?;
                for expr in &residual {
                    let mut bound = expr.clone();
                    let mut missing = false;
                    rewrite_expression(&mut bound, &mut |node| {
                        let ExprKind::ColumnRef { column_id, .. } = &node.kind else {
                            return true;
                        };
                        let literal = match names.get(column_id).and_then(|name| values.get(name)) {
                            Some(None) => LiteralValue::Null,
                            Some(Some(ConnectorValue::Integer(n) | ConnectorValue::Date(n))) => {
                                LiteralValue::Int(i64::from(*n))
                            }
                            Some(Some(ConnectorValue::BigInt(n))) => LiteralValue::Int(*n),
                            Some(Some(ConnectorValue::Varchar(s))) => {
                                LiteralValue::String(s.to_string())
                            }
                            _ => {
                                missing = true;
                                return false;
                            }
                        };
                        node.kind = ExprKind::Literal(literal);
                        false
                    });
                    if missing {
                        continue;
                    }
                    let root = scalar::intern_typed(&mut arena, &bound, control)?;
                    let mut work =
                        CompileCheckpoints::try_new(control, CompilePhase::FunctionSpecialization)?;
                    let value = optimizer::rewrite::rules::fold_constant::evaluate_fold_input(
                        &arena, root, &ctx, &mut work,
                    )?;
                    work.finish()?;
                    if let Some(value) = value
                        && value.try_boolean()? != Some(true)
                    {
                        return Ok(false);
                    }
                }
                Ok(true)
            };
            evaluate().map_err(|error| {
                let kind = match error {
                    SqlCompileError::Cancelled => ConnectorErrorKind::Cancelled,
                    SqlCompileError::DeadlineExceeded => ConnectorErrorKind::DeadlineExceeded,
                    SqlCompileError::ResourceExhausted => ConnectorErrorKind::ResourceExhausted,
                    SqlCompileError::CompilationSource(source) => {
                        return ConnectorError::from_domain(ConnectorErrorKind::Internal, source);
                    }
                    _ => ConnectorErrorKind::Internal,
                };
                ConnectorError::new(kind, error.to_string())
            })
        },
    );
    let plan = evaluate_values.clone();
    (
        Arc::new(move |values| plan(values, &control)),
        Arc::new(move |values, deadline, cancelled| {
            let control =
                SqlCompileControl::new(Some(deadline), Arc::new(SplitCancellation(cancelled)));
            evaluate_values(values, &control)
        }),
    )
}
