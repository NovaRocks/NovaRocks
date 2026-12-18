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

//! Cascades optimizer framework.

pub(crate) mod binder;
pub(crate) mod cascades_rules;
#[cfg(test)]
mod control_tests;
pub(crate) mod cost;
mod cse_pass;
pub(crate) mod cte_rewrite;
pub(crate) mod derive;
pub(crate) mod estimate;
pub(crate) mod extract;
pub(crate) mod logical_props;
pub(crate) mod memo;
pub(crate) mod memo_copy;
mod mv_read_consistency;
pub(crate) mod operator;
pub(crate) mod opt_expr;
pub(crate) mod optimized_tree;
pub(crate) mod options;
pub(crate) mod pattern;
pub(crate) mod property;
pub(crate) mod rewrite;
pub(crate) mod rule;
pub(crate) mod scalar;
pub(crate) mod scalar_expr;
pub(crate) mod search;
pub(crate) mod statistics;
pub(crate) mod stats;
pub(crate) mod stats_input;
pub(crate) mod topn_proof;

pub(crate) use memo::Memo;
pub(crate) use operator::Operator;
pub(crate) use optimized_tree::OptimizedOperatorNode;
pub(crate) use property::{DistributionSpec, OrderingSpec, PhysicalPropertySet};

use std::cell::RefCell;
#[cfg(test)]
use std::collections::HashMap;
use std::collections::HashSet;
use std::rc::Rc;
use std::sync::Arc;
use std::time::{Duration, Instant};

use crate::column_id::ColumnRefFactory;
use crate::compiler::SqlCompileError;
use crate::optimizer::opt_expr::OptExpr;
use crate::optimizer::scalar::ScalarArena;
#[cfg(test)]
use crate::optimizer::statistics::TableStatistics;
use crate::optimizer::stats_input::{OptimizerStatsInput, QueryStatsSnapshot};
use memo::MExpr;
use novarocks_scalar_types::{
    CompileCheckpoints, CompileControlError, CompilePhase, PureCompileControl,
};
use rule::Rule;

/// Wall-clock timeout for the entire optimization pipeline.
///
/// Raised from 10 s to 30 s after profiling the join-suite timeouts on
/// wide-table queries (`join_one_key` step 19 — a `LEFT SEMI` over a
/// 33-column 1.28M-row table — used the entire 10 s budget on
/// statistics-driven cost estimation in Cascades, and the same cost
/// model dominated every other affected join case). 30 s matches the
/// budget StarRocks FE and other comparable engines use, leaves room
/// for genuinely large plans, and is still small enough that a runaway
/// rule will surface rather than silently spin.
const OPTIMIZE_TIMEOUT: Duration = Duration::from_secs(30);

/// Query-scoped services shared by every optimizer phase.
///
/// Keeping these together makes the optimizer boundary explicit and prevents
/// each newly installed resolver from becoming another positional entrypoint
/// argument.
pub(crate) struct OptimizerEnvironment<'a> {
    settings: &'a options::SessionOptimizerSettings,
    control: &'a dyn PureCompileControl,

    function_catalog: Arc<dyn crate::compiler::SqlFunctionCatalog>,
    sealed_functions: Arc<novarocks_functions::PureEngineFunctionCatalog>,
    decimal_overflow_policy: novarocks_scalar_types::DecimalOverflowPolicy,
    fold_dependency_observer: Option<Arc<dyn crate::compiler::SqlFoldDependencyObserver>>,
    json_path_fold_allocator: Option<Arc<crate::compiler::SqlJsonPathFoldAllocator>>,
}

impl<'a> OptimizerEnvironment<'a> {
    pub(crate) fn new(
        settings: &'a options::SessionOptimizerSettings,

        function_catalog: Arc<dyn crate::compiler::SqlFunctionCatalog>,
        sealed_functions: Arc<novarocks_functions::PureEngineFunctionCatalog>,
        decimal_overflow_policy: novarocks_scalar_types::DecimalOverflowPolicy,
        control: &'a dyn PureCompileControl,
    ) -> Self {
        Self {
            settings,

            function_catalog,
            sealed_functions,
            decimal_overflow_policy,
            control,
            fold_dependency_observer: None,
            json_path_fold_allocator: None,
        }
    }
    pub(crate) fn with_fold_services(
        mut self,
        control: &crate::compiler::SqlCompileControl,
    ) -> Self {
        self.fold_dependency_observer = control.fold_dependency_observer().cloned();
        self.json_path_fold_allocator = control.json_path_fold_allocator().cloned();
        self
    }
}

/// Main entry point for the Cascades optimizer.
///
/// Takes an optimizer logical tree and query-scoped statistics, applies query logical
/// rewrites, converts to Memo, explores logical alternatives, generates physical
/// alternatives, runs top-down cost-based search with property enforcement,
/// and extracts the best optimizer physical operator tree.
pub(crate) fn optimize(
    plan_expr: OptExpr,
    scalar_arena: ScalarArena,
    query_stats: &QueryStatsSnapshot,
    factory: ColumnRefFactory,
    mv_candidates: Vec<cascades_rules::mv_rewrite::MvRewriteCandidate>,
    environment: OptimizerEnvironment<'_>,
) -> Result<OptimizedOperatorNode, SqlCompileError> {
    let mut work = CompileCheckpoints::try_new(environment.control, CompilePhase::Validate)?;
    validate_query_stats_bound(&plan_expr, &mut work)?;
    work.finish()?;
    let stats_input = OptimizerStatsInput::from_query_stats(query_stats);
    optimize_with_root_property(
        plan_expr,
        scalar_arena,
        stats_input,
        factory,
        mv_candidates,
        PhysicalPropertySet::gather(),
        environment,
    )
}

pub(crate) fn optimize_with_root_distribution(
    plan_expr: OptExpr,
    scalar_arena: ScalarArena,
    query_stats: &QueryStatsSnapshot,
    factory: ColumnRefFactory,
    root_distribution: DistributionSpec,
    environment: OptimizerEnvironment<'_>,
) -> Result<OptimizedOperatorNode, SqlCompileError> {
    let mut work = CompileCheckpoints::try_new(environment.control, CompilePhase::Validate)?;
    validate_query_stats_bound(&plan_expr, &mut work)?;
    work.finish()?;
    let root_required = PhysicalPropertySet {
        distribution: root_distribution,
        ordering: OrderingSpec::Any,
    };
    let stats_input = OptimizerStatsInput::from_query_stats(query_stats);
    optimize_with_root_property(
        plan_expr,
        scalar_arena,
        stats_input,
        factory,
        Vec::new(),
        root_required,
        environment,
    )
}

// Planner fixtures that inspect scalar structure use the actual optimizer rule switch.
#[cfg(test)]
fn without_constant_folding(
    mut settings: options::SessionOptimizerSettings,
) -> options::SessionOptimizerSettings {
    settings.disabled_rules.push("FoldConstant".into());
    settings
}

#[cfg(test)]
pub(crate) fn optimize_with_test_table_statistics(
    plan_expr: OptExpr,
    scalar_arena: ScalarArena,
    table_stats: &HashMap<String, TableStatistics>,
    factory: ColumnRefFactory,
    mv_candidates: Vec<cascades_rules::mv_rewrite::MvRewriteCandidate>,
    settings: &options::SessionOptimizerSettings,
) -> Result<OptimizedOperatorNode, String> {
    let installation = installation![Value, Window, Aggregate];

    // Test fixture adapter for planner tests that construct unbound scans.
    // Production query planning always uses `optimize` with query-scoped
    // connector evidence.
    let stats_input = OptimizerStatsInput::from_test_table_statistics(table_stats);
    let settings = without_constant_folding(settings.clone());
    optimize_with_root_property(
        plan_expr,
        scalar_arena,
        stats_input,
        factory,
        mv_candidates,
        PhysicalPropertySet::gather(),
        OptimizerEnvironment::new(
            &settings,
            std::sync::Arc::new(installation.metadata().clone()),
            installation.clone(),
            novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
            test_optimizer_control(),
        ),
    )
    .map_err(|error| error.to_string())
}

#[cfg(test)]
pub(crate) fn optimize_with_root_distribution_and_test_table_statistics(
    plan_expr: OptExpr,
    scalar_arena: ScalarArena,
    table_stats: &HashMap<String, TableStatistics>,
    factory: ColumnRefFactory,
    root_distribution: DistributionSpec,
    settings: &options::SessionOptimizerSettings,
) -> Result<OptimizedOperatorNode, String> {
    let installation = installation![Value, Aggregate];

    // Test fixture adapter; see `optimize_with_test_table_statistics`.
    let root_required = PhysicalPropertySet {
        distribution: root_distribution,
        ordering: OrderingSpec::Any,
    };
    let stats_input = OptimizerStatsInput::from_test_table_statistics(table_stats);
    let settings = without_constant_folding(settings.clone());
    optimize_with_root_property(
        plan_expr,
        scalar_arena,
        stats_input,
        factory,
        Vec::new(),
        root_required,
        OptimizerEnvironment::new(
            &settings,
            std::sync::Arc::new(installation.metadata().clone()),
            installation.clone(),
            novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
            test_optimizer_control(),
        ),
    )
    .map_err(|error| error.to_string())
}

fn optimize_with_root_property(
    plan_expr: OptExpr,
    mut scalar_arena: ScalarArena,
    stats_input: OptimizerStatsInput,
    factory: ColumnRefFactory,
    mv_candidates: Vec<cascades_rules::mv_rewrite::MvRewriteCandidate>,
    root_required: PhysicalPropertySet,
    environment: OptimizerEnvironment<'_>,
) -> Result<OptimizedOperatorNode, SqlCompileError> {
    let OptimizerEnvironment {
        settings: session_settings,

        function_catalog,
        sealed_functions,
        decimal_overflow_policy,
        control,
        fold_dependency_observer,
        json_path_fold_allocator,
    } = environment;
    let deadline = Instant::now() + OPTIMIZE_TIMEOUT;
    let bounded_control = OptimizerControl {
        request: control,
        deadline,
    };
    let control: &dyn PureCompileControl = &bounded_control;
    control.checkpoint(CompilePhase::Validate, 0)?;

    // Wrap factory in Rc<RefCell<...>> so it can be shared with RewriteContext
    // for the duration of the rewrite phase (needed for auto-fill column minting
    // in per-operator column-pruning rules). The Rc is unwrapped back to a plain
    // ColumnRefFactory before the Memo build step.
    let factory = Rc::new(RefCell::new(factory));

    // 1. Query logical rewrite pipeline. The ordered stages preserve the
    //    legacy-safe sequence: pushdown → join reorder → pushdown →
    //    aggregate pushdown → column pruning.
    let options = options::OptimizerOptions::from_session(session_settings);
    let mut rewrite_ctx = rewrite::context::RewriteContext::for_query_with_settings(
        session_settings.clone(),
        decimal_overflow_policy,
        control,
    );
    rewrite_ctx.policy_mut().max_iterations = options.rewrite_max_iterations;
    rewrite_ctx.set_query_stats_input(stats_input.clone());
    rewrite_ctx.set_deadline(deadline);
    rewrite_ctx.set_column_ref_factory(Rc::clone(&factory));
    rewrite_ctx.set_fold_dependency_observer(fold_dependency_observer);
    rewrite_ctx.set_json_path_fold_allocator(json_path_fold_allocator);
    rewrite_ctx.set_function_catalog(Arc::clone(&function_catalog));
    rewrite_ctx.set_sealed_functions(Arc::clone(&sealed_functions));
    scalar_arena.bind_effect_environment(Arc::clone(&function_catalog), control)?;
    let arena = Rc::new(RefCell::new(scalar_arena));
    rewrite_ctx.set_scalar_arena(Rc::clone(&arena));
    let rewritten_expr =
        rewrite::registry::query_rewrite_pipeline().rewrite(plan_expr, &mut rewrite_ctx)?;

    // Non-disableable backstop: Apply must not survive the SubqueryRewrite
    // stage. The ApplyException rule reports this with rule attribution, but
    // a user-disabled rule must not let an Apply leak into memo conversion
    // (which panics by contract).
    control.checkpoint(CompilePhase::Validate, 0)?;
    if let Some(message) = rewrite::rules::subquery::find_residual_apply(&rewritten_expr) {
        return Err(SqlCompileError::Compilation(message));
    }

    // 4. CTE cleanup: intentional pre-Memo structural rewrite for CTE shape
    //    cleanup, not a second full logical optimization pass.
    control.checkpoint(CompilePhase::Validate, 0)?;
    let cte_ctx = cte_rewrite::collect_cte_counts(&rewritten_expr, control)?;
    let rewritten_expr = {
        let mut scalar_arena = arena.borrow_mut();
        cte_rewrite::inline_single_use_ctes(rewritten_expr, &cte_ctx, &mut scalar_arena, control)?
    };

    // An inlined consumer introduces a new alias projection above its input.
    // Revisit that boundary with the existing projection rule, in particular
    // for a filter on the outer key of a checked scalar subquery. Do not
    // reopen join reordering or change the demand of a shared CTE.
    let rewritten_expr = if cte_ctx
        .produces
        .iter()
        .any(|id| cte_ctx.consume_count.get(id) == Some(&1))
    {
        rewrite::registry::inlined_project_pipeline().rewrite(rewritten_expr, &mut rewrite_ctx)?
    } else {
        rewritten_expr
    };

    // 5. Convert to Memo. Unwrap the factory from Rc<RefCell<...>> — rewrite
    //    is done so the only two references at this call site are the local
    //    `factory` binding and the clone stored in `rewrite_ctx`. Drop the
    //    context's reference first, then unwrap the local one.
    debug_assert_eq!(
        Rc::strong_count(&factory),
        2,
        "expected exactly 2 Rc references (factory + rewrite_ctx) before drop; \
         a rewrite rule stored an extra clone of the context — check column_ref_factory() call sites"
    );
    drop(rewrite_ctx);
    let factory = Rc::try_unwrap(factory)
        .expect(
            "ColumnRefFactory Rc must be uniquely owned after rewrite; \
             a rule cloned the context and did not drop the clone",
        )
        .into_inner();
    control.checkpoint(CompilePhase::Validate, 0)?;
    let mut memo = Memo::with_scalar_arena(arena.borrow().clone());
    memo.hash_join_enabled = options.is_enabled("JoinToHashJoin");
    memo.function_catalog = Some(function_catalog);
    memo.factory = factory;
    let root_group = memo_copy::opt_expr_to_memo(&rewritten_expr, &mut memo, control)?;

    // 6. Derive initial statistics.
    control.checkpoint(CompilePhase::Validate, 0)?;
    stats::derive_group_statistics(&mut memo, &stats_input, control)?;
    cascades_rules::json_grouping::prepare_json_grouping(&mut memo, &stats_input, control)?;

    // 6b. In-memo multi-candidate join reorder (StarRocks-aligned, one-shot):
    //     inject alternative join orders into each reorderable inner/cross
    //     chain so the cost search chooses among them with distribution
    //     awareness. Gated by the "MultiJoinReorder" name so
    //     `SET disable_optimizer_rules='MultiJoinReorder'` turns the pass off
    //     entirely; the legacy RBO reorder was retired, so this is now the only
    //     join-reorder mechanism.
    control.checkpoint(CompilePhase::Validate, 0)?;
    if options.is_enabled("MultiJoinReorder") {
        cascades_rules::multi_join_reorder::run_multi_join_reorder(
            &mut memo,
            &options.reorder,
            &stats_input,
            control,
        )?;
    }

    control.checkpoint(CompilePhase::Validate, 0)?;

    // 7. Explore: apply transformation rules (logical -> logical). When the
    //    caller supplied usable MV candidates, append the MvRewrite rule so it
    //    can inject MV-scan alternatives alongside the other transformations.
    let check_mv_reads = !mv_candidates.is_empty();
    let mut transform_rules = cascades_rules::all_transformation_rules();
    if !mv_candidates.is_empty() {
        transform_rules.push(Box::new(
            cascades_rules::mv_rewrite::rule::MvRewriteRule::new(mv_candidates),
        ));
    }
    explore(&mut memo, &transform_rules, &options, control)?;

    control.checkpoint(CompilePhase::Validate, 0)?;

    // 8. Implement: apply implementation rules (logical -> physical).
    let impl_rules = cascades_rules::all_implementation_rules();
    implement(&mut memo, &impl_rules, &options, control)?;

    // 9. Re-derive statistics for any newly created groups (e.g. from AggSplit).
    control.checkpoint(CompilePhase::Validate, 0)?;
    stats::derive_group_statistics(&mut memo, &stats_input, control)?;

    control.checkpoint(CompilePhase::Validate, 0)?;

    // 10. Top-down search with property enforcement.
    let mut optimized_tree = if check_mv_reads {
        mv_read_consistency::search(
            &mut memo,
            root_group,
            &root_required,
            &stats_input,
            &options.cost_options,
            control,
        )?
    } else {
        let mut context =
            search::SearchContext::new(stats_input, options.cost_options.clone(), control);
        context.optimize_group(&memo, root_group, &root_required)?;
        extract::extract_best(
            &mut memo,
            root_group,
            &root_required,
            &context.winners,
            control,
        )?
    };

    // Optimizer output contract: the physical tree produced here carries no
    // runtime-filter annotations. CSE and pure physical/scalar rewrites may
    // remain optimizer-side, but runtime-filter placement depends on the
    // distributed topology and therefore lives in
    // planner::physical::runtime_filter_placement after the optimizer->planner bridge.
    // Do not add downstream execution annotations to optimizer output here.

    // 12. Common-subexpression elimination (materializes repeats as Project columns).
    control.checkpoint(CompilePhase::Validate, 0)?;
    cse_pass::rewrite(
        &mut optimized_tree,
        &mut memo.scalars,
        &mut memo.factory,
        &options,
        control,
    )?;
    optimized_tree::attach_scalar_arena(&mut optimized_tree, Arc::new(memo.scalars.clone()));

    control.checkpoint(CompilePhase::Validate, 0)?;
    Ok(optimized_tree)
}

fn validate_query_stats_bound(
    expr: &OptExpr,
    work: &mut CompileCheckpoints<'_>,
) -> Result<(), SqlCompileError> {
    let mut pending = vec![expr];
    while let Some(expr) = pending.pop() {
        work.step()?;
        match &expr.op {
            Operator::LogicalScan(scan) | Operator::PhysicalScan(scan)
                if scan.stats_ref.is_none() =>
            {
                return Err(SqlCompileError::Compilation(format!(
                    "optimizer scan statistics are not bound for table {}",
                    scan.table.name
                )));
            }
            _ => {}
        }
        for child in expr.children.iter().rev() {
            work.step()?;
            pending.push(child);
        }
    }
    Ok(())
}

#[cfg(test)]
#[test]
fn optimizer_rejects_unbound_scan_stats() {
    use arrow::datatypes::DataType;

    use crate::common::OutputColumn;
    use crate::optimizer::operator::{Operator, ScanOp};
    use crate::planner::table::TableDef;

    let expr = OptExpr::leaf(Operator::LogicalScan(ScanOp {
        database: "db".to_string(),
        table: TableDef {
            name: "unbound_table".to_string(),
            columns: vec![],
            iceberg_row_lineage_metadata_columns: vec![],
            source: crate::compiler::mv_rewrite::test_scan_source(
                crate::planner::table::SqlScanKind::ConnectorRead,
            ),
        },
        alias: None,
        stats_ref: None,
        columns: vec![OutputColumn {
            column_id: crate::column_id::ColumnId::new_for_test(1),
            name: "k".to_string(),
            value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int64, true),

            is_internal: false,
        }],
        predicates: vec![],
        required_columns: None,
        mv_rewritten_from: None,
    }));

    let mut work =
        CompileCheckpoints::try_new(test_optimizer_control(), CompilePhase::Validate).unwrap();
    let err =
        validate_query_stats_bound(&expr, &mut work).expect_err("unbound scan must be rejected");
    assert!(
        err.to_string()
            .contains("optimizer scan statistics are not bound"),
        "unexpected error: {err}"
    );
}

/// True if `name` is the stable name of any rule that participates in
/// the standard `optimize()` rule pipelines (query logical rewrite,
/// CBO transformations, CBO implementations).
///
/// Used by the server-side `SET disable_optimizer_rules` parser to
/// detect typos in rule names so they can be surfaced via `warn!`
#[allow(
    dead_code,
    reason = "Retained for staged SQL planner migration consumers and test helpers."
)]
/// without rejecting the SET statement.
pub(crate) fn is_known_rule_name(name: &str) -> bool {
    cascades_rules::all_transformation_rules()
        .iter()
        .any(|r| r.name() == name)
        || cascades_rules::all_implementation_rules()
            .iter()
            .any(|r| r.name() == name)
        || rewrite::registry::is_known_rewrite_rule_name(name)
        || name == crate::planner::physical::runtime_filter_placement::RUNTIME_FILTER_RULE
        || name == cse_pass::CSE_RULE
        || name == cascades_rules::mv_rewrite::RULE_NAME
}

/// The existing optimizer time allowance can only shorten the admitted request.
/// Work accounting remains with the caller; this wrapper creates no work budget.
struct OptimizerControl<'a> {
    request: &'a dyn PureCompileControl,
    deadline: Instant,
}
impl PureCompileControl for OptimizerControl<'_> {
    fn checkpoint(&self, phase: CompilePhase, work: u32) -> Result<(), CompileControlError> {
        self.request.checkpoint(phase, work)?;
        if Instant::now() >= self.deadline {
            return Err(CompileControlError::DeadlineExceeded);
        }
        Ok(())
    }
}

#[cfg(any(test, novarocks_dev_controls))]
pub(crate) fn test_optimizer_control() -> &'static dyn PureCompileControl {
    static CONTROL: std::sync::LazyLock<crate::compiler::SqlCompileControl> =
        std::sync::LazyLock::new(crate::compiler::SqlCompileControl::unbounded);
    &*CONTROL
}

/// Apply transformation rules to all groups in a fixed-point loop.
///
/// Terminates when:
/// - No new expressions are added (fixed-point)
/// - Iteration limit reached
/// - Memo group count exceeds budget (join associativity explosion guard)
/// - Wall-clock deadline exceeded
const EXPLORE_MAX_ITERATIONS: usize = 16;

fn explore(
    memo: &mut Memo,
    rules: &[Box<dyn Rule>],
    options: &options::OptimizerOptions,
    control: &dyn PureCompileControl,
) -> Result<(), SqlCompileError> {
    let mut work = CompileCheckpoints::try_new(control, CompilePhase::Validate)?;
    for _round in 0..EXPLORE_MAX_ITERATIONS {
        work.step()?;
        let mut changed = false;
        let num_groups = memo.groups.len();
        for group_id in 0..num_groups {
            work.step()?;
            let mut exprs = Vec::with_capacity(memo.groups[group_id].logical_exprs.len());
            for expr in &memo.groups[group_id].logical_exprs {
                work.step()?;
                exprs.push(expr.clone());
            }
            for (expr_index, expr) in exprs.iter().enumerate() {
                work.step()?;
                for rule in rules {
                    work.step()?;
                    if !options.is_enabled(rule.name()) {
                        continue;
                    }
                    // D2 (reorder/associativity mutual exclusion): skip
                    // JoinAssociativity on chains the in-memo reorder pass owns —
                    // it already injected multi-candidate orders for them, so
                    // re-associating here is redundant double-enumeration. The
                    // group-count throttle stays as a backstop for chains the
                    // pass did not own (bailed, or beyond its size cap).
                    if rule.name() == "JoinAssociativity"
                        && (memo.reorder_owned_groups.contains(&group_id)
                            || memo.groups.len() > 200)
                    {
                        continue;
                    }
                    if rule.matches(&expr.op) {
                        let pattern = rule.pattern();
                        // Root the binder on the SAME expr legacy used. The
                        // snapshot's positional index equals its index in the
                        // live `logical_exprs`: rules only ever APPEND to the
                        // tail during explore (`add_expr_to_group`), never
                        // reorder/remove, so existing indices are stable.
                        // (MExpr ids are not unique across snapshots, so we key
                        // on position, not id.)
                        let bindings = crate::optimizer::binder::bind(
                            &pattern, memo, group_id, expr_index, control,
                        )?;
                        let bindings_slice: &[_] = if rule.first_match_only() {
                            &bindings[..bindings.len().min(1)]
                        } else {
                            &bindings
                        };
                        for binding in bindings_slice {
                            work.step()?;
                            work.flush()?;
                            let new_exprs = rule.apply_bound(binding, memo, control)?;
                            for new_expr in new_exprs {
                                work.step()?;
                                // Dedup: compare operator AND children to avoid
                                // infinite JoinCommutativity A<->B oscillation.
                                let mut already_exists = false;
                                for existing in &memo.groups[group_id].logical_exprs {
                                    work.step()?;
                                    if existing.children == new_expr.children
                                        && op_equal(&existing.op, &new_expr.op)
                                    {
                                        already_exists = true;
                                        break;
                                    }
                                }
                                if !already_exists {
                                    let mexpr = MExpr {
                                        id: next_expr_id_observed(memo, &mut work)?,
                                        op: new_expr.op,
                                        children: new_expr.children,
                                    };
                                    memo.add_expr_to_group(group_id, mexpr);
                                    changed = true;
                                }
                            }
                        }
                    }
                }
            }
            // Stop if memo grew too large (exponential join enumeration). This
            // is a hard cap, not an error: explore returns early and the best
            // plan is extracted from whatever groups exist. Application
            // diagnostics, not the compiler, own observability of the cap.
            if memo.groups.len() > options.cbo_max_groups {
                work.finish()?;
                return Ok(());
            }
        }
        if !changed {
            break;
        }
    }
    work.finish()?;
    Ok(())
}

/// Apply implementation rules to all groups to a fixed point.
///
/// Some implementation rules allocate intermediate groups while lowering one
/// logical expression. The fixed-point loop visits those new groups, but each
/// logical expression is implemented by each rule at most once; otherwise rules
/// that allocate fresh child groups on every apply can keep the loop alive
/// indefinitely. Physical alternatives are deduplicated by both operator and
/// children so child-distinct alternatives remain visible to search.
fn implement(
    memo: &mut Memo,
    rules: &[Box<dyn Rule>],
    options: &options::OptimizerOptions,
    control: &dyn PureCompileControl,
) -> Result<(), SqlCompileError> {
    let mut work = CompileCheckpoints::try_new(control, CompilePhase::Validate)?;
    let mut implemented_logical_rules = HashSet::new();
    let mut changed = true;
    while changed {
        work.step()?;
        changed = false;
        let num_groups = memo.groups.len();
        for group_id in 0..num_groups {
            work.step()?;
            let mut exprs = Vec::with_capacity(memo.groups[group_id].logical_exprs.len());
            for expr in &memo.groups[group_id].logical_exprs {
                work.step()?;
                exprs.push(expr.clone());
            }
            for (expr_index, expr) in exprs.iter().enumerate() {
                work.step()?;
                for rule in rules {
                    work.step()?;
                    if !options.is_enabled(rule.name()) {
                        continue;
                    }
                    if should_skip_single_dedup_implementation(
                        rule.name(),
                        &expr.op,
                        memo,
                        group_id,
                    ) {
                        continue;
                    }
                    if rule.matches(&expr.op) {
                        let application_key = (
                            group_id,
                            expr.children.clone(),
                            format!("{:?}", expr.op),
                            rule.name().to_string(),
                        );
                        if !implemented_logical_rules.insert(application_key) {
                            continue;
                        }
                        let pattern = rule.pattern();
                        // Root the binder on the SAME expr legacy used. The
                        // snapshot's positional index equals its index in the
                        // live `logical_exprs`: implement only appends (physical
                        // alternatives and any newly-allocated groups go
                        // elsewhere/at the tail), so existing logical indices are
                        // stable. (MExpr ids are not unique, so we key on
                        // position, not id.)
                        let bindings = crate::optimizer::binder::bind(
                            &pattern, memo, group_id, expr_index, control,
                        )?;
                        let bindings_slice: &[_] = if rule.first_match_only() {
                            &bindings[..bindings.len().min(1)]
                        } else {
                            &bindings
                        };
                        for binding in bindings_slice {
                            work.step()?;
                            work.flush()?;
                            let new_exprs = rule.apply_bound(binding, memo, control)?;
                            for new_expr in new_exprs {
                                work.step()?;
                                let mut already_exists = false;
                                for existing in &memo.groups[group_id].physical_exprs {
                                    work.step()?;
                                    if existing.children == new_expr.children
                                        && op_equal(&existing.op, &new_expr.op)
                                    {
                                        already_exists = true;
                                        break;
                                    }
                                }
                                if !already_exists {
                                    let mexpr = MExpr {
                                        id: next_expr_id_observed(memo, &mut work)?,
                                        op: new_expr.op,
                                        children: new_expr.children,
                                    };
                                    memo.add_expr_to_group(group_id, mexpr);
                                    changed = true;
                                }
                            }
                        }
                    }
                }
            }
        }
    }
    work.finish()?;
    Ok(())
}

fn next_expr_id_observed(
    memo: &Memo,
    work: &mut CompileCheckpoints<'_>,
) -> Result<usize, SqlCompileError> {
    let mut count = 0usize;
    for group in &memo.groups {
        work.step()?;
        count = count
            .checked_add(group.logical_exprs.len())
            .and_then(|count| count.checked_add(group.physical_exprs.len()))
            .ok_or(SqlCompileError::ResourceExhausted)?;
    }
    Ok(count)
}

fn should_skip_single_dedup_implementation(
    rule_name: &str,
    op: &Operator,
    memo: &Memo,
    group_id: usize,
) -> bool {
    rule_name == "AggToHashAgg"
        && is_single_pure_group_dedup(op)
        && memo.groups[group_id]
            .logical_exprs
            .iter()
            .any(|expr| is_split_global_aggregate(&expr.op))
}

fn is_single_pure_group_dedup(op: &Operator) -> bool {
    matches!(
        op,
        Operator::LogicalAggregate(agg)
            if agg.stage == operator::AggStage::Single
                && !agg.group_by.is_empty()
                && agg.aggregates.is_empty()
    )
}

fn is_split_global_aggregate(op: &Operator) -> bool {
    matches!(
        op,
        Operator::LogicalAggregate(agg)
            if agg.stage == operator::AggStage::Global && agg.is_split
    )
}

/// Shallow equality check for operators (structural comparison via Debug format).
///
/// This is conservative: two operators are equal only if their Debug
/// representations match exactly. False negatives are harmless (we just
/// keep a duplicate in the group).
fn op_equal(a: &Operator, b: &Operator) -> bool {
    format!("{:?}", a) == format!("{:?}", b)
}

/// Proof of a new binding authored after SQL analysis.
pub(crate) struct BindingAuthority(());

const BINDING_AUTHORITY: crate::binding::PlanBindingAuthority =
    crate::binding::PlanBindingAuthority::Optimizer(crate::optimizer::BindingAuthority(()));

#[cfg(test)]
mod is_known_rule_name_tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use crate::optimizer::memo::{MExpr, Memo};
    use crate::optimizer::operator::{
        AggMode, AggregateOutputLayout, LimitOp, LogicalAggregateOp, Operator, ValuesOp,
    };
    use crate::optimizer::rule::{NewExpr, Rule, RuleType};

    #[test]
    fn optimize_accepts_migrated_query_rewrite_pipeline() {
        use std::collections::HashMap;

        use crate::column_id::ColumnRefFactory;
        use crate::planner::logical::{LogicalPlanKind, LogicalPlanNode};
        use crate::planner::payload::PlanValuesNode;

        let plan = LogicalPlanNode::new(
            LogicalPlanKind::Values(PlanValuesNode {
                rows: vec![],
                columns: vec![],
            }),
            vec![],
            None,
        );
        let factory = ColumnRefFactory::new();
        let optimized_tree =
            optimize_logical(plan, &HashMap::new(), factory, Vec::new()).expect("optimize values");
        let optimized_tree_debug = format!("{optimized_tree:?}");
        assert!(optimized_tree_debug.contains("PhysicalValues"));
    }

    struct AllocatingLimitRule {
        apply_count: AtomicUsize,
    }

    impl Rule for AllocatingLimitRule {
        fn name(&self) -> &str {
            "AllocatingLimitRule"
        }

        fn rule_type(&self) -> RuleType {
            RuleType::Implementation
        }

        fn matches(&self, op: &Operator) -> bool {
            matches!(op, Operator::LogicalLimit(_))
        }

        fn apply(
            &self,
            expr: &MExpr,
            memo: &mut Memo,
            control: &dyn novarocks_scalar_types::PureCompileControl,
        ) -> Result<Vec<NewExpr>, crate::compiler::SqlCompileError> {
            let _ = control;

            let previous_count = self.apply_count.fetch_add(1, Ordering::SeqCst);
            assert_eq!(
                previous_count, 0,
                "same logical expression should not be implemented twice by one rule"
            );
            let Operator::LogicalLimit(limit) = &expr.op else {
                return Ok(vec![]);
            };
            let child_group = memo.new_group(MExpr {
                id: memo.next_expr_id(),
                op: Operator::PhysicalValues(ValuesOp {
                    rows: vec![],
                    columns: vec![],
                }),
                children: vec![],
            });
            Ok(vec![NewExpr {
                op: Operator::PhysicalLimit(LimitOp {
                    limit: limit.limit,
                    offset: limit.offset,
                }),
                children: vec![child_group],
            }])
        }
    }

    struct LimitToPhysicalWithOriginalChildren;

    impl Rule for LimitToPhysicalWithOriginalChildren {
        fn name(&self) -> &str {
            "LimitToPhysicalWithOriginalChildren"
        }

        fn rule_type(&self) -> RuleType {
            RuleType::Implementation
        }

        fn matches(&self, op: &Operator) -> bool {
            matches!(op, Operator::LogicalLimit(_))
        }

        fn apply(
            &self,
            expr: &MExpr,
            _memo: &mut Memo,
            control: &dyn novarocks_scalar_types::PureCompileControl,
        ) -> Result<Vec<NewExpr>, crate::compiler::SqlCompileError> {
            let _ = control;

            let Operator::LogicalLimit(limit) = &expr.op else {
                return Ok(vec![]);
            };
            Ok(vec![NewExpr {
                op: Operator::PhysicalLimit(LimitOp {
                    limit: limit.limit,
                    offset: limit.offset,
                }),
                children: expr.children.clone(),
            }])
        }
    }

    fn logical_values_group(memo: &mut Memo) -> usize {
        memo.new_group(MExpr {
            id: memo.next_expr_id(),
            op: Operator::LogicalValues(ValuesOp {
                rows: vec![],
                columns: vec![],
            }),
            children: vec![],
        })
    }

    fn logical_limit(child: usize) -> MExpr {
        MExpr {
            id: 0,
            op: Operator::LogicalLimit(LimitOp {
                limit: Some(1),
                offset: Some(0),
            }),
            children: vec![child],
        }
    }

    fn pure_group_dedup_aggregate(memo: &mut Memo, child: usize) -> MExpr {
        let key_id = crate::column_id::ColumnId::new_for_test(9001);
        let key = memo.scalars.intern(
            crate::optimizer::scalar::ScalarNode::ColumnRef(key_id),
            novarocks_scalar_types::FunctionValueType::new(
                arrow::datatypes::DataType::Int32,
                false,
            ),
        );
        let output = crate::analysis::OutputColumn {
            column_id: key_id,
            name: "k".to_string(),
            value_type: novarocks_scalar_types::FunctionValueType::new(
                arrow::datatypes::DataType::Int32,
                false,
            ),

            is_internal: false,
        };
        MExpr {
            id: memo.next_expr_id(),
            op: Operator::LogicalAggregate(LogicalAggregateOp::single(
                vec![key],
                vec![],
                AggregateOutputLayout::new(vec![output.clone()], vec![]),
                vec![output],
            )),
            children: vec![child],
        }
    }

    fn hash_aggregate_modes(memo: &Memo, group_id: usize) -> Vec<AggMode> {
        memo.groups[group_id]
            .physical_exprs
            .iter()
            .filter_map(|expr| match &expr.op {
                Operator::PhysicalHashAggregate(op) => Some(op.mode),
                _ => None,
            })
            .collect()
    }

    #[test]
    fn implement_applies_allocating_rule_once_per_logical_expression() {
        let mut memo = Memo::new();
        let child = logical_values_group(&mut memo);
        let root = memo.new_group(logical_limit(child));
        let rule: Box<dyn Rule> = Box::new(AllocatingLimitRule {
            apply_count: AtomicUsize::new(0),
        });
        let options = options::OptimizerOptions::default_settings();

        implement(&mut memo, &[rule], &options, test_optimizer_control()).unwrap();

        assert_eq!(memo.groups[root].physical_exprs.len(), 1);
        assert_eq!(memo.groups.len(), 3);
    }

    #[test]
    fn implement_preserves_child_distinct_physical_alternatives() {
        let mut memo = Memo::new();
        let child_a = logical_values_group(&mut memo);
        let child_b = logical_values_group(&mut memo);
        let root = memo.new_group(logical_limit(child_a));
        memo.add_expr_to_group(root, logical_limit(child_b));
        let rule: Box<dyn Rule> = Box::new(LimitToPhysicalWithOriginalChildren);
        let options = options::OptimizerOptions::default_settings();

        implement(&mut memo, &[rule], &options, test_optimizer_control()).unwrap();

        let physical_children: Vec<_> = memo.groups[root]
            .physical_exprs
            .iter()
            .filter_map(|expr| match expr.op {
                Operator::PhysicalLimit(_) => Some(expr.children.clone()),
                _ => None,
            })
            .collect();
        assert_eq!(physical_children.len(), 2);
        assert!(physical_children.contains(&vec![child_a]));
        assert!(physical_children.contains(&vec![child_b]));
    }

    #[test]
    fn implement_skips_single_pure_dedup_only_when_split_alternative_exists() {
        let mut memo = Memo::new();
        let child = logical_values_group(&mut memo);
        let aggregate = pure_group_dedup_aggregate(&mut memo, child);
        let root = memo.new_group(aggregate);
        let options = options::OptimizerOptions::default_settings();

        explore(
            &mut memo,
            &[Box::new(
                cascades_rules::split_aggregate::SplitAggregateRule,
            )],
            &options,
            test_optimizer_control(),
        )
        .expect("split aggregate exploration");
        assert!(
            memo.groups[root]
                .logical_exprs
                .iter()
                .any(|expr| is_split_global_aggregate(&expr.op)),
            "split aggregate rule should add a global split alternative"
        );

        implement(
            &mut memo,
            &[Box::new(cascades_rules::implement::AggToHashAgg)],
            &options,
            test_optimizer_control(),
        )
        .unwrap();

        let modes = hash_aggregate_modes(&memo, root);
        assert!(
            !modes.contains(&AggMode::Single),
            "single pure dedup should be suppressed when split is available"
        );
        assert!(
            modes.contains(&AggMode::Global),
            "split global aggregate should remain implementable"
        );
    }

    #[test]
    fn implement_keeps_single_pure_dedup_when_split_rule_disabled() {
        let mut memo = Memo::new();
        let child = logical_values_group(&mut memo);
        let aggregate = pure_group_dedup_aggregate(&mut memo, child);
        let root = memo.new_group(aggregate);
        let mut options = options::OptimizerOptions::default_settings();
        options.disable("SplitAggregateRule");

        explore(
            &mut memo,
            &[Box::new(
                cascades_rules::split_aggregate::SplitAggregateRule,
            )],
            &options,
            test_optimizer_control(),
        )
        .expect("disabled split aggregate exploration");
        assert!(
            !memo.groups[root]
                .logical_exprs
                .iter()
                .any(|expr| is_split_global_aggregate(&expr.op)),
            "disabled SplitAggregateRule must not add a split alternative"
        );

        implement(
            &mut memo,
            &[Box::new(cascades_rules::implement::AggToHashAgg)],
            &options,
            test_optimizer_control(),
        )
        .unwrap();

        let modes = hash_aggregate_modes(&memo, root);
        assert!(
            modes.contains(&AggMode::Single),
            "single pure dedup remains the fallback when split is disabled"
        );
    }

    #[test]
    fn is_known_rule_name_recognizes_real_rule() {
        // JoinCommutativity is a transformation rule that has been stable
        // for a while; if this assertion fails because the rule was renamed,
        // pick another known rule name from src/sql/optimizer/cascades_rules/.
        assert!(is_known_rule_name("JoinCommutativity"));
    }

    #[test]
    fn is_known_rule_name_recognizes_split_aggregate_rule() {
        assert!(is_known_rule_name("SplitAggregateRule"));
    }

    #[test]
    fn is_known_rule_name_recognizes_push_topn_through_join_rule() {
        assert!(is_known_rule_name("PushTopNThroughJoin"));
    }

    #[test]
    fn is_known_rule_name_recognizes_push_topn_to_preagg_rule() {
        assert!(is_known_rule_name("PushDownTopNToPreAgg"));
    }

    #[test]
    fn is_known_rule_name_recognizes_mv_rewrite() {
        assert!(is_known_rule_name("MvRewrite"));
    }

    #[test]
    fn is_known_rule_name_does_not_recognize_removed_push_topn_through_aggregate_rule() {
        assert!(!is_known_rule_name("PushTopNThroughAggregate"));
    }

    #[test]
    fn is_known_rule_name_rejects_typos() {
        assert!(!is_known_rule_name("TotallyNotARealRule"));
        assert!(!is_known_rule_name(""));
    }

    #[test]
    fn is_known_rule_name_recognizes_runtime_filter() {
        assert!(is_known_rule_name("RuntimeFilterPushDown"));
    }

    #[test]
    fn is_known_rule_name_recognizes_cse_rule() {
        assert!(is_known_rule_name("CommonSubexpressionReuse"));
    }

    use arrow::datatypes::DataType;

    use crate::analysis::OutputColumn;
    use crate::binding::{SqlTableBindingId, SqlTableBindingScopeId};
    use crate::column_id::{ColumnId, ColumnRefFactory};
    use crate::planner::table::{
        ScanSource, SqlScanKind, SqlScanSource, SqlTableIdentity, SqlTableVersionSelector, TableDef,
    };
    use novarocks_catalog_types::schema::ColumnDef;
    use std::num::{NonZeroU32, NonZeroU64};

    use crate::optimizer::scalar::{HashableLiteral, ScalarArena, ScalarNode};
    use crate::optimizer::stats_input::{
        BaseColumnStatistics, BaseTableStatistics, QueryStatsSnapshot, StatValue, StatsRef,
        StatsSource,
    };
    use crate::planner::logical::LogicalPlanNode;
    use crate::planner::optimizer_bridge::logical::try_to_optimizer_expr;

    fn optimize_logical(
        plan: LogicalPlanNode,
        table_stats: &HashMap<String, TableStatistics>,
        factory: ColumnRefFactory,
        mv_candidates: Vec<cascades_rules::mv_rewrite::MvRewriteCandidate>,
    ) -> Result<OptimizedOperatorNode, String> {
        optimize_logical_with_settings(
            plan,
            table_stats,
            factory,
            mv_candidates,
            &crate::optimizer::options::SessionOptimizerSettings::default(),
        )
    }

    fn optimize_logical_with_settings(
        plan: LogicalPlanNode,
        table_stats: &HashMap<String, TableStatistics>,
        factory: ColumnRefFactory,
        mv_candidates: Vec<cascades_rules::mv_rewrite::MvRewriteCandidate>,
        settings: &crate::optimizer::options::SessionOptimizerSettings,
    ) -> Result<OptimizedOperatorNode, String> {
        let mut scalar_arena = ScalarArena::new();
        let plan_expr = try_to_optimizer_expr(
            &plan,
            &mut scalar_arena,
            crate::optimizer::test_optimizer_control(),
        )
        .unwrap();
        optimize_with_test_table_statistics(
            plan_expr,
            scalar_arena,
            table_stats,
            factory,
            mv_candidates,
            settings,
        )
    }

    fn optimize_logical_with_root_distribution(
        plan: LogicalPlanNode,
        table_stats: &HashMap<String, TableStatistics>,
        factory: ColumnRefFactory,
        root_distribution: DistributionSpec,
    ) -> Result<OptimizedOperatorNode, String> {
        let mut scalar_arena = ScalarArena::new();
        let plan_expr = try_to_optimizer_expr(
            &plan,
            &mut scalar_arena,
            crate::optimizer::test_optimizer_control(),
        )
        .unwrap();
        optimize_with_root_distribution_and_test_table_statistics(
            plan_expr,
            scalar_arena,
            table_stats,
            factory,
            root_distribution,
            &crate::optimizer::options::SessionOptimizerSettings::default(),
        )
    }

    fn test_binding() -> SqlTableBindingId {
        SqlTableBindingId::new(
            SqlTableBindingScopeId::new(NonZeroU64::new(1).expect("non-zero test scope")),
            NonZeroU32::new(1).expect("non-zero test binding"),
        )
    }

    fn iceberg_table(catalog: &str, ns: &str, tbl: &str, columns: &[&str]) -> TableDef {
        TableDef {
            name: tbl.to_string(),
            columns: columns
                .iter()
                .map(|name| ColumnDef {
                    name: name.to_string(),
                    data_type: DataType::Int64,
                    nullable: true,
                    write_default: None,
                    logical_type: None,
                })
                .collect(),
            iceberg_row_lineage_metadata_columns: vec![],
            source: ScanSource::Sql(SqlScanSource::new(
                test_binding(),
                SqlTableIdentity {
                    catalog: catalog.to_string(),
                    namespace: ns.to_string(),
                    table: tbl.to_string(),
                },
                SqlScanKind::Data {
                    version: SqlTableVersionSelector::Current,
                },
            )),
        }
    }

    #[test]
    fn sqlx2_planner_vocabulary_optimizer_uses_tokenized_scan_facts() {
        let table = iceberg_table("cat", "ns", "t", &["value"]);
        let ScanSource::Sql(source) = table.source;
        assert_eq!(source.table.catalog, "cat");
        assert_eq!(source.table.namespace, "ns");
        assert_eq!(source.table.table, "t");
        assert_eq!(
            source.kind,
            SqlScanKind::Data {
                version: SqlTableVersionSelector::Current,
            }
        );
    }

    fn int_col(id: u32, name: &str) -> OutputColumn {
        OutputColumn {
            column_id: ColumnId::new_for_test(id),
            name: name.to_string(),
            value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int64, true),

            is_internal: false,
        }
    }

    fn scalar_col(
        arena: &mut ScalarArena,
        column: &OutputColumn,
    ) -> crate::optimizer::scalar::ScalarId {
        arena.remember_source_column_display(column.column_id, None, column.name.clone());
        arena.intern(
            ScalarNode::ColumnRef(column.column_id),
            column.value_type.clone(),
        )
    }

    fn scalar_int(arena: &mut ScalarArena, value: i64) -> crate::optimizer::scalar::ScalarId {
        arena.intern(
            ScalarNode::Literal(HashableLiteral(crate::common::LiteralValue::Int(value))),
            novarocks_scalar_types::FunctionValueType::new(DataType::Int64, false),
        )
    }

    fn scalar_cmp(
        arena: &mut ScalarArena,
        left: crate::optimizer::scalar::ScalarId,
        op: crate::common::BinOp,
        value: i64,
    ) -> crate::optimizer::scalar::ScalarId {
        let right = scalar_int(arena, value);
        arena.test_intern_operator(
            op,
            left,
            right,
            novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
        )
    }

    fn scalar_cast_int64(
        arena: &mut ScalarArena,
        child: crate::optimizer::scalar::ScalarId,
    ) -> crate::optimizer::scalar::ScalarId {
        arena.intern(
            ScalarNode::Cast {
                cast_mode: None,
                child,
                target: DataType::Int64,
                decimal_overflow_policy: novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
            },
            novarocks_scalar_types::FunctionValueType::new(DataType::Int64, true),
        )
    }

    fn scalar_or(
        arena: &mut ScalarArena,
        left: crate::optimizer::scalar::ScalarId,
        right: crate::optimizer::scalar::ScalarId,
    ) -> crate::optimizer::scalar::ScalarId {
        arena.intern(
            ScalarNode::BooleanConnective {
                left,
                op: crate::common::BooleanOp::Or,
                right,
            },
            novarocks_scalar_types::FunctionValueType::new(DataType::Boolean, true),
        )
    }

    fn narrow_base_stats(row_count: u64, columns: &[&str]) -> BaseTableStatistics {
        BaseTableStatistics {
            row_count: StatValue::known(
                row_count,
                crate::optimizer::statistics::Confidence::Exact,
                StatsSource::TestFixture,
            ),
            columns: columns
                .iter()
                .map(|column| {
                    (
                        column.to_string(),
                        BaseColumnStatistics {
                            nulls_fraction: StatValue::known(
                                0.0,
                                crate::optimizer::statistics::Confidence::Exact,
                                StatsSource::TestFixture,
                            ),
                            average_row_size: StatValue::known(
                                1.0,
                                crate::optimizer::statistics::Confidence::Exact,
                                StatsSource::TestFixture,
                            ),
                            min_value: StatValue::known(
                                0.0,
                                crate::optimizer::statistics::Confidence::Exact,
                                StatsSource::TestFixture,
                            ),
                            max_value: StatValue::known(
                                100.0,
                                crate::optimizer::statistics::Confidence::Exact,
                                StatsSource::TestFixture,
                            ),
                            ndv: StatValue::missing(
                                crate::optimizer::stats_input::StatsMissingReason::ColumnNotReported(
                                    column.to_string(),
                                ),
                            ),
                        },
                    )
                })
                .collect(),
            source: StatsSource::TestFixture,
        }
    }

    fn plan_contains_mv_scan(node: &OptimizedOperatorNode, mv_name: &str) -> bool {
        match &node.op {
            Operator::PhysicalScan(scan) if scan.mv_rewritten_from.as_deref() == Some(mv_name) => {
                true
            }
            _ => node
                .children
                .iter()
                .any(|child| plan_contains_mv_scan(child, mv_name)),
        }
    }

    #[test]
    fn optimizer_selects_cheaper_exact_or_mv_candidate() {
        let installation = installation![Value];

        let base_a = int_col(1, "a");
        let base_b = int_col(2, "b");
        let base_v = int_col(3, "v");
        let base_table = iceberg_table("cat", "ns", "t", &["a", "b", "v"]);

        let mut query_scalars = ScalarArena::new();
        let query_a = scalar_col(&mut query_scalars, &base_a);
        let query_b = scalar_col(&mut query_scalars, &base_b);
        let query_predicate = {
            let query_a = scalar_cast_int64(&mut query_scalars, query_a);
            let query_b = scalar_cast_int64(&mut query_scalars, query_b);
            let left = scalar_cmp(&mut query_scalars, query_a, crate::common::BinOp::Gt, 10);
            let right = scalar_cmp(&mut query_scalars, query_b, crate::common::BinOp::Lt, 3);
            scalar_or(&mut query_scalars, left, right)
        };
        let scan = OptExpr::leaf(Operator::LogicalScan(crate::optimizer::operator::ScanOp {
            database: "ns".to_string(),
            table: base_table.clone(),
            alias: None,
            stats_ref: Some(StatsRef::new(0)),
            columns: vec![base_a.clone(), base_b.clone(), base_v.clone()],
            predicates: vec![query_predicate],
            required_columns: Some(vec![base_a.column_id, base_b.column_id]),
            mv_rewritten_from: None,
        }));
        let project_items = [base_a.clone(), base_b.clone()]
            .into_iter()
            .map(|column| crate::optimizer::operator::ScalarProjectItem {
                expr: scalar_col(&mut query_scalars, &column),
                output_name: column.name.clone(),
                output_column_id: column.column_id,
                expr_display: None,
            })
            .collect();
        let query = OptExpr::new(
            Operator::LogicalProject(crate::optimizer::operator::ProjectOp {
                items: project_items,
                output_qualifier: None,
            }),
            vec![scan],
        );

        let mv_a = int_col(100, "a");
        let mv_b = int_col(101, "b");
        let mv_v = int_col(102, "v");
        let mut mv_scalars = ScalarArena::new();
        let mv_a_ref = scalar_col(&mut mv_scalars, &mv_a);
        let mv_b_ref = scalar_col(&mut mv_scalars, &mv_b);
        let mv_predicate = {
            let mv_a_ref = scalar_cast_int64(&mut mv_scalars, mv_a_ref);
            let mv_b_ref = scalar_cast_int64(&mut mv_scalars, mv_b_ref);
            let left = scalar_cmp(&mut mv_scalars, mv_a_ref, crate::common::BinOp::Gt, 10);
            let right = scalar_cmp(&mut mv_scalars, mv_b_ref, crate::common::BinOp::Lt, 3);
            scalar_or(&mut mv_scalars, left, right)
        };
        let mv_scan = OptExpr::leaf(Operator::LogicalScan(crate::optimizer::operator::ScanOp {
            database: "ns".to_string(),
            table: iceberg_table("cat", "ns", "t", &["a", "b", "v"]),
            alias: None,
            stats_ref: None,
            columns: vec![mv_a.clone(), mv_b.clone(), mv_v.clone()],
            predicates: vec![],
            required_columns: None,
            mv_rewritten_from: None,
        }));
        let mv_expr = OptExpr::new(
            Operator::LogicalFilter(crate::optimizer::operator::FilterOp {
                predicate: mv_predicate,
            }),
            vec![mv_scan],
        );
        let mv_desc = cascades_rules::mv_rewrite::descriptor::SpjgDescriptor::from_opt_expr(
            &mv_expr,
            &mut mv_scalars,
            test_optimizer_control(),
        )
        .expect("mv descriptor");
        let candidate = cascades_rules::mv_rewrite::MvRewriteCandidate {
            mv_name: "or_mv".to_string(),
            output_targets: (0..mv_desc.outputs.len()).collect(),
            mv: mv_desc,
            mv_scalars,
            target_database: "ns".to_string(),
            target_table: iceberg_table("cat", "ns", "or_mv", &["a", "b", "v"]),
            target_stats_ref: StatsRef::new(1),
            selection: Some(
                crate::compiler::SqlMvRewriteSelectionFacts::try_new(
                    [7; 16],
                    [9; 32],
                    vec!["cat.ns.t".to_string()],
                )
                .expect("valid MV publication selection"),
            ),
        };

        let mut stats = QueryStatsSnapshot::empty();
        stats.insert(
            StatsRef::new(0),
            "cat.ns.t",
            narrow_base_stats(2_400, &["a", "b", "v"]),
        );
        stats.insert(
            StatsRef::new(1),
            "cat.ns.or_mv",
            narrow_base_stats(1_680, &["a", "b", "v"]),
        );

        let optimized_tree = optimize(
            query,
            query_scalars,
            &stats,
            ColumnRefFactory::new(),
            vec![candidate],
            OptimizerEnvironment::new(
                &without_constant_folding(
                    crate::optimizer::options::SessionOptimizerSettings::default(),
                ),
                std::sync::Arc::new(installation.metadata().clone()),
                installation.clone(),
                novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
                test_optimizer_control(),
            ),
        )
        .expect("optimize");

        assert!(
            plan_contains_mv_scan(&optimized_tree, "or_mv"),
            "optimizer should select the cheaper exact OR MV alternative, got {optimized_tree:#?}"
        );
    }

    #[test]
    fn optimize_implements_assert_one_row() {
        use std::collections::HashMap;

        use crate::column_id::ColumnRefFactory;
        use crate::planner::logical::{LogicalPlanKind, LogicalPlanNode};
        use crate::planner::payload::{PlanAssertOneRowNode, PlanValuesNode};

        let plan = LogicalPlanNode::new(
            LogicalPlanKind::AssertOneRow(PlanAssertOneRowNode::global_at_most_one("select 1")),
            vec![LogicalPlanNode::new(
                LogicalPlanKind::Values(PlanValuesNode {
                    rows: vec![],
                    columns: vec![],
                }),
                vec![],
                None,
            )],
            None,
        );
        let factory = ColumnRefFactory::new();
        let optimized_tree = optimize_logical(plan, &HashMap::new(), factory, Vec::new())
            .expect("optimize assert one row");
        let optimized_tree_debug = format!("{optimized_tree:?}");
        assert!(optimized_tree_debug.contains("PhysicalAssertOneRow"));
    }

    #[test]
    fn optimize_preserves_recursion_probe_depth_through_both_bridges() {
        use crate::planner::logical::LogicalPlanKind;
        use crate::planner::payload::{PlanAssertOneRowNode, PlanValuesNode};

        let depth = NonZeroU32::new(2).unwrap();
        let plan = LogicalPlanNode::new(
            LogicalPlanKind::AssertOneRow(PlanAssertOneRowNode::recursion_probe(depth)),
            vec![LogicalPlanNode::new(
                LogicalPlanKind::Values(PlanValuesNode {
                    rows: vec![],
                    columns: vec![],
                }),
                vec![],
                None,
            )],
            None,
        );
        let optimized =
            optimize_logical(plan, &HashMap::new(), ColumnRefFactory::new(), Vec::new()).unwrap();
        assert!(
            matches!(&optimized.op, Operator::PhysicalAssertOneRow(assertion)
            if assertion.0.recursion_probe_depth == Some(depth))
        );
    }

    #[test]
    fn optimize_rejects_residual_apply_when_rule_disabled() {
        use std::collections::{HashMap, HashSet};

        use arrow::datatypes::DataType;

        use crate::analysis::{ExprKind, OutputColumn, TypedExpr};
        use crate::column_id::{ColumnId, ColumnRefFactory};
        use crate::common::ApplyKind;
        use crate::planner::logical::{LogicalApplyNode, LogicalPlanKind, LogicalPlanNode};
        use crate::planner::payload::PlanValuesNode;

        let values = || {
            LogicalPlanNode::new(
                LogicalPlanKind::Values(PlanValuesNode {
                    rows: vec![],
                    columns: vec![],
                }),
                vec![],
                None,
            )
        };
        let plan = LogicalPlanNode::new(
            LogicalPlanKind::apply(LogicalApplyNode {
                kind: ApplyKind::Scalar,
                subquery_expr: TypedExpr {
                    kind: ExprKind::ColumnRef {
                        column_id: ColumnId(5),
                        qualifier: None,
                        column: "sq".to_string(),
                    },
                    value_type: novarocks_scalar_types::FunctionValueType::new(
                        DataType::Int64,
                        true,
                    ),
                },
                output_column: OutputColumn {
                    column_id: ColumnId(5),
                    name: "sq".to_string(),
                    value_type: novarocks_scalar_types::FunctionValueType::new(
                        DataType::Int64,
                        true,
                    ),

                    is_internal: true,
                },
                inner_output_column_id: ColumnId(5),
                correlation_column_ids: vec![],
                correlation_conjuncts: vec![],
                residual_predicate: None,
                need_check_max_rows: true,
                use_semi_anti: false,
                uncorrelated_outer_predicate_columns: HashSet::new(),
            }),
            vec![values(), values()],
            None,
        );

        // Disable ALL rules that could eliminate the Apply: ApplyException
        // (the SubqueryRewrite guard) AND the M1b decorrelation rules
        // (ScalarApplyToJoin, PushDownApplyAggFilter, PushDownApplyFilter).
        // With all three disabled, the Apply survives the SubqueryRewrite stage
        // and the non-disableable optimize() backstop (find_residual_apply) fires.
        let settings = crate::optimizer::options::SessionOptimizerSettings {
            disabled_rules: vec![
                "ApplyException".to_string(),
                "ScalarApplyToJoin".to_string(),
                "PushDownApplyAggFilter".to_string(),
                "PushDownApplyFilter".to_string(),
            ],
            ..Default::default()
        };
        let err = optimize_logical_with_settings(
            plan,
            &HashMap::new(),
            ColumnRefFactory::new(),
            Vec::new(),
            &settings,
        )
        .expect_err("backstop must reject the residual apply");
        assert!(
            err.contains("subquery decorrelation failed"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn optimize_with_root_distribution_overrides_default_gather_root() {
        use crate::analysis::ExprKind;
        use crate::catalog::PlannerTableProvider;
        use crate::column_id::ColumnRefFactory;
        use crate::optimizer::property::DistributionSpec;
        use crate::planner::logical::LogicalPlanKind;
        use crate::planner::table::TableDef;
        use novarocks_catalog_types::schema::ColumnDef;

        struct MinimalCatalog;
        impl MinimalCatalog {
            fn get_table(&self, _db: &str, table: &str) -> Result<TableDef, String> {
                match table {
                    "t1" => Ok(TableDef {
                        name: table.to_string(),
                        columns: vec![ColumnDef {
                            name: "k1".to_string(),
                            data_type: arrow::datatypes::DataType::Int64,
                            nullable: true,
                            write_default: None,
                            logical_type: None,
                        }],
                        iceberg_row_lineage_metadata_columns: vec![],
                        source: crate::compiler::mv_rewrite::test_scan_source(
                            crate::planner::table::SqlScanKind::ConnectorRead,
                        ),
                    }),
                    other => Err(format!("table not found: {other}")),
                }
            }
        }
        impl PlannerTableProvider for MinimalCatalog {
            fn resolve_table_for_analysis(
                &self,
                catalog: Option<&str>,
                database: &str,
                table: &str,
            ) -> Result<crate::catalog::ResolvedAnalyzerTable, String> {
                let planner = self.get_table(database, table)?;
                Ok(crate::catalog::ResolvedAnalyzerTable::from_planner(
                    catalog, database, planner,
                ))
            }
        }

        let sql = "SELECT k1 FROM t1";
        let query = &novarocks_sql_parser::parser::parse_query(sql).expect("parse query");
        let (resolved, cte_registry, mut factory) =
            crate::analyzer::analyze(sql_catalog![Identity], query, &MinimalCatalog, "default")
                .expect("analyze");
        let logical = crate::planner::plan_query(
            resolved,
            cte_registry,
            &mut factory,
            crate::optimizer::rewrite::context::unbounded_rewrite_test_control(),
        )
        .expect("plan query");
        let hash_col = match &logical.kind {
            LogicalPlanKind::Project(project) => match &project.items[0].expr.kind {
                ExprKind::ColumnRef { column_id, .. } => *column_id,
                other => panic!("expected column projection, got {other:?}"),
            },
            other => panic!("expected project root, got {other:?}"),
        };

        let default_optimized_tree = optimize_logical(
            logical.clone(),
            &HashMap::new(),
            ColumnRefFactory::new(),
            Vec::new(),
        )
        .expect("default optimize");
        assert_root_distribution(&default_optimized_tree, &DistributionSpec::Gather);

        let root_distribution = DistributionSpec::shuffle_agg([hash_col]);
        let optimized_tree = optimize_logical_with_root_distribution(
            logical,
            &HashMap::new(),
            ColumnRefFactory::new(),
            root_distribution.clone(),
        )
        .expect("optimize with root distribution");
        assert_root_distribution(&optimized_tree, &root_distribution);
    }

    fn assert_root_distribution(
        optimized_tree: &crate::optimizer::optimized_tree::OptimizedOperatorNode,
        expected: &crate::optimizer::property::DistributionSpec,
    ) {
        match &optimized_tree.op {
            crate::optimizer::operator::Operator::PhysicalDistribution(op) => {
                assert_eq!(&op.spec, expected);
            }
            other => panic!("expected root PhysicalDistribution, got {other:?}"),
        }
    }

    #[test]
    fn optimize_preserves_ranking_window_partition_topn_sort() {
        use crate::catalog::PlannerTableProvider;
        use crate::common::SqlTopNType;
        use crate::optimizer::operator::Operator;
        use crate::optimizer::optimized_tree::OptimizedOperatorNode;
        use crate::planner::table::TableDef;
        use novarocks_catalog_types::schema::ColumnDef;

        struct RankingCatalog;
        impl RankingCatalog {
            fn get_table(&self, _db: &str, table: &str) -> Result<TableDef, String> {
                match table {
                    "rw_sales" => Ok(TableDef {
                        name: table.to_string(),
                        columns: vec![
                            ColumnDef {
                                name: "region".to_string(),
                                data_type: arrow::datatypes::DataType::Utf8,
                                nullable: true,
                                write_default: None,
                                logical_type: None,
                            },
                            ColumnDef {
                                name: "amount".to_string(),
                                data_type: arrow::datatypes::DataType::Int32,
                                nullable: true,
                                write_default: None,
                                logical_type: None,
                            },
                        ],
                        iceberg_row_lineage_metadata_columns: vec![],
                        source: crate::compiler::mv_rewrite::test_scan_source(
                            crate::planner::table::SqlScanKind::ConnectorRead,
                        ),
                    }),
                    other => Err(format!("table not found: {other}")),
                }
            }
        }
        impl PlannerTableProvider for RankingCatalog {
            fn resolve_table_for_analysis(
                &self,
                catalog: Option<&str>,
                database: &str,
                table: &str,
            ) -> Result<crate::catalog::ResolvedAnalyzerTable, String> {
                let planner = self.get_table(database, table)?;
                Ok(crate::catalog::ResolvedAnalyzerTable::from_planner(
                    catalog, database, planner,
                ))
            }
        }

        fn has_rank_partition_topn_sort(plan: &OptimizedOperatorNode) -> bool {
            if let Operator::PhysicalSort(sort) = &plan.op
                && sort.partition_limit == Some(2)
                && sort.topn_type == Some(SqlTopNType::Rank)
            {
                return true;
            }
            plan.children.iter().any(has_rank_partition_topn_sort)
        }

        fn logical_has_rank_partition_topn_sort(
            plan: &crate::planner::logical::LogicalPlanNode,
        ) -> bool {
            if let crate::planner::logical::LogicalPlanKind::Sort(sort) = &plan.kind
                && sort.partition_limit == Some(2)
                && sort.topn_type == Some(SqlTopNType::Rank)
            {
                return true;
            }
            plan.children
                .iter()
                .any(logical_has_rank_partition_topn_sort)
        }

        let sql = "
            SELECT *
            FROM (
                SELECT region, amount,
                       rank() OVER (PARTITION BY region ORDER BY amount DESC) AS rk
                FROM rw_sales
            ) t
            WHERE rk <= 2
            ORDER BY region, amount DESC
        ";
        let query = &novarocks_sql_parser::parser::parse_query(sql).expect("parse query");
        let (resolved, cte_registry, mut factory) = crate::analyzer::analyze(
            sql_catalog![Window, Value],
            query,
            &RankingCatalog,
            "default",
        )
        .expect("analyze");
        let logical = crate::planner::plan_query(
            resolved,
            cte_registry,
            &mut factory,
            crate::optimizer::rewrite::context::unbounded_rewrite_test_control(),
        )
        .expect("plan query");
        let mut scalars =
            crate::optimizer::scalar::ScalarArena::with_test_catalog(sql_catalog![Value, Window]);
        let opt_plan = crate::planner::optimizer_bridge::logical::try_to_optimizer_expr(
            &logical,
            &mut scalars,
            crate::optimizer::test_optimizer_control(),
        )
        .expect("logical to opt expr");
        let mut rewrite_ctx =
            crate::optimizer::rewrite::context::RewriteContext::for_query(["FoldConstant".into()]);
        rewrite_ctx.set_query_stats_input(
            crate::optimizer::stats_input::OptimizerStatsInput::from_test_table_statistics(
                &HashMap::new(),
            ),
        );
        let arena = std::rc::Rc::new(std::cell::RefCell::new(scalars));
        rewrite_ctx.set_scalar_arena(std::rc::Rc::clone(&arena));
        let rewritten_expr = crate::optimizer::rewrite::registry::query_rewrite_pipeline()
            .rewrite(opt_plan, &mut rewrite_ctx)
            .expect("rewrite pipeline");
        let rewritten_logical = crate::planner::optimizer_bridge::logical::to_logical_plan(
            rewritten_expr,
            &arena.borrow(),
        );
        assert!(
            logical_has_rank_partition_topn_sort(&rewritten_logical),
            "expected query rewrite pipeline to set ranking partition-topn, trace: {:#?}, got: {rewritten_logical:#?}",
            rewrite_ctx.trace().events()
        );
        let optimized_tree = optimize_logical(logical, &HashMap::new(), factory, Vec::new())
            .expect("optimize ranking window");

        assert!(
            has_rank_partition_topn_sort(&optimized_tree),
            "expected RankingWindowPredicatePushdown to survive into the physical plan, got: {optimized_tree:#?}"
        );
    }

    /// End-to-end proof: the full analyze → plan_query → optimize chain in
    /// the Apply framework turns a scalar subquery into a `LogicalPlanKind::Apply`, which
    /// M1b's `SubqueryRewrite` decorrelation rules (PushDownApplyAggFilter +
    /// ScalarApplyToJoin) rewrite into a LEFT OUTER JOIN over a vector
    /// aggregate. The optimized physical plan contains a HashJoin (or NestLoop)
    /// and no residual Apply node or "subquery decorrelation failed" error.
    #[test]
    fn scalar_subquery_decorrelates_to_join() {
        use crate::catalog::PlannerTableProvider;
        use crate::column_id::ColumnRefFactory;
        use crate::planner::table::TableDef;
        use novarocks_catalog_types::schema::ColumnDef;

        // Minimal catalog providing t1(k1, k2) and t2(k1, k2) — the same
        // shape the planner and analyzer test modules use.
        struct MinimalCatalog;
        impl MinimalCatalog {
            fn get_table(&self, _db: &str, table: &str) -> Result<TableDef, String> {
                match table {
                    "t1" | "t2" => Ok(TableDef {
                        name: table.to_string(),
                        columns: vec![
                            ColumnDef {
                                name: "k1".to_string(),
                                data_type: arrow::datatypes::DataType::Int64,
                                nullable: true,
                                write_default: None,
                                logical_type: None,
                            },
                            ColumnDef {
                                name: "k2".to_string(),
                                data_type: arrow::datatypes::DataType::Int64,
                                nullable: true,
                                write_default: None,
                                logical_type: None,
                            },
                        ],
                        iceberg_row_lineage_metadata_columns: vec![],
                        source: crate::compiler::mv_rewrite::test_scan_source(
                            crate::planner::table::SqlScanKind::ConnectorRead,
                        ),
                    }),
                    other => Err(format!("table not found: {other}")),
                }
            }
        }
        impl PlannerTableProvider for MinimalCatalog {
            fn resolve_table_for_analysis(
                &self,
                catalog: Option<&str>,
                database: &str,
                table: &str,
            ) -> Result<crate::catalog::ResolvedAnalyzerTable, String> {
                let planner = self.get_table(database, table)?;
                Ok(crate::catalog::ResolvedAnalyzerTable::from_planner(
                    catalog, database, planner,
                ))
            }
        }

        // A correlated WHERE-clause scalar subquery: aggregate inner with an
        // outer-column equality predicate. M1b decorrelates this shape into a
        // LEFT OUTER JOIN over a vector aggregate.
        let sql = "SELECT k1 FROM t1 WHERE k1 = (SELECT max(k2) FROM t2 WHERE t2.k1 = t1.k1)";

        // parse → analyze
        let query = &novarocks_sql_parser::parser::parse_query(sql).expect("parse must succeed");
        let (resolved, cte_registry, mut factory) = crate::analyzer::analyze(
            sql_catalog![Aggregate, Value],
            query,
            &MinimalCatalog,
            "default",
        )
        .expect("analyze with apply framework must succeed");

        // plan_query: turns the ApplyScalarSpec into LogicalPlanKind::Apply.
        let plan = crate::planner::plan_query(
            resolved,
            cte_registry,
            &mut factory,
            crate::optimizer::rewrite::context::unbounded_rewrite_test_control(),
        )
        .expect("plan_query with apply framework must succeed");

        // optimize: M1b's decorrelation rules must rewrite the Apply to a
        // join; no ApplyException error, no residual Apply.
        let optimized_tree =
            optimize_logical(plan, &HashMap::new(), ColumnRefFactory::new(), Vec::new()).expect(
                "optimize must succeed: M1b decorrelates correlated aggregate scalar subquery",
            );

        let physical_debug = format!("{optimized_tree:?}");
        // The correlated aggregate scalar path becomes a LEFT OUTER JOIN (HashJoin or NestLoop).
        assert!(
            physical_debug.contains("HashJoin") || physical_debug.contains("NestLoop"),
            "expected a join in the decorrelated plan; got: {physical_debug}"
        );
        // No residual Apply must survive.
        assert!(
            !physical_debug.contains("Apply"),
            "residual Apply must not appear in the decorrelated plan; got: {physical_debug}"
        );
    }
}
