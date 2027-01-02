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
pub(crate) mod cost;
mod cse_pass;
pub(crate) mod cte_rewrite;
pub(crate) mod derive;
pub(crate) mod estimate;
pub(crate) mod extract;
pub(crate) mod hash_join_key;
pub(crate) mod join_graph;
pub(crate) mod join_projection;
pub(crate) mod join_reorder;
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
pub(crate) mod statistics_demand;
pub(crate) mod stats;
pub(crate) mod stats_input;
#[cfg(test)]
mod tests;
pub(crate) mod topn_proof;
mod window_inputs;
mod window_order;

pub(crate) use memo::Memo;
pub(crate) use operator::Operator;
pub(crate) use optimized_tree::OptimizedOperatorNode;
pub(crate) use property::{DistributionSpec, OrderingSpec, PhysicalPropertySet};

use std::cell::RefCell;
#[cfg(test)]
use std::collections::HashMap;
use std::collections::{BTreeSet, HashSet};
use std::rc::Rc;
use std::sync::Arc;
use std::time::{Duration, Instant};

use crate::column_id::ColumnRefFactory;
use crate::compiler::rule_statistics::{RuleCheck, RuleRecorder, RuleStep};
use crate::compiler::{SqlCompileError, SqlRuleStatisticsObserver};
use crate::optimizer::opt_expr::OptExpr;
use crate::optimizer::scalar::ScalarArena;
#[cfg(test)]
use crate::optimizer::statistics::TableStatistics;
use crate::optimizer::stats_input::{OptimizerStatsInput, QueryStatsSnapshot};
use novarocks_failure_types::SharedFailureCause;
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

/// Name in the rule statistics of choosing the cheapest plan from the memo.
/// It covers the estimates that the choice needs.
const COST_BASED_SEARCH: &str = "CostBasedSearch";

/// Query-scoped services shared by every optimizer phase.
///
/// Keeping these together makes the optimizer boundary explicit and prevents
/// each newly installed resolver from becoming another positional entrypoint
/// argument.
#[derive(Clone)]
pub(crate) struct OptimizerEnvironment<'a> {
    settings: &'a options::SessionOptimizerSettings,
    workers: options::OptimizerWorkerCount,
    control: &'a dyn PureCompileControl,

    function_catalog: Arc<dyn crate::compiler::SqlFunctionCatalog>,
    sealed_functions: Arc<novarocks_functions::PureEngineFunctionCatalog>,
    decimal_overflow_policy: novarocks_scalar_types::DecimalOverflowPolicy,
    fold_dependency_observer: Option<Arc<dyn crate::compiler::SqlFoldDependencyObserver>>,
    json_path_fold_allocator: Option<Arc<crate::compiler::SqlJsonPathFoldAllocator>>,
    rule_statistics_observer: Option<Arc<SqlRuleStatisticsObserver>>,
}

impl<'a> OptimizerEnvironment<'a> {
    pub(crate) fn new(
        settings: &'a options::SessionOptimizerSettings,
        workers: options::OptimizerWorkerCount,
        function_catalog: Arc<dyn crate::compiler::SqlFunctionCatalog>,
        sealed_functions: Arc<novarocks_functions::PureEngineFunctionCatalog>,
        decimal_overflow_policy: novarocks_scalar_types::DecimalOverflowPolicy,
        control: &'a dyn PureCompileControl,
    ) -> Self {
        Self {
            settings,
            workers,
            function_catalog,
            sealed_functions,
            decimal_overflow_policy,
            control,
            fold_dependency_observer: None,
            json_path_fold_allocator: None,
            rule_statistics_observer: None,
        }
    }
    pub(crate) fn with_statement_services(
        mut self,
        control: &crate::compiler::SqlCompileControl,
    ) -> Self {
        self.fold_dependency_observer = control.fold_dependency_observer().cloned();
        self.json_path_fold_allocator = control.json_path_fold_allocator().cloned();
        self.rule_statistics_observer = control.rule_statistics_observer().cloned();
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
        .disabled_rules
        .push("RewriteCalendarPreimage".into());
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
            options::OptimizerWorkerCount::UNKNOWN,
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
            options::OptimizerWorkerCount::UNKNOWN,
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
    scalar_arena: ScalarArena,
    stats_input: OptimizerStatsInput,
    factory: ColumnRefFactory,
    mv_candidates: Vec<cascades_rules::mv_rewrite::MvRewriteCandidate>,
    root_required: PhysicalPropertySet,
    environment: OptimizerEnvironment<'_>,
) -> Result<OptimizedOperatorNode, SqlCompileError> {
    optimize_within(
        OPTIMIZE_TIMEOUT,
        plan_expr,
        scalar_arena,
        stats_input,
        factory,
        mv_candidates,
        root_required,
        environment,
    )
}

/// Own the rule records of one planning call, so that they outlive a failure,
/// and tell the time limit of the optimizer from the one of the statement.
fn optimize_within(
    limit: Duration,
    plan_expr: OptExpr,
    scalar_arena: ScalarArena,
    stats_input: OptimizerStatsInput,
    factory: ColumnRefFactory,
    mv_candidates: Vec<cascades_rules::mv_rewrite::MvRewriteCandidate>,
    root_required: PhysicalPropertySet,
    environment: OptimizerEnvironment<'_>,
) -> Result<OptimizedOperatorNode, SqlCompileError> {
    recorded(
        limit,
        Instant::now() + limit,
        environment,
        |environment, deadline, step| {
            let rewritten = rewrite_recorded(
                plan_expr,
                scalar_arena,
                stats_input,
                factory,
                mv_candidates,
                root_required,
                environment.clone(),
                deadline,
                step,
            )?;
            search_recorded(rewritten, environment, deadline, step)
        },
    )
}

fn recorded<'a, T>(
    limit: Duration,
    deadline: Instant,
    mut environment: OptimizerEnvironment<'a>,
    run: impl FnOnce(OptimizerEnvironment<'a>, Instant, &mut RuleStep<'_>) -> Result<T, SqlCompileError>,
) -> Result<T, SqlCompileError> {
    let observer = environment.rule_statistics_observer.take();
    let request = environment.control;
    let recorder = RuleRecorder::default();
    let mut cost_based_search = RuleStep::new(&recorder, COST_BASED_SEARCH);
    let mut result = run(environment, deadline, &mut cost_based_search);
    cost_based_search.planning_ended(&result);
    if matches!(result, Err(SqlCompileError::DeadlineExceeded)) && Instant::now() >= deadline {
        result = Err(match request.checkpoint(CompilePhase::Validate, 0) {
            Ok(()) => SqlCompileError::CompilationSource(SharedFailureCause::new(
                recorder.optimizer_timeout(limit),
            )),
            Err(statement) => statement.into(),
        });
    }
    recorder.hand_over(observer.as_deref());
    result
}

/// Owned boundary between logical rewrite and Memo construction.
/// No environment, borrowed control, callback or mutable Memo crosses it.
pub(crate) struct Rewritten {
    pub order_policy: options::OrderPolicy,
    pub expr: OptExpr,
    pub arena: ScalarArena,
    pub stats: OptimizerStatsInput,
    factory: ColumnRefFactory,
    candidates: Vec<cascades_rules::mv_rewrite::MvRewriteCandidate>,
    required: PhysicalPropertySet,
    deadline: Instant,
}

pub(crate) fn rewrite_for_relations(
    plan: OptExpr,
    arena: ScalarArena,
    stats: &QueryStatsSnapshot,
    factory: ColumnRefFactory,
    candidates: Vec<cascades_rules::mv_rewrite::MvRewriteCandidate>,
    distribution: Option<DistributionSpec>,
    environment: OptimizerEnvironment<'_>,
) -> Result<Rewritten, SqlCompileError> {
    let mut work = CompileCheckpoints::try_new(environment.control, CompilePhase::Validate)?;
    validate_query_stats_bound(&plan, &mut work)?;
    work.finish()?;
    recorded(
        OPTIMIZE_TIMEOUT,
        Instant::now() + OPTIMIZE_TIMEOUT,
        environment,
        |env, deadline, step| {
            rewrite_recorded(
                plan,
                arena,
                OptimizerStatsInput::from_query_stats(stats),
                factory,
                if distribution.is_some() {
                    Vec::new()
                } else {
                    candidates
                },
                distribution.map_or_else(PhysicalPropertySet::gather, |distribution| {
                    PhysicalPropertySet {
                        distribution,
                        ordering: OrderingSpec::Any,
                    }
                }),
                env,
                deadline,
                step,
            )
        },
    )
}
pub(crate) fn search_rewritten(
    plan: Rewritten,
    env: OptimizerEnvironment<'_>,
) -> Result<OptimizedOperatorNode, SqlCompileError> {
    let deadline = plan.deadline;
    recorded(OPTIMIZE_TIMEOUT, deadline, env, |env, _, step| {
        search_recorded(plan, env, deadline, step)
    })
}

fn rewrite_recorded(
    plan_expr: OptExpr,
    mut scalar_arena: ScalarArena,
    stats_input: OptimizerStatsInput,
    factory: ColumnRefFactory,
    mv_candidates: Vec<cascades_rules::mv_rewrite::MvRewriteCandidate>,
    root_required: PhysicalPropertySet,
    environment: OptimizerEnvironment<'_>,
    deadline: Instant,
    cost_based_search: &mut RuleStep<'_>,
) -> Result<Rewritten, SqlCompileError> {
    let recorder = cost_based_search.recorder();
    let OptimizerEnvironment {
        settings: session_settings,
        workers,
        function_catalog,
        sealed_functions,
        decimal_overflow_policy,
        control,
        fold_dependency_observer,
        json_path_fold_allocator,
        rule_statistics_observer: _,
    } = environment;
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
    let options = options::OptimizerOptions::from_session(session_settings, workers);
    let mut rewrite_ctx = rewrite::context::RewriteContext::for_query_with_settings(
        session_settings.clone(),
        decimal_overflow_policy,
        control,
    );
    rewrite_ctx.policy_mut().max_iterations = options.rewrite_max_iterations;
    rewrite_ctx.set_query_stats_input(stats_input.clone());
    rewrite_ctx.set_deadline(deadline);
    rewrite_ctx.set_rule_recorder(recorder);
    rewrite_ctx.set_column_ref_factory(Rc::clone(&factory));
    rewrite_ctx.set_fold_dependency_observer(fold_dependency_observer);
    rewrite_ctx.set_json_path_fold_allocator(json_path_fold_allocator);
    rewrite_ctx.set_function_catalog(Arc::clone(&function_catalog));
    rewrite_ctx.set_sealed_functions(Arc::clone(&sealed_functions));
    scalar_arena.bind_effect_environment(Arc::clone(&function_catalog), control)?;

    // A CTE read once is planned like a derived table. Inline it before the
    // rules run, so they see the joins and scans of its definition.
    let cte_ctx = cte_rewrite::collect_cte_counts(&plan_expr, control)?;
    let plan_expr =
        cte_rewrite::inline_single_use_ctes(plan_expr, &cte_ctx, &mut scalar_arena, control)?;

    let arena = Rc::new(RefCell::new(scalar_arena));
    rewrite_ctx.set_scalar_arena(Rc::clone(&arena));
    let rewritten_expr =
        rewrite::registry::query_rewrite_pipeline().rewrite(plan_expr, &mut rewrite_ctx)?;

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
    let mut factory = Rc::try_unwrap(factory)
        .expect(
            "ColumnRefFactory Rc must be uniquely owned after rewrite; \
             a rule cloned the context and did not drop the clone",
        )
        .into_inner();
    control.checkpoint(CompilePhase::Validate, 0)?;
    // Create the input layers after rewrites so that expression inlining
    // cannot move an endpoint check across a preceding boundary calculation.
    let mut rewritten_expr = window_inputs::prepare(
        rewritten_expr,
        &mut arena.borrow_mut(),
        &mut factory,
        control,
    )?;
    window_order::assign(&mut rewritten_expr, &arena.borrow(), control)?;
    let arena = Rc::try_unwrap(arena)
        .unwrap_or_else(|_| panic!("rewrite retained its scalar arena"))
        .into_inner();
    Ok(Rewritten {
        order_policy: options.order_policy(),
        expr: rewritten_expr,
        arena,
        stats: stats_input,
        factory,
        candidates: mv_candidates,
        required: root_required,
        deadline,
    })
}

fn search_recorded(
    plan: Rewritten,
    environment: OptimizerEnvironment<'_>,
    deadline: Instant,
    cost_based_search: &mut RuleStep<'_>,
) -> Result<OptimizedOperatorNode, SqlCompileError> {
    let recorder = cost_based_search.recorder();
    let bounded_control = OptimizerControl {
        request: environment.control,
        deadline,
    };
    let control: &dyn PureCompileControl = &bounded_control;
    let options =
        options::OptimizerOptions::from_session(environment.settings, environment.workers);
    let function_catalog = environment.function_catalog;
    let Rewritten {
        expr: rewritten_expr,
        arena,
        stats: stats_input,
        factory,
        candidates: mv_candidates,
        required: root_required,
        ..
    } = plan;
    let mut memo = Memo::with_scalar_arena(arena);
    memo.order_policy = options.order_policy();
    memo.topn_workers = options.topn_workers;
    memo.hash_join_enabled = options.is_enabled("JoinToHashJoin");
    memo.hash_join_build_side_choice =
        options.is_enabled(cascades_rules::implement::CHOOSE_BUILD_SIDE);
    memo.function_catalog = Some(function_catalog);
    memo.factory = factory;
    let root_group = memo_copy::opt_expr_to_memo(&rewritten_expr, &mut memo, control)?;

    // 6. Derive initial statistics.
    control.checkpoint(CompilePhase::Validate, 0)?;
    cost_based_search.part(|| stats::derive_group_statistics(&mut memo, &stats_input, control))?;
    cascades_rules::json_grouping::prepare_json_grouping(&mut memo, &stats_input, control)?;

    // 6b. Add the connected join orders of each region. The search below picks
    //     one of them together with its distribution.
    control.checkpoint(CompilePhase::Validate, 0)?;
    if options.join_reordering_strategy == options::JoinReorderingStrategy::Automatic {
        join_reorder::reorder_joins(
            &mut memo,
            root_group,
            options.max_reordered_joins,
            options.is_enabled(join_reorder::REORDER_SEMI_ANTI_JOINS),
            &stats_input,
            control,
            recorder,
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
    explore_with_stats(
        &mut memo,
        &transform_rules,
        &options,
        control,
        recorder,
        &stats_input,
    )?;

    control.checkpoint(CompilePhase::Validate, 0)?;

    // 8. Implement: apply implementation rules (logical -> physical).
    let impl_rules = cascades_rules::all_implementation_rules();
    implement(&mut memo, &impl_rules, &options, control, recorder)?;

    // 9. Re-derive statistics for any newly created groups (e.g. from AggSplit).
    control.checkpoint(CompilePhase::Validate, 0)?;
    cost_based_search.part(|| stats::derive_group_statistics(&mut memo, &stats_input, control))?;

    control.checkpoint(CompilePhase::Validate, 0)?;

    // 10. Top-down search with property enforcement.
    let mut optimized_tree = cost_based_search.part(|| {
        if check_mv_reads {
            return mv_read_consistency::search(
                &mut memo,
                root_group,
                &root_required,
                &stats_input,
                &options.cost_options,
                control,
            );
        }
        let mut context =
            search::SearchContext::new(stats_input, options.cost_options.clone(), control);
        context.optimize_group(&memo, root_group, &root_required)?;
        extract::extract_best(
            &mut memo,
            root_group,
            &root_required,
            &context.winners,
            control,
        )
    })?;
    cost_based_search.finish();

    // Optimizer output contract: the physical tree produced here carries no
    // runtime-filter annotations. CSE and pure physical/scalar rewrites may
    // remain optimizer-side, but runtime-filter placement depends on the
    // distributed topology and therefore lives in
    // planner::physical::runtime_filter_placement after the optimizer->planner bridge.
    // Do not add downstream execution annotations to optimizer output here.

    // 12. Common-subexpression elimination (materializes repeats as Project columns).
    control.checkpoint(CompilePhase::Validate, 0)?;
    recorder.step(
        cse_pass::CSE_RULE,
        options.is_enabled(cse_pass::CSE_RULE),
        || {
            cse_pass::rewrite(
                &mut optimized_tree,
                &mut memo.scalars,
                &mut memo.factory,
                &options,
                control,
            )
        },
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
/// The session registry rejects a `novarocks_disable_optimizer_rules` value
/// that contains any other name.
pub fn is_known_rule_name(name: &str) -> bool {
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
        || name == cascades_rules::implement::CHOOSE_BUILD_SIDE
        || name == join_reorder::REORDER_SEMI_ANTI_JOINS
}

/// Name of every rule that planning may record, each once: logical rewrites,
/// memo rules, join reordering, and the rewrites for reading and refreshing
/// materialized views. Whole-plan steps are not rules.
pub fn optimizer_rule_names() -> Vec<String> {
    let mut names: BTreeSet<String> = rewrite::registry::query_rewrite_pipeline()
        .rule_names()
        .into_iter()
        .chain(rewrite::registry::inlined_project_pipeline().rule_names())
        .chain(crate::planner::imv_rewrite::entrypoint::imv_rule_names())
        .chain([
            cascades_rules::mv_rewrite::RULE_NAME,
            join_reorder::REORDER_JOINS,
        ])
        .map(str::to_string)
        .collect();
    for rules in [
        cascades_rules::all_transformation_rules(),
        cascades_rules::all_implementation_rules(),
    ] {
        names.extend(rules.iter().map(|rule| rule.name().to_string()));
    }
    names.into_iter().collect()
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
/// - Wall-clock deadline exceeded
const EXPLORE_MAX_ITERATIONS: usize = 16;

#[cfg(test)]
fn explore(
    memo: &mut Memo,
    rules: &[Box<dyn Rule>],
    options: &options::OptimizerOptions,
    control: &dyn PureCompileControl,
    recorder: &RuleRecorder,
) -> Result<(), SqlCompileError> {
    explore_with_stats(
        memo,
        rules,
        options,
        control,
        recorder,
        &OptimizerStatsInput::from_query_stats(&QueryStatsSnapshot::empty()),
    )
}

fn explore_with_stats(
    memo: &mut Memo,
    rules: &[Box<dyn Rule>],
    options: &options::OptimizerOptions,
    control: &dyn PureCompileControl,
    recorder: &RuleRecorder,
    stats_input: &OptimizerStatsInput,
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
                    if rule.matches(&expr.op) {
                        // The snapshot's index is also the index in the live
                        // `logical_exprs`: rules only append to it.
                        changed |= check_memo_rule(
                            rule.as_ref(),
                            memo,
                            (group_id, expr_index),
                            control,
                            &mut work,
                            recorder,
                        )?;
                    }
                }
            }
        }
        // The next round can match a candidate against a newly formed
        // project, join or union. Derive its bindings before that happens.
        for id in num_groups..memo.groups.len() {
            work.step()?;
            if memo.groups[id].logical_props.is_none() {
                stats::derive_group_statistics_for(memo, id, stats_input, control)?;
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
    recorder: &RuleRecorder,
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
                for (rule_index, rule) in rules.iter().enumerate() {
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
                        // Positions identify the application: implement only
                        // appends, so an expression never moves or changes.
                        if !implemented_logical_rules.insert((group_id, expr_index, rule_index)) {
                            continue;
                        }
                        changed |= check_memo_rule(
                            rule.as_ref(),
                            memo,
                            (group_id, expr_index),
                            control,
                            &mut work,
                            recorder,
                        )?;
                    }
                }
            }
        }
    }
    work.finish()?;
    Ok(())
}

/// Apply a rule that accepts the operator of this expression to each of its
/// bindings. Returns whether the group got a new expression.
fn check_memo_rule(
    rule: &dyn Rule,
    memo: &mut Memo,
    expr: (memo::GroupId, usize),
    control: &dyn PureCompileControl,
    work: &mut CompileCheckpoints<'_>,
    recorder: &RuleRecorder,
) -> Result<bool, SqlCompileError> {
    let mut check = RuleCheck::default();
    let result = apply_to_bindings(rule, memo, expr, control, work, &mut check);
    recorder.finish(rule.name(), check, &result);
    result
}

/// Adding the results to the memo is not part of the time of the check.
fn apply_to_bindings(
    rule: &dyn Rule,
    memo: &mut Memo,
    (group_id, expr_index): (memo::GroupId, usize),
    control: &dyn PureCompileControl,
    work: &mut CompileCheckpoints<'_>,
    check: &mut RuleCheck,
) -> Result<bool, SqlCompileError> {
    let started = Instant::now();
    let bindings = binder::bind(&rule.pattern(), memo, group_id, expr_index, control);
    check.add_time(started.elapsed());
    let bindings = bindings?;
    let bindings = if rule.first_match_only() {
        &bindings[..bindings.len().min(1)]
    } else {
        &bindings[..]
    };
    let mut changed = false;
    for binding in bindings {
        work.step()?;
        work.flush()?;
        let started = Instant::now();
        let new_exprs = rule.apply_bound(binding, memo, control);
        let time = started.elapsed();
        check.add_time(time);
        check.executed(time);
        let mut added = false;
        for new_expr in new_exprs? {
            work.step()?;
            // Dedup on operator AND children avoids infinite
            // JoinCommutativity A<->B oscillation.
            added |= memo.add_expr_to_group(group_id, new_expr, work)?;
        }
        if added {
            check.changed();
            changed = true;
        }
    }
    Ok(changed)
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

fn pure_group_dedup(keys: usize, calls: usize) -> bool {
    keys != 0 && calls == 0
}

fn is_single_pure_group_dedup(op: &Operator) -> bool {
    matches!(
        op,
        Operator::LogicalAggregate(agg)
            if agg.stage == operator::AggStage::Single
                && pure_group_dedup(agg.group_by.len(), agg.aggregates.len())
    )
}

fn is_split_global_aggregate(op: &Operator) -> bool {
    matches!(
        op,
        Operator::LogicalAggregate(agg)
            if agg.stage == operator::AggStage::Global && agg.is_split
    )
}

/// Proof of a new binding authored after SQL analysis.
pub(crate) struct BindingAuthority(());

const BINDING_AUTHORITY: crate::binding::PlanBindingAuthority =
    crate::binding::PlanBindingAuthority::Optimizer(crate::optimizer::BindingAuthority(()));
