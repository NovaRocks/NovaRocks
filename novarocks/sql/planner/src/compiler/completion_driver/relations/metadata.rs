// SPDX-License-Identifier: Apache-2.0

//! Mark an aggregation input during the existing partition-selection walk.
//! The flag belongs to a path, since two scans of one table can have different
//! filters, projections, sampling and access policies.
use super::*;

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
