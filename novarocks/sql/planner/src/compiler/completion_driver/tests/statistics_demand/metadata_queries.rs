// SPDX-License-Identifier: Apache-2.0

//! Observe both sides of the private logical continuation. The connector's
//! answer is independent of the optimizer: it really has rows 1 and 2 when
//! static predicate pushdown is disabled.
use super::*;
use crate::compiler::{ConnectorRelationFact, RelationRequest};
use novarocks_connector_types::{
    ConnectorValue, RelationPushdown,
    relation::{DiscretePredicates, RelationGuarantee},
};

fn offer(sql: &str, enabled: bool, pushdown: bool, expected: bool) -> SqlCompilation {
    let mut input = request(
        installed![Aggregate, Numeric, Text, Value, Window],
        sql,
        SqlCompileIntent::Query,
    );
    input.session.optimizer_settings.optimize_metadata_queries = Some(enabled);
    input
        .session
        .optimizer_settings
        .enable_connector_static_predicate_pushdown = Some(pushdown);
    let mut step = bind_capable(input, RelationPushdown::PartitionSelection);
    if matches!(step.needs(), SqlNeedBatch::Statistics(_)) {
        step = incomplete(answer_statistics(step));
    }
    let SqlNeedBatch::ConnectorRelations(needs) = step.needs() else {
        panic!("missing selection for {sql}: {:?}", step.needs())
    };
    assert_eq!(needs.len(), 1, "{sql}");
    let RelationRequest::Base {
        read,
        discrete_predicates,
        ..
    } = &needs[0].request
    else {
        panic!("expected a base relation")
    };
    assert_eq!(*discrete_predicates, expected, "{sql}");
    if !pushdown {
        assert!(read.predicates().is_empty());
    }
    step
}

fn resume(step: SqlCompilation, values: Option<&[i64]>) -> SqlCompileProgress {
    let SqlNeedBatch::ConnectorRelations(needs) = step.needs() else {
        unreachable!()
    };
    let fact = ConnectorRelationFact {
        statistics: Default::default(),
        id: needs[0].id,
        guarantee: Some(RelationGuarantee::Exact),
        estimate: Default::default(),
        discrete_predicates: values.map(|v| DiscretePredicates {
            rows: v
                .iter()
                .map(|&n| vec![Some(ConnectorValue::BigInt(n))])
                .collect(),
        }),
    };
    SqlCompiler::finish(
        step,
        SqlFactBatch::ConnectorRelations(vec![fact].into()),
        &SqlCompileControl::unbounded(),
    )
    .unwrap()
}

#[test]
fn aggregate_eligibility_is_separate_from_cost_and_static_pushdown() {
    let max = "SELECT max(order_key) FROM orders";
    let _ = offer(max, false, true, false);
    let unavailable = incomplete(resume(offer(max, true, false, true), None));
    assert!(matches!(unavailable.needs(), SqlNeedBatch::ConnectorReads(reads) if reads.len()==1));
    for (sql, expected) in [
        ("SELECT min(order_key), max(order_key) FROM orders", true),
        ("SELECT count(DISTINCT order_key) FROM orders", true),
        ("SELECT DISTINCT order_key FROM orders LIMIT 5", true),
        ("SELECT count(*) FROM orders", false),
        ("SELECT sum(order_key), max(order_key) FROM orders", false),
        (
            "SELECT max(order_key) FROM orders TABLESAMPLE SYSTEM (50)",
            false,
        ),
        (
            "SELECT max(order_key) FROM orders TABLESAMPLE BERNOULLI (50)",
            false,
        ),
        (
            "SELECT max(r) FROM (SELECT random() AS r FROM orders)",
            false,
        ),
    ] {
        let _ = offer(sql, true, true, expected);
    }
}

#[test]
fn values_keep_the_scan_filter_once_and_preserve_an_empty_input() {
    for (sql, keys, filters) in [
        (
            "SELECT max(order_key) FROM orders WHERE order_key < 2",
            &[1, 2][..],
            1,
        ),
        ("SELECT max(order_key) FROM orders", &[][..], 0),
    ] {
        let step = offer(sql, true, false, true);
        let completed = resume(step, Some(keys)).into_complete().unwrap();
        let mut lengths = Vec::new();
        let mut observed = 0;
        for node in completed
            .plan()
            .fragments()
            .values()
            .flat_map(|f| f.nodes().values())
        {
            match &node.kind {
                NodeKind::Values { rows } => lengths.push(rows.len()),
                NodeKind::Filter { .. } => observed += 1,
                NodeKind::Scan { .. } => panic!("unexpected scan in {sql}"),
                _ => {}
            }
        }
        assert_eq!(lengths, [keys.len()], "{sql}");
        assert_eq!(observed, filters, "{sql}");
    }
}
