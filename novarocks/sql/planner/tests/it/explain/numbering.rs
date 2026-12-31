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

//! One number per fragment, the same in every form of EXPLAIN.

use arrow::datatypes::{DataType, Field};
use novarocks_physical_plan::{
    FragmentId, NodeKind, PhysicalPlan, StagePlacementPolicy, testkit as plans,
};
use novarocks_sql::compiler::{
    DistributedJson, ExplainLevel, ExplainRenderBudget, FragmentNumbers, SqlAuthoredPhysicalPlan,
    SqlCompileControl, SqlCompileIntent, SqlCompileProgress, SqlCompiler, SqlCompletedPlan,
    SqlFactBatch, SqlNeedBatch, render_completed_plan, render_completed_plan_tree,
};
use novarocks_sql::testkit::completion::display_request;
use std::collections::BTreeMap;

fn compile(sql: &str) -> SqlAuthoredPhysicalPlan {
    novarocks_sql_testkit::sql_source_with_declared_fields_in(
        crate::fixtures::without_builtins(),
        sql,
        &[Field::new("k", DataType::Int64, false)],
    )
}

fn numbers(plan: &PhysicalPlan) -> FragmentNumbers {
    let numbers = FragmentNumbers::new(plan, &SqlCompileControl::unbounded()).unwrap();
    for (number, &fragment) in (0..).zip(numbers.fragments()) {
        assert_eq!(numbers.get(fragment), Some(number));
        assert_eq!(numbers[fragment], number);
    }
    assert_eq!(numbers.fragments().len(), plan.fragments().len());
    assert_eq!(numbers.get(FragmentId::new(u32::MAX)), None);
    numbers
}

/// The fragments one fragment reads, in the order of its nodes.
fn sources(plan: &PhysicalPlan, fragment: FragmentId) -> Vec<FragmentId> {
    plan.fragments()[&fragment]
        .nodes()
        .values()
        .filter_map(|node| match &node.kind {
            NodeKind::ExchangeSource { edge, .. } => Some(plan.edges()[edge].source.fragment),
            _ => None,
        })
        .collect()
}

#[test]
fn the_fragment_that_delivers_the_rows_is_zero_wherever_the_planner_put_it() {
    // The planner finishes the merge of an ordered read last.
    let compiled = compile("SELECT k FROM t ORDER BY k");
    let plan = compiled.plan();
    let root = plan.result_port().unwrap().fragment;
    assert_ne!(root, FragmentId::new(0));
    let [leaf] = sources(plan, root)[..] else {
        panic!("one ordered input")
    };
    assert_eq!(numbers(plan).fragments(), [root, leaf]);
}

#[test]
fn a_fragment_read_twice_keeps_the_number_of_its_first_reader() {
    let compiled = compile(
        "WITH c AS (SELECT k FROM t)
         SELECT k FROM (SELECT k FROM c LIMIT 1) AS limited UNION ALL SELECT k FROM c",
    );
    let plan = compiled.plan();
    let root = plan.result_port().unwrap().fragment;
    let [union] = sources(plan, root)[..] else {
        panic!("one gathered input")
    };
    let [limited, shared] = sources(plan, union)[..] else {
        panic!("both arms of the union")
    };
    assert_eq!(sources(plan, limited), [shared]);
    // The limited arm comes first and brings what it reads along.
    assert_eq!(numbers(plan).fragments(), [root, union, limited, shared]);
}

#[test]
fn a_plan_without_a_result_starts_at_its_only_end() {
    let mut constants = plans::constant_fixture::ConstantFixture::new();
    let chain = plans::runtime_filter_wait::acyclic_cross_fragment_fixture(&mut constants);
    assert!(chain.plan.result_port().is_none());
    let [relay] = sources(&chain.plan, chain.target_fragment)[..] else {
        panic!("one build side")
    };
    assert_eq!(
        numbers(&chain.plan).fragments(),
        [
            chain.target_fragment,
            relay,
            chain.recursive_source_fragment
        ]
    );
}

/// A statement over generated rows needs no fact but the access decision.
fn explained(sql: &str) -> SqlCompletedPlan {
    let control = SqlCompileControl::unbounded();
    let request = display_request(
        installed![Numeric, Value, Aggregate],
        sql,
        SqlCompileIntent::Explain {
            level: ExplainLevel::Verbose,
            analyze: false,
        },
        51,
        control.clone(),
    )
    .require_relation_access()
    .try_into_completion()
    .unwrap();
    let mut progress = SqlCompiler::start(request, &control).unwrap();
    loop {
        let current = match progress {
            SqlCompileProgress::Complete(completed) => return completed,
            SqlCompileProgress::Incomplete(current) => current,
        };
        let SqlNeedBatch::RelationAccess { id, .. } = current.needs() else {
            panic!("generated rows need no catalog")
        };
        let allowed = SqlFactBatch::RelationAccess(*id);
        let current = current.for_distributed_json().unwrap();
        progress = SqlCompiler::finish(current, allowed, &control).unwrap();
    }
}

/// The text of every fragment under the number in its title.
fn sections(text: &str) -> BTreeMap<u32, &str> {
    let mut sections = text.split("PLAN FRAGMENT ").skip(1);
    let parsed: Vec<_> = sections
        .by_ref()
        .map(|section| {
            let (number, body) = section.split_once('\n').unwrap();
            (number.parse::<u32>().unwrap(), body)
        })
        .collect();
    // In the order of the numbers, without a gap.
    assert!(
        (0..)
            .zip(&parsed)
            .all(|(number, (title, _))| number == *title)
    );
    parsed.into_iter().collect()
}

#[test]
fn every_form_of_one_plan_gives_a_fragment_the_same_number() {
    let control = SqlCompileControl::unbounded();
    let texts = |plan: &PhysicalPlan| {
        let contract = render_completed_plan(
            plan,
            &[],
            ExplainLevel::Contract,
            None,
            ExplainRenderBudget::default(),
            &control,
        );
        let tree = render_completed_plan_tree(plan, ExplainLevel::Verbose, &control);
        [contract, tree].map(|lines| lines.unwrap().join("\n"))
    };

    let completed = explained(
        "WITH p AS (SELECT sequential_number AS k FROM TABLE(sequence(1, 1000))),
              b AS (SELECT sequential_number AS k FROM TABLE(sequence(1, 10)))
         SELECT p.k FROM p JOIN b ON p.k = b.k ORDER BY p.k",
    );
    let plan = completed.plan();
    let numbers = numbers(plan);
    let json = DistributedJson::new(plan, completed.display_annotations(), &control).unwrap();
    let document: BTreeMap<u32, serde_json::Value> =
        serde_json::from_str(&json.encode().unwrap()).unwrap();
    let [contract, tree] = texts(plan);
    let (contract, tree) = (sections(&contract), sections(&tree));
    assert!(contract.len() > 1);
    for (&id, fragment) in plan.fragments() {
        let number = numbers[id];
        assert_eq!(document[&number]["id"].as_str(), json.index().root(id));
        let root = format!(
            "[fragment={number}, node={}, depth=1]",
            fragment.root().get()
        );
        assert!(contract[&number].contains(&root), "{}", contract[&number]);
        for source in sources(plan, id) {
            let inbound = format!("source=f{}", numbers[source]);
            assert!(contract[&number].contains(&inbound), "{inbound}");
            let own = document[&number].to_string();
            let read = format!("\"sourceFragmentIds\":\"[{}]\"", numbers[source]);
            assert!(own.contains(&read), "{own}");
        }
        assert_eq!(
            tree[&number].contains("STREAM DATA SINK"),
            number != 0,
            "{}",
            tree[&number]
        );
    }

    // A placement that follows other fragments names them by these numbers.
    let compiled = compile(
        "WITH c AS (SELECT k FROM t)
         SELECT k FROM (SELECT k FROM c LIMIT 1) AS limited UNION ALL SELECT k FROM c",
    );
    let plan = compiled.plan();
    let numbers = self::numbers(plan);
    let [contract, tree] = texts(plan);
    let (contract, tree) = (sections(&contract), sections(&tree));
    let (id, followed) = plan
        .fragments()
        .iter()
        .find_map(|(id, fragment)| match fragment.stage_placement() {
            StagePlacementPolicy::FollowSources { sources } => Some((*id, sources[0])),
            _ => None,
        })
        .unwrap();
    assert_ne!(numbers[followed], followed.get());
    let expected = format!("follow-sources([{}])", numbers[followed]);
    for text in [contract[&numbers[id]], tree[&numbers[id]]] {
        assert!(text.contains(&expected), "{text}");
    }
}
