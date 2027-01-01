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

use super::*;
use crate::recipe::Recipe;
use novarocks_connector_types::{
    Bound, ConnectorExpression, ConnectorValue as V, ConnectorValueType as K, Domain, Range,
    ValueSet,
};
use novarocks_scalar_types::FunctionValueType;
use paimon::spec::{Datum, PredicateOperator as Op};

fn view() -> Table {
    Table::encode(Recipe{
        catalog:"lake".into(),generation:[1;32],origin:[2;32],database:"db".into(),name:"t".into(),
        location:"s3://lake/root/db.db/t".into(),branch:"main".into(),
        schema:serde_json::from_value(serde_json::json!({
            "version":3,"id":2,"fields":[{"id":4,"name":"day","type":"DATE"},{"id":6,"name":"id","type":"INT"},{"id":7,"name":"name","type":"STRING"}],
            "highestFieldId":7,"partitionKeys":["day"],"primaryKeys":[],"options":{},"comment":null
        })).unwrap(),snapshot:None,projection:vec![4,6,7],choices:Choices::default(),
    }).unwrap()
}
fn partition(table: &Table, day: i32) -> TupleDomain<Key> {
    TupleDomain::with_column_domains(
        [(
            table.keys().unwrap()[0].clone(),
            Domain::single_value(V::Date(day)).unwrap(),
        )]
        .into(),
    )
    .unwrap()
}
#[test]
fn sdk_exactness_and_full_translation_are_both_required() {
    let t = view();
    let c = Constraint::of_summary(partition(&t, -2));
    let applied=filter(&t,&c,|p|Ok(matches!(p,Predicate::Leaf{index:0,op:Op::Eq,literals,..} if literals==&[Datum::Date(-2)]))).unwrap().unwrap();
    assert!(unrestricted(applied.remaining_constraint()));
    assert_ne!(t.recipe_id(), applied.handle().recipe_id());
    assert_eq!(
        t.facts().unwrap().input_version(),
        applied.handle().facts().unwrap().input_version()
    );
    let applied = filter(&t, &c, |_| Ok(false)).unwrap().unwrap();
    assert_eq!(applied.remaining_constraint(), &c);
    let mut domains = c.summary().domains().unwrap().clone();
    domains.insert(t.keys().unwrap()[2].clone(), Domain::not_null(K::Varchar));
    let mixed = Constraint::of_summary(TupleDomain::with_column_domains(domains).unwrap());
    let partial = filter(&t, &mixed, |_| panic!("partial")).unwrap().unwrap();
    assert_eq!(partial.remaining_constraint(), &mixed);
    let unknown = Constraint::try_new(
        c.summary().clone(),
        ConnectorExpression::Constant {
            value: None,
            value_type: K::Boolean,
        },
        Default::default(),
    )
    .unwrap();
    assert!(filter(&t, &unknown, |_| panic!()).unwrap().is_none());
}
#[test]
fn range_union_keeps_nulls_and_all_boundaries_and_rejects_wrong_wire_index() {
    let t = view();
    let ranges = vec![
        Range::try_new(
            K::Integer,
            Bound::Exclusive(V::Integer(-1)),
            Bound::Inclusive(V::Integer(4)),
        )
        .unwrap(),
        Range::equal(V::Integer(9)),
    ];
    let domain = Domain::new(ValueSet::of_ranges(K::Integer, ranges).unwrap(), true);
    let offer =
        TupleDomain::with_column_domains([(t.keys().unwrap()[1].clone(), domain)].into()).unwrap();
    let (p, whole) = predicate::translate(&t, &offer, None).unwrap().unwrap();
    assert!(whole);
    let Predicate::Or(children) = &p else {
        panic!()
    };
    assert_eq!(children.len(), 3);
    assert!(
        matches!(&children[0],Predicate::And(terms) if matches!(terms.as_slice(),[Predicate::Leaf{op:Op::Gt,..},Predicate::Leaf{op:Op::LtEq,..}]))
    );
    assert!(matches!(
        children[2],
        Predicate::Leaf { op: Op::IsNull, .. }
    ));
    let frozen = t
        .with_choices(Choices {
            filter: Some(p),
            ..Default::default()
        })
        .unwrap();
    let mut r: Recipe = serde_json::from_slice(&frozen.encoded).unwrap();
    r.validate().unwrap();
    let Some(Predicate::Or(nodes)) = &mut r.choices.filter else {
        panic!()
    };
    let Predicate::Leaf { index, .. } = &mut nodes[2] else {
        panic!()
    };
    *index = 0;
    assert!(r.validate().is_err());
}
#[test]
fn dynamic_partitions_intersect_once_without_changing_static_selection() {
    let t = view();
    let c = Constraint::of_summary(partition(&t, 3));
    let filtered = filter(&t, &c, |_| Ok(true)).unwrap().unwrap().into_handle();
    let enabled =
        PlanningHints::new(&filtered, &[t.keys().unwrap()[0].clone()].into(), false).unwrap();
    let snapshot = |complete| DynamicFilterSnapshot::new(partition(&t, 4), complete);
    let (p, limit) = enabled.select(&filtered, &snapshot(true)).unwrap();
    assert!(matches!(p,Some(Predicate::And(terms)) if terms.len()==2));
    assert!(limit.is_none());
    for feedback in [snapshot(false), DynamicFilterSnapshot::all_complete()] {
        assert_eq!(
            enabled.select(&filtered, &feedback).unwrap().0,
            filtered.recipe.choices.filter
        );
    }
}
#[test]
fn limit_requires_a_complete_base_and_unconstrained_scan() {
    use arrow::datatypes::DataType;
    let t = view();
    let keys = t.keys().unwrap();
    let types = vec![DataType::Date32, DataType::Int32, DataType::Utf8View]
        .into_iter()
        .map(|d| FunctionValueType::new(d, true))
        .collect::<Vec<_>>();
    let estimate = RelationEstimate::default();
    let propose = |table: &Table| {
        let input = RelationInput {
            table,
            columns: keys.iter().collect(),
            types: &types,
            estimate: &estimate,
        };
        relation(
            &[input],
            &RelationProposal {
                operation: RelationOperation::Limit(2),
                outputs: types.clone(),
                output_estimate: Default::default(),
            },
        )
        .unwrap()
    };
    let picked = propose(&t).unwrap();
    assert_eq!(
        picked.guarantee,
        RelationGuarantee::Limit { guaranteed: false }
    );
    assert!(propose(&picked.table).is_none());
    assert!(propose(&t.project(vec![4]).unwrap()).is_none());
    let all = DynamicFilterSnapshot::all_complete();
    let table = picked.table.project(vec![6]).unwrap();
    for (complete, targets, expected) in [
        (true, BTreeSet::new(), Some(2)),
        (false, BTreeSet::new(), None),
        (true, [keys[1].clone()].into(), None),
    ] {
        let hints = PlanningHints::new(&table, &targets, complete).unwrap();
        assert_eq!(hints.select(&table, &all).unwrap().1, expected);
        assert_eq!(
            hints
                .select(&table, &DynamicFilterSnapshot::new(partition(&t, 1), false))
                .unwrap()
                .1,
            None
        );
    }
}
