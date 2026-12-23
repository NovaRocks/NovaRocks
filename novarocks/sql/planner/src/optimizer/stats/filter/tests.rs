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
use crate::optimizer::{scalar::HashableLiteral, test_optimizer_control};
use arrow::datatypes::DataType;
use novarocks_scalar_types::{DecimalOverflowPolicy, FunctionValueType};

fn work() -> CompileCheckpoints<'static> {
    CompileCheckpoints::try_new(test_optimizer_control(), CompilePhase::Validate).unwrap()
}

fn column(arena: &mut ScalarArena, n: u32, ty: DataType) -> ScalarId {
    arena.intern(
        ScalarNode::ColumnRef(ColumnId::new_for_test(n)),
        FunctionValueType::new(ty, true),
    )
}

fn compare(arena: &mut ScalarArena, col: ScalarId, op: BinOp, v: LiteralValue) -> ScalarId {
    let lit = arena.intern(
        ScalarNode::Literal(HashableLiteral(v)),
        arena.value_type(col).clone(),
    );
    arena.test_intern_operator(op, col, lit, DecimalOverflowPolicy::OutputNull)
}

fn or(arena: &mut ScalarArena, left: ScalarId, right: ScalarId) -> ScalarId {
    arena.intern(
        ScalarNode::BooleanConnective {
            op: BooleanOp::Or,
            left,
            right,
        },
        FunctionValueType::new(DataType::Boolean, true),
    )
}

#[test]
fn merge_sets_only_within_their_column_and_boolean_scope() {
    let mut a = ScalarArena::new();
    let c = column(&mut a, 1, DataType::Int64);
    let d = column(&mut a, 2, DataType::Int64);
    let x = compare(&mut a, c, BinOp::Eq, LiteralValue::Int(1));
    let y = compare(&mut a, c, BinOp::Eq, LiteralValue::Int(2));
    let z = compare(&mut a, d, BinOp::Eq, LiteralValue::Int(2));
    let pair = or(&mut a, x, y);
    let repeated = or(&mut a, pair, y);
    let range = compare(&mut a, c, BinOp::Gt, LiteralValue::Int(1));
    for ids in [[range, repeated], [repeated, range], [pair, y]] {
        let Term::Column(t, Rule::Set(set)) = normalize(&a, &ids, &mut work()).unwrap() else {
            panic!()
        };
        assert_eq!(t.column, ColumnId::new_for_test(1));
        assert_eq!(set, Members::from([(Key::Integer(2), Some(2.))]));
    }
    let cross = or(&mut a, x, z);
    assert!(matches!(
        parse(&a, cross, &mut work()).unwrap(),
        Term::Or(..)
    ));
    let mixed = or(&mut a, pair, range);
    assert!(matches!(
        parse(&a, mixed, &mut work()).unwrap(),
        Term::Or(..)
    ));
    let txt = column(&mut a, 3, DataType::Utf8);
    let asia = compare(&mut a, txt, BinOp::Eq, LiteralValue::String("ASIA".into()));
    let eu = compare(
        &mut a,
        txt,
        BinOp::Eq,
        LiteralValue::String("EUROPE".into()),
    );
    let union = or(&mut a, asia, eu);
    let Term::Column(_, Rule::Set(set)) = parse(&a, union, &mut work()).unwrap() else {
        panic!()
    };
    assert_eq!(set.len(), 2);
    assert_eq!(Point::float(-0.).key, Point::float(0.).key);
    assert_eq!(Point::float(f64::NAN).key, Point::float(-f64::NAN).key);
}
