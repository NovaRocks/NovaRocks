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
use novarocks_relational::{Join, Relation, Select};

fn orders() -> Relation<MySql> {
    Relation::table(
        "sh`op",
        "order",
        ["id", "customer_id", "status_id"]
            .into_iter()
            .map(|name| Mapping::int().field(name, false))
            .collect(),
    )
}

#[test]
fn top_ten_precedes_grouping() -> Result<(), Error> {
    let input = orders();
    let paid = input.filter_eq(&input.column(2)?, Bind::Signed(1))?;
    let projected = paid.project(vec![
        ("customer".into(), Select::Column(paid.column(1)?)),
        ("id".into(), Select::Column(paid.column(0)?)),
    ])?;
    let recent = projected.top_desc(&projected.column(1)?, 10)?;
    let query = recent
        .group_count(&recent.column(0)?, "n".into(), Some(Bind::Signed(2)))?
        .query();
    assert_eq!(
        query.sql,
        "SELECT t.c0 AS c0, COUNT(*) AS c1 FROM (SELECT t.`customer_id` AS c0, t.`id` AS c1 FROM `sh``op`.`order` AS t WHERE t.`status_id` = ? ORDER BY t.`id` DESC LIMIT 10\n) AS t(c0, c1) GROUP BY t.c0 HAVING COUNT(*) >= ?"
    );
    assert_eq!(query.parameters, [Bind::Signed(1), Bind::Signed(2)]);
    assert_eq!(query.outputs[1].mapping, MySql::count());
    assert_eq!(query.outputs[1].name, "n");
    Ok(())
}

#[test]
fn projection_and_join_parameters_follow_final_text() -> Result<(), Error> {
    let base = orders();
    let left = base.filter_eq(&base.column(2)?, Bind::Signed(11))?;
    let right = orders();
    let right = right.filter_eq(&right.column(2)?, Bind::Signed(12))?;
    let join = left.join(
        &right,
        Join::Left,
        &left.column(1)?,
        &right.column(1)?,
        Some((&right.column(2)?, Bind::Signed(13))),
    )?;
    let result = join
        .project(vec![
            ("constant".into(), Select::Literal(Bind::Signed(10))),
            ("id".into(), Select::Column(join.column(3)?)),
            ("id".into(), Select::Column(join.column(0)?)),
            ("id".into(), Select::Column(join.column(3)?)),
            ("missing".into(), Select::Literal(Bind::NullBigInt)),
        ])?
        .query();
    assert!(result.sql.starts_with(
        "SELECT CAST(? AS SIGNED) AS c0, r.c0 AS c1, l.c0 AS c2, r.c0 AS c3, CAST(? AS SIGNED) AS c4 FROM ("
    ));
    assert!(result.sql.ends_with("AS r ON l.c1 = r.c1 AND r.c2 = ?"));
    assert_eq!(
        result.parameters,
        [
            Bind::Signed(10),
            Bind::NullBigInt,
            Bind::Signed(11),
            Bind::Signed(12),
            Bind::Signed(13)
        ]
    );
    assert_eq!(
        result
            .outputs
            .iter()
            .map(|f| f.nullable)
            .collect::<Vec<_>>(),
        [false, true, false, true, true]
    );
    assert_eq!(result.outputs[1], result.outputs[3]);
    Ok(())
}

#[test]
fn ordinal_alone_cannot_identify_a_column() -> Result<(), Error> {
    let base = orders();
    let old = base.column(0)?;
    let swapped = base.project(vec![
        ("customer".into(), Select::Column(base.column(1)?)),
        ("id".into(), Select::Column(old.clone())),
    ])?;
    assert!(matches!(
        swapped.filter_eq(&old, Bind::Signed(1)),
        Err(Error::InvalidColumn)
    ));
    assert!(matches!(swapped.column(2), Err(Error::InvalidColumn)));
    assert!(matches!(
        base.filter_eq(&orders().column(0)?, Bind::Signed(1)),
        Err(Error::InvalidColumn)
    ));
    assert!(matches!(
        base.filter_eq(&old, Bind::Binary(vec![])),
        Err(Error::TypeMismatch)
    ));
    let empty = swapped.project(vec![])?.query();
    assert!(empty.has_hidden_constant());
    assert_eq!(empty.sql, "SELECT 1 AS c0 FROM `sh``op`.`order` AS t");
    Ok(())
}

#[test]
fn native_text_and_sealed_limits_are_not_rewritten() -> Result<(), Error> {
    let native = "SELECT 1 AS value /* ? */ -- ?".to_owned();
    let rel = Relation::<MySql>::native(native.clone(), vec![Mapping::int().field("value", false)]);
    let inner = rel.limit(5)?.filter_eq(&rel.column(0)?, Bind::Signed(2))?;
    let query = inner
        .limit(3)?
        .filter_eq(&inner.column(0)?, Bind::Signed(7))?
        .query();
    assert!(query.sql.contains(&native));
    assert!(
        query
            .sql
            .ends_with("LIMIT 5\n) AS t(c0) WHERE t.c0 = ? LIMIT 3\n) AS t(c0) WHERE t.c0 = ?")
    );
    assert_eq!(query.parameters, [Bind::Signed(2), Bind::Signed(7)]);
    Ok(())
}

#[test]
fn a_candidate_predicate_cannot_authorize_truncation_or_mutation() -> Result<(), Error> {
    let mapping = Mapping {
        source: NativeType::Text {
            collation: "utf8mb4_general_ci".into(),
        },
        read: Conversion::Identity,
        output: ValueKind::String,
        write: None,
    };
    let value = Bind::Text("paid".into());
    assert!(!mapping.direct_equality(&value)?);
    let input = Relation::<MySql>::table(
        "shop",
        "orders",
        vec![
            mapping.field("status", false),
            Mapping::int().field("id", false),
        ],
    );
    let candidate = input.filter_eq(&input.column(0)?, value)?;
    assert!(candidate.query().needs_recheck);
    assert!(matches!(candidate.limit(10), Err(Error::Unsupported)));
    assert!(matches!(
        candidate.group_count(&candidate.column(1)?, "n".into(), None),
        Err(Error::Unsupported)
    ));
    assert!(!input.query().needs_recheck);
    Ok(())
}

#[test]
fn same_display_type_does_not_grant_the_same_operations() -> Result<(), Error> {
    let exact = NativeType::Decimal {
        precision: 38,
        scale: 0,
    };
    let source = NativeType::Decimal {
        precision: 40,
        scale: 8,
    };
    let output = ValueKind::Scalar(DataType::Decimal128(38, 0));
    let original = Mapping {
        source: exact.clone(),
        read: Conversion::Identity,
        output: output.clone(),
        write: Some(exact),
    };
    let rounded = Mapping {
        source: source.clone(),
        read: Conversion::RoundHalfUp { scale: 0 },
        output,
        write: Some(source.clone()),
    };
    let shown = Bind::Decimal {
        bytes: b"12".to_vec(),
        precision: 38,
        scale: 0,
    };
    assert!(original.direct_equality(&shown)?);
    assert!(!rounded.direct_equality(&shown)?);
    assert!(MySql::ordered(&original));
    assert!(!MySql::groupable(&rounded));
    let raw = rounded.source.raw_key(Value::from("12.01000000"))?;
    assert_eq!(MySql::placeholder(&raw), "CAST(? AS DECIMAL(40,8))");
    assert_eq!(raw.into_value(), Value::from("12.01000000"));
    assert_eq!(rounded.write_target(), Some(&source));
    let forced = Mapping {
        read: Conversion::ToVarchar,
        output: ValueKind::String,
        ..rounded.clone()
    };
    assert!(forced.write_target().is_none());
    assert_eq!(
        MySql::equality(&forced, &Bind::Text("12".into()))?,
        Guarantee::Unsupported
    );
    let date = Mapping {
        source: NativeType::Datetime { precision: 6 },
        read: Conversion::ZeroDateToNull,
        output: ValueKind::Scalar(DataType::Timestamp(
            arrow_schema::TimeUnit::Microsecond,
            None,
        )),
        write: None,
    };
    let input = Relation::<MySql>::table(
        "shop",
        "raw",
        vec![
            rounded.clone().field("id", false),
            date.field("date", false),
        ],
    );
    let output = input
        .project(vec![
            ("alias".into(), Select::Column(input.column(0)?)),
            ("time".into(), Select::Column(input.column(1)?)),
        ])?
        .query();
    assert_eq!(output.outputs[0].mapping, rounded);
    assert!(output.outputs[1].nullable);
    assert!(!MySql::ordered(&output.outputs[1].mapping));
    Ok(())
}

#[test]
fn unsigned_keys_retain_their_type_on_both_sides_of_the_signed_boundary() {
    let key = NativeType::UnsignedBigInt;
    assert_eq!(key.raw_key(Value::Int(1)), Ok(Bind::Unsigned(1)));
    assert_eq!(
        key.raw_key(Value::UInt(u64::MAX)),
        Ok(Bind::Unsigned(u64::MAX))
    );
    assert_eq!(key.raw_key(Value::Int(-1)), Err(Error::TypeMismatch));
}
