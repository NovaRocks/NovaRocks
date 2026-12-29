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

use super::{CaseBinding, Endpoint, Result, ensure, query};
use novarocks_mysql::{Bind, Mapping, MySql, Relation, Select};

pub(super) async fn verify(endpoint: &Endpoint, binding: &CaseBinding, db: &str) -> Result<()> {
    binding.prepare("CREATE TABLE orders(order_id INT PRIMARY KEY,customer_id INT NOT NULL,status_id INT NOT NULL);
      INSERT INTO orders VALUES (11,7,1),(10,7,1),(9,7,1),(8,7,1),(7,7,1),(6,7,1),
      (5,7,1),(4,7,1),(3,7,1),(2,9,1),(1,9,1);")?;
    let orders = Relation::<MySql>::table(
        db,
        "orders",
        ["order_id", "customer_id", "status_id"]
            .into_iter()
            .map(|name| Mapping::int().field(name, false))
            .collect(),
    );
    let paid = orders.filter_eq(&orders.column(2)?, Bind::Signed(1))?;
    let projected = paid.project(vec![
        ("customer".into(), Select::Column(paid.column(1)?)),
        ("id".into(), Select::Column(paid.column(0)?)),
    ])?;
    let recent = projected.top_desc(&projected.column(1)?, 10)?;
    let reduced = recent.group_count(&recent.column(0)?, "n".into(), Some(Bind::Signed(2)))?;
    let reversed = projected
        .group_count(&projected.column(0)?, "n".into(), Some(Bind::Signed(2)))?
        .limit(10)?;
    for (relation, expected) in [(reduced, vec![(7, 9)]), (reversed, vec![(7, 9), (9, 2)])] {
        let q = relation.query();
        let rows = query(
            endpoint,
            &q.sql,
            q.parameters.into_iter().map(Bind::into_value).collect(),
        )
        .await?;
        let mut actual = rows
            .iter()
            .map(|row| (row.get::<i32, _>(0).unwrap(), row.get::<i64, _>(1).unwrap()))
            .collect::<Vec<_>>();
        actual.sort();
        ensure!(actual == expected);
        println!("order groups {actual:?}");
    }
    let projected = recent
        .project(vec![
            ("id".into(), Select::Literal(Bind::Signed(-7))),
            ("id".into(), Select::Literal(Bind::Unsigned(u64::MAX))),
            ("id".into(), Select::Literal(Bind::NullBigInt)),
        ])?
        .query();
    let literals = query(
        endpoint,
        &projected.sql,
        projected
            .parameters
            .into_iter()
            .map(Bind::into_value)
            .collect(),
    )
    .await?;
    ensure!(
        literals.len() == 10
            && literals.iter().all(|r| r[0] == super::Value::Int(-7)
                && r[1] == super::Value::UInt(u64::MAX)
                && r[2] == super::Value::NULL)
    );
    let q = recent.project(vec![])?.query();
    ensure!(q.has_hidden_constant());
    let rows = query(
        endpoint,
        &q.sql,
        q.parameters.into_iter().map(Bind::into_value).collect(),
    )
    .await?;
    ensure!(rows.len() == 10 && rows.iter().all(|row| row.get::<i32, _>(0) == Some(1)));
    Ok(())
}
