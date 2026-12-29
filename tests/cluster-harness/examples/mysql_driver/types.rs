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

use super::{CaseBinding, Endpoint, Result, SessionOffset, Value, ensure, query};
use novarocks_mysql::{ColumnFlags, ColumnType, Dialect, MySql, NativeType, Temporal};

pub(super) async fn verify(endpoint: &Endpoint, binding: &CaseBinding, db: &str) -> Result<()> {
    binding.prepare("SET time_zone='+00:00';
        SET SESSION sql_mode='';
        CREATE TABLE samples(k DECIMAL(40,8) PRIMARY KEY, u BIGINT UNSIGNED NOT NULL, b VARBINARY(2), d DATETIME(6), t TIMESTAMP(6), z DATETIME);
        INSERT INTO samples VALUES
        (9007199254740993.00000001,18446744073709551615,x'00ff','2024-02-29 23:59:59.123456','2024-02-29 23:59:59.123456','0000-00-00 00:00:00'),
        (9007199254740993.00000002,1,x'00ff',NULL,NULL,NULL);
        CREATE TABLE settings(zone_name VARCHAR(16), ro INT);")?;
    let sql = format!(
        "SELECT k AS exact_key,u,b,d,t,z,@@session.time_zone,@@session.transaction_read_only FROM {db}.samples ORDER BY k"
    );
    let cols = endpoint.read().await?.describe(&sql).await?;
    ensure!(
        cols[0].name_ref() == b"exact_key"
            && cols[0].decimals() == 8
            && cols[0].flags().contains(ColumnFlags::PRI_KEY_FLAG)
    );
    ensure!(
        cols[1]
            .flags()
            .contains(ColumnFlags::UNSIGNED_FLAG | ColumnFlags::NOT_NULL_FLAG)
    );
    ensure!(cols[3].column_type() == ColumnType::MYSQL_TYPE_DATETIME);
    ensure!(cols[4].column_type() == ColumnType::MYSQL_TYPE_TIMESTAMP);
    for (minutes, zone, instant) in [
        (0, "+00:00", Value::Date(2024, 2, 29, 23, 59, 59, 123456)),
        (480, "+08:00", Value::Date(2024, 3, 1, 7, 59, 59, 123456)),
    ] {
        let mut client = endpoint.clone();
        client.offset = SessionOffset(minutes);
        let rows = query(&client, &sql, vec![]).await?;
        ensure!(rows.len() == 2);
        let row = &rows[0];
        ensure!(row[0] == Value::from("9007199254740993.00000001"));
        ensure!(row[1] == Value::UInt(u64::MAX));
        ensure!(row[2] == Value::Bytes(vec![0, 255]));
        ensure!(row[3] == Value::Date(2024, 2, 29, 23, 59, 59, 123456) && row[4] == instant);
        ensure!(
            matches!(client.offset.decode(cols[3].column_type(), &row[3])?,Temporal::Calendar(c) if c.to_string()=="2024-02-29 23:59:59.123456")
        );
        ensure!(
            matches!(client.offset.decode(cols[4].column_type(), &row[4])?,Temporal::Instant(t) if t.to_rfc3339()=="2024-02-29T23:59:59.123456+00:00")
        );
        ensure!(client.offset.decode(cols[5].column_type(), &row[5])? == Temporal::ZeroDate);
        ensure!(row[6] == Value::from(zone) && row.get::<u8, _>(7) == Some(1));
        client
            .write()
            .await?
            .command(
                &format!("INSERT INTO {db}.settings SELECT @@time_zone, @@transaction_read_only"),
                vec![],
            )
            .await?;
        let key = NativeType::Decimal {
            precision: 40,
            scale: 8,
        }
        .raw_key(row[0].clone())?;
        let binary = NativeType::Varbinary.raw_key(row[2].clone())?;
        let lookup = format!(
            "SELECT u,@@transaction_read_only,@@time_zone FROM {db}.samples WHERE k={} AND b={}",
            MySql::placeholder(&key),
            MySql::placeholder(&binary)
        );
        let selected = query(
            &client,
            &lookup,
            vec![key.into_value(), binary.into_value()],
        )
        .await?;
        ensure!(
            selected.len() == 1
                && selected[0][0] == Value::UInt(u64::MAX)
                && selected[0].get::<u8, _>(1) == Some(1)
                && selected[0][2] == row[6]
        );
        println!("session {zone} samples {rows:?} raw key lookup {selected:?}");
    }
    let settings = binding.read(
        false,
        "SELECT zone_name,ro FROM settings ORDER BY zone_name;",
    )?;
    ensure!(settings.rows == [["+00:00", "0"], ["+08:00", "0"]]);
    Ok(())
}
