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

//! These observations belong to the current statement only.
use super::{Lookup, Result, Value, invalid};
use crate::discovery::Binding;
use novarocks_connector_types::{StatementColumnEstimate as Column, StatementEstimate};
use serde_json::Value as Json;
use std::collections::BTreeMap;

// Preserve a table row even when neither indexes nor histograms exist.
// Filtering before grouping avoids counting prefix and composite suffix keys.
const ESTIMATES: &str = r#"SELECT t.TABLE_ROWS, c.COLUMN_NAME, i.ndv, CAST(h.HISTOGRAM AS CHAR CHARACTER SET utf8mb4),
 (SELECT MAX(CARDINALITY) FROM information_schema.STATISTICS WHERE TABLE_SCHEMA=CAST(? AS BINARY) AND TABLE_NAME=CAST(? AS BINARY))
FROM information_schema.TABLES t
JOIN information_schema.COLUMNS c ON c.TABLE_SCHEMA=CAST(t.TABLE_SCHEMA AS BINARY) AND c.TABLE_NAME=CAST(t.TABLE_NAME AS BINARY)
LEFT JOIN (
 SELECT TABLE_SCHEMA,TABLE_NAME,COLUMN_NAME,MAX(CARDINALITY) AS ndv
 FROM information_schema.STATISTICS
 WHERE TABLE_SCHEMA=CAST(? AS BINARY) AND TABLE_NAME=CAST(? AS BINARY)
 AND SEQ_IN_INDEX=1 AND SUB_PART IS NULL AND COLUMN_NAME IS NOT NULL
 GROUP BY TABLE_SCHEMA,TABLE_NAME,COLUMN_NAME
) i ON i.TABLE_SCHEMA=c.TABLE_SCHEMA AND i.TABLE_NAME=c.TABLE_NAME AND i.COLUMN_NAME=c.COLUMN_NAME
LEFT JOIN information_schema.COLUMN_STATISTICS h
 ON h.SCHEMA_NAME=CAST(c.TABLE_SCHEMA AS BINARY) AND h.TABLE_NAME=CAST(c.TABLE_NAME AS BINARY) AND h.COLUMN_NAME=c.COLUMN_NAME
WHERE t.TABLE_SCHEMA=CAST(? AS BINARY) AND t.TABLE_NAME=CAST(? AS BINARY)"#;

fn histogram(h: &Json) -> Column {
    let nulls = h
        .get("null-values")
        .and_then(Json::as_f64)
        .filter(|n| (0.0..=1.0).contains(n));
    let distinct = h
        .get("buckets")
        .and_then(Json::as_array)
        .and_then(|buckets| match h.get("histogram-type")?.as_str()? {
            "singleton" => Some(buckets.len() as u64),
            "equi-height" => buckets
                .iter()
                .try_fold(0u64, |n, b| n.checked_add(b.get(3)?.as_u64()?)),
            _ => None,
        });
    Column::new(distinct, nulls)
}

fn observe(
    stats: &mut StatementEstimate,
    rows: Option<u64>,
    name: String,
    index: Option<u64>,
    hist: Column,
) {
    let distinct = index.or(hist.distinct);
    stats.rows = stats.rows.max(rows).max(index).max(hist.distinct);
    stats
        .columns
        .insert(name, Column::new(distinct, hist.null_fraction()));
}

impl Lookup<'_> {
    pub(crate) async fn estimates(&self, table: &Binding) -> Result<StatementEstimate> {
        let (db, name) = &table.remote;
        let args = [Value::from(db.as_str()), Value::from(name.as_str())];
        let visible = table
            .columns
            .iter()
            .map(|c| (&c.original.name, c))
            .collect::<BTreeMap<_, _>>();
        let mut stats = StatementEstimate::default();
        self.query(
            ESTIMATES,
            [args.clone(), args.clone(), args].concat(),
            |row| {
                macro_rules! get {
                    ($n:literal) => {
                        row.get_opt($n)
                            .ok_or_else(invalid)?
                            .map_err(|_| invalid())?
                    };
                }
                let table_rows: Option<u64> = get!(0);
                let max_index: Option<u64> = get!(4);
                let rows = table_rows.max(max_index);
                let column: String = get!(1);
                let index: Option<u64> = get!(2);
                let json: Option<String> = get!(3);
                stats.rows = stats.rows.max(rows);
                let Some(bound) = visible.get(&column) else {
                    return Ok(());
                };
                let hist = json
                    .as_deref()
                    .and_then(|s| serde_json::from_str(s).ok())
                    .as_ref()
                    .map(histogram)
                    .unwrap_or_default();
                if bound.mapping.read == crate::Conversion::Identity {
                    observe(&mut stats, rows, column.to_lowercase(), index, hist);
                }
                Ok(())
            },
        )
        .await?;
        Ok(stats)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn index_precedes_histogram_and_null_fraction_is_independent() {
        let h = histogram(
            &serde_json::json!({"histogram-type":"equi-height","null-values":0.333,"buckets":[[1,4,0.2,4],[5,12,0.667,8]]}),
        );
        assert_eq!(h.distinct, Some(12));
        let mut stats = StatementEstimate::default();
        observe(&mut stats, Some(0), "x".into(), Some(7), h);
        assert_eq!(stats.rows, Some(12));
        assert_eq!(stats.columns["x"].distinct, Some(7));
        assert_eq!(stats.columns["x"].null_fraction(), Some(0.333));
        let single = histogram(
            &serde_json::json!({"histogram-type":"singleton","buckets":[["a",0.2],["b",1.0]]}),
        );
        assert_eq!(single.distinct, Some(2));
        let partial = histogram(&serde_json::json!({"null-values":0.123}));
        assert_eq!(partial, Column::new(None, Some(0.123)));
    }
}
