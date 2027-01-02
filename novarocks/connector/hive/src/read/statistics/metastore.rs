// SPDX-License-Identifier: Apache-2.0

//! Read only the selected sample. Preserve the original names and the row
//! observation paired with each column until each metric has been estimated.
use super::*;
use novarocks_hive_metastore::{ColumnStatistics, Parameters};

pub(super) type Samples = BTreeMap<String, Observation>;

#[derive(Default)]
pub(super) struct Observation {
    pub rows: Option<i64>,
    pub source: Option<EstimateSource>,
    pub columns: BTreeMap<String, Column>,
}

struct Basic<'a> {
    rows: Option<i64>,
    source: Option<EstimateSource>,
    spark_columns: Option<&'a Parameters>,
}

pub(super) fn count(text: &str) -> Option<i64> {
    (!text.starts_with('+'))
        .then(|| text.parse::<i64>().ok())
        .flatten()
        .filter(|n| *n >= 0)
}

fn basic(parameters: Option<&Parameters>, partition: bool, spark: bool) -> Basic<'_> {
    let read = |key: &str| parameters?.get(key).and_then(|s| count(s));
    let hive = read("numRows");
    if spark
        && (hive.is_none() || (partition && hive == Some(0)))
        && let Some(rows) = read("spark.sql.statistics.numRows")
    {
        return Basic {
            rows: Some(rows),
            source: Some(EstimateSource::SparkParameters),
            spark_columns: if hive.is_none() { parameters } else { None },
        };
    }
    Basic {
        rows: hive,
        source: hive.map(|_| EstimateSource::BasicParameters),
        spark_columns: None,
    }
}

impl Basic<'_> {
    fn observe(&self, fields: &Fields) -> Observation {
        let mut columns = BTreeMap::new();
        if let Some(parameters) = self.spark_columns {
            for (name, ty) in fields {
                columns.insert(name.clone(), column::spark(parameters, name, *ty));
            }
        }
        Observation {
            rows: self.rows,
            source: self.source,
            columns,
        }
    }
}

fn attach(
    observation: &mut Observation,
    fields: &Fields,
    columns: ColumnStatistics,
) -> Result<(), Corruption> {
    for (name, raw) in columns {
        if let Some(&ty) = fields.get(&name) {
            observation.columns.insert(name, column::hms(raw, ty)?);
        }
    }
    Ok(())
}

pub(super) async fn unpartitioned(
    scan: &Scan<'_>,
    parameters: Option<&Parameters>,
) -> Result<Samples, Failure> {
    let basic = basic(parameters, false, scan.settings.spark);
    let mut observation = basic.observe(&scan.data);
    if basic.spark_columns.is_none()
        && !scan.data.is_empty()
        && let Some(stats) = scan
            .catalog
            .client
            .table_statistics(
                scan.request,
                scan.db,
                scan.table,
                scan.data.keys().cloned().collect(),
            )
            .await?
    {
        attach(&mut observation, &scan.data, stats.data)?;
    }
    Ok([(String::new(), observation)].into())
}

pub(super) async fn partitioned(scan: &Scan<'_>, ids: &[&str]) -> Result<Samples, Failure> {
    let names: Vec<_> = sample::choose(ids, scan.settings.sample)
        .into_iter()
        .map(str::to_owned)
        .collect();
    let mut result = Samples::new();
    let Some(details) = scan
        .catalog
        .client
        .partitions_by_names(scan.request, scan.db, scan.table, &names)
        .await?
    else {
        return Ok(result);
    };
    let mut needed = Vec::new();
    for name in names {
        scan.request.check_active()?;
        let Some(Some(part)) = details.get(&name) else {
            continue;
        };
        let basic = basic(part.parameters.as_ref(), true, scan.settings.spark);
        if basic.spark_columns.is_none() && !scan.data.is_empty() {
            needed.push(name.clone());
        }
        result.insert(name, basic.observe(&scan.data));
    }
    if !needed.is_empty()
        && let Some(stats) = scan
            .catalog
            .client
            .partition_statistics(
                scan.request,
                scan.db,
                scan.table,
                scan.data.keys().cloned().collect(),
                needed,
            )
            .await?
    {
        for (name, columns) in stats.data {
            if let Some(observation) = result.get_mut(&name) {
                attach(observation, &scan.data, columns)?;
            }
        }
    }
    clear_empty_counts(&mut result);
    Ok(result)
}

// 484 clears an all-zero set before checking the row-relative column bounds.
fn clear_empty_counts(samples: &mut Samples) {
    if samples.values().all(|sample| sample.rows.unwrap_or(0) == 0) {
        for sample in samples.values_mut() {
            sample.rows = None;
            sample.source = None;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn zero_row_partitions_replace_only_the_basic_observation() {
        let mut parameters: Parameters = [
            ("numRows".into(), "0".into()),
            ("spark.sql.statistics.numRows".into(), "7".into()),
        ]
        .into();
        let table = basic(Some(&parameters), false, true);
        assert_eq!(table.rows, Some(0));
        assert!(table.spark_columns.is_none());
        let part = basic(Some(&parameters), true, true);
        assert_eq!(part.rows, Some(7));
        assert!(part.spark_columns.is_none());
        assert_eq!(basic(Some(&parameters), true, false).rows, Some(0));
        for value in ["-3", "bad", "9223372036854775808"] {
            parameters.insert("numRows".into(), value.into());
            for partition in [false, true] {
                let chosen = basic(Some(&parameters), partition, true);
                assert_eq!(chosen.rows, Some(7));
                assert!(chosen.spark_columns.is_some());
            }
        }
        let mut rows: Samples = [
            ("p=1".into(), Observation::default()),
            (
                "p=2".into(),
                Observation {
                    rows: Some(0),
                    ..Observation::default()
                },
            ),
        ]
        .into();
        clear_empty_counts(&mut rows);
        assert!(rows.values().all(|o| o.rows.is_none()));
    }
}
