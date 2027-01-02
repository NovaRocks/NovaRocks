// SPDX-License-Identifier: Apache-2.0

//! Each observation participates only in metrics it can support. In
//! particular, never synthesize row or null counts from a cost assumption.
use super::*;
use metastore::Samples;
use novarocks_connector_types::{
    EstimateValue, NullFraction, SelectedColumnStatistics as Stats, SelectionEstimate,
};
use std::cmp::Ordering;

#[derive(Clone, Copy, Debug, PartialEq)]
struct Rows {
    average: f64,
    total: f64,
}

fn extrapolate(total: usize, samples: &Samples) -> Option<Rows> {
    let mut sum = 0_i128;
    let mut min = i64::MAX;
    let mut max = 0;
    let mut n = 0;
    for value in samples.values().filter_map(|s| s.rows) {
        sum += i128::from(value);
        min = min.min(value);
        max = max.max(value);
        n += 1usize;
    }
    if n == 0 {
        return None;
    }
    if n <= 2 || total == samples.len() {
        let average = sum as f64 / n as f64;
        return Some(Rows {
            average,
            total: average * total as f64,
        });
    }
    let extremes = i128::from(min) + i128::from(max);
    let average = (sum - extremes) as f64 / (n - 2) as f64;
    Some(Rows {
        average,
        total: average * (total - 2) as f64 + extremes as f64,
    })
}

fn has_size(ty: Scalar) -> bool {
    matches!(ty, Scalar::String | Scalar::Char(_) | Scalar::Varchar(_))
}

fn zero(ty: Scalar) -> Result<Stats, Error> {
    Ok(Stats {
        distinct: Some(EstimateValue::new(0.)?),
        null_fraction: Some(NullFraction::new(0.)?),
        data_size: if has_size(ty) {
            Some(EstimateValue::new(0.)?)
        } else {
            None
        },
        sources: [EstimateSource::EmptySelection].into(),
        range: None,
    })
}

fn is_nan(value: &Value) -> bool {
    matches!(value,Value::Double(v) if v.is_nan()) || matches!(value,Value::Real(v) if v.is_nan())
}
fn compare(a: &Value, b: &Value) -> Ordering {
    if is_nan(a) || is_nan(b) {
        return is_nan(a).cmp(&is_nan(b));
    }
    a.try_compare_same_type(b)
        .expect("values from one Hive column have the same type")
}

fn partition_column(
    name: &str,
    ty: Scalar,
    selected: &[partition::Tuple],
    samples: &Samples,
    rows: Option<Rows>,
) -> Result<Stats, Error> {
    let mut values = Vec::new();
    let mut nulls = 0.;
    let mut bytes = 0.;
    for (id, tuple) in selected {
        let weight = rows
            .map(|r| {
                samples
                    .get(id)
                    .and_then(|o| o.rows)
                    .map_or(r.average, |n| n as f64)
            })
            .unwrap_or(1.);
        if weight == 0. {
            continue;
        }
        if let Some(value) = &tuple[name] {
            values.push(value);
            if let Value::Varchar(s) = value {
                bytes += s.len() as f64 * weight;
            }
        } else {
            nulls += weight;
        }
    }
    values.sort_unstable_by(|a, b| compare(a, b));
    values.dedup_by(|a, b| compare(a, b).is_eq());
    let range = match values.as_slice() {
        [] => None,
        _ if has_size(ty) || ty == Scalar::Binary || is_nan(values[values.len() - 1]) => None,
        _ => Some((values[0].clone(), values[values.len() - 1].clone())),
    };
    let denominator = rows.map_or(selected.len() as f64, |r| r.total);
    let fraction = if denominator == 0. {
        0.
    } else {
        (nulls / denominator).clamp(0., 1.)
    };
    Ok(Stats {
        distinct: Some(EstimateValue::new(values.len() as f64)?),
        null_fraction: Some(NullFraction::new(fraction)?),
        data_size: if rows.is_some() && has_size(ty) {
            Some(EstimateValue::new(bytes)?)
        } else {
            None
        },
        range,
        sources: [EstimateSource::PartitionValues].into(),
    })
}

fn distinct(c: &Column, rows: Option<i64>) -> Option<i64> {
    if let Some((t, f)) = c.boolean {
        return Some(i64::from(t > 0) + i64::from(f > 0));
    }
    let nulls = c.nulls.unwrap_or(0);
    let n = c.distinct?;
    let adjusted = if n > 0 && nulls > 0 { n - 1 } else { n };
    Some(
        adjusted
            .max(i64::from(rows.is_some_and(|r| r > nulls)))
            .min(rows.unwrap_or(i64::MAX) - nulls),
    )
}

fn data_column(name: &str, total: f64, samples: &Samples) -> Result<Stats, Error> {
    let mut result = Stats::default();
    let mut ndv = None;
    let mut nulls = None;
    let mut nullable_rows = 0_i128;
    let mut sized_rows = 0_i128;
    let mut bytes = None;
    for sample in samples.values() {
        let Some(column) = sample.columns.get(name) else {
            continue;
        };
        result.sources.insert(if column.spark {
            EstimateSource::SparkParameters
        } else {
            EstimateSource::MetastoreColumns
        });
        ndv = ndv.max(distinct(column, sample.rows));
        if let Some((low, high)) = &column.range {
            match &mut result.range {
                Some((min, max)) => {
                    if compare(low, min).is_lt() {
                        *min = low.clone();
                    }
                    if compare(high, max).is_gt() {
                        *max = high.clone();
                    }
                }
                None => result.range = Some((low.clone(), high.clone())),
            }
        }
        if let Some(rows) = sample.rows {
            if let Some(count) = column.nulls {
                *nulls.get_or_insert(0_i128) += i128::from(count);
                nullable_rows += i128::from(rows);
            }
            if let Some(length) = column.average {
                *bytes.get_or_insert(0.) += length * (rows - column.nulls.unwrap_or(0)) as f64;
                sized_rows += i128::from(rows);
            }
        }
    }
    result.distinct = ndv.map(|v| EstimateValue::new(v as f64)).transpose()?;
    if let Some(n) = nulls {
        result.null_fraction = Some(NullFraction::new(if nullable_rows == 0 {
            0.
        } else {
            n as f64 / nullable_rows as f64
        })?);
    }
    if let Some(size) = bytes {
        result.data_size = if total == 0. {
            Some(EstimateValue::new(0.)?)
        } else if sized_rows > 0 {
            Some(EstimateValue::new(size / sized_rows as f64 * total)?)
        } else {
            None
        };
    }
    Ok(result)
}

impl Scan<'_> {
    pub(super) fn estimate(
        &self,
        selected: Option<&[partition::Tuple]>,
        samples: &Samples,
    ) -> Result<SelectionEstimate, Error> {
        let mut result = SelectionEstimate::default();
        if matches!(selected, Some([])) {
            result.rows = Some(EstimateValue::new(0.)?);
            result.row_sources.insert(EstimateSource::EmptySelection);
            for (name, &ty) in self.keys.iter().chain(&self.data) {
                result.columns.insert(name.clone(), zero(ty)?);
            }
        } else {
            let rows = extrapolate(selected.map_or(1, |t| t.len()), samples);
            if let Some(rows) = rows {
                result.rows = Some(EstimateValue::new(rows.total)?);
                result
                    .row_sources
                    .extend(samples.values().filter_map(|o| o.source));
                for name in self.data.keys() {
                    self.request.check_active()?;
                    let stats = data_column(name, rows.total, samples)?;
                    if !stats.sources.is_empty() {
                        result.columns.insert(name.clone(), stats);
                    }
                }
            }
            if let Some(tuples) = selected {
                for (name, &ty) in &self.keys {
                    self.request.check_active()?;
                    result.columns.insert(
                        name.clone(),
                        partition_column(name, ty, tuples, samples, rows)?,
                    );
                }
            }
        }
        result.enforced_columns.extend(self.keys.keys().cloned());
        Ok(result)
    }
}

#[cfg(test)]
mod tests;
