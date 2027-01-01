// SPDX-License-Identifier: Apache-2.0

//! Preserve the raw statistics dimensions. A missing result for a column or
//! partition has no entry and must not be interpreted as a zero observation.

use crate::wire::generated as rpc;
use std::collections::BTreeMap;

pub type ColumnStatistics = BTreeMap<String, Column>;
pub type PartitionStatistics = BTreeMap<String, ColumnStatistics>;

#[derive(Clone, Debug, PartialEq)]
pub struct Statistics<T> {
    pub data: T,
    pub compliant: Option<bool>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Column {
    pub hive_type: String,
    pub nulls: i64,
    pub distinct: Option<i64>,
    pub values: Values,
    pub bit_vectors: Option<Vec<u8>>,
    pub histogram: Option<Vec<u8>>,
}

#[derive(Clone, Debug, PartialEq)]
pub enum Values {
    Boolean {
        trues: i64,
        falses: i64,
    },
    Long(Bounds<i64>),
    Double(Bounds<f64>),
    Decimal(Bounds<Decimal>),
    DateDays(Bounds<i64>),
    TimestampSeconds(Bounds<i64>),
    String {
        max_length: i64,
        average_length: f64,
    },
    Binary {
        max_length: i64,
        average_length: f64,
    },
}

#[derive(Clone, Debug, PartialEq)]
pub struct Bounds<T> {
    pub low: Option<T>,
    pub high: Option<T>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Decimal {
    pub unscaled: Vec<u8>,
    pub scale: i16,
}

impl From<rpc::Decimal> for Decimal {
    fn from(value: rpc::Decimal) -> Self {
        Self {
            unscaled: value.unscaled,
            scale: value.scale,
        }
    }
}

impl Column {
    fn new(hive_type: String, data: rpc::ColumnStatisticsData) -> Self {
        use rpc::ColumnStatisticsData::*;
        let (nulls, distinct, values, bit_vectors, histogram) = match data {
            BooleanStats(s) => (
                s.num_nulls,
                None,
                Values::Boolean {
                    trues: s.num_trues,
                    falses: s.num_falses,
                },
                s.bit_vectors,
                None,
            ),
            LongStats(s) => (
                s.num_nulls,
                Some(s.num_d_vs),
                Values::Long(Bounds {
                    low: s.low_value,
                    high: s.high_value,
                }),
                s.bit_vectors,
                s.histogram,
            ),
            DoubleStats(s) => (
                s.num_nulls,
                Some(s.num_d_vs),
                Values::Double(Bounds {
                    low: s.low_value.map(|v| v.0),
                    high: s.high_value.map(|v| v.0),
                }),
                s.bit_vectors,
                s.histogram,
            ),
            StringStats(s) => (
                s.num_nulls,
                Some(s.num_d_vs),
                Values::String {
                    max_length: s.max_col_len,
                    average_length: s.avg_col_len.0,
                },
                s.bit_vectors,
                None,
            ),
            BinaryStats(s) => (
                s.num_nulls,
                None,
                Values::Binary {
                    max_length: s.max_col_len,
                    average_length: s.avg_col_len.0,
                },
                s.bit_vectors,
                None,
            ),
            DecimalStats(s) => (
                s.num_nulls,
                Some(s.num_d_vs),
                Values::Decimal(Bounds {
                    low: s.low_value.map(Decimal::from),
                    high: s.high_value.map(Decimal::from),
                }),
                s.bit_vectors,
                s.histogram,
            ),
            DateStats(s) => (
                s.num_nulls,
                Some(s.num_d_vs),
                Values::DateDays(Bounds {
                    low: s.low_value.map(|d| d.days_since_epoch),
                    high: s.high_value.map(|d| d.days_since_epoch),
                }),
                s.bit_vectors,
                s.histogram,
            ),
            TimestampStats(s) => (
                s.num_nulls,
                Some(s.num_d_vs),
                Values::TimestampSeconds(Bounds {
                    low: s.low_value.map(|t| t.seconds_since_epoch),
                    high: s.high_value.map(|t| t.seconds_since_epoch),
                }),
                s.bit_vectors,
                s.histogram,
            ),
        };
        Self {
            hive_type,
            nulls,
            distinct,
            values,
            bit_vectors,
            histogram,
        }
    }
}

pub(crate) fn columns(
    data: Vec<rpc::ColumnStatisticsObj>,
) -> Result<ColumnStatistics, &'static str> {
    let mut columns = BTreeMap::new();
    for entry in data {
        if columns
            .insert(
                entry.col_name,
                Column::new(entry.col_type, entry.stats_data),
            )
            .is_some()
        {
            return Err("duplicate column statistics");
        }
    }
    Ok(columns)
}
