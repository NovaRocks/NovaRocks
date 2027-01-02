// SPDX-License-Identifier: Apache-2.0

use super::*;
use metastore::Observation;
fn observations(values: &[Option<i64>]) -> Samples {
    values
        .iter()
        .enumerate()
        .map(|(n, &rows)| {
            (
                n.to_string(),
                Observation {
                    rows,
                    ..Default::default()
                },
            )
        })
        .collect()
}

#[test]
fn extrapolation_preserves_fractional_rows_and_counts_extremes_once() {
    let samples = observations(&[Some(10), Some(20), Some(100)]);
    assert_eq!(
        extrapolate(5, &samples),
        Some(Rows {
            average: 20.,
            total: 170.
        })
    );
    assert_eq!(extrapolate(3, &samples).unwrap().total, 130.);
    let two = observations(&[Some(1), Some(2)]);
    assert_eq!(extrapolate(3, &two).unwrap().total, 4.5);
    assert_eq!(extrapolate(3, &observations(&[None, None])), None);
    assert_eq!(
        extrapolate(5, &observations(&[Some(5); 3])).unwrap().total,
        25.
    );
}

#[test]
fn missing_row_counts_weight_keys_equally_and_known_zero_excludes_keys() {
    let values = [None, Some(Value::Integer(7)), Some(Value::Integer(1000))];
    let tuples: Vec<_> = values
        .into_iter()
        .enumerate()
        .map(|(n, key)| (n.to_string(), [("p".into(), key)].into()))
        .collect();
    for (tuples, counts, expected) in [
        (&tuples[..2], vec![None, None], 0.5),
        (&tuples[..], vec![Some(1), Some(3), Some(0)], 0.25),
    ] {
        let samples = observations(&counts);
        let stats = partition_column(
            "p",
            Scalar::Integer,
            tuples,
            &samples,
            extrapolate(tuples.len(), &samples),
        )
        .unwrap();
        assert_eq!(stats.distinct.unwrap().get(), 1.);
        assert_eq!(stats.null_fraction.unwrap().get(), expected);
        assert_eq!(stats.range, Some((Value::Integer(7), Value::Integer(7))));
    }
}

#[test]
fn each_column_metric_uses_its_own_observations() {
    let mut samples = observations(&[Some(10), Some(20), None, Some(40)]);
    for (sample, (nulls, distinct, average)) in samples.values_mut().zip([
        (Some(2), Some(12), Some(5.)),
        (None, Some(4), Some(4.)),
        (Some(7), Some(6), Some(12.)),
        (Some(8), None, None),
    ]) {
        sample.columns.insert(
            "s".into(),
            Column {
                nulls,
                distinct,
                average,
                ..Default::default()
            },
        );
    }
    let stats = data_column("s", 70., &samples).unwrap();
    assert_eq!(stats.null_fraction.unwrap().get(), 0.2);
    assert_eq!(stats.distinct.unwrap().get(), 8.);
    assert_eq!(stats.data_size.unwrap().get(), 280.);
    let boolean = Column {
        boolean: Some((1, 2)),
        ..Default::default()
    };
    assert_eq!(distinct(&boolean, Some(3)), Some(2));
    assert_eq!(
        distinct(
            &Column {
                distinct: Some(1),
                nulls: Some(1),
                ..Default::default()
            },
            Some(5)
        ),
        Some(1)
    );
}

#[test]
fn hms_bounds_keep_types_and_negative_sentinels_are_not_counts() {
    use novarocks_hive_metastore::{Bounds, Decimal, Values};
    let raw = |values| novarocks_hive_metastore::Column {
        hive_type: "int".into(),
        nulls: -1,
        distinct: Some(11),
        values,
        bit_vectors: None,
        histogram: None,
    };
    let decimal = |byte| Decimal {
        unscaled: vec![byte],
        scale: 1,
    };
    let cases = [
        (
            Values::Long(Bounds {
                low: Some(-500),
                high: Some(42),
            }),
            Scalar::Tinyint,
            Value::TinyInt(-128),
            Value::TinyInt(42),
        ),
        (
            Values::Double(Bounds {
                low: Some(-1.5),
                high: Some(2.5),
            }),
            Scalar::Double,
            Value::Double(-1.5),
            Value::Double(2.5),
        ),
        (
            Values::DateDays(Bounds {
                low: Some(-1),
                high: Some(1),
            }),
            Scalar::Date,
            Value::Date(-1),
            Value::Date(1),
        ),
        (
            Values::Decimal(Bounds {
                low: Some(decimal(240)),
                high: Some(decimal(25)),
            }),
            Scalar::Decimal(5, 2),
            Value::Decimal {
                unscaled: -160,
                precision: 5,
                scale: 2,
            },
            Value::Decimal {
                unscaled: 250,
                precision: 5,
                scale: 2,
            },
        ),
        (
            Values::TimestampSeconds(Bounds {
                low: Some(-1),
                high: Some(2),
            }),
            Scalar::Timestamp(6),
            Value::TimestampMicros(-1_000_000),
            Value::TimestampMicros(2_000_000),
        ),
    ];
    for (stats, ty, min, max) in cases {
        let column = column::hms(raw(stats), ty).unwrap();
        assert_eq!(column.nulls, None);
        assert_eq!(column.range, Some((min, max)));
    }
    let stats = column::hms(
        raw(Values::Boolean {
            trues: 2,
            falses: -1,
        }),
        Scalar::Boolean,
    )
    .unwrap();
    assert_eq!(stats.boolean, None);
    assert!(
        column::hms(
            raw(Values::Long(Bounds {
                low: Some(3),
                high: Some(1)
            })),
            Scalar::Integer
        )
        .is_err()
    );
    assert!(
        Column {
            nulls: Some(5),
            ..Default::default()
        }
        .validate(Some(4))
        .is_err()
    );
    assert!(
        Column {
            boolean: Some((1, 4)),
            ..Default::default()
        }
        .validate(Some(3))
        .is_err()
    );
    assert_eq!(
        zero(Scalar::Varchar(8)).unwrap().data_size.unwrap().get(),
        0.
    );
    assert_eq!(zero(Scalar::Bigint).unwrap().data_size, None);
}

#[test]
fn spark_column_parameters_are_independent_and_use_the_bound_type() {
    let parameters: Parameters = [
        ("min", "1.24"),
        ("max", "2.37"),
        ("distinctCount", "6"),
        ("nullCount", "2"),
        ("avgLen", "7.5"),
    ]
    .into_iter()
    .map(|(k, v)| (format!("spark.sql.statistics.colStats.x.{k}"), v.into()))
    .collect();
    let column = column::spark(&parameters, "x", Scalar::Decimal(6, 2));
    assert!(column.spark);
    assert_eq!(column.nulls, Some(2));
    assert_eq!(distinct(&column, Some(10)), Some(5));
    assert_eq!(column.average, None);
    assert_eq!(
        column.range,
        Some((
            Value::Decimal {
                unscaled: 124,
                precision: 6,
                scale: 2
            },
            Value::Decimal {
                unscaled: 237,
                precision: 6,
                scale: 2
            }
        ))
    );
    assert_eq!(
        column::spark(&parameters, "x", Scalar::String).average,
        Some(7.5)
    );
    assert_eq!(column::spark(&parameters, "y", Scalar::Integer).nulls, None);
}
