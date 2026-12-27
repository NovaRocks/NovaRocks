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

//! Inspect column estimates and confidence in the optimizer statistics model.

use super::*;
use crate::optimizer::stats_input::{
    BaseColumnStatistics, BaseTableStatistics, StatValue, StatsMissingReason, StatsSource,
};

#[test]
fn base_stats_adapter_does_not_promote_missing_column_confidence() {
    let mut columns = HashMap::new();
    columns.insert(
        "k".to_string(),
        BaseColumnStatistics {
            nulls_fraction: StatValue::known(0.1, Confidence::Exact, StatsSource::IcebergManifest),
            average_row_size: StatValue::known(
                8.0,
                Confidence::Exact,
                StatsSource::IcebergManifest,
            ),
            min_value: StatValue::known(1.0, Confidence::Exact, StatsSource::IcebergManifest),
            max_value: StatValue::known(9.0, Confidence::Exact, StatsSource::IcebergManifest),
            ndv: StatValue::missing(StatsMissingReason::ColumnNotReported("k".to_string())),
        },
    );
    let base = BaseTableStatistics {
        row_count: StatValue::known(10, Confidence::Exact, StatsSource::IcebergManifest),
        columns,
        source: StatsSource::IcebergManifest,
    };

    let (converted, _) = TableStatistics::try_from_base_stats_with_confidence(
        &base,
        &[test_column("k"), test_column("OrderKey")],
    )
    .expect("converted stats");

    assert_eq!(converted.row_count, 10);
    assert_eq!(converted.column_stats["k"].confidence, Confidence::Fallback);
}

#[test]
fn cost_estimate_total() {
    let cost = CostEstimate {
        cpu_cost: 100.0,
        memory_cost: 50.0,
        network_cost: 0.0,
        ..Default::default()
    };
    assert!((cost.total_cost() - 150.0).abs() < f64::EPSILON);
}

#[test]
fn cost_estimate_add() {
    let a = CostEstimate {
        cpu_cost: 10.0,
        memory_cost: 20.0,
        network_cost: 5.0,
        ..Default::default()
    };
    let b = CostEstimate {
        cpu_cost: 30.0,
        memory_cost: 10.0,
        network_cost: 15.0,
        ..Default::default()
    };
    let c = a.add(&b);
    assert!((c.cpu_cost - 40.0).abs() < f64::EPSILON);
    assert!((c.memory_cost - 30.0).abs() < f64::EPSILON);
    assert!((c.network_cost - 20.0).abs() < f64::EPSILON);
}

#[test]
fn cost_estimate_sanitized_caps_positive_infinity_and_drops_invalid_values() {
    let cost = CostEstimate {
        cpu_cost: f64::INFINITY,
        memory_cost: f64::NAN,
        network_cost: -1.0,
        ..Default::default()
    }
    .sanitized();

    assert_eq!(cost.cpu_cost, MAX_FINITE_COST);
    assert_eq!(cost.memory_cost, 0.0);
    assert_eq!(cost.network_cost, 0.0);
}

#[test]
fn cost_estimate_add_sanitized_never_keeps_infinite_dimensions() {
    let a = CostEstimate {
        cpu_cost: f64::INFINITY,
        memory_cost: 10.0,
        network_cost: f64::NAN,
        ..Default::default()
    };
    let b = CostEstimate {
        cpu_cost: 1.0,
        memory_cost: f64::INFINITY,
        network_cost: f64::NEG_INFINITY,
        ..Default::default()
    };

    let sum = a.add_sanitized(&b);

    assert_eq!(sum.cpu_cost, MAX_FINITE_COST);
    assert_eq!(sum.memory_cost, MAX_FINITE_COST);
    assert_eq!(sum.network_cost, 0.0);
    assert!(sum.cpu_cost.is_finite());
    assert!(sum.memory_cost.is_finite());
    assert!(sum.network_cost.is_finite());
}

#[test]
fn weighted_total_keeps_positive_infinity_expensive_after_sanitize() {
    let cost = CostEstimate {
        cpu_cost: f64::INFINITY,
        memory_cost: f64::NAN,
        network_cost: -1.0,
        ..Default::default()
    };

    assert_eq!(cost.weighted_total(1.0, 1.0, 1.0), MAX_FINITE_COST);
}

#[test]
fn statistics_compute_size_for_requested_columns() {
    let mut stats = Statistics {
        output_row_count: 10.0,
        ..Default::default()
    };
    stats.column_statistics.insert(
        ColumnId::new_for_test(1),
        ColumnStatistic {
            width: crate::optimizer::statistics::ColumnWidth::fixture(4.0),
            ..Default::default()
        },
    );
    stats.column_statistics.insert(
        ColumnId::new_for_test(2),
        ColumnStatistic {
            width: crate::optimizer::statistics::ColumnWidth::fixture(16.0),
            ..Default::default()
        },
    );

    assert_eq!(
        stats.compute_size_for_columns(&[ColumnId::new_for_test(2)]),
        160.0
    );
    assert_eq!(
        stats.compute_size_for_columns(&[ColumnId::new_for_test(1), ColumnId::new_for_test(2)]),
        200.0
    );
}

#[test]
fn statistics_compute_size_for_missing_columns_uses_default_width() {
    let stats = Statistics {
        output_row_count: 5.0,
        ..Default::default()
    };

    assert_eq!(
        stats.compute_size_for_columns(&[ColumnId::new_for_test(99)]),
        40.0
    );
}

#[test]
fn base_table_stats_adapter_requires_known_row_count() {
    let base = BaseTableStatistics::missing(StatsMissingReason::NoDataFiles);

    assert!(
        TableStatistics::try_from_base_stats_with_confidence(
            &base,
            &[test_column("k"), test_column("OrderKey")]
        )
        .is_none()
    );
}

#[test]
fn base_table_stats_adapter_lowercases_columns_and_preserves_known_values() {
    let mut columns = HashMap::new();
    columns.insert(
        "OrderKey".to_string(),
        BaseColumnStatistics {
            nulls_fraction: StatValue::known(0.25, Confidence::Estimated, StatsSource::Derived),
            average_row_size: StatValue::known(
                16.0,
                Confidence::Exact,
                StatsSource::IcebergManifest,
            ),
            min_value: StatValue::known(1.0, Confidence::Measured, StatsSource::TestFixture),
            max_value: StatValue::missing(StatsMissingReason::StatsFileMissing),
            ndv: StatValue::known(100.0, Confidence::Exact, StatsSource::IcebergPuffin),
        },
    );
    let base = BaseTableStatistics {
        row_count: StatValue::known(1000, Confidence::Estimated, StatsSource::Derived),
        columns,
        source: StatsSource::Derived,
    };

    let (table_stats, _) = TableStatistics::try_from_base_stats_with_confidence(
        &base,
        &[test_column("k"), test_column("OrderKey")],
    )
    .unwrap();
    let column = table_stats.column_stats.get("orderkey").unwrap();

    assert_eq!(table_stats.row_count, 1000);
    assert_eq!(column.nulls_fraction, 0.25);
    assert_eq!(column.row_size(), 9.0);
    assert_eq!(column.min_value, 1.0);
    assert_eq!(column.max_value, f64::INFINITY);
    assert_eq!(column.ndv_or_legacy_unknown_sentinel_for_test(), 100.0);
    assert_eq!(column.confidence, Confidence::Exact);
}

#[test]
fn statistics_compute_size_for_columns_saturates_invalid_sizes() {
    let mut invalid_stats = Statistics {
        row_layout: vec![ColumnId::new_for_test(1)],
        output_row_count: f64::NAN,
        ..Default::default()
    };
    invalid_stats.column_statistics.insert(
        ColumnId::new_for_test(1),
        ColumnStatistic {
            width: crate::optimizer::statistics::ColumnWidth::fixture(f64::NAN),
            ..Default::default()
        },
    );

    assert_eq!(
        invalid_stats.compute_size_for_columns(&[ColumnId::new_for_test(1)]),
        8.0
    );
    assert_eq!(invalid_stats.compute_size_for_columns(&[]), 8.0);

    let mut infinite_row_stats = Statistics {
        row_layout: vec![ColumnId::new_for_test(1)],
        output_row_count: f64::INFINITY,
        ..Default::default()
    };
    infinite_row_stats.column_statistics.insert(
        ColumnId::new_for_test(1),
        ColumnStatistic {
            width: crate::optimizer::statistics::ColumnWidth::fixture(4.0),
            ..Default::default()
        },
    );

    assert_eq!(
        infinite_row_stats.compute_size_for_columns(&[ColumnId::new_for_test(1)]),
        Statistics::MAX_FINITE_SIZE
    );
    assert_eq!(
        infinite_row_stats.compute_size_for_columns(&[]),
        Statistics::MAX_FINITE_SIZE
    );

    let mut infinite_width_stats = Statistics {
        row_layout: vec![ColumnId::new_for_test(1)],
        output_row_count: 10.0,
        ..Default::default()
    };
    infinite_width_stats.column_statistics.insert(
        ColumnId::new_for_test(1),
        ColumnStatistic {
            width: crate::optimizer::statistics::ColumnWidth::fixture(f64::INFINITY),
            ..Default::default()
        },
    );

    assert_eq!(
        infinite_width_stats.compute_size_for_columns(&[ColumnId::new_for_test(1)]),
        Statistics::MAX_FINITE_SIZE
    );
    assert_eq!(
        infinite_width_stats.compute_size_for_columns(&[]),
        Statistics::MAX_FINITE_SIZE
    );

    let mut overflow_stats = Statistics {
        row_layout: vec![ColumnId::new_for_test(1)],
        output_row_count: 1.0e299,
        ..Default::default()
    };
    overflow_stats.column_statistics.insert(
        ColumnId::new_for_test(1),
        ColumnStatistic {
            width: crate::optimizer::statistics::ColumnWidth::fixture(1.0e10),
            ..Default::default()
        },
    );

    assert_eq!(
        overflow_stats.compute_size_for_columns(&[ColumnId::new_for_test(1)]),
        Statistics::MAX_FINITE_SIZE
    );
    assert_eq!(
        overflow_stats.compute_size_for_columns(&[]),
        Statistics::MAX_FINITE_SIZE
    );
}

#[test]
fn cost_estimate_weighted_total_uses_explicit_weights() {
    let cost = CostEstimate {
        cpu_cost: 100.0,
        memory_cost: 10.0,
        network_cost: 20.0,
        ..Default::default()
    };

    assert_eq!(cost.weighted_total(0.5, 2.0, 1.5), 100.0);
}

#[test]
fn generate_series_row_count_uses_wide_arithmetic() {
    assert_eq!(generate_series_row_count_f64(10, 2, -2), 5.0);
    assert_eq!(generate_series_row_count_f64(2, 10, -2), 0.0);
    assert!(generate_series_row_count_f64(i64::MIN, i64::MAX, 1).is_finite());
}

#[test]
fn statistics_compute_size() {
    let mut col_stats = HashMap::new();
    col_stats.insert(
        ColumnId::new_for_test(1),
        ColumnStatistic {
            min_value: 0.0,
            max_value: 100.0,
            nulls_fraction: 0.0,
            width: crate::optimizer::statistics::ColumnWidth::fixture(4.0),
            ..ColumnStatistic::for_test_with_ndv(50.0, Confidence::Exact)
        },
    );
    col_stats.insert(
        ColumnId::new_for_test(2),
        ColumnStatistic {
            min_value: 0.0,
            max_value: 1000.0,
            nulls_fraction: 0.1,
            width: crate::optimizer::statistics::ColumnWidth::fixture(8.0),
            ..ColumnStatistic::for_test_with_ndv(200.0, Confidence::Exact)
        },
    );
    let stats = Statistics {
        output_row_count: 1000.0,
        row_layout: col_stats.keys().copied().collect(),
        column_statistics: col_stats,
        ..Default::default()
    };
    assert!((stats.compute_size() - 12000.0).abs() < f64::EPSILON);
}

#[test]
fn statistics_empty_columns_default_size() {
    let stats = Statistics {
        output_row_count: 100.0,
        column_statistics: HashMap::new(),
        ..Default::default()
    };
    assert!((stats.avg_row_size() - 8.0).abs() < f64::EPSILON);
}

#[test]
fn column_statistic_unknown() {
    let cs = ColumnStatistic::unknown();
    assert!(cs.min_value.is_infinite());
    assert_eq!(cs.ndv_or_legacy_unknown_sentinel_for_test(), 1.0);
}

#[test]
fn statistics_default_confidence_fields() {
    let unknown = ColumnStatistic::unknown();
    assert_eq!(unknown.confidence, Confidence::Fallback);

    let column_default = ColumnStatistic::default();
    assert_eq!(column_default.confidence, Confidence::Fallback);

    let stats_default = Statistics::default();
    assert_eq!(stats_default.row_count_confidence, Confidence::Fallback);
}

#[test]
fn confidence_strict_total_order() {
    // Variant order must be Fallback < Estimated < Exact < Measured so that
    // the `< Exact` comparison in cost.rs correctly trusts Exact and Measured.
    assert!(Confidence::Measured > Confidence::Exact);
    assert!(Confidence::Exact > Confidence::Estimated);
    assert!(Confidence::Estimated > Confidence::Fallback);
    // Default must stay Fallback.
    assert_eq!(Confidence::default(), Confidence::Fallback);
}

#[test]
fn decode_int_bound_le_bytes() {
    let bytes = (-12345_i32).to_le_bytes();
    let v = decode_bound_to_f64(&bytes, &DataType::Int32).expect("decode int");
    assert!((v - -12345.0).abs() < f64::EPSILON);
}

#[test]
fn decode_long_bound_le_bytes() {
    let bytes = (9_876_543_210_i64).to_le_bytes();
    let v = decode_bound_to_f64(&bytes, &DataType::Int64).expect("decode long");
    assert!((v - 9_876_543_210.0).abs() < 1.0);
}

#[test]
fn decode_double_bound_le_bytes() {
    let bytes = (12.345_f64).to_le_bytes();
    let v = decode_bound_to_f64(&bytes, &DataType::Float64).expect("decode double");
    assert!((v - 12.345).abs() < 1e-9);
}

#[test]
fn decode_float_bound_le_bytes() {
    let bytes = (2.5_f32).to_le_bytes();
    let v = decode_bound_to_f64(&bytes, &DataType::Float32).expect("decode float");
    assert!((v - 2.5).abs() < 1e-6);
}

#[test]
fn decode_boolean_bound() {
    let lo = decode_bound_to_f64(&[0u8], &DataType::Boolean).expect("decode false");
    let hi = decode_bound_to_f64(&[1u8], &DataType::Boolean).expect("decode true");
    assert_eq!(lo, 0.0);
    assert_eq!(hi, 1.0);
}

#[test]
fn decode_timestamp_bound_le_bytes() {
    // 2026-01-01T00:00:00Z in microseconds-since-epoch
    let micros: i64 = 1_767_225_600_000_000;
    let bytes = micros.to_le_bytes();
    use arrow::datatypes::TimeUnit;
    let v = decode_bound_to_f64(&bytes, &DataType::Timestamp(TimeUnit::Microsecond, None))
        .expect("decode ts");
    assert!((v - micros as f64).abs() < 1.0);
}

#[test]
fn decode_date_bound_le_bytes() {
    let days: i32 = 20_454; // ~2026-01-01
    let bytes = days.to_le_bytes();
    let v = decode_bound_to_f64(&bytes, &DataType::Date32).expect("decode date");
    assert!((v - 20_454.0).abs() < f64::EPSILON);
}

#[test]
fn decode_string_bound_returns_none() {
    let bytes = b"hello";
    assert!(decode_bound_to_f64(bytes, &DataType::Utf8).is_none());
}

#[test]
fn decode_truncated_int_bytes_returns_none() {
    let bytes = [0u8, 1u8]; // too short for i32
    assert!(decode_bound_to_f64(&bytes, &DataType::Int32).is_none());
}

#[test]
fn decode_decimal_be_bytes_basic() {
    // Decimal(10, 2) value = 12345 → 123.45
    let raw: i128 = 12345;
    // Big-endian, minimum bytes (truncated).
    let be = raw.to_be_bytes();
    // Strip leading zero bytes per Iceberg spec.
    let start = be.iter().position(|&b| b != 0).unwrap_or(15);
    let bytes = &be[start..];
    let v = decode_decimal_be_bytes(bytes, 2).expect("decode decimal");
    assert!((v - 123.45).abs() < 1e-9);
}

#[test]
fn decode_decimal_be_bytes_negative() {
    let raw: i128 = -250;
    let be = raw.to_be_bytes();
    // Negative values: pick a minimal sign-extension slice. Use last 2 bytes
    // since -250 fits in i16 range (0xFF06).
    let bytes = &be[14..];
    let v = decode_decimal_be_bytes(bytes, 1).expect("decode neg decimal");
    assert!((v - -25.0).abs() < 1e-9);
}

#[test]
fn build_table_statistics_decodes_int_min_max_without_using_value_count_as_ndv() {
    use novarocks_catalog_types::schema::ColumnDef;

    let file = SqlManifestFileStatistics {
        path: "f1.parquet".to_string(),
        size: 100,
        row_count: Some(100),
        column_stats: Some(HashMap::from([(
            "a".to_string(),
            IcebergColumnStats {
                null_count: Some(0),
                value_count: Some(60),
                column_size: Some(400),
                lower_bound: Some(10_i32.to_le_bytes().to_vec()),
                upper_bound: Some(100_i32.to_le_bytes().to_vec()),
            },
        )])),
        partition_spec_id: None,
        partition_key: None,
        first_row_id: None,
        data_sequence_number: Some(1),
        ivm_change_op: None,
        included_positions: None,
        delete_files: vec![],
        manifest_path: None,
        partition_values: vec![],
    };
    let cols = vec![ColumnDef {
        name: "a".to_string(),
        data_type: DataType::Int32,
        nullable: true,
        write_default: None,
        logical_type: None,
    }];
    let ts = build_table_statistics_with_columns(&[file], &cols).expect("table stats present");
    let col = ts.column_stats.get("a").expect("col stats present");
    assert!((col.min_value - 10.0).abs() < f64::EPSILON);
    assert!((col.max_value - 100.0).abs() < f64::EPSILON);
    // Iceberg value_count is a non-null row count, not a distinct-value
    // count. Without Puffin NDV, leave NDV missing.
    assert!(col.ndv_value().is_none());
    assert_eq!(col.ndv_or_legacy_unknown_sentinel_for_test(), 1.0);
    assert_eq!(col.confidence, Confidence::Fallback);
}

#[test]
fn build_table_statistics_skips_string_bounds() {
    use novarocks_catalog_types::schema::ColumnDef;

    let file = SqlManifestFileStatistics {
        path: "f1.parquet".to_string(),
        size: 100,
        row_count: Some(50),
        column_stats: Some(HashMap::from([(
            "name".to_string(),
            IcebergColumnStats {
                null_count: Some(5),
                value_count: None,
                column_size: Some(200),
                lower_bound: Some(b"alice".to_vec()),
                upper_bound: Some(b"zoe".to_vec()),
            },
        )])),
        partition_spec_id: None,
        partition_key: None,
        first_row_id: None,
        data_sequence_number: Some(1),
        ivm_change_op: None,
        included_positions: None,
        delete_files: vec![],
        manifest_path: None,
        partition_values: vec![],
    };
    let cols = vec![ColumnDef {
        name: "name".to_string(),
        data_type: DataType::Utf8,
        nullable: true,
        write_default: None,
        logical_type: None,
    }];
    let ts = build_table_statistics_with_columns(&[file], &cols).expect("table stats present");
    let col = ts.column_stats.get("name").expect("col stats present");
    // String bounds are not decoded, so min/max stay at +/-infinity.
    assert!(col.min_value.is_infinite() && col.min_value.is_sign_negative());
    assert!(col.max_value.is_infinite() && col.max_value.is_sign_positive());
}

#[test]
fn build_table_statistics_without_columns_leaves_ndv_missing() {
    let file = SqlManifestFileStatistics {
        path: "f1.parquet".to_string(),
        size: 100,
        row_count: Some(10_000),
        column_stats: Some(HashMap::from([(
            "x".to_string(),
            IcebergColumnStats {
                null_count: Some(0),
                value_count: None,
                column_size: None,
                lower_bound: None,
                upper_bound: None,
            },
        )])),
        partition_spec_id: None,
        partition_key: None,
        first_row_id: None,
        data_sequence_number: Some(1),
        ivm_change_op: None,
        included_positions: None,
        delete_files: vec![],
        manifest_path: None,
        partition_values: vec![],
    };
    let ts = build_table_statistics(&[file]).expect("table stats present");
    let col = ts.column_stats.get("x").expect("col stats present");
    // No Puffin NDV means no reliable distinct-count metadata.
    assert!(col.ndv_value().is_none());
    assert_eq!(col.ndv_or_legacy_unknown_sentinel_for_test(), 1.0);
    assert_eq!(col.confidence, Confidence::Fallback);
}

#[test]
fn build_table_statistics_with_ndv_overrides_value_count_heuristic() {
    use novarocks_catalog_types::schema::ColumnDef;

    let file = SqlManifestFileStatistics {
        path: "f1.parquet".to_string(),
        size: 100,
        row_count: Some(10_000),
        column_stats: Some(HashMap::from([(
            "x".to_string(),
            IcebergColumnStats {
                null_count: Some(0),
                // Manifest value_count would give NDV=8000; the Puffin
                // NDV must override.
                value_count: Some(8000),
                column_size: None,
                lower_bound: None,
                upper_bound: None,
            },
        )])),
        partition_spec_id: None,
        partition_key: None,
        first_row_id: None,
        data_sequence_number: Some(1),
        ivm_change_op: None,
        included_positions: None,
        delete_files: vec![],
        manifest_path: None,
        partition_values: vec![],
    };
    let cols = vec![ColumnDef {
        name: "x".to_string(),
        data_type: DataType::Int64,
        nullable: false,
        write_default: None,
        logical_type: None,
    }];
    let mut ndv_by_name = HashMap::new();
    ndv_by_name.insert("x".to_string(), 1234.0);
    let ts = build_table_statistics_with_ndv(&[file], &cols, &ndv_by_name, &HashMap::new())
        .expect("table stats");
    let col = ts.column_stats.get("x").expect("col stats present");
    // Puffin NDV (1234) wins over manifest value_count (8000) and the
    // heuristic (sqrt(10000)*10 = 1000).
    assert!((col.ndv_or_legacy_unknown_sentinel_for_test() - 1234.0).abs() < f64::EPSILON);
    assert_eq!(col.confidence, Confidence::Exact);
}

#[test]
fn confidence_ordering_and_combine() {
    use Confidence::*;
    assert!(Exact > Estimated && Estimated > Fallback);
    // combine = least-confident wins
    assert_eq!(Exact.combine(Fallback), Fallback);
    assert_eq!(Exact.combine(Estimated), Estimated);
    // derive: a formula result is at best Estimated; any Fallback input -> Fallback
    assert_eq!(Confidence::derive(&[Exact, Exact], false), Estimated);
    assert_eq!(Confidence::derive(&[Exact, Fallback], false), Fallback);
    assert_eq!(Confidence::derive(&[Exact, Exact], true), Fallback);
    assert_eq!(Confidence::default(), Fallback);
}

#[test]
fn build_table_statistics_with_ndv_clamps_to_non_null_count() {
    use novarocks_catalog_types::schema::ColumnDef;

    let file = SqlManifestFileStatistics {
        path: "f1.parquet".to_string(),
        size: 100,
        row_count: Some(1_000),
        column_stats: Some(HashMap::from([(
            "x".to_string(),
            IcebergColumnStats {
                null_count: Some(0),
                value_count: Some(1000),
                column_size: None,
                lower_bound: None,
                upper_bound: None,
            },
        )])),
        partition_spec_id: None,
        partition_key: None,
        first_row_id: None,
        data_sequence_number: Some(1),
        ivm_change_op: None,
        included_positions: None,
        delete_files: vec![],
        manifest_path: None,
        partition_values: vec![],
    };
    let cols = vec![ColumnDef {
        name: "x".to_string(),
        data_type: DataType::Int64,
        nullable: false,
        write_default: None,
        logical_type: None,
    }];
    // NDV overshoots row count — clamp.
    let mut ndv_by_name = HashMap::new();
    ndv_by_name.insert("x".to_string(), 1e7);
    let ts = build_table_statistics_with_ndv(&[file], &cols, &ndv_by_name, &HashMap::new())
        .expect("table stats");
    let col = ts.column_stats.get("x").expect("col stats present");
    // Clamped to non_null = 1000.
    assert!((col.ndv_or_legacy_unknown_sentinel_for_test() - 1000.0).abs() < f64::EPSILON);
}

#[test]
fn build_base_table_statistics_empty_files_returns_exact_zero() {
    let base = build_base_table_statistics_with_ndv(&[], &[], &HashMap::new(), &HashMap::new());

    assert_eq!(
        base.row_count,
        StatValue::known(0, Confidence::Exact, StatsSource::IcebergManifest)
    );
    assert!(base.columns.is_empty());
    assert_eq!(base.source, StatsSource::IcebergManifest);
}

#[test]
fn sqlx2_scan_manifest_missing_row_count_stays_missing() {
    let file = SqlManifestFileStatistics {
        path: "f1.parquet".to_string(),
        size: 100,
        row_count: None,
        column_stats: None,
        partition_spec_id: None,
        partition_key: None,
        first_row_id: None,
        data_sequence_number: Some(1),
        ivm_change_op: None,
        included_positions: None,
        delete_files: vec![],
        manifest_path: None,
        partition_values: vec![],
    };

    let base = build_base_table_statistics_with_ndv(&[file], &[], &HashMap::new(), &HashMap::new());

    assert_eq!(
        base,
        BaseTableStatistics::missing(StatsMissingReason::ManifestMissingRowCount)
    );
}

#[test]
fn build_base_table_statistics_keeps_puffin_ndv_without_manifest_column_stats() {
    use novarocks_catalog_types::schema::ColumnDef;

    let file = SqlManifestFileStatistics {
        path: "f1.parquet".to_string(),
        size: 100,
        row_count: Some(100),
        column_stats: None,
        partition_spec_id: None,
        partition_key: None,
        first_row_id: None,
        data_sequence_number: Some(1),
        ivm_change_op: None,
        included_positions: None,
        delete_files: vec![],
        manifest_path: None,
        partition_values: vec![],
    };
    let columns = vec![ColumnDef {
        name: "OrderKey".to_string(),
        data_type: DataType::Int64,
        nullable: false,
        write_default: None,
        logical_type: None,
    }];
    let mut ndv_by_name = HashMap::new();
    ndv_by_name.insert("orderkey".to_string(), 17.0);

    let base =
        build_base_table_statistics_with_ndv(&[file], &columns, &ndv_by_name, &HashMap::new());

    let col = base.columns.get("orderkey").expect("lowercase key");
    assert_eq!(
        col.ndv,
        StatValue::known(17.0, Confidence::Exact, StatsSource::IcebergPuffin)
    );
    assert_eq!(
        col.nulls_fraction,
        StatValue::missing(StatsMissingReason::ColumnNotReported(
            "orderkey".to_string()
        ))
    );
    assert_eq!(
        col.average_row_size,
        StatValue::missing(StatsMissingReason::ColumnNotReported(
            "orderkey".to_string()
        ))
    );
}

#[test]
fn build_base_table_statistics_marks_heuristic_ndv_missing() {
    use novarocks_catalog_types::schema::ColumnDef;

    let file = SqlManifestFileStatistics {
        path: "f1.parquet".to_string(),
        size: 100,
        row_count: Some(100),
        column_stats: Some(HashMap::from([(
            "OrderKey".to_string(),
            IcebergColumnStats {
                null_count: Some(10),
                value_count: Some(90),
                column_size: Some(720),
                lower_bound: Some(1_i32.to_le_bytes().to_vec()),
                upper_bound: Some(50_i32.to_le_bytes().to_vec()),
            },
        )])),
        partition_spec_id: None,
        partition_key: None,
        first_row_id: None,
        data_sequence_number: Some(1),
        ivm_change_op: None,
        included_positions: None,
        delete_files: vec![],
        manifest_path: None,
        partition_values: vec![],
    };
    let columns = vec![ColumnDef {
        name: "OrderKey".to_string(),
        data_type: DataType::Int32,
        nullable: true,
        write_default: None,
        logical_type: None,
    }];

    let base =
        build_base_table_statistics_with_ndv(&[file], &columns, &HashMap::new(), &HashMap::new());

    assert_eq!(
        base.row_count,
        StatValue::known(100, Confidence::Exact, StatsSource::IcebergManifest)
    );
    let col = base.columns.get("orderkey").expect("lowercase key");
    assert_eq!(
        col.nulls_fraction,
        StatValue::known(0.1, Confidence::Exact, StatsSource::IcebergManifest)
    );
    assert_eq!(
        col.average_row_size,
        StatValue::known(7.2, Confidence::Exact, StatsSource::IcebergManifest)
    );
    assert_eq!(
        col.min_value,
        StatValue::known(1.0, Confidence::Exact, StatsSource::IcebergManifest)
    );
    assert_eq!(
        col.max_value,
        StatValue::known(50.0, Confidence::Exact, StatsSource::IcebergManifest)
    );
    assert_eq!(
        col.ndv,
        StatValue::missing(StatsMissingReason::ColumnNotReported(
            "orderkey".to_string()
        ))
    );
}

#[test]
fn build_base_table_statistics_marks_missing_manifest_fields_missing() {
    use novarocks_catalog_types::schema::ColumnDef;

    let file = SqlManifestFileStatistics {
        path: "f1.parquet".to_string(),
        size: 100,
        row_count: Some(100),
        column_stats: Some(HashMap::from([(
            "OrderKey".to_string(),
            IcebergColumnStats {
                null_count: None,
                value_count: Some(100),
                column_size: None,
                lower_bound: Some(1_i32.to_le_bytes().to_vec()),
                upper_bound: Some(50_i32.to_le_bytes().to_vec()),
            },
        )])),
        partition_spec_id: None,
        partition_key: None,
        first_row_id: None,
        data_sequence_number: Some(1),
        ivm_change_op: None,
        included_positions: None,
        delete_files: vec![],
        manifest_path: None,
        partition_values: vec![],
    };
    let columns = vec![ColumnDef {
        name: "OrderKey".to_string(),
        data_type: DataType::Int32,
        nullable: true,
        write_default: None,
        logical_type: None,
    }];

    let base =
        build_base_table_statistics_with_ndv(&[file], &columns, &HashMap::new(), &HashMap::new());

    let col = base.columns.get("orderkey").expect("lowercase key");
    assert_eq!(
        col.nulls_fraction,
        StatValue::missing(StatsMissingReason::ColumnNotReported(
            "orderkey".to_string()
        ))
    );
    assert_eq!(
        col.average_row_size,
        StatValue::missing(StatsMissingReason::ColumnNotReported(
            "orderkey".to_string()
        ))
    );
    assert_eq!(
        col.min_value,
        StatValue::known(1.0, Confidence::Exact, StatsSource::IcebergManifest)
    );
    assert_eq!(
        col.max_value,
        StatValue::known(50.0, Confidence::Exact, StatsSource::IcebergManifest)
    );
}

#[test]
fn build_base_table_statistics_treats_non_finite_float_bounds_as_missing() {
    use novarocks_catalog_types::schema::ColumnDef;

    let file = SqlManifestFileStatistics {
        path: "f1.parquet".to_string(),
        size: 100,
        row_count: Some(10),
        column_stats: Some(HashMap::from([
            (
                "FloatNaN".to_string(),
                IcebergColumnStats {
                    null_count: Some(0),
                    value_count: Some(10),
                    column_size: Some(40),
                    lower_bound: Some(f32::NAN.to_le_bytes().to_vec()),
                    upper_bound: Some(3.5_f32.to_le_bytes().to_vec()),
                },
            ),
            (
                "DoubleInf".to_string(),
                IcebergColumnStats {
                    null_count: Some(0),
                    value_count: Some(10),
                    column_size: Some(80),
                    lower_bound: Some(1.25_f64.to_le_bytes().to_vec()),
                    upper_bound: Some(f64::INFINITY.to_le_bytes().to_vec()),
                },
            ),
        ])),
        partition_spec_id: None,
        partition_key: None,
        first_row_id: None,
        data_sequence_number: Some(1),
        ivm_change_op: None,
        included_positions: None,
        delete_files: vec![],
        manifest_path: None,
        partition_values: vec![],
    };
    let columns = vec![
        ColumnDef {
            name: "FloatNaN".to_string(),
            data_type: DataType::Float32,
            nullable: true,
            write_default: None,
            logical_type: None,
        },
        ColumnDef {
            name: "DoubleInf".to_string(),
            data_type: DataType::Float64,
            nullable: true,
            write_default: None,
            logical_type: None,
        },
    ];

    let base =
        build_base_table_statistics_with_ndv(&[file], &columns, &HashMap::new(), &HashMap::new());

    let float_nan = base.columns.get("floatnan").expect("float column");
    assert_eq!(
        float_nan.min_value,
        StatValue::missing(StatsMissingReason::ColumnNotReported(
            "floatnan".to_string()
        ))
    );
    assert_eq!(
        float_nan.max_value,
        StatValue::known(3.5, Confidence::Exact, StatsSource::IcebergManifest)
    );

    let double_inf = base.columns.get("doubleinf").expect("double column");
    assert_eq!(
        double_inf.min_value,
        StatValue::known(1.25, Confidence::Exact, StatsSource::IcebergManifest)
    );
    assert_eq!(
        double_inf.max_value,
        StatValue::missing(StatsMissingReason::ColumnNotReported(
            "doubleinf".to_string()
        ))
    );
}

#[test]
fn build_base_table_statistics_preserves_puffin_ndv() {
    use novarocks_catalog_types::schema::ColumnDef;

    let file = SqlManifestFileStatistics {
        path: "f1.parquet".to_string(),
        size: 100,
        row_count: Some(100),
        column_stats: Some(HashMap::from([(
            "OrderKey".to_string(),
            IcebergColumnStats {
                null_count: Some(0),
                value_count: Some(100),
                column_size: Some(800),
                lower_bound: None,
                upper_bound: None,
            },
        )])),
        partition_spec_id: None,
        partition_key: None,
        first_row_id: None,
        data_sequence_number: Some(1),
        ivm_change_op: None,
        included_positions: None,
        delete_files: vec![],
        manifest_path: None,
        partition_values: vec![],
    };
    let columns = vec![ColumnDef {
        name: "OrderKey".to_string(),
        data_type: DataType::Int64,
        nullable: false,
        write_default: None,
        logical_type: None,
    }];
    let mut ndv_by_name = HashMap::new();
    ndv_by_name.insert("orderkey".to_string(), 17.0);

    let base =
        build_base_table_statistics_with_ndv(&[file], &columns, &ndv_by_name, &HashMap::new());

    let col = base.columns.get("orderkey").expect("lowercase key");
    assert_eq!(
        col.ndv,
        StatValue::known(17.0, Confidence::Exact, StatsSource::IcebergPuffin)
    );
}

#[test]
fn build_base_table_statistics_preserves_zero_puffin_ndv() {
    use novarocks_catalog_types::schema::ColumnDef;

    let file = SqlManifestFileStatistics {
        path: "f1.parquet".to_string(),
        size: 100,
        row_count: Some(100),
        column_stats: None,
        partition_spec_id: None,
        partition_key: None,
        first_row_id: None,
        data_sequence_number: Some(1),
        ivm_change_op: None,
        included_positions: None,
        delete_files: vec![],
        manifest_path: None,
        partition_values: vec![],
    };
    let columns = vec![ColumnDef {
        name: "OrderKey".to_string(),
        data_type: DataType::Int64,
        nullable: false,
        write_default: None,
        logical_type: None,
    }];
    let mut ndv_by_name = HashMap::new();
    ndv_by_name.insert("orderkey".to_string(), 0.0);

    let base =
        build_base_table_statistics_with_ndv(&[file], &columns, &ndv_by_name, &HashMap::new());

    let col = base.columns.get("orderkey").expect("lowercase key");
    assert_eq!(
        col.ndv,
        StatValue::known(0.0, Confidence::Exact, StatsSource::IcebergPuffin)
    );
}

fn test_column(name: &str) -> crate::common::OutputColumn {
    crate::common::OutputColumn {
        column_id: ColumnId::new_for_test(1),
        name: name.to_string(),
        value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int64, true),
        is_internal: false,
    }
}

#[test]
fn symbol_width_normalizes_non_null_content_once() {
    let known = |v| StatValue::known(v, Confidence::Exact, StatsSource::IcebergManifest);
    let absent = || StatValue::missing(StatsMissingReason::StatsFileMissing);
    let mut text = test_column("txt");
    text.value_type = novarocks_scalar_types::FunctionValueType::new(DataType::Utf8, true);
    let estimate = |rows, size, nulls, ndv| {
        let base = BaseTableStatistics {
            row_count: StatValue::known(rows, Confidence::Exact, StatsSource::IcebergManifest),
            columns: HashMap::from([(
                "txt".to_string(),
                BaseColumnStatistics {
                    min_value: absent(),
                    max_value: absent(),
                    average_row_size: size,
                    nulls_fraction: nulls,
                    ndv,
                },
            )]),
            source: StatsSource::IcebergManifest,
        };
        TableStatistics::try_from_base_stats_with_confidence(&base, std::slice::from_ref(&text))
            .unwrap()
            .0
            .column_stats
            .remove("txt")
            .unwrap()
    };
    let key = ColumnStatistic::for_type(&DataType::Int64).row_size();
    let brand = estimate(200_000, known(4.), known(0.), absent());
    assert_eq!(brand.row_size() + key, 24.8);
    let mut txt = estimate(10_000_000, known(8.), known(0.99), known(100_000.));
    assert!((txt.row_size() + key - 35.6).abs() < 1e-10);
    txt.nulls_fraction = 0.;
    assert_eq!(txt.row_size() + key, 2174.);
    assert_eq!(estimate(10, absent(), absent(), absent()).row_size(), 55.);
    assert_eq!(estimate(10, known(8.), absent(), absent()).row_size(), 55.);
    assert_eq!(estimate(10, known(8.), known(1.), absent()).row_size(), 5.);
    let inferred = estimate(10, known(8.), absent(), known(4.));
    assert_eq!(inferred.nulls_fraction, 0.1);
    assert!(inferred.grounded.nulls.is_none());
}

#[test]
fn a_sum_of_costs_is_known_only_where_every_part_is() {
    use crate::optimizer::statistics::KnownCosts;
    let known = CostEstimate {
        cpu_cost: 1.0,
        ..Default::default()
    };
    let partial = CostEstimate {
        cpu_cost: 2.0,
        known: KnownCosts {
            cpu: false,
            ..KnownCosts::ALL
        },
        ..Default::default()
    };
    for sum in [known.add(&partial), partial.add(&known)] {
        assert_eq!(sum.cpu_cost, 3.0);
        assert_eq!(sum.known, partial.known);
        assert_eq!(sum.sanitized().known, partial.known);
    }
    assert_eq!(known.add(&known).known, KnownCosts::ALL);
}
