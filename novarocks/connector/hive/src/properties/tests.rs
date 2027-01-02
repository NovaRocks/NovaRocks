// SPDX-License-Identifier: Apache-2.0

use super::*;

#[test]
fn dynamic_filter_wait_is_zero_by_default_and_validated_on_both_roles() {
    use novarocks_connector_api::connector::{
        ConnectorSessionDefault::Public, ConnectorSessionDefaultValue::Duration,
    };
    assert_eq!(
        targets(WAIT_ALIAS),
        Some([DYNAMIC_FILTERING_WAIT_TIMEOUT].as_slice())
    );
    for coordinator in [false, true] {
        let mut values = BTreeMap::from([(
            "hive.metastore.uri".into(),
            "thrift://localhost:9083".into(),
        )]);
        let config = Config::parse(&values, coordinator).unwrap();
        assert_eq!(config.loaders.wait.to_string(), "0.00m");
        assert_eq!(
            config.session_defaults()[SESSION_DYNAMIC_FILTERING_WAIT_TIMEOUT],
            Public(Duration(config.loaders.wait))
        );
        for bad in ["-1s", "1", "bad"] {
            values.insert(DYNAMIC_FILTERING_WAIT_TIMEOUT.into(), bad.into());
            assert!(Config::parse(&values, coordinator).is_err());
        }
    }
}

#[test]
fn partition_defaults_and_positive_integer_limits_are_catalog_local() {
    let mut values = BTreeMap::from([(
        "hive.metastore.uri".into(),
        "thrift://localhost:9083".into(),
    )]);
    let default = Config::parse(&values, true).unwrap();
    assert_eq!(
        (default.loaders.first_batch, default.loaders.max_batch),
        (10, 100)
    );
    assert_eq!(
        (
            default.loaders.concurrency,
            default.loaders.catalog_concurrency
        ),
        (64, 1000)
    );
    assert_eq!(default.loaders.rate, None);
    assert!(default.row_projection);
    values.insert(ROW_PROJECTION.into(), "false".into());
    assert!(!Config::parse(&values, true).unwrap().row_projection);
    values.remove(ROW_PROJECTION);
    assert!(default.by_name);
    values.insert(NAMES.into(), "false".into());
    assert!(!Config::parse(&values, true).unwrap().by_name);
    values.remove(NAMES);
    let splits = default.loaders.splits;
    assert_eq!(
        (
            splits.general,
            splits.parquet,
            splits.weighted,
            splits.minimum
        ),
        (64 << 20, 120 << 20, true, 0.05)
    );
    for (key, text) in [
        (SIZE, "0B"),
        (PARQUET_SIZE, "-1B"),
        (WEIGHTED, "1"),
        (MIN_WEIGHT, "NaN"),
        (MIN_WEIGHT, "inf"),
        (MIN_WEIGHT, "0"),
        (MIN_WEIGHT, "1.1"),
    ] {
        values.insert(key.into(), text.into());
        assert!(Config::parse(&values, true).is_err());
        values.remove(key);
    }
    assert_eq!(default.loaders.outstanding, 3000);
    assert_eq!(default.loaders.buffer_bytes, 256 * 1024 * 1024);
    values.insert(BUFFER.into(), "1048575B".into());
    assert!(Config::parse(&values, true).is_err());
    values.insert(BUFFER.into(), "1MB".into());
    assert_eq!(
        Config::parse(&values, true).unwrap().loaders.buffer_bytes,
        1024 * 1024
    );
    assert_eq!(default.partitions.scan, 1_000_000);
    assert_eq!(default.partitions.eager, 100_000);
    assert_eq!(default.partitions.compact, 1000);
    assert!(
        !default.partitions.canonical
            && !default.require_filter
            && default.filter_schemas.is_empty()
    );
    assert!(default.partitions.projection);
    values.insert(PROJECTION.into(), "unknown".into());
    assert!(Config::parse(&values, true).is_err());
    values.insert(PROJECTION.into(), "false".into());
    assert!(!Config::parse(&values, false).unwrap().partitions.projection);
    for key in [
        SCAN,
        EAGER,
        COMPACT,
        MIN_BATCH,
        MAX_BATCH,
        LOADERS,
        ITERATORS,
        OUTSTANDING,
        RATE,
    ] {
        for n in ["0", "-1", "2147483648", "1.5"] {
            values.insert(key.into(), n.into());
            assert!(Config::parse(&values, true).is_err());
        }
        values.insert(key.into(), "1".into());
    }
    values.insert(FILTER_SCHEMAS.into(), " Sales, ,SALES, db".into());
    values.insert(REQUIRE_FILTER.into(), "true".into());
    let required = Config::parse(&values, true).unwrap();
    assert!(required.require_filter);
    assert_eq!(required.filter_schemas, ["db", "sales"]);
    assert_eq!(required.partitions.compact, 1);
}

#[test]
fn file_selection_modes_are_strict_and_preserve_catalog_defaults() {
    let mut values = BTreeMap::from([(
        "hive.metastore.uri".into(),
        "thrift://localhost:9083".into(),
    )]);
    let defaults = Config::parse(&values, true).unwrap().files;
    assert!(!defaults.ignore_absent && !defaults.recursive);
    assert_eq!(defaults.glacier, GlacierFilter::All);
    assert_eq!(targets(GLACIER_ALIAS), Some([GLACIER].as_slice()));
    for (name, mode) in [
        ("READ_NON_GLACIER", GlacierFilter::NonGlacier),
        (
            "read-non-glacier-and-restored",
            GlacierFilter::NonGlacierAndRestored,
        ),
    ] {
        values.insert(GLACIER.into(), name.into());
        values.insert(RECURSIVE.into(), "true".into());
        values.insert(IGNORE_ABSENT.into(), "true".into());
        let files = Config::parse(&values, false).unwrap().files;
        assert!(files.ignore_absent && files.recursive);
        assert_eq!(files.glacier, mode);
    }
    for key in [GLACIER, RECURSIVE, IGNORE_ABSENT] {
        values.insert(key.into(), "unknown".into());
        assert!(Config::parse(&values, true).is_err());
        values.remove(key);
    }
}

#[test]
fn metastore_cache_defaults_inherit_per_object_and_validate_on_both_roles() {
    use std::time::Duration;
    for coordinator in [false, true] {
        let mut values = BTreeMap::from([(
            "hive.metastore.uri".into(),
            "thrift://localhost:9083".into(),
        )]);
        let defaults = Config::parse(&values, coordinator).unwrap().cache;
        assert_eq!(
            (defaults.ttl, defaults.stats_ttl),
            (Duration::ZERO, Duration::from_secs(300))
        );
        assert_eq!((defaults.capacity, defaults.query_capacity), (20000, 1000));
        assert_eq!((defaults.refresh, defaults.refresh_max), (None, 10));
        assert!(
            defaults.missing
                && defaults.missing_stats
                && defaults.missing_partitions
                && defaults.partitions
        );
        values.insert(CACHE_TTL.into(), "1h".into());
        values.insert(MISSING.into(), "false".into());
        values.insert(CACHE_LIMIT.into(), "3000000000".into());
        let inherited = Config::parse(&values, coordinator).unwrap().cache;
        assert_eq!(inherited.stats_ttl, Duration::from_secs(3600));
        assert!(!inherited.missing_stats && !inherited.missing_partitions);
        values.insert(MISSING_PARTS.into(), "true".into());
        values.insert(STATS_TTL.into(), "0ms".into());
        values.insert(CACHE_REFRESH.into(), "1ms".into());
        let explicit = Config::parse(&values, coordinator).unwrap().cache;
        assert!(explicit.missing_partitions && !explicit.missing_stats);
        assert_eq!(explicit.stats_ttl, Duration::ZERO);
        for (key, value) in [
            (CACHE_REFRESH, "999us"),
            (REFRESH_MAX, "0"),
            (REFRESH_MAX, "2147483648"),
            (CACHE_TTL, "-1s"),
            (STATS_TTL, "NaN"),
            (CACHE_LIMIT, "0"),
            (QUERY_LIMIT, "-1"),
            (MISSING_STATS, "on"),
            (CACHE_PARTS, "yes"),
        ] {
            let mut bad = values.clone();
            bad.insert(key.into(), value.into());
            assert!(Config::parse(&bad, coordinator).is_err(), "{key}={value}");
        }
    }
}

#[test]
fn file_status_sharing_is_opt_in_with_explicit_exclusions() {
    let mut values = BTreeMap::from([(
        "hive.metastore.uri".into(),
        "thrift://localhost:9083".into(),
    )]);
    let parse = |v: &BTreeMap<String, String>| Config::parse(v, true).unwrap().file_cache;
    let defaults = parse(&values);
    assert_eq!(defaults.ttl, std::time::Duration::from_secs(60));
    assert_eq!(
        (defaults.shared_bytes, defaults.query_bytes),
        (1 << 30, 100 << 20)
    );
    assert!(!defaults.enabled("sales", "items"));
    values.insert(FILE_TABLES.into(), "sales.*, archive.events, ".into());
    values.insert(FILE_EXCLUDED.into(), "sales.returns, disabled.*".into());
    let list = parse(&values);
    assert!(list.enabled("sales", "items") && list.enabled("archive", "events"));
    assert!(!list.enabled("sales", "returns") && !list.enabled("archive", "customers"));
    values.insert(FILE_TABLES.into(), "*".into());
    assert!(parse(&values).enabled("archive", "customers"));
    assert!(!parse(&values).enabled("disabled", "customers"));
    for (key, text) in [
        (FILE_TABLES, "items"),
        (FILE_EXCLUDED, "sales.items.sub"),
        (FILE_TTL, "-1m"),
        (QUERY_FILE_BYTES, "zero"),
    ] {
        let mut bad = values.clone();
        bad.insert(key.into(), text.into());
        assert!(Config::parse(&bad, false).is_err(), "{key}={text}");
    }
    assert!(canonical_value(FILE_COUNT, "-1".into()).is_err());
    assert!(canonical_value(QUERY_FILE_COUNT, i64::MAX.to_string()).is_err());
    values.insert(
        FILE_BYTES.into(),
        canonical_value(FILE_COUNT, "3".into()).unwrap(),
    );
    values.insert(
        QUERY_FILE_BYTES.into(),
        canonical_value(QUERY_FILE_COUNT, "4".into()).unwrap(),
    );
    let old = parse(&values);
    assert_eq!((old.shared_bytes, old.query_bytes), (3072, 4096));
    values.insert(QUERY_FILE_BYTES.into(), "0MB".into());
    values.insert(FILE_TTL.into(), "0s".into());
    let disabled = parse(&values);
    assert_eq!((disabled.shared_bytes, disabled.query_bytes), (3072, 0));
    assert!(disabled.ttl.is_zero());
}

#[test]
fn parquet_read_settings_validate_units_and_both_row_limits() {
    use super::parquet::*;
    let defaults = Settings::parse(&BTreeMap::new()).unwrap();
    assert!(!defaults.ignore_statistics);
    assert!(defaults.io.enable_parquet_reader_page_index && defaults.leaf.use_bloom_filter);
    assert_eq!(defaults.sizing.max_read_rows.get(), 8192);
    assert_eq!(defaults.sizing.max_read_bytes, 16 << 20);
    assert_eq!(defaults.leaf.small_file_threshold, 3 << 20);
    assert_eq!(defaults.leaf.footer_read_size, 48 << 10);
    assert_eq!(defaults.leaf.max_footer_read_size, 15 << 20);
    assert_eq!(defaults.leaf.max_page_read_size, 500 << 20);
    assert_eq!(defaults.io.coalesce_max_gap, 1 << 20);
    assert_eq!(defaults.io.coalesce_max_bytes, 8 << 20);
    for (key, raw, valid) in [
        (ROWS, "127", false),
        (ROWS, "128", true),
        (ROWS, "65536", true),
        (ROWS, "65537", false),
        (SMALL, "0B", true),
        (SMALL, "15MB", true),
        (SMALL, "16MB", false),
        (FOOTER, "7B", false),
        (FOOTER, "8B", true),
        (FOOTER, "128MB", true),
        (FOOTER, "129MB", false),
        (BUFFER, "1023kB", false),
        (BUFFER, "1MB", true),
        (GAP, "0B", true),
        (MAX_PAGE, "3MB", false),
        (MAX_PAGE, "4MB", true),
        (BLOCK, "bad", false),
        (BLOOM, "invalid", false),
    ] {
        assert_eq!(
            Settings::parse(&BTreeMap::from([(key.into(), raw.into())])).is_ok(),
            valid,
            "{key}={raw}"
        );
    }
}

#[test]
fn statistics_are_enabled_with_a_positive_sample_and_spark_fallback() {
    for coordinator in [false, true] {
        let mut values = BTreeMap::from([(
            "hive.metastore.uri".into(),
            "thrift://localhost:9083".into(),
        )]);
        assert_eq!(
            Config::parse(&values, coordinator).unwrap().statistics,
            StatisticsSettings {
                enabled: true,
                sample: 100,
                ignore_corrupt: false,
                spark: true
            }
        );
        for bad in ["0", "-1", "2147483648"] {
            values.insert(SAMPLE.into(), bad.into());
            assert!(Config::parse(&values, coordinator).is_err());
        }
        for (key, value) in [
            (SAMPLE, "1"),
            (STATISTICS, "false"),
            (IGNORE_CORRUPT, "true"),
            (SPARK_FALLBACK, "false"),
        ] {
            values.insert(key.into(), value.into());
        }
        assert_eq!(
            Config::parse(&values, coordinator).unwrap().statistics,
            StatisticsSettings {
                enabled: false,
                sample: 1,
                ignore_corrupt: true,
                spark: false
            }
        );
    }
}
