// SPDX-License-Identifier: Apache-2.0

use super::*;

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
