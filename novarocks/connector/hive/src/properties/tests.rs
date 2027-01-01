// SPDX-License-Identifier: Apache-2.0

use super::*;

#[test]
fn partition_defaults_and_positive_integer_limits_are_catalog_local() {
    let mut values = BTreeMap::from([(
        "hive.metastore.uri".into(),
        "thrift://localhost:9083".into(),
    )]);
    let default = Config::parse(&values, true).unwrap();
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
    for key in [SCAN, EAGER, COMPACT] {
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
