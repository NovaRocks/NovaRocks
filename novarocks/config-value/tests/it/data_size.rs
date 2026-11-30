// SPDX-License-Identifier: Apache-2.0

use novarocks_config_value::{DataSizeParseFailure, parse_data_size};

#[test]
fn airlift_data_size_keeps_reference_units_rounding_and_width() {
    for (text, bytes) in [
        ("0B", 0),
        ("1024B", 1024),
        ("1kB", 1024),
        ("10MB", 10_485_760),
        ("1.5MB", 1_572_864),
        (" 1.5 GB\t", 1_610_612_736),
        ("1TB", 1 << 40),
        ("1PB", 1 << 50),
        ("1EB", 1 << 60),
        ("0.5B", 1),
        ("١٢B", 12),
        ("-0B", 0),
        ("9223372036854775807B", i64::MAX as u64),
        ("8.0EB", i64::MAX as u64),
    ] {
        assert_eq!(parse_data_size(text), Ok(bytes), "{text:?}");
    }
}

#[test]
fn airlift_data_size_preserves_original_failure_kinds() {
    use DataSizeParseFailure as Failure;
    for (text, expected) in [
        ("abc", Failure::Syntax),
        ("30%", Failure::Syntax),
        ("+1B", Failure::Syntax),
        ("-1B", Failure::Syntax),
        ("1e3B", Failure::Syntax),
        ("١٢kB", Failure::Syntax),
        ("𝟙B", Failure::Syntax),
        ("1KB", Failure::Unit),
        ("8EB", Failure::IntegerOverflow),
        ("9223372036854775808B", Failure::IntegerOverflow),
        ("8.000000000000002EB", Failure::DecimalOverflow),
    ] {
        assert_eq!(parse_data_size(text), Err(expected), "{text:?}",);
    }
}
