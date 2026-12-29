// SPDX-License-Identifier: Apache-2.0

use novarocks_config_value::{
    DurationValue, HeapSize, HeapSizeParseFailure, ValueParseFailure, parse_boolean,
    parse_duration, parse_enum, parse_heap_size, parse_list,
};

#[test]
fn duration_preserves_original_unit_and_float_bits() {
    for (text, value, unit) in [
        ("168h", 168.0_f64, "h"),
        ("7d", 7.0, "d"),
        ("0.1ns", 0.1, "ns"),
        ("12.345678901234us", 12.345_678_901_234, "us"),
        (" 1.1ms\t", 1.1, "ms"),
        ("1e2s", 100.0, "s"),
        ("0x1.8p-1h", 0.75, "h"),
        ("-0m", -0.0, "m"),
    ] {
        let parsed = parse_duration(text).unwrap();
        assert_eq!(parsed.value().to_bits(), value.to_bits(), "{text:?}");
        assert_eq!(parsed.unit(), unit, "{text:?}");
    }
    for text in ["", "NaNs", "-1s", "1sps", "1e2s ", "1 ms\u{00a0}", "١h"] {
        assert_eq!(
            parse_duration(text).unwrap_err(),
            ValueParseFailure::Duration,
            "{text:?}"
        );
    }
}

#[test]
fn airlift_duration_rounds_to_milliseconds_and_rejects_overflow() {
    for (text, millis) in [
        ("0s", 0),
        ("499us", 0),
        ("500us", 1),
        ("1499us", 1),
        ("1500us", 2),
        ("1500ms", 1500),
        ("0x1.8p-1h", 2_700_000),
        ("9223372036854775808ms", i64::MAX as u64),
    ] {
        assert_eq!(parse_duration(text).unwrap().round_millis(), Ok(millis));
    }
    assert_eq!(
        parse_duration("9223372036854777856ms")
            .unwrap()
            .round_millis(),
        Err(ValueParseFailure::Duration)
    );
    assert_eq!(parse_duration("100d").unwrap().canonical_text(), "100.00d");
    assert_eq!(parse_duration("0.125s").unwrap().canonical_text(), "0.13s");
}

#[test]
fn duration_milliseconds_keep_fractions_for_comparison() {
    let millis = |text: &str| parse_duration(text).unwrap().millis();
    assert_eq!(millis("0.3ms"), 0.3);
    assert_eq!(millis("250us"), 0.25);
    assert_eq!(millis("0d"), 0.0);
    assert_eq!(millis("1h"), millis("60m"));
    assert_eq!(millis("1d"), 86_400_000.0);
    assert!(millis("1.0000000000001s") > millis("1s"));
}

#[test]
fn airlift_boolean_and_enum_conversions_use_declared_spellings() {
    assert_eq!(parse_boolean("TrUE"), Ok(true));
    assert_eq!(parse_boolean("FALSE"), Ok(false));
    assert_eq!(parse_boolean("falſe"), Ok(false));
    for text in ["", "true ", "1", "yes"] {
        assert_eq!(parse_boolean(text), Err(ValueParseFailure::Boolean));
    }

    let allowed = ["NONE", "FILE_SYSTEM"];
    assert_eq!(parse_enum("none", &allowed), Ok("NONE"));
    assert_eq!(parse_enum("file-system", &allowed), Ok("FILE_SYSTEM"));
    assert_eq!(parse_enum("File_System", &allowed), Ok("FILE_SYSTEM"));
    assert_eq!(parse_enum("fİle-system", &allowed), Ok("FILE_SYSTEM"));
    assert_eq!(parse_enum("other", &allowed), Err(ValueParseFailure::Enum));
    assert_eq!(parse_enum("none ", &allowed), Err(ValueParseFailure::Enum));
    assert_eq!(parse_enum("first", &["FIRST", "first"]), Ok("FIRST"));
    assert_eq!(
        parse_enum("file-system", &["FILE_SYSTEM", "file_system"]),
        Err(ValueParseFailure::AmbiguousEnum)
    );
}

#[test]
fn airlift_list_trims_items_and_preserves_order_and_repetitions() {
    assert_eq!(parse_list(" , a  ,, a, b ,"), ["a", "a", "b"]);
    assert_eq!(
        parse_list("\u{00a0}first,\u{2007}second\u{3000}"),
        ["first", "second"]
    );
    assert_eq!(parse_list("one two"), ["one two"]);
    assert!(parse_list(",\t,,").is_empty());
}

#[test]
fn heap_size_percentage_is_exact_and_uses_the_supplied_basis() {
    assert_eq!(parse_heap_size("3GB"), Ok(HeapSize::Absolute(3 << 30)));
    for (text, basis, bytes) in [
        ("30%", 11, 3),
        ("30%", 24, 7),
        (" \t+3e1  %", 11, 3),
        ("99.99999999999999999999999999999%", u64::MAX, u64::MAX - 1),
        ("100.000%", u64::MAX, u64::MAX),
        ("٠٠.٥٪", 1000, 0),
        ("٠٠.٥%", 1000, 5),
        (".5%", 1000, 5),
        ("0.001%", 100_000, 1),
        ("1e-2147483647%", u64::MAX, 0),
    ] {
        if text.ends_with('٪') {
            assert!(matches!(
                parse_heap_size(text),
                Err(HeapSizeParseFailure::DataSize(_))
            ));
            continue;
        }
        let HeapSize::Percent(percent) = parse_heap_size(text).unwrap() else {
            panic!("{text} did not produce a percentage");
        };
        assert_eq!(percent.bytes_floor(basis), bytes, "{text}");
        assert_eq!(
            parse_heap_size(&percent.to_string()),
            Ok(HeapSize::Percent(percent))
        );
    }
}

#[test]
fn heap_size_distinguishes_invalid_percentages_from_out_of_range_values() {
    for text in [
        "0%",
        "-0.00%",
        "-1%",
        "100.000000000000000000000000001%",
        "1.01e2%",
    ] {
        assert_eq!(
            parse_heap_size(text),
            Err(HeapSizeParseFailure::PercentOutOfRange),
            "{text}"
        );
    }
    for text in ["%", ".%", "NaN%", "1.2.3%", "1e%", "1e-2147483648%"] {
        assert_eq!(
            parse_heap_size(text),
            Err(HeapSizeParseFailure::InvalidPercent),
            "{text}"
        );
    }
}

#[test]
fn an_elapsed_time_is_shown_in_its_largest_fitting_unit() {
    const SECOND: u64 = 1_000_000_000;
    for (nanos, text) in [
        (0, "0.00ns"),
        (1, "1.00ns"),
        (999, "999.00ns"),
        (1_000, "1.00us"),
        (999_890, "999.89us"),
        (999_910, "1.00ms"),
        (999_890_000, "999.89ms"),
        (999_910_000, "1.00s"),
        (1_234 * SECOND / 1_000, "1.23s"),
        (59_990 * SECOND / 1_000, "59.99s"),
        (59_995 * SECOND / 1_000, "1.00m"),
        (90 * SECOND, "1.50m"),
        (3_599 * SECOND, "59.98m"),
        (3_600 * SECOND, "1.00h"),
        (86_390 * SECOND, "24.00h"),
        (86_392 * SECOND, "1.00d"),
        (12 * 86_400 * SECOND, "12.00d"),
    ] {
        let elapsed = std::time::Duration::from_nanos(nanos);
        assert_eq!(DurationValue::succinct(elapsed).canonical_text(), text);
    }
}
