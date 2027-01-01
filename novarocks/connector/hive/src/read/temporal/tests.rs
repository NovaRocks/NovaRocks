// SPDX-License-Identifier: Apache-2.0

//! Inspect the values on both sides of the Arrow carrier boundary.
use super::*;
use TimeUnit::*;

#[test]
fn julian_time_is_never_narrowed_to_epoch_nanoseconds() {
    let raw = [123_456_789, 0, 2_634_167];
    for (p, expected) in [(3, ".123"), (6, ".123457"), (9, ".123456789")] {
        let timestamp = int96(&raw, p, Zone::UTC).unwrap();
        assert_eq!(
            timestamp_text(timestamp).unwrap(),
            format!("2500-01-01 00:00:00{expected}")
        );
        assert_eq!(timestamp.micros().div_euclid(1_000_000), 16_725_225_600);
    }
    let before = int96(&[u32::MAX, u32::MAX, 2_440_588], 9, Zone::UTC).unwrap();
    assert_eq!(before.micros(), -1);
    assert_eq!(before.picoseconds_of_microsecond(), 999_000);
    assert_eq!(
        int96(&[999_999_500, 0, 2_440_588], 6, Zone::UTC)
            .unwrap()
            .micros(),
        1_000_000
    );
}

#[test]
fn int64_respects_adjustment_units_and_midpoints() {
    let zone = Zone::parse(Some("America/Los_Angeles")).unwrap();
    for (unit, v) in [(MILLIS, 123), (MICROS, 123000), (NANOS, 123000000)] {
        assert_eq!(int64(v, unit, false, 9, zone).unwrap().micros(), 123000);
        assert_eq!(
            int64(v, unit, true, 9, zone).unwrap().micros(),
            -28_799_877_000
        );
    }
    assert_eq!(int64(-500, NANOS, false, 6, zone).unwrap().micros(), 0);
    assert_eq!(int64(-501, NANOS, false, 6, zone).unwrap().micros(), -1);
    assert_eq!(
        int64(-1, NANOS, true, 9, Zone::UTC).unwrap().as_picos(),
        -1000
    );
    assert_eq!(
        int64(999_500, MICROS, false, 3, zone).unwrap().micros(),
        1_000_000
    );
    assert!(Zone::parse(Some("Nowhere/Unknown")).is_err());
}

#[test]
fn partition_millis_and_text_coercions_have_different_rules() {
    let time = "1969-12-31 23:59:59.999999999";
    assert_eq!(partition_millis(time), Some(-1));
    assert_eq!(parse_timestamp(time, 3).unwrap().unwrap().micros(), 0);
    assert_eq!(partition_millis("1970-1-1"), Some(0));
    assert!(parse_timestamp("2025-02-29 09:01", 9).unwrap().is_none());
    assert!(parse_timestamp("1899-12-31 23:59:59", 3).is_err());
    assert!(parse_date("1899-12-31").is_err());
    assert_eq!(
        date_text(parse_date("1900-01-01").unwrap()).unwrap(),
        "1900-01-01"
    );
}
