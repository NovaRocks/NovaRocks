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

use std::alloc::Layout;
use std::ptr::NonNull;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};

use novarocks_scalar_types::{
    CompileControlError, CompilePhase, PICOS_PER_SECOND, PureCompileControl, StatementStartUtc,
    TemporalPrecision, TimeZoneKey,
};

use crate::UnaccountedAggregateStateAllocator;
use crate::temporal_cast::Facts;
use crate::{AggregateStateAllocator, KernelFailure};

use super::*;

struct Compile {
    used: AtomicUsize,
    cancel_at: usize,
}

impl PureCompileControl for Compile {
    fn checkpoint(&self, _: CompilePhase, work: u32) -> Result<(), CompileControlError> {
        if self.used.fetch_add(work as usize, Relaxed) + work as usize >= self.cancel_at {
            return Err(CompileControlError::Cancelled);
        }
        Ok(())
    }
}

fn prepare(source: &str) -> Result<PreparedDatetimeTemplate, PathAuthorError> {
    let control = Compile {
        used: AtomicUsize::new(0),
        cancel_at: usize::MAX,
    };
    let mut work =
        CompileCheckpoints::try_new(&control, CompilePhase::FunctionSpecialization).unwrap();
    PreparedDatetimeTemplate::compile(
        source,
        &mut work,
        Arc::new(UnaccountedAggregateStateAllocator),
    )
}

struct Row {
    used: usize,
    cancel_at: usize,
}

impl Default for Row {
    fn default() -> Self {
        Self {
            used: 0,
            cancel_at: usize::MAX,
        }
    }
}

impl JsonWork for Row {
    type Reservation = ();

    fn step(&mut self) -> Result<(), KernelFailure> {
        self.used += 1;
        if self.used >= self.cancel_at {
            return Err(KernelFailure::Cancelled);
        }
        Ok(())
    }

    fn reserve(&mut self, _: usize) -> Result<Self::Reservation, KernelFailure> {
        unreachable!("datetime evaluation borrows the row and installed template");
    }

    fn reserve_output(&mut self, _: usize) -> Result<(), KernelFailure> {
        unreachable!("datetime evaluation returns a fixed-size scalar");
    }
}

#[test]
fn json_path_datetime_dynamic_shape_keeps_exact_temporal_types() {
    let temporal = [
        (
            "12:34:56.789",
            TemporalType::Time(TemporalPrecision::DEFAULT),
        ),
        (
            "12:34:56.789+05:30",
            TemporalType::TimeWithTimeZone(TemporalPrecision::DEFAULT),
        ),
        (
            "2024-01-02 12:34:56.789",
            TemporalType::Timestamp(TemporalPrecision::DEFAULT),
        ),
        (
            "2024-01-02 12:34:56.789 +05:30",
            TemporalType::TimestampWithTimeZone(TemporalPrecision::DEFAULT),
        ),
        (
            "2024-01-02 ",
            TemporalType::Timestamp(TemporalPrecision::WHOLE_SECONDS),
        ),
    ];
    for (source, expected) in temporal {
        let parsed = evaluate(source, &mut Row::default()).unwrap().unwrap();
        assert!(
            matches!(parsed, Scalar::Temporal { ty, .. } if ty == expected),
            "{source}"
        );
    }
    assert!(matches!(
        evaluate("2024-1-2", &mut Row::default()).unwrap(),
        Some(Scalar::Date(19_724))
    ));
    for invalid in [
        "12:34:56 +05:30",
        "\t2024-01-01\t",
        "not a datetime",
        "2024-03-10 02:30:00 America/New_York",
    ] {
        assert!(
            evaluate(invalid, &mut Row::default()).unwrap().is_none(),
            "{invalid}"
        );
    }
}

#[test]
fn json_path_datetime_template_precision_and_literal_matching_follow_trino_484() {
    let template = prepare(r#"yyyy-mm-dd"T"hh24:mi:ss.ff12"#).unwrap();
    assert_eq!(
        template.value_type().value_type().temporal(),
        Some(TemporalType::Timestamp(TemporalPrecision::PICOSECONDS))
    );
    let Scalar::Temporal {
        ty,
        value: TemporalValue::Timestamp(value),
    } = template
        .evaluate("2024-01-02T12:34:56.123456789012", &mut Row::default())
        .unwrap()
        .unwrap()
    else {
        panic!("expected exact timestamp");
    };
    assert_eq!(ty, TemporalType::Timestamp(TemporalPrecision::PICOSECONDS));
    assert_eq!(value.picoseconds_of_microsecond(), 789_012);
    assert!(
        template
            .evaluate("2024-01-02t12:34:56.123456789012", &mut Row::default())
            .unwrap()
            .is_none()
    );
    assert!(
        template
            .evaluate(
                "2024-01-02T12:34:56.123456789012 trailing",
                &mut Row::default()
            )
            .unwrap()
            .is_none()
    );

    let template = prepare("HH24:MI:SS.FF9").unwrap();
    let value = template
        .evaluate("12:34:56.123", &mut Row::default())
        .unwrap()
        .unwrap();
    assert!(matches!(
        value,
        Scalar::Temporal {
            ty: TemporalType::Time(TemporalPrecision::NANOSECONDS),
            value: TemporalValue::Time(45_296_123_000_000_000),
        }
    ));
    let literal = prepare(r#"YYYY""""MM"#).unwrap();
    assert!(matches!(
        literal.evaluate("2024\"1", &mut Row::default()).unwrap(),
        Some(Scalar::Date(19_723)),
    ));
    assert!(
        prepare("YYYYMMDD")
            .unwrap()
            .evaluate("2024113", &mut Row::default())
            .unwrap()
            .is_none()
    );
}

#[test]
fn json_path_datetime_template_completes_year_and_validates_all_field_domains() {
    for (template, input, year, month, day) in [
        ("Y-MM-DD", "4-1-2", 1974, 1, 2),
        ("YYYY-MM-DD", "24-1-3", 1924, 1, 3),
        ("YY-MM-DD", "24-1-3", 1924, 1, 3),
        ("YYY-MM-DD", "024-1-3", 1024, 1, 3),
        ("YYYY-MM-DD", "0024-1-3", 24, 1, 3),
        ("RR-MM-DD", "24-1-3", 2024, 1, 3),
        ("RR-MM-DD", "74-1-3", 1974, 1, 3),
        ("RRRR-MM-DD", "2024-1-3", 2024, 1, 3),
        ("YYYY-DDD", "2024-366", 2024, 12, 31),
        ("DD", "01", 1970, 1, 1),
    ] {
        let value = prepare(template)
            .unwrap()
            .evaluate(input, &mut Row::default())
            .unwrap()
            .unwrap();
        let expected = crate::temporal_value::date_epoch_day(year, month, day).unwrap();
        assert!(
            matches!(value, Scalar::Date(value) if value == expected),
            "{template}: {input}"
        );
    }
    for template in [
        "",
        "-",
        "\"\"",
        "YYYY--MM",
        "YYYY@MM",
        "YYYYRR",
        "YYYY-DDD-MM",
        "HH24A.M.",
        "HH12",
        "A.M.",
        "SSSSS:SS",
        "TZM",
        "FF0",
        "FF13",
        "YYYY/YY",
    ] {
        assert!(
            matches!(prepare(template), Err(PathAuthorError::Invalid(_))),
            "{template}"
        );
    }
    for (template, input) in [
        ("YYYY-DDD", "2023-366"),
        ("YYYY-MM-DD", "2023-02-29"),
        ("HH12:MI:SS A.M.", "13:00:00 A.M."),
        ("HH24:MI:SS", "12:00:60"),
        ("SSSSS", "86400"),
        ("HH24:MI:SSTZH:TZM", "12:00:00+05:99"),
        ("HH24:MI:SSTZH:TZM", "12:00:00+15:00"),
    ] {
        assert!(
            prepare(template)
                .unwrap()
                .evaluate(input, &mut Row::default())
                .unwrap()
                .is_none(),
            "{template}: {input}"
        );
    }

    let zoned = prepare("HH24:MI:SSTZH:TZM")
        .unwrap()
        .evaluate("12:34:56-00:30", &mut Row::default())
        .unwrap()
        .unwrap();
    assert!(matches!(
        zoned,
        Scalar::Temporal {
            value: TemporalValue::TimeWithTimeZone {
                offset_minutes: -30,
                ..
            },
            ..
        }
    ));
    let am = prepare("HH12:MI P.M.")
        .unwrap()
        .evaluate("12:05 a.m.", &mut Row::default())
        .unwrap()
        .unwrap();
    assert!(matches!(am, Scalar::Temporal {
        value: TemporalValue::Time(picos), ..
    } if picos == 300 * PICOS_PER_SECOND));
}

#[test]
fn json_path_datetime_mixed_comparison_uses_original_statement_temporal_facts() {
    let read = |text| evaluate(text, &mut Row::default()).unwrap().unwrap();
    let local = Facts {
        locale: None,
        zone: Some(TimeZoneKey::parse("America/Los_Angeles").unwrap()),
        start: StatementStartUtc::try_new(1_736_899_200, 0),
    };
    let utc = Facts {
        zone: Some(TimeZoneKey::UTC),
        ..local
    };
    assert_eq!(
        compare(read("12:00:00"), read("12:00:00-08:00"), local),
        Some(Ordering::Equal)
    );
    assert_ne!(
        compare(read("12:00:00"), read("12:00:00-08:00"), utc),
        Some(Ordering::Equal)
    );
    assert_eq!(
        compare(
            read("2024-01-02 12:00:00"),
            read("2024-01-02 12:00:00 -08:00"),
            local
        ),
        Some(Ordering::Equal)
    );
    assert_eq!(
        compare(
            read("2024-07-02"),
            read("2024-07-02 00:00:00 -07:00"),
            local
        ),
        Some(Ordering::Equal)
    );
    assert_eq!(
        compare(read("2024-07-02"), read("2024-07-02 00:00:00"), local),
        Some(Ordering::Equal)
    );
    assert_eq!(
        compare(read("12:00:00"), read("2024-01-02 12:00:00"), local),
        None
    );
}

#[derive(Default)]
struct Ledger(AtomicUsize);

impl AggregateStateAllocator for Ledger {
    fn allocate(&self, layout: Layout) -> Result<NonNull<u8>, KernelFailure> {
        let block = UnaccountedAggregateStateAllocator.allocate(layout)?;
        self.0.fetch_add(layout.size(), Relaxed);
        Ok(block)
    }

    unsafe fn release(&self, block: NonNull<u8>, layout: Layout) {
        // SAFETY: the owner forwards the same block and layout it allocated.
        unsafe { UnaccountedAggregateStateAllocator.release(block, layout) };
        assert!(self.0.fetch_sub(layout.size(), Relaxed) >= layout.size());
    }
}

#[test]
fn json_path_datetime_template_uses_its_host_and_checks_actual_literal_work() {
    let literal = "é".repeat(4096);
    let template = format!(r#"YYYY-MM-DD"{literal}""#);
    let text = format!("2024-01-02{literal}");
    let ledger = Arc::new(Ledger::default());

    let control = Compile {
        used: AtomicUsize::new(0),
        cancel_at: 512,
    };
    let mut work =
        CompileCheckpoints::try_new(&control, CompilePhase::FunctionSpecialization).unwrap();
    assert!(matches!(
        PreparedDatetimeTemplate::compile(&template, &mut work, ledger.clone()),
        Err(PathAuthorError::Control(CompileControlError::Cancelled))
    ));
    assert_eq!(ledger.0.load(Relaxed), 0);

    let control = Compile {
        used: AtomicUsize::new(0),
        cancel_at: usize::MAX,
    };
    let mut work =
        CompileCheckpoints::try_new(&control, CompilePhase::FunctionSpecialization).unwrap();
    let prepared =
        PreparedDatetimeTemplate::compile(&template, &mut work, Arc::<Ledger>::clone(&ledger))
            .unwrap();
    assert!(ledger.0.load(Relaxed) > 0);
    let mut row = Row {
        used: 0,
        cancel_at: 512,
    };
    assert!(matches!(
        prepared.evaluate(&text, &mut row),
        Err(KernelFailure::Cancelled)
    ));
    assert_eq!(row.used, 512);
    drop(prepared);
    assert_eq!(ledger.0.load(Relaxed), 0);
}
