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

//! Check scoped keys and sparse references in parameter projection.

use super::*;
use novarocks_scalar_types::{CompileControlError, CompilePhase, PureCompileControl};
use std::sync::Mutex;

#[derive(Default)]
struct Control {
    events: Mutex<Vec<(CompilePhase, u32)>>,
    refusal: Option<(usize, CompileControlError)>,
}

impl PureCompileControl for Control {
    fn checkpoint(&self, phase: CompilePhase, work_units: u32) -> Result<(), CompileControlError> {
        let mut events = self.events.lock().unwrap();
        let ordinal = events.len();
        events.push((phase, work_units));
        match self.refusal.clone() {
            Some((at, error)) if ordinal == at => Err(error),
            _ => Ok(()),
        }
    }
}

// Exercise the leaf under the same entry/tail ownership as its public
// component wrapper, preserving an already observed primary control error.
fn projected<T>(
    control: &dyn PureCompileControl,
    phase: CompilePhase,
    project: impl FnOnce(&mut CompileCheckpoints<'_>) -> Result<T, SemanticsCodecError>,
) -> Result<T, SemanticsCodecError> {
    let mut work = CompileCheckpoints::try_new(control, phase)?;
    let result = project(&mut work);
    if matches!(&result, Err(SemanticsCodecError::Control(_))) {
        return result;
    }
    work.finish()?;
    result
}

fn decode(
    dto: &wire::SemanticParameters,
    control: &dyn PureCompileControl,
) -> Result<SemanticParameters, SemanticsCodecError> {
    projected(control, CompilePhase::Decode, |work| {
        decode_parameters(dto, work)
    })
}

fn encode(
    table: &SemanticParameters,
    control: &dyn PureCompileControl,
) -> Result<wire::SemanticParameters, SemanticsCodecError> {
    projected(control, CompilePhase::Encode, |work| {
        encode_parameters(table, work)
    })
}

fn entry(id: u32, value: wire::semantic_parameter::Value) -> wire::SemanticParameter {
    wire::SemanticParameter {
        id,
        value: Some(value),
    }
}

fn repeated_zones(count: usize) -> wire::SemanticParameters {
    wire::SemanticParameters {
        entries: (0..count)
            .map(|ordinal| {
                entry(
                    u32::try_from(ordinal).unwrap(),
                    wire::semantic_parameter::Value::TimeZone("UTC".into()),
                )
            })
            .collect(),
    }
}

#[test]
fn temporal_locales_round_trip_and_reject_unspecified_or_unknown_wire_values() {
    use wire::semantic_parameter::Value;
    let control = Control::default();
    let reference = SemanticParameterRef::STATEMENT_LOCALE;
    for locale in [
        TemporalLocale::English,
        TemporalLocale::Chinese,
        TemporalLocale::French,
        TemporalLocale::Unsupported,
    ] {
        let table =
            SemanticParameters::try_new([(reference.id, SemanticParameterValue::Locale(locale))])
                .unwrap();
        let dto = encode(&table, &control).unwrap();
        assert_eq!(decode(&dto, &control).unwrap(), table);
    }
    for invalid in [0, -1, 5, i32::MAX] {
        let dto = wire::SemanticParameters {
            entries: vec![entry(reference.id.get(), Value::Locale(invalid))],
        };
        assert!(matches!(
            decode(&dto, &control),
            Err(SemanticsCodecError::InvalidShape(_))
        ));
    }
}

#[test]
fn parameter_projection_preserves_exact_values_without_clamps() {
    use wire::semantic_parameter::Value;
    let dto = wire::SemanticParameters {
        entries: vec![
            entry(
                0,
                wire::semantic_parameter::Value::StatementStartUtc(wire::StatementStartUtc {
                    seconds: Some(i64::MIN),
                    nanos: Some(0),
                }),
            ),
            entry(9, Value::TimeZone("-07:30".into())),
            entry(11, Value::TimeZone("UTC".into())),
            entry(15, Value::TimeZone("UTC".into())),
            entry(u32::MAX, Value::TimeZone("+08:00".into())),
        ],
    };
    let before = dto.clone();
    let expected = SemanticParameters::try_new([
        (
            SemanticParameterId::new(0),
            SemanticParameterValue::StatementStartUtc(
                novarocks_scalar_types::StatementStartUtc::try_new(i64::MIN, 0).unwrap(),
            ),
        ),
        (
            SemanticParameterId::new(9),
            SemanticParameterValue::TimeZone(
                novarocks_scalar_types::TimeZoneKey::parse("-07:30").unwrap(),
            ),
        ),
        (
            SemanticParameterId::new(11),
            SemanticParameterValue::TimeZone(TimeZoneKey::parse("UTC").unwrap()),
        ),
        (
            SemanticParameterId::new(15),
            SemanticParameterValue::TimeZone(TimeZoneKey::parse("UTC").unwrap()),
        ),
        (
            SemanticParameterId::new(u32::MAX),
            SemanticParameterValue::TimeZone(TimeZoneKey::parse("+08:00").unwrap()),
        ),
    ])
    .unwrap();
    let table = decode(&dto, &Control::default()).unwrap();
    assert_eq!(table, expected);
    assert_eq!(dto, before);
    assert_eq!(encode(&table, &Control::default()).unwrap(), dto);
    for raw in [i64::MIN, 0, i64::MAX] {
        let dto = wire::SemanticParameters {
            entries: vec![entry(
                42,
                wire::semantic_parameter::Value::StatementStartUtc(wire::StatementStartUtc {
                    seconds: Some(raw),
                    nanos: Some(0),
                }),
            )],
        };
        let table = decode(&dto, &Control::default()).unwrap();
        assert_eq!(
            table.get(SemanticParameterId::new(42)),
            Some(&SemanticParameterValue::StatementStartUtc(
                novarocks_scalar_types::StatementStartUtc::try_new(raw, 0).unwrap()
            ))
        );
    }
}

#[test]
fn parameter_projection_keeps_scoped_keys_and_sparse_reference_identity() {
    use wire::semantic_parameter::Value;
    let dto = wire::SemanticParameters {
        entries: vec![
            entry(u32::MAX, Value::TimeZone("UTC".into())),
            entry(0, Value::TimeZone("+08:00".into())),
        ],
    };
    let table = decode(&dto, &Control::default()).unwrap();
    for (id, zone) in [(0, "+08:00"), (u32::MAX, "UTC")] {
        let reference = SemanticParameterRef {
            id: SemanticParameterId::new(id),
            expected_key: SemanticParameterKey::TimeZone,
        };
        let encoded = projected(&Control::default(), CompilePhase::Encode, |work| {
            encode_reference(&reference, work)
        })
        .unwrap();
        assert_eq!(encoded.id, Some(id));
        let decoded = projected(&Control::default(), CompilePhase::Decode, |work| {
            decode_reference(&encoded, work)
        })
        .unwrap();
        assert_eq!(decoded, reference);
        assert_eq!(
            table.require(decoded).unwrap(),
            &SemanticParameterValue::TimeZone(TimeZoneKey::parse(zone).unwrap())
        );
    }
    assert!(matches!(
        table.require(SemanticParameterRef {
            id: SemanticParameterId::new(0),
            expected_key: SemanticParameterKey::StatementStartUtc,
        }),
        Err(SemanticParameterError::KeyMismatch(_))
    ));
    assert_eq!(table.entries().len(), 2);
}

#[test]
fn parameter_reference_projection_rejects_absence_and_nonclosed_keys() {
    let key_pairs = [
        (
            SemanticParameterKey::StatementStartUtc,
            wire::SemanticParameterKey::StatementStartUtc,
        ),
        (
            SemanticParameterKey::TimeZone,
            wire::SemanticParameterKey::TimeZone,
        ),
        (
            SemanticParameterKey::Locale,
            wire::SemanticParameterKey::Locale,
        ),
    ];
    for (typed, wire_key) in key_pairs {
        assert_eq!(encode_key(typed), wire_key as i32);
        assert_eq!(decode_key(wire_key as i32).unwrap(), typed);
    }
    for bad_key in [0, -1, 3, 4, 5, 6, 8, i32::MAX] {
        let reference = wire::SemanticParameterRef {
            id: Some(0),
            expected_key: bad_key,
        };
        assert!(matches!(
            projected(&Control::default(), CompilePhase::Decode, |work| {
                decode_reference(&reference, work)
            }),
            Err(SemanticsCodecError::InvalidShape(_))
        ));
    }
    let absent = wire::SemanticParameterRef {
        id: None,
        expected_key: wire::SemanticParameterKey::TimeZone as i32,
    };
    assert!(matches!(
        projected(&Control::default(), CompilePhase::Decode, |work| {
            decode_reference(&absent, work)
        }),
        Err(SemanticsCodecError::InvalidShape(_))
    ));
}

#[test]
fn parameter_checked_owner_rejects_duplicate_authorities_and_missing_values() {
    use wire::semantic_parameter::Value;
    let duplicate = wire::SemanticParameters {
        entries: vec![
            entry(0, Value::TimeZone("UTC".into())),
            entry(0, Value::TimeZone("+08:00".into())),
        ],
    };
    assert!(
        matches!(decode(&duplicate, &Control::default()), Err(SemanticsCodecError::Parameter(SemanticParameterError::DuplicateId(id))) if id.get() == 0)
    );
    let clocks = wire::SemanticParameters {
        entries: vec![
            entry(
                0,
                wire::semantic_parameter::Value::StatementStartUtc(wire::StatementStartUtc {
                    seconds: Some(-1),
                    nanos: Some(0),
                }),
            ),
            entry(
                u32::MAX,
                wire::semantic_parameter::Value::StatementStartUtc(wire::StatementStartUtc {
                    seconds: Some(-1),
                    nanos: Some(0),
                }),
            ),
        ],
    };
    assert!(matches!(
        decode(&clocks, &Control::default()),
        Err(SemanticsCodecError::Parameter(
            SemanticParameterError::DuplicateStatementStart
        ))
    ));
    let missing = wire::SemanticParameters {
        entries: vec![
            entry(0, Value::TimeZone("UTC".into())),
            wire::SemanticParameter { id: 1, value: None },
        ],
    };
    assert!(matches!(
        decode(&missing, &Control::default()),
        Err(SemanticsCodecError::InvalidShape(_))
    ));
}

#[test]
fn parameter_time_zone_bound_and_public_spelling_validation_are_preserved() {
    for spelling in [
        "",
        "UTC\n",
        "Z",
        "+00:00",
        "\0",
        &"a".repeat(256),
        &"é".repeat(128),
    ] {
        let dto = wire::SemanticParameters {
            entries: vec![entry(
                0,
                wire::semantic_parameter::Value::TimeZone(spelling.into()),
            )],
        };
        assert!(matches!(
            decode(&dto, &Control::default()),
            Err(SemanticsCodecError::Parameter(
                SemanticParameterError::InvalidTimeZone
            ))
        ));
    }
    let spelling = "America/Argentina/Buenos_Aires".to_owned();
    let dto = wire::SemanticParameters {
        entries: vec![entry(
            u32::MAX,
            wire::semantic_parameter::Value::TimeZone(spelling.clone()),
        )],
    };
    let table = decode(&dto, &Control::default()).unwrap();
    assert_eq!(
        table.get(SemanticParameterId::new(u32::MAX)),
        Some(&SemanticParameterValue::TimeZone(
            TimeZoneKey::parse(&spelling).unwrap()
        ))
    );
    assert_eq!(encode(&table, &Control::default()).unwrap(), dto);
}

#[test]
fn statement_start_requires_presence_and_normalized_nanoseconds() {
    use wire::semantic_parameter::Value;
    for (seconds, nanos) in [
        (None, Some(0)),
        (Some(0), None),
        (Some(0), Some(1_000_000_000)),
    ] {
        let dto = wire::SemanticParameters {
            entries: vec![entry(
                0,
                Value::StatementStartUtc(wire::StatementStartUtc { seconds, nanos }),
            )],
        };
        assert!(matches!(
            decode(&dto, &Control::default()),
            Err(SemanticsCodecError::InvalidShape(_))
        ));
    }
    let dto = wire::SemanticParameters {
        entries: vec![entry(
            0,
            Value::StatementStartUtc(wire::StatementStartUtc {
                seconds: Some(-1),
                nanos: Some(987_654_321),
            }),
        )],
    };
    let table = decode(&dto, &Control::default()).unwrap();
    assert_eq!(encode(&table, &Control::default()).unwrap(), dto);
}

#[test]
fn parameter_count_precedes_item_projection_and_allocation() {
    let mut too_many = repeated_zones(MAX_SEMANTIC_PARAMETERS + 1);
    // This earlier item is invalid too. The count gate must run first.
    too_many.entries[0].value = None;
    let control = Control::default();
    assert!(matches!(
        decode(&too_many, &control),
        Err(SemanticsCodecError::Parameter(
            SemanticParameterError::TooManyParameters
        ))
    ));
    assert_eq!(
        *control.events.lock().unwrap(),
        [(CompilePhase::Decode, 0), (CompilePhase::Decode, 0)]
    );
    let dto = repeated_zones(MAX_SEMANTIC_PARAMETERS);
    let control = Control::default();
    let table = decode(&dto, &control).unwrap();
    assert_eq!(table.entries().len(), MAX_SEMANTIC_PARAMETERS);
    assert_eq!(
        control
            .events
            .lock()
            .unwrap()
            .iter()
            .map(|(_, units)| *units)
            .sum::<u32>(),
        MAX_SEMANTIC_PARAMETERS as u32
    );
    assert_eq!(encode(&table, &Control::default()).unwrap(), dto);
}

#[test]
fn parameter_projection_observes_empty_entry_and_every_bounded_item_tail() {
    let empty = wire::SemanticParameters::default();
    let control = Control::default();
    assert_eq!(
        decode(&empty, &control).unwrap(),
        SemanticParameters::default()
    );
    assert_eq!(
        *control.events.lock().unwrap(),
        [(CompilePhase::Decode, 0), (CompilePhase::Decode, 0)]
    );
    let dto = repeated_zones(259);
    let control = Control::default();
    let table = decode(&dto, &control).unwrap();
    assert_eq!(
        *control.events.lock().unwrap(),
        [
            (CompilePhase::Decode, 0),
            (CompilePhase::Decode, 256),
            (CompilePhase::Decode, 3)
        ]
    );
    let control = Control::default();
    assert_eq!(encode(&table, &control).unwrap(), dto);
    assert_eq!(
        *control.events.lock().unwrap(),
        [
            (CompilePhase::Encode, 0),
            (CompilePhase::Encode, 256),
            (CompilePhase::Encode, 3)
        ]
    );
}

#[test]
fn parameter_projection_preserves_all_control_categories_at_entry_quantum_and_tail() {
    let dto = repeated_zones(259);
    let table = decode(&dto, &Control::default()).unwrap();
    for error in [
        CompileControlError::Cancelled,
        CompileControlError::DeadlineExceeded,
        CompileControlError::ResourceExhausted,
    ] {
        for ordinal in 0..=2 {
            for phase in [CompilePhase::Encode, CompilePhase::Decode] {
                let control = Control {
                    events: Mutex::default(),
                    refusal: Some((ordinal, error.clone())),
                };
                let result = if phase == CompilePhase::Encode {
                    encode(&table, &control).map(|_| ())
                } else {
                    decode(&dto, &control).map(|_| ())
                };
                assert!(
                    matches!(result, Err(SemanticsCodecError::Control(actual)) if actual == error)
                );
                let events = control.events.lock().unwrap();
                assert_eq!(events.len(), ordinal + 1);
                assert!(
                    events
                        .iter()
                        .all(|(actual_phase, units)| *actual_phase == phase && *units <= 256)
                );
            }
        }
    }
}

#[test]
fn parameter_lazy_owner_never_publishes_a_prefix_after_projection_refusal() {
    let mut dto = repeated_zones(259);
    dto.entries[256].value = None;
    let control = Control {
        events: Mutex::default(),
        refusal: Some((1, CompileControlError::Cancelled)),
    };
    // The refusal while visiting item 256 is primary, before the later
    // missing variant; the owner's otherwise valid prefix is discarded.
    assert!(matches!(
        decode(&dto, &control),
        Err(SemanticsCodecError::Control(CompileControlError::Cancelled))
    ));
    assert_eq!(
        *control.events.lock().unwrap(),
        [(CompilePhase::Decode, 0), (CompilePhase::Decode, 256)]
    );
    let control = Control::default();
    assert!(matches!(
        decode(&dto, &control),
        Err(SemanticsCodecError::InvalidShape(_))
    ));
    assert_eq!(
        *control.events.lock().unwrap(),
        [
            (CompilePhase::Decode, 0),
            (CompilePhase::Decode, 256),
            (CompilePhase::Decode, 1)
        ]
    );
}
