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

//! Session declarations installed by the pinned Trino 484 Server and Iceberg.
use super::*;

mod rows;

#[derive(Clone, Copy)]
enum Kind {
    Boolean,
    Integer,
    Bigint,
    Double,
    Varchar,
    DataSize,
    Duration,
    SchemaNames,
    Enum(&'static [&'static str]),
}

#[derive(Clone, Copy)]
enum Domain {
    Any,
    Integer(i32, i32),
    LongNonNegative,
    Double(f64, f64),
    PowerOfTwo,
    Bytes(i64, i64),
    DisabledSpooling,
}

#[derive(Clone, Copy)]
enum Effect {
    Applied,
    Tuning,
    QueryLimit,
    RetryMode,
    RetryPolicy,
    Security,
    QuerySemantics,
    Persistence,
    ClientProtocol,
    UnsupportedTrue(&'static str),
    CatalogDefault(&'static str),
}

struct StandardProperty {
    name: &'static str,
    kind: Kind,
    hidden: bool,
    domain: Domain,
    effect: Effect,
    description: &'static str,
}

impl Kind {
    fn sql_type(self) -> SessionPropertyType {
        match self {
            Self::Boolean => SessionPropertyType::Boolean,
            Self::Integer => SessionPropertyType::Integer,
            Self::Bigint => SessionPropertyType::Bigint,
            Self::Double => SessionPropertyType::Double,
            Self::Varchar | Self::DataSize | Self::Duration | Self::Enum(_) => {
                SessionPropertyType::Varchar
            }
            Self::SchemaNames => SessionPropertyType::ArrayVarchar,
        }
    }

    fn decoder(self) -> PropertyDecoder {
        match self {
            Self::DataSize => PropertyDecoder::DataSize,
            Self::Duration => PropertyDecoder::DurationText,
            Self::SchemaNames => PropertyDecoder::SchemaNames,
            _ => PropertyDecoder::Sql,
        }
    }
}

pub(super) fn positive_power_of_two(value: i32) -> bool {
    value > 0 && value.count_ones() == 1
}

impl Domain {
    fn validate(
        self,
        value: &SessionPropertyValue,
        decoded: PropertyDomainValue,
    ) -> Result<(), String> {
        use SessionPropertyValue as V;
        match (self, value) {
            (Self::Any, _) => Ok(()),
            (Self::Integer(min, max), V::Integer(number)) if (min..=max).contains(number) => Ok(()),
            (Self::Integer(min, max), _) => Err(format!("Expected an integer from {min} to {max}")),
            (Self::LongNonNegative, V::Bigint(number)) if *number >= 0 => Ok(()),
            (Self::LongNonNegative, _) => Err("Expected a non-negative bigint".into()),
            // The upstream Java validators use ordered comparisons. NaN is
            // admitted by those comparisons, while ordered outliers are not.
            (Self::Double(min, max), V::Double(number)) if !(*number < min || *number > max) => {
                Ok(())
            }
            (Self::Double(min, max), _) => Err(format!("Expected a double from {min} to {max}")),
            (Self::PowerOfTwo, V::Integer(number)) if positive_power_of_two(*number) => Ok(()),
            (Self::PowerOfTwo, _) => Err("Expected a positive power of two".into()),
            (Self::Bytes(min, max), _) if matches!(decoded, PropertyDomainValue::DataSize(bytes) if (min..=max).contains(&bytes)) => {
                Ok(())
            }
            (Self::Bytes(min, max), _) => {
                Err(format!("Expected a data size from {min}B to {max}B"))
            }
            (Self::DisabledSpooling, _) => {
                Err("Cannot set this property when spooling is disabled".into())
            }
        }
    }
}

impl Effect {
    fn support(self) -> SessionPropertySupport {
        match self {
            Self::Applied | Self::CatalogDefault(_) => SessionPropertySupport::Applied,
            Self::Tuning => SessionPropertySupport::AcceptedWithoutExecutionEffect,
            Self::RetryPolicy | Self::UnsupportedTrue(_) => SessionPropertySupport::Restricted,
            _ => SessionPropertySupport::Unsupported,
        }
    }

    fn explanation(self) -> &'static str {
        match self {
            Self::Applied | Self::CatalogDefault(_) => "",
            Self::Tuning => "Accepted without execution effect",
            Self::QueryLimit => "this Trino resource limit or admission policy is unavailable",
            Self::RetryPolicy => "only retry_policy=NONE is supported",
            Self::RetryMode => "this Trino execution or retry mode is unavailable",
            Self::Security => "the requested Trino security policy is unavailable",
            Self::QuerySemantics => "the requested SQL behavior is unavailable",
            Self::Persistence => "the requested persisted Iceberg behavior is unavailable",
            Self::ClientProtocol => "the requested Trino client protocol is unavailable",
            Self::UnsupportedTrue(reason) => reason,
        }
    }

    fn default(self) -> Option<SessionPropertyValue> {
        match self {
            Self::RetryPolicy => Some(SessionPropertyValue::Varchar("NONE".into())),
            Self::UnsupportedTrue(_) => Some(SessionPropertyValue::Boolean(false)),
            _ => None,
        }
    }

    fn check(self, value: &SessionPropertyValue) -> Result<(), &'static str> {
        match self {
            Self::Applied | Self::CatalogDefault(_) | Self::Tuning => Ok(()),
            Self::RetryPolicy if matches!(value, SessionPropertyValue::Varchar(policy) if policy.eq_ignore_ascii_case("NONE")) => {
                Ok(())
            }
            Self::UnsupportedTrue(_) if matches!(value, SessionPropertyValue::Boolean(false)) => {
                Ok(())
            }
            _ => Err(self.explanation()),
        }
    }
}

impl StandardProperty {
    fn declaration(&self) -> PropertyDeclaration {
        let kind = self.kind;
        let domain = self.domain;
        let effect = self.effect;
        let description = match effect.support() {
            SessionPropertySupport::Applied => self.description.to_owned(),
            SessionPropertySupport::AcceptedWithoutExecutionEffect => {
                format!(
                    "{}. {}",
                    self.description.trim_end_matches('.'),
                    effect.explanation()
                )
            }
            SessionPropertySupport::Unsupported => {
                format!(
                    "{}. Unsupported: {}",
                    self.description.trim_end_matches('.'),
                    effect.explanation()
                )
            }
            SessionPropertySupport::Restricted => {
                format!(
                    "{}. Restricted: {}",
                    self.description.trim_end_matches('.'),
                    effect.explanation()
                )
            }
        };
        PropertyDeclaration {
            name: self.name.into(),
            value_type: kind.sql_type(),
            default: effect.default(),
            description,
            hidden: self.hidden,
            validate: Arc::new(move |value, decoded| {
                if let Kind::Enum(names) = kind
                    && let SessionPropertyValue::Varchar(text) = value
                    && !names.contains(&text.to_uppercase().as_str())
                {
                    return Err(format!("Expected one of {}", names.join(", ")));
                }
                domain.validate(value, decoded)
            }),
            project: None,
            decoder: kind.decoder(),
            support: effect.support(),
            check_support: Some(Arc::new(move |value| effect.check(value))),
            default_visibility: SessionPropertyDefaultVisibility::Public,
            default_source: SessionPropertyDefaultSource::Product,
        }
    }
}

fn append_reference_properties(values: &mut Vec<PropertyDeclaration>, rows: &[StandardProperty]) {
    values.extend(
        rows.iter()
            .filter(|entry| !matches!(entry.effect, Effect::Applied))
            .map(StandardProperty::declaration),
    );
}

pub(super) fn append_system_properties(values: &mut Vec<PropertyDeclaration>) {
    // Spooling itself is not installed. Only the base system declarations
    // exist, including the base properties that describe protocol negotiation.
    append_reference_properties(values, rows::SYSTEM);
}

pub(super) fn append_iceberg_properties(
    declarations: &mut BTreeMap<String, Arc<PropertyDeclaration>>,
    defaults: &novarocks_connector_api::connector::ConnectorSessionDefaults,
) -> Result<(), SessionPropertyError> {
    for entry in rows::ICEBERG
        .iter()
        .filter(|entry| !matches!(entry.effect, Effect::Applied))
    {
        let mut declaration = entry.declaration();
        if let Effect::CatalogDefault(key) = entry.effect {
            use novarocks_connector_api::connector::{
                ConnectorSessionDefault as D, ConnectorSessionDefaultValue as V,
            };
            // These settings are resolved by the coordinator. A connector
            // generation supplies their defaults, including redaction.
            let source = defaults.get(entry.name);
            declaration.default_source = SessionPropertyDefaultSource::Deployment(key);
            declaration.default = match (entry.kind, source) {
                (Kind::Boolean, None) => Some(SessionPropertyValue::Boolean(
                    entry.name == "sorted_writing_enabled",
                )),
                (Kind::SchemaNames, None) => Some(SessionPropertyValue::ArrayVarchar(Vec::new())),
                (Kind::Boolean, Some(D::Public(V::Boolean(value)))) => {
                    Some(SessionPropertyValue::Boolean(*value))
                }
                (Kind::SchemaNames, Some(D::Public(V::SchemaNames(names)))) => Some(
                    SessionPropertyValue::ArrayVarchar(names.iter().cloned().map(Some).collect()),
                ),
                (Kind::Boolean, Some(D::Private(V::Boolean(_))))
                | (Kind::SchemaNames, Some(D::Private(V::SchemaNames(_)))) => {
                    declaration.default_visibility = SessionPropertyDefaultVisibility::Private;
                    None
                }
                _ => {
                    return Err(SessionPropertyError::InvalidDeclaration {
                        detail: "Invalid Iceberg catalog default",
                    });
                }
            };
        }
        declaration.check_declaration()?;
        insert_declaration(declarations, Arc::new(declaration))?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde::Deserialize;

    #[derive(Deserialize)]
    struct Observation {
        trino_commit: String,
        profiles: BTreeMap<String, Vec<ObservedProperty>>,
        spooling_sample_changes: BTreeMap<String, BTreeMap<String, bool>>,
    }

    #[derive(Deserialize)]
    struct ObservedProperty {
        name: String,
        sql_type: String,
        hidden: bool,
        enum_values: Vec<String>,
        samples: BTreeMap<String, bool>,
    }

    #[test]
    fn declarations_and_value_domains_match_the_independent_trino_484_capture() {
        let observation: Observation = serde_json::from_str(include_str!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../../tools/trino-config-inventory/trino_484_session_reference.json"
        )))
        .unwrap();
        assert_eq!(
            observation.trino_commit,
            "e2d50bb733e193607c44be84ad80ce2430ba1d01"
        );
        let baseline =
            SessionPropertyBaseline::new(parse_duration("100d").unwrap(), 10, true).unwrap();
        let registry =
            SessionPropertyRegistry::with_configured_baseline(Vec::new(), baseline).unwrap();
        let comparable_system: Vec<_> = registry
            .system_declarations()
            .filter(|property| !property.name().starts_with("novarocks_"))
            .map(PropertyDeclaration::name)
            .collect();
        assert_eq!(
            comparable_system,
            observation.profiles["system"]
                .iter()
                .map(|row| row.name.as_str())
                .collect::<Vec<_>>()
        );
        for (scope, declarations) in [
            ("system", rows::SYSTEM),
            ("spooling", rows::SPOOLING),
            ("iceberg", rows::ICEBERG),
        ] {
            let reference = observation
                .profiles
                .get(scope)
                .expect("actual Trino installation profile");
            let by_name: BTreeMap<_, _> = declarations.iter().map(|row| (row.name, row)).collect();
            assert_eq!(
                by_name.keys().copied().collect::<Vec<_>>(),
                reference
                    .iter()
                    .map(|row| row.name.as_str())
                    .collect::<Vec<_>>(),
                "{scope}"
            );
            assert_eq!(
                by_name.len(),
                declarations.len(),
                "duplicate {scope} property"
            );
            for source in reference {
                let declaration = by_name[source.name.as_str()];
                assert_eq!(declaration.kind.sql_type().sql_name(), source.sql_type);
                assert_eq!(declaration.hidden, source.hidden);
                let enum_values = match declaration.kind {
                    Kind::Enum(names) => names,
                    _ => &[],
                };
                assert_eq!(
                    enum_values,
                    source.enum_values.as_slice(),
                    "{}",
                    source.name
                );
                let current = if scope == "system" {
                    registry
                        .lookup_system(&source.name, SessionPropertyOrigin::Header)
                        .unwrap()
                } else {
                    if scope == "spooling" {
                        assert!(
                            registry
                                .lookup_system(&source.name, SessionPropertyOrigin::Header)
                                .is_err()
                        );
                    }
                    Arc::new(declaration.declaration())
                };
                assert_eq!(current.value_type().sql_name(), source.sql_type);
                assert_eq!(current.hidden(), source.hidden);
                for (sample, accepted) in &source.samples {
                    let accepted = match (source.name.as_str(), sample.as_str()) {
                        // CFG-3e bounds the clock at its actual millisecond
                        // carrier and keeps JSON array items strictly typed.
                        (
                            "query_max_run_time"
                            | "query_max_planning_time"
                            | "required_workers_max_wait_time",
                            "1e25d",
                        )
                        // Trino accepts these and fails when a query waits.
                        | ("required_workers_count", "0" | "-1")
                        | ("query_partition_filter_required_schemas", "[42]") => false,
                        _ => *accepted,
                    };
                    let result = decode_header(&current, sample);
                    let valid = result.is_ok()
                        || matches!(result, Err(SessionPropertyError::UnsupportedValue { .. }));
                    assert_eq!(
                        valid, accepted,
                        "{scope}.{}={sample:?}: {result:?}",
                        source.name
                    );
                }
            }
        }
        assert_eq!(
            observation.spooling_sample_changes,
            BTreeMap::from([(
                "spooling_unsupported_warning".into(),
                BTreeMap::from([("false".into(), true), ("true".into(), true)])
            )])
        );
    }
}
