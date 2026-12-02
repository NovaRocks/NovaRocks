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

use std::collections::{BTreeMap, BTreeSet};
use std::sync::LazyLock;

use apache_avro::Schema;
use apache_avro::rabin::Rabin;
use apache_avro::schema_compatibility::SchemaCompatibility;

static CATALOG: LazyLock<Result<MvSchemaCatalog, String>> =
    LazyLock::new(|| MvSchemaCatalog::from_sources(schema_sources()));

pub(super) const FIRST_SLOTLESS_PROJECTION_SCHEMA: i32 = 8;
pub(super) const AGGREGATE_LAYOUT_PROJECTION_SCHEMA: i32 = 9;
pub(super) const PUBLIC_VIEW_PROJECTION_SCHEMA: i32 = 10;

#[derive(Debug)]
pub struct MvSchemaEntry {
    subject: String,
    id: i32,
    raw_schema: &'static str,
    schema: Schema,
    fingerprint: String,
}

impl MvSchemaEntry {
    pub fn subject(&self) -> &str {
        &self.subject
    }
    pub const fn id(&self) -> i32 {
        self.id
    }
    pub const fn raw_schema(&self) -> &'static str {
        self.raw_schema
    }
    pub const fn schema(&self) -> &Schema {
        &self.schema
    }
    pub fn fingerprint(&self) -> &str {
        &self.fingerprint
    }
}

#[derive(Debug)]
pub struct MvSchemaCatalog {
    by_subject: BTreeMap<String, BTreeMap<i32, MvSchemaEntry>>,
}

impl MvSchemaCatalog {
    fn from_sources(sources: &[SchemaSource]) -> Result<Self, String> {
        let mut by_subject = BTreeMap::new();
        for source in sources {
            let schema = Schema::parse_str(source.raw_schema).map_err(|error| {
                format!(
                    "failed to parse MV Accelerator Avro schema {} v{}: {error}",
                    source.subject, source.id
                )
            })?;
            let entry = MvSchemaEntry {
                subject: source.subject.to_string(),
                id: source.id,
                raw_schema: source.raw_schema,
                fingerprint: schema.fingerprint::<Rabin>().to_string(),
                schema,
            };
            if by_subject
                .entry(entry.subject.clone())
                .or_insert_with(BTreeMap::new)
                .insert(entry.id, entry)
                .is_some()
            {
                return Err(format!(
                    "duplicate MV Accelerator Avro schema {} v{}",
                    source.subject, source.id
                ));
            }
        }
        let catalog = Self { by_subject };
        catalog.validate_unique_entries()?;
        catalog.validate_compatibility()?;
        Ok(catalog)
    }

    pub fn entry(&self, subject: &str, id: i32) -> Result<&MvSchemaEntry, String> {
        self.by_subject
            .get(subject)
            .and_then(|entries| entries.get(&id))
            .ok_or_else(|| {
                format!("unknown MV Accelerator Avro schema entry for subject `{subject}` id {id}")
            })
    }

    pub fn latest(&self, subject: &str) -> Result<&MvSchemaEntry, String> {
        self.by_subject
            .get(subject)
            .and_then(|entries| entries.last_key_value().map(|(_, entry)| entry))
            .ok_or_else(|| format!("unknown MV Accelerator Avro schema subject `{subject}`"))
    }

    pub fn subjects(&self) -> impl Iterator<Item = &str> {
        self.by_subject.keys().map(String::as_str)
    }

    pub fn validate_unique_entries(&self) -> Result<(), String> {
        let mut ids = BTreeSet::new();
        let mut fingerprints = BTreeSet::new();
        for (subject, entries) in &self.by_subject {
            for (id, entry) in entries {
                if !ids.insert((subject.as_str(), *id))
                    || !fingerprints.insert(entry.fingerprint.as_str())
                {
                    return Err(format!(
                        "duplicate MV Accelerator Avro schema entry `{subject}`/{id}"
                    ));
                }
            }
        }
        Ok(())
    }

    pub fn validate_compatibility(&self) -> Result<(), String> {
        for (subject, entries) in &self.by_subject {
            for writer in entries.values() {
                for reader in entries.values() {
                    // The owner-bearing Accelerator generation is retired.
                    // Current readers still decode its exact row identity for
                    // cleanup. Retired readers cannot use slotless projections.
                    if subject == crate::persistence::definition::MV_ACCELERATOR_PROJECTION_SUBJECT
                        && writer.id() >= FIRST_SLOTLESS_PROJECTION_SCHEMA
                        && reader.id() < FIRST_SLOTLESS_PROJECTION_SCHEMA
                    {
                        continue;
                    }
                    SchemaCompatibility::can_read(writer.schema(), reader.schema()).map_err(
                        |error| {
                            format!(
                                "MV Accelerator Avro compatibility failed for `{subject}` writer {} reader {}: {error}",
                                writer.id(),
                                reader.id()
                            )
                        },
                    )?;
                }
            }
        }
        Ok(())
    }
}

pub fn schema_catalog() -> Result<&'static MvSchemaCatalog, String> {
    CATALOG.as_ref().map_err(Clone::clone)
}

#[derive(Clone, Copy)]
struct SchemaSource {
    subject: &'static str,
    id: i32,
    raw_schema: &'static str,
}

fn schema_sources() -> &'static [SchemaSource] {
    &[
        SchemaSource {
            subject: "mv.accelerator_projection",
            id: 3,
            raw_schema: include_str!("schemas/mv.accelerator_projection/0003.avsc"),
        },
        SchemaSource {
            subject: "mv.accelerator_projection",
            id: 4,
            raw_schema: include_str!("schemas/mv.accelerator_projection/0004.avsc"),
        },
        SchemaSource {
            subject: "mv.accelerator_projection",
            id: 5,
            raw_schema: include_str!("schemas/mv.accelerator_projection/0005.avsc"),
        },
        SchemaSource {
            subject: "mv.accelerator_projection",
            id: 6,
            raw_schema: include_str!("schemas/mv.accelerator_projection/0006.avsc"),
        },
        SchemaSource {
            subject: "mv.accelerator_projection",
            id: 7,
            raw_schema: include_str!("schemas/mv.accelerator_projection/0007.avsc"),
        },
        SchemaSource {
            subject: "mv.accelerator_projection",
            id: FIRST_SLOTLESS_PROJECTION_SCHEMA,
            raw_schema: include_str!("schemas/mv.accelerator_projection/0008.avsc"),
        },
        SchemaSource {
            subject: "mv.accelerator_projection",
            id: AGGREGATE_LAYOUT_PROJECTION_SCHEMA,
            raw_schema: include_str!("schemas/mv.accelerator_projection/0009.avsc"),
        },
        SchemaSource {
            subject: "mv.accelerator_projection",
            id: PUBLIC_VIEW_PROJECTION_SCHEMA,
            raw_schema: include_str!("schemas/mv.accelerator_projection/0010.avsc"),
        },
        SchemaSource {
            subject: "mv.accelerator_target_lookup",
            id: 3,
            raw_schema: include_str!("schemas/mv.accelerator_target_lookup/0003.avsc"),
        },
        SchemaSource {
            subject: "mv.accelerator_dependency",
            id: 3,
            raw_schema: include_str!("schemas/mv.accelerator_dependency/0003.avsc"),
        },
        SchemaSource {
            subject: "mv.accelerator_sequence",
            id: 3,
            raw_schema: include_str!("schemas/mv.accelerator_sequence/0003.avsc"),
        },
    ]
}
