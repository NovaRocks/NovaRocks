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

//! Pinned Arrow60.0 try_fb_to_schema construction events, after the shared
//! borrowed field verifier. Temporary constructor backing and actual source
//! header backing use separate caller scopes. These are operation requests,
//! not exact retained-byte measurements or unique allocator facts.
use arrow_ipc as ipc;
use arrow_schema::{DataType, Field, FieldRef, Schema};
use novarocks_scalar_types::{
    ControlResourceError,
    owned_resources::{
        arrow_metadata::hashmap_conversion_requests,
        btree::BTreeResourceError,
        hashmap::{HashMapResourceError, entry_layout},
        layout::{LayoutResourceError, arc_layout},
    },
};
use std::alloc::Layout;

#[derive(Debug)]
pub enum ReaderStructureFailure<H> {
    Creator(H),
    Layout(LayoutResourceError),
    Vector(ControlResourceError),
    Map(HashMapResourceError),
    BTree(BTreeResourceError),
    SourceModel(&'static str),
}
impl<H> From<ControlResourceError> for ReaderStructureFailure<H> {
    fn from(e: ControlResourceError) -> Self {
        Self::Vector(e)
    }
}
impl<H> From<HashMapResourceError> for ReaderStructureFailure<H> {
    fn from(e: HashMapResourceError) -> Self {
        Self::Map(e)
    }
}
impl<H> From<BTreeResourceError> for ReaderStructureFailure<H> {
    fn from(e: BTreeResourceError) -> Self {
        Self::BTree(e)
    }
}
impl<H> From<LayoutResourceError> for ReaderStructureFailure<H> {
    fn from(e: LayoutResourceError) -> Self {
        Self::Layout(e)
    }
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ReaderStructureClass {
    SourceHeader,
    Temporary,
}

/// Supplied by the actual caller, not retained by any decoded type. The model
/// chooses the constructor class; callers cannot sign payload coverage with it.
pub struct ReaderStructureObserver<'a, H> {
    pub request: &'a mut dyn FnMut(Layout, ReaderStructureClass) -> Result<(), H>,
    pub opaque: &'a mut dyn FnMut(usize, ReaderStructureClass) -> Result<(), H>,
    pub work: &'a mut dyn FnMut() -> Result<(), H>,
}
impl<H> ReaderStructureObserver<'_, H> {
    fn step(&mut self) -> Result<(), ReaderStructureFailure<H>> {
        (self.work)().map_err(ReaderStructureFailure::Creator)
    }
    fn layout(
        &mut self,
        layout: Layout,
        class: ReaderStructureClass,
    ) -> Result<(), ReaderStructureFailure<H>> {
        (self.request)(layout, class).map_err(ReaderStructureFailure::Creator)
    }
    fn array<T>(
        &mut self,
        count: usize,
        class: ReaderStructureClass,
    ) -> Result<(), ReaderStructureFailure<H>> {
        self.layout(
            Layout::array::<T>(count).map_err(|_| LayoutResourceError::Arithmetic)?,
            class,
        )
    }
    fn shared<T>(&mut self) -> Result<(), ReaderStructureFailure<H>> {
        self.layout(
            arc_layout(Layout::new::<T>())?,
            ReaderStructureClass::SourceHeader,
        )
    }
    fn shared_slice<T>(&mut self, count: usize) -> Result<(), ReaderStructureFailure<H>> {
        self.layout(
            arc_layout(Layout::array::<T>(count).map_err(|_| LayoutResourceError::Arithmetic)?)?,
            ReaderStructureClass::SourceHeader,
        )
    }
    fn temporary_records<T>(&mut self, count: usize) -> Result<(), ReaderStructureFailure<H>> {
        if count != 0 {
            self.array::<T>(count, ReaderStructureClass::Temporary)?;
            self.step()?;
        }
        Ok(())
    }
    fn metadata(
        &mut self,
        entries: Option<flatbuffers::Vector<'_, flatbuffers::ForwardsUOffset<ipc::KeyValue<'_>>>>,
    ) -> Result<(), ReaderStructureFailure<H>> {
        let Some(entries) = entries else {
            return Ok(());
        };
        // A real borrowed association scratch author avoids a quadratic source
        // scan. Admit its borrowed records before building the association.
        let table = entry_layout::<&str, (usize, usize)>(entries.len())?;
        (self.opaque)(table.size(), ReaderStructureClass::Temporary)
            .map_err(ReaderStructureFailure::Creator)?;
        self.step()?;
        let mut associations =
            std::collections::HashMap::<&str, (usize, usize)>::with_capacity(entries.len());
        self.step()?;
        for index in 0..entries.len() {
            let entry = entries.get(index);
            let (Some(key), Some(_)) = (entry.key(), entry.value()) else {
                self.step()?;
                continue;
            };
            self.step()?;
            associations
                .entry(key)
                .and_modify(|positions| positions.1 = index)
                .or_insert((index, index));
            self.step()?;
        }
        for index in 0..entries.len() {
            let entry = entries.get(index);
            let (Some(key), Some(value)) = (entry.key(), entry.value()) else {
                self.step()?;
                continue;
            };
            self.step()?;
            let (first, last) =
                *associations
                    .get(key)
                    .ok_or(ReaderStructureFailure::SourceModel(
                        "original metadata association missing",
                    ))?;
            self.step()?;
            // std insert retains the first equal key and last replacement
            // value. Every to_string is real; overwritten strings are scratch.
            self.array::<u8>(
                key.len(),
                if index == first {
                    ReaderStructureClass::SourceHeader
                } else {
                    ReaderStructureClass::Temporary
                },
            )?;
            self.array::<u8>(
                value.len(),
                if index == last {
                    ReaderStructureClass::SourceHeader
                } else {
                    ReaderStructureClass::Temporary
                },
            )?;
        }
        let unique = associations.len();
        if unique != 0 {
            // The intermediate HashMap and the retained Metadata each carry
            // one record per distinct key, sharing the moved String payloads.
            let table = entry_layout::<String, String>(unique)?;
            (self.opaque)(table.size(), ReaderStructureClass::Temporary)
                .map_err(ReaderStructureFailure::Creator)?;
            self.step()?;
        }
        let conversion = hashmap_conversion_requests(unique)?;
        for _ in 0..conversion.entries {
            (self.opaque)(conversion.entry.size(), ReaderStructureClass::SourceHeader)
                .map_err(ReaderStructureFailure::Creator)?;
            self.step()?;
        }
        if let Some(layout) = conversion.map_arc {
            self.layout(layout, ReaderStructureClass::SourceHeader)?;
        }
        Ok(())
    }
    /// Call once after the sole schema's profile/field count has been checked.
    pub fn schema(&mut self, source: ipc::Schema<'_>) -> Result<(), ReaderStructureFailure<H>> {
        if !novarocks_scalar_types::owned_resources::profile::LOCKED_TOOLCHAIN {
            return Err(ReaderStructureFailure::SourceModel(
                "IPC reader toolchain source model drift",
            ));
        }
        let fields = source.fields().ok_or(ReaderStructureFailure::SourceModel(
            "IPC reader schema fields missing",
        ))?;
        self.temporary_records::<Field>(fields.len())?;
        // Schema retains one shared FieldRef per field.
        self.shared_slice::<FieldRef>(fields.len())?;
        self.metadata(source.custom_metadata())?;
        self.shared::<Schema>()
    }
    /// Constructor facts only. The source must first pass the shared full
    /// verifier; this callback does not interpret metadata as value semantics.
    pub fn field(&mut self, source: ipc::Field<'_>) -> Result<(), ReaderStructureFailure<H>> {
        self.array::<u8>(
            source.name().unwrap_or_default().len(),
            ReaderStructureClass::SourceHeader,
        )?;
        self.shared::<Field>()?;
        self.metadata(source.custom_metadata())?;
        if source.dictionary().is_some() {
            self.layout(
                Layout::new::<DataType>(),
                ReaderStructureClass::SourceHeader,
            )?;
            self.layout(
                Layout::new::<DataType>(),
                ReaderStructureClass::SourceHeader,
            )?;
        }
        let children = source.children().map_or(0, |children| children.len());
        match source.type_type() {
            ipc::Type::Struct_ => {
                self.temporary_records::<Field>(children)?;
                self.shared_slice::<FieldRef>(children)?;
            }
            ipc::Type::Timestamp => {
                let timestamp =
                    source
                        .type_as_timestamp()
                        .ok_or(ReaderStructureFailure::SourceModel(
                            "unverified timestamp constructor",
                        ))?;
                if let Some(timezone) = timestamp.timezone() {
                    self.shared_slice::<u8>(timezone.len())?;
                }
            }
            ipc::Type::Union => {
                let union = source
                    .type_as_union()
                    .ok_or(ReaderStructureFailure::SourceModel(
                        "unverified union constructor",
                    ))?;
                if union.typeIds().is_none() {
                    return Err(ReaderStructureFailure::SourceModel(
                        "IPC union implicit IDs are outside the verified source author",
                    ));
                }
                self.temporary_records::<Field>(children)?;
                self.temporary_records::<(i8, FieldRef)>(children)?;
                self.shared_slice::<(i8, FieldRef)>(children)?;
            }
            _ => {}
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::construction::{FieldVerificationFailure, FieldVerificationPurpose, verify_field};

    fn schema_bytes(pairs: &[(Option<&str>, Option<&str>)]) -> Vec<u8> {
        let mut builder = flatbuffers::FlatBufferBuilder::new();
        let entries = pairs
            .iter()
            .map(|&(key, value)| {
                let key = key.map(|text| builder.create_string(text));
                let value = value.map(|text| builder.create_string(text));
                ipc::KeyValue::create(&mut builder, &ipc::KeyValueArgs { key, value })
            })
            .collect::<Vec<_>>();
        let custom_metadata = Some(builder.create_vector(&entries));
        let name = Some(builder.create_string("x"));
        let null = ipc::Null::create(&mut builder, &ipc::NullArgs::default());
        let field = ipc::Field::create(
            &mut builder,
            &ipc::FieldArgs {
                name,
                nullable: true,
                type_type: ipc::Type::Null,
                type_: Some(null.as_union_value()),
                custom_metadata,
                ..Default::default()
            },
        );
        let fields = Some(builder.create_vector(&[field]));
        let schema = ipc::Schema::create(
            &mut builder,
            &ipc::SchemaArgs {
                fields,
                custom_metadata,
                ..Default::default()
            },
        );
        builder.finish(schema, None);
        builder.finished_data().to_vec()
    }

    #[test]
    fn exact_source_rejects_missing_and_duplicate_pairs_before_field_publication() {
        let expected =
            Field::new("x", DataType::Null, true).with_metadata(std::collections::HashMap::from([
                ("k".to_string(), "a".to_string()),
                ("j".to_string(), "b".to_string()),
            ]));
        for (pair, accepted) in [
            ((Some("j"), Some("b")), true),
            ((None, Some("b")), false),
            ((Some("j"), None), false),
            ((Some("k"), Some("a")), false),
        ] {
            let bytes = schema_bytes(&[(Some("k"), Some("a")), pair]);
            let schema = flatbuffers::root::<ipc::Schema>(&bytes).unwrap();
            let mut published = 0;
            let result = verify_field(
                &expected,
                schema.fields().unwrap().get(0),
                &mut || Ok::<(), ()>(()),
                FieldVerificationPurpose::ExactSource,
                &mut |_| {
                    published += 1;
                    Ok(())
                },
            );
            if accepted {
                result.unwrap();
            } else {
                assert!(matches!(
                    result,
                    Err(FieldVerificationFailure::InvalidShape(_))
                ));
            }
            assert_eq!(published, usize::from(accepted));
        }
    }

    #[test]
    fn general_reader_keeps_first_key_and_last_complete_value() {
        let bytes = schema_bytes(&[
            (Some("k"), Some("old")),
            (Some("ignored"), None),
            (None, Some("ignored")),
            (Some("k"), Some("final")),
            (Some("k"), None),
        ]);
        let schema = flatbuffers::root::<ipc::Schema>(&bytes).unwrap();
        let mut payloads = Vec::new();
        let mut records = Vec::new();
        ReaderStructureObserver {
            request: &mut |layout, class| {
                payloads.push((layout.size(), class));
                Ok::<(), ()>(())
            },
            opaque: &mut |bytes, class| {
                records.push((bytes, class));
                Ok(())
            },
            work: &mut || Ok(()),
        }
        .metadata(schema.custom_metadata())
        .unwrap();
        use ReaderStructureClass::{SourceHeader, Temporary};
        assert_eq!(
            payloads,
            [
                (1, SourceHeader),
                (3, Temporary),
                (1, Temporary),
                (5, SourceHeader),
                (
                    size_of::<std::collections::BTreeMap<String, String>>(),
                    SourceHeader
                ),
            ]
        );
        assert_eq!(
            records,
            [
                (5 * size_of::<(&str, (usize, usize))>(), Temporary),
                (size_of::<(String, String)>(), Temporary),
                (size_of::<(String, String)>(), SourceHeader),
            ]
        );
        let decoded = ipc::convert::try_fb_to_schema(schema).unwrap();
        for metadata in [decoded.metadata(), decoded.field(0).metadata()] {
            assert_eq!(metadata.len(), 1);
            assert_eq!(metadata.get("k").unwrap(), "final");
        }
    }
}
