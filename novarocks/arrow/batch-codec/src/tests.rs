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

use crate::record_geometry::{
    GeometryError, GeometryProfile, GeometryWork, preflight_record_batch,
};
use crate::{
    BatchRecipe, CodecError, DecodeKind, RecipeField, RepresentationPolicy, UnitObserver,
    decode_unit, decode_unit_from_aligned_backing, encode_unit, unit_alignment_prefix,
};
use arrow::{
    array::{
        Array, ArrayRef, BinaryArray, DictionaryArray, Int64Array, RecordBatch, RecordBatchOptions,
        StringArray, StringViewArray, StructArray, new_empty_array, types::Int32Type,
    },
    buffer::{Buffer, MutableBuffer, NullBuffer, ScalarBuffer},
    datatypes::{DataType, Field, FieldRef, Schema},
};
use arrow_data::ByteView;
use novarocks_scalar_types::{
    CarrierNullabilityPolicy, CompileControlError, FunctionValueType, ValueTypeError,
};
use std::{alloc::Layout, collections::HashMap, sync::Arc};

#[derive(Debug)]
enum Refusal {
    Cancelled,
    Allocations,
    SourceAmplification,
    Geometry(GeometryError),
    Control(CompileControlError),
    Type(ValueTypeError),
}
impl std::fmt::Display for Refusal {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Cancelled => formatter.write_str("test control cancelled"),
            Self::Allocations => formatter.write_str("test allocation refused"),
            Self::SourceAmplification => {
                formatter.write_str("test source occurrence budget exhausted")
            }
            Self::Geometry(error) => error.fmt(formatter),
            Self::Control(error) => error.fmt(formatter),
            Self::Type(error) => error.fmt(formatter),
        }
    }
}
impl std::error::Error for Refusal {}
impl From<GeometryError> for Refusal {
    fn from(e: GeometryError) -> Self {
        Self::Geometry(e)
    }
}
impl From<CompileControlError> for Refusal {
    fn from(e: CompileControlError) -> Self {
        Self::Control(e)
    }
}
impl From<ValueTypeError> for Refusal {
    fn from(e: ValueTypeError) -> Self {
        Self::Type(e)
    }
}
#[derive(Default)]
struct Observed {
    steps: usize,
    allocations: usize,
    metadata_bytes: usize,
    source_occurrences: usize,
    source_bytes: usize,
    decode_calls: usize,
    remap_views: bool,
    remap_calls: usize,
    cancel: bool,
    refuse_allocations: bool,
    refuse_layout: Option<Layout>,
    max_source: Option<usize>,
    copied_bodies: Vec<Buffer>,
    cancel_after_body: bool,
}
impl UnitObserver for Observed {
    type Error = Refusal;
    fn project_carrier(
        &mut self,
        _: usize,
        _: &ArrayRef,
        _: &DataType,
    ) -> Result<ArrayRef, Refusal> {
        Err(Refusal::Allocations)
    }
    fn checkpoint(&mut self) -> Result<(), Refusal> {
        self.steps += 1;
        if self.cancel {
            Err(Refusal::Cancelled)
        } else {
            Ok(())
        }
    }
    fn before_allocation(&mut self, layout: Layout) -> Result<(), Refusal> {
        self.checkpoint()?;
        self.allocations += usize::from(layout.size() != 0);
        if self.refuse_allocations || self.refuse_layout == Some(layout) {
            Err(Refusal::Allocations)
        } else {
            Ok(())
        }
    }
    fn before_recipe(&mut self, fields: &[RecipeField<'_>]) -> Result<(), Refusal> {
        self.checkpoint()?;
        self.source_occurrences += fields.len();
        Ok(())
    }
    fn before_unit_recipe(&mut self, recipe: &BatchRecipe, tags: &[u8]) -> Result<(), Refusal> {
        self.checkpoint()?;
        assert_eq!(tags.len(), recipe.schema().fields().len());
        self.source_occurrences += tags.len();
        Ok(())
    }
    fn before_metadata_verification(&mut self, metadata: &[u8]) -> Result<(), Refusal> {
        self.checkpoint()?;
        self.metadata_bytes += metadata.len();
        Ok(())
    }
    fn before_encode_batch(&mut self, _: &BatchRecipe, batch: &RecordBatch) -> Result<(), Refusal> {
        self.checkpoint()?;
        // Sum actual column occurrences, deliberately retaining alias repetition.
        self.source_occurrences += batch.num_columns();
        let bytes = batch
            .columns()
            .iter()
            .map(|a| a.get_buffer_memory_size())
            .sum::<usize>();
        self.source_bytes += bytes;
        if self.max_source.is_some_and(|max| bytes > max) {
            Err(Refusal::SourceAmplification)
        } else {
            Ok(())
        }
    }
    fn before_decode_message(
        &mut self,
        schema: &Schema,
        batch: arrow::ipc::RecordBatch<'_>,
        body: &[u8],
    ) -> Result<(), Refusal> {
        let fields = schema
            .fields()
            .iter()
            .map(AsRef::as_ref)
            .collect::<Vec<_>>();
        preflight_record_batch(batch, body, &fields, None, GeometryProfile::Online, self)?;
        Ok(())
    }
    fn copy_body(&mut self, body: &[u8]) -> Result<Buffer, Refusal> {
        self.before_allocation(
            Layout::from_size_align(body.len().max(1).next_multiple_of(64), 64).unwrap(),
        )?;
        let buffer = Buffer::from_slice_ref(body);
        self.copied_bodies.push(buffer.clone());
        if self.cancel_after_body {
            self.cancel = true;
        }
        Ok(buffer)
    }
    fn before_arrow_decode(
        &mut self,
        _: &Schema,
        _: arrow::ipc::RecordBatch<'_>,
        _: &Buffer,
        dictionaries: &HashMap<i64, ArrayRef>,
        kind: DecodeKind,
    ) -> Result<(), Refusal> {
        self.checkpoint()?;
        self.decode_calls += 1;
        if let DecodeKind::Dictionary { id } = kind {
            assert_eq!(id as usize, dictionaries.len());
        }
        Ok(())
    }
    fn before_flat_view_remap(&mut self, _: &Schema) -> Result<bool, Refusal> {
        self.checkpoint()?;
        self.remap_calls += usize::from(self.remap_views);
        Ok(self.remap_views)
    }
}
impl GeometryWork for Observed {
    type Error = Refusal;
    fn has_admission(&self) -> bool {
        true
    }
    fn step(&mut self) -> Result<(), Refusal> {
        self.checkpoint()
    }
    fn flush(&mut self) -> Result<(), Refusal> {
        self.checkpoint()
    }
    fn geometry_request(&mut self, layout: Layout, construction: bool) -> Result<(), Refusal> {
        if construction {
            self.before_allocation(layout)
        } else {
            self.checkpoint()
        }
    }
    fn source_work(&mut self) -> Result<(), Refusal> {
        self.checkpoint()
    }
    fn validate_root(&mut self, field: &Field) -> Result<(), Refusal> {
        novarocks_scalar_types::validate_arrow_layout_structure_with_profile_observed(
            field.data_type(),
            novarocks_scalar_types::ArrowTypeProfile::Value,
            |_| self.checkpoint(),
        )
    }
}
fn recipe(
    fields: &[FieldRef],
    policies: &[RepresentationPolicy],
    observer: &mut Observed,
) -> BatchRecipe {
    let values = fields
        .iter()
        .map(|f| FunctionValueType::new(f.data_type().clone(), f.is_nullable()))
        .collect::<Vec<_>>();
    let inputs = fields
        .iter()
        .zip(&values)
        .zip(policies)
        .map(|((field, value_type), representation)| RecipeField {
            field,
            value_type,
            representation: *representation,
            nullability: CarrierNullabilityPolicy::Exact,
        })
        .collect::<Vec<_>>();
    BatchRecipe::try_new(&inputs, observer).unwrap()
}
fn exact(fields: &[FieldRef], observer: &mut Observed) -> BatchRecipe {
    recipe(
        fields,
        &vec![RepresentationPolicy::Exact; fields.len()],
        observer,
    )
}
fn batch(fields: Vec<FieldRef>, columns: Vec<ArrayRef>) -> RecordBatch {
    RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).unwrap()
}

#[test]
#[cfg(target_endian = "little")]
fn flat_view_remap_preserves_original_values_and_validation() {
    let first = b"one referenced string";
    let second = b"another referenced string";
    let mut inline = [0_u8; 16];
    inline[0] = 2;
    inline[4..6].copy_from_slice(b"ok");
    let first_view = ByteView::new(first.len() as u32, &first[..4])
        .with_offset(2)
        .as_u128();
    let second_view = ByteView::new(second.len() as u32, &second[..4])
        .with_buffer_index(1)
        .as_u128();
    let input_text = StringViewArray::try_new(
        ScalarBuffer::from(vec![
            first_view,
            second_view,
            u128::from_le_bytes(inline),
            0,
            first_view,
        ]),
        vec![
            Buffer::from_vec([b"xx", first.as_slice()].concat()),
            Buffer::from_slice_ref(second),
            Buffer::from_slice_ref(b"unused"),
        ],
        Some(NullBuffer::from(vec![true, true, true, false, true])),
    )
    .unwrap();
    let fields = vec![
        Arc::new(Field::new("id", DataType::Int64, true)),
        Arc::new(Field::new("text", DataType::Utf8View, true)),
    ];
    let input = batch(
        fields.clone(),
        vec![
            Arc::new(Int64Array::from(vec![
                Some(1),
                None,
                Some(3),
                Some(4),
                Some(5),
            ])),
            Arc::new(input_text),
        ],
    );
    let mut original = Observed::default();
    let recipe = exact(&fields, &mut original);
    let wire = encode_unit(&recipe, &input, &mut original).unwrap();
    let original_result = decode_unit(&recipe, &wire, &mut original).unwrap();
    let mut compact = Observed {
        remap_views: true,
        ..Default::default()
    };
    let compact_result = decode_unit(&recipe, &wire, &mut compact).unwrap();
    assert_eq!(original.decode_calls, 1);
    assert_eq!(compact.remap_calls, 1);
    assert_eq!(compact.decode_calls, 0);
    assert_eq!(compact_result, original_result);
    let text = compact_result
        .column(1)
        .as_any()
        .downcast_ref::<StringViewArray>()
        .unwrap();
    let buffers = text.data_buffers();
    assert_eq!(buffers.len(), 1);
    assert_eq!(buffers[0].as_ptr(), compact.copied_bodies[0].as_ptr());

    let start = wire
        .windows(second.len())
        .position(|values| values == second)
        .unwrap();
    for byte in [start, start + 4] {
        let mut invalid = wire.clone();
        invalid[byte] = 0xff;
        assert!(matches!(
            decode_unit(&recipe, &invalid, &mut original),
            Err(CodecError::Arrow(_))
        ));
        assert!(matches!(
            decode_unit(&recipe, &invalid, &mut compact),
            Err(CodecError::Arrow(_))
        ));
    }
}

#[test]
fn multiple_columns_round_trip_and_root_names_are_local() {
    let fields = vec![
        Arc::new(Field::new("sender_a", DataType::Int64, true)),
        Arc::new(Field::new("sender_b", DataType::Utf8, true)),
    ];
    let input = batch(
        fields.clone(),
        vec![
            Arc::new(Int64Array::from(vec![Some(1), None, Some(3)])),
            Arc::new(StringArray::from(vec![Some("x"), None, Some("z")])),
        ],
    );
    let mut observer = Observed::default();
    let sender = exact(&fields, &mut observer);
    let receiver_fields = vec![
        Arc::new(Field::new("other_x", DataType::Int64, true)),
        Arc::new(Field::new("other_y", DataType::Utf8, true)),
    ];
    let receiver = exact(&receiver_fields, &mut observer);
    assert_eq!(sender.digest(), receiver.digest());
    let wire = encode_unit(&sender, &input, &mut observer).unwrap();
    let output = decode_unit(&receiver, &wire, &mut observer).unwrap();
    assert_eq!(output.num_rows(), 3);
    assert_eq!(output.columns(), input.columns());
    assert!(observer.metadata_bytes > 0);
    assert_eq!(observer.decode_calls, 1);
}
#[test]
fn permissive_carrier_flags_do_not_change_the_frozen_logical_identity() {
    let declared = DataType::Struct(
        vec![Field::new(
            "named",
            DataType::List(Arc::new(Field::new("item", DataType::Int64, false))),
            false,
        )]
        .into(),
    );
    let permissive = DataType::Struct(
        vec![Field::new(
            "named",
            DataType::List(Arc::new(Field::new("renamed_role", DataType::Int64, true))),
            true,
        )]
        .into(),
    );
    let required = FunctionValueType::new(declared.clone(), false);
    let logically_nullable = FunctionValueType::new(permissive.clone(), true);
    let build = |carrier, value_type: &FunctionValueType| {
        let field = Arc::new(Field::new("local", carrier, true));
        BatchRecipe::try_new(
            &[RecipeField {
                field: &field,
                value_type,
                representation: RepresentationPolicy::Exact,
                nullability: CarrierNullabilityPolicy::Permissive,
            }],
            &mut Observed::default(),
        )
        .unwrap()
    };
    let strict_carrier = build(declared, &required);
    let loose_carrier = build(permissive.clone(), &required);
    assert_eq!(strict_carrier.digest(), loose_carrier.digest());
    assert_eq!(strict_carrier.schema(), loose_carrier.schema());
    assert_eq!(strict_carrier.declarations(), &[required]);
    let other_declaration = build(permissive, &logically_nullable);
    assert_ne!(strict_carrier.digest(), other_declaration.digest());
}
#[test]
fn zero_columns_preserve_empty_and_nonempty_row_counts_without_a_marker_column() {
    let mut observer = Observed::default();
    let recipe = exact(&[], &mut observer);
    for rows in [0, 1, 7] {
        let input = RecordBatch::try_new_with_options(
            Arc::new(Schema::empty()),
            vec![],
            &RecordBatchOptions::new().with_row_count(Some(rows)),
        )
        .unwrap();
        let wire = encode_unit(&recipe, &input, &mut observer).unwrap();
        let output = decode_unit(&recipe, &wire, &mut observer).unwrap();
        assert_eq!(output.num_columns(), 0);
        assert_eq!(output.num_rows(), rows);
    }
}
#[test]
fn empty_partition_keeps_declared_columns_and_does_not_change_the_recipe() {
    let fields = vec![
        Arc::new(Field::new("id", DataType::Int32, false)),
        Arc::new(Field::new("text", DataType::Utf8, true)),
    ];
    let input = batch(
        fields.clone(),
        fields
            .iter()
            .map(|field| new_empty_array(field.data_type()))
            .collect(),
    );
    let mut observer = Observed::default();
    let recipe = exact(&fields, &mut observer);
    let wire = encode_unit(&recipe, &input, &mut observer).unwrap();
    let output = decode_unit(&recipe, &wire, &mut observer).unwrap();
    assert_eq!(output.num_rows(), 0);
    assert_eq!(output.columns(), input.columns());

    let count_only = exact(&[], &mut observer);
    assert!(matches!(
        encode_unit(&count_only, &input, &mut observer),
        Err(CodecError::Invalid("unit columns differ from recipe"))
    ));
    assert!(matches!(
        decode_unit(&count_only, &wire, &mut observer),
        Err(CodecError::Invalid(
            "Arrow unit recipe digest or version differs"
        ))
    ));
}
#[test]
fn complete_dictionaries_are_independent_in_every_unit() {
    let field = Arc::new(Field::new("s", DataType::Utf8, true));
    let mut observer = Observed::default();
    let recipe = recipe(
        &[field],
        &[RepresentationPolicy::CanonicalOrInt32Utf8Dictionary],
        &mut observer,
    );
    for values in [
        vec![Some("a"), Some("a"), None],
        vec![Some("b"), None, Some("c")],
    ] {
        let dictionary = DictionaryArray::<Int32Type>::from_iter(values);
        let input = batch(
            vec![Arc::new(Field::new(
                "local",
                dictionary.data_type().clone(),
                true,
            ))],
            vec![Arc::new(dictionary)],
        );
        let wire = encode_unit(&recipe, &input, &mut observer).unwrap();
        let output = decode_unit(&recipe, &wire, &mut observer).unwrap();
        assert_eq!(output.columns(), input.columns());
    }
    let plain = batch(
        vec![Arc::new(Field::new("local", DataType::Utf8, true))],
        vec![Arc::new(StringArray::from(vec!["plain"]))],
    );
    let wire = encode_unit(&recipe, &plain, &mut observer).unwrap();
    assert_eq!(
        decode_unit(&recipe, &wire, &mut observer)
            .unwrap()
            .columns(),
        plain.columns()
    );
}

#[test]
fn aligned_units_borrow_record_and_dictionary_buffers_without_copying() {
    fn copy_unit(wire: &[u8], prefix: usize) -> Buffer {
        let mut allocation = MutableBuffer::new(prefix + wire.len());
        allocation.resize(prefix, 0);
        allocation.extend_from_slice(wire);
        Buffer::from(allocation).slice(prefix)
    }

    fn verify_aliases(array: &arrow_data::ArrayData, allocation: &std::ops::Range<usize>) {
        for buffer in array
            .buffers()
            .iter()
            .chain(array.nulls().map(|nulls| nulls.buffer()))
            .filter(|buffer| !buffer.is_empty())
        {
            let address = buffer.as_ptr().addr();
            assert!(allocation.contains(&address), "array bytes were copied");
            assert!(address + buffer.len() <= allocation.end);
        }
        for child in array.child_data() {
            verify_aliases(child, allocation);
        }
    }

    let fixed: ArrayRef = Arc::new(Int64Array::from(vec![Some(3), None, Some(7)]));
    let binary: ArrayRef = Arc::new(BinaryArray::from(vec![
        Some(&b"binary"[..]),
        None,
        Some(&b"cell"[..]),
    ]));
    let view: ArrayRef = Arc::new(StringViewArray::from(vec![
        Some("long text stored out of line"),
        None,
        Some("inline"),
    ]));
    let first_dictionary: ArrayRef = Arc::new(DictionaryArray::<Int32Type>::from_iter([
        Some("example"),
        None,
        Some("example"),
    ]));
    let second_dictionary: ArrayRef = Arc::new(DictionaryArray::<Int32Type>::from_iter([
        Some("first"),
        Some("second"),
        None,
    ]));
    let columns = vec![fixed, binary, view, first_dictionary, second_dictionary];
    let input = batch(
        columns
            .iter()
            .map(|column| Arc::new(Field::new("value", column.data_type().clone(), true)))
            .collect(),
        columns,
    );
    let mut observer = Observed::default();
    for count in [1, 2, 3, 5] {
        let input = input.project(&(0..count).collect::<Vec<_>>()).unwrap();
        let fields = input
            .schema()
            .fields()
            .iter()
            .map(|field| {
                if matches!(field.data_type(), DataType::Dictionary(..)) {
                    Arc::new(Field::new(field.name(), DataType::Utf8, true))
                } else {
                    Arc::clone(field)
                }
            })
            .collect::<Vec<_>>();
        let policies = (0..count)
            .map(|ordinal| {
                if ordinal >= 3 {
                    RepresentationPolicy::CanonicalOrInt32Utf8Dictionary
                } else {
                    RepresentationPolicy::Exact
                }
            })
            .collect::<Vec<_>>();
        let recipe = recipe(&fields, &policies, &mut observer);
        let wire = encode_unit(&recipe, &input, &mut observer).unwrap();
        let prefix = unit_alignment_prefix(&recipe);
        let backing = copy_unit(&wire, prefix);
        let output = decode_unit_from_aligned_backing(&recipe, &backing, &mut observer).unwrap();
        assert_eq!(output.columns(), input.columns());
        let start = backing.as_ptr().addr();
        for column in output.columns() {
            verify_aliases(&column.to_data(), &(start..start + backing.len()));
        }
        assert!(observer.copied_bodies.is_empty());

        let unaligned = copy_unit(&wire, prefix + 1);
        assert!(matches!(
            decode_unit_from_aligned_backing(&recipe, &unaligned, &mut observer),
            Err(CodecError::Invalid("Arrow unit IPC body is unaligned"))
        ));
    }
}
#[test]
fn utf8_view_recipe_uses_offsets32_dictionary_values_in_each_independent_unit() {
    use arrow::array::{Int32Array, LargeStringArray, StringViewArray};

    let policy = [RepresentationPolicy::CanonicalOrInt32Utf8Dictionary];
    let mut observer = Observed::default();
    let sender = recipe(
        &[Arc::new(Field::new("sender", DataType::Utf8View, true))],
        &policy,
        &mut observer,
    );
    let receiver = recipe(
        &[Arc::new(Field::new("receiver", DataType::Utf8View, true))],
        &policy,
        &mut observer,
    );
    let values = Arc::new(StringArray::from(vec![Some("Brighton Marina"), None]));
    let dictionary: ArrayRef = Arc::new(
        DictionaryArray::<Int32Type>::try_new(
            Int32Array::from(vec![Some(0), None, Some(1), Some(0)]),
            values,
        )
        .unwrap(),
    );
    let dictionary_input = batch(
        vec![Arc::new(Field::new(
            "local",
            dictionary.data_type().clone(),
            true,
        ))],
        vec![dictionary],
    );
    let dictionary_unit = encode_unit(&sender, &dictionary_input, &mut observer).unwrap();
    assert_eq!(dictionary_unit[36], 1);

    let plain_input = batch(
        vec![Arc::new(Field::new("local", DataType::Utf8View, true))],
        vec![Arc::new(StringViewArray::from(vec![
            Some("Björk Harbour"),
            None,
        ]))],
    );
    let plain_unit = encode_unit(&sender, &plain_input, &mut observer).unwrap();
    assert_eq!(plain_unit[36], 0);

    for (wire, original) in [
        (plain_unit, plain_input),
        (dictionary_unit, dictionary_input),
    ] {
        let output = decode_unit(&receiver, &wire, &mut Observed::default()).unwrap();
        assert_eq!(output.columns(), original.columns());
        assert_eq!(output.schema().field(0).name(), "receiver");
    }

    let wrong: ArrayRef = Arc::new(
        DictionaryArray::<Int32Type>::try_new(
            Int32Array::from(vec![0, 0]),
            Arc::new(LargeStringArray::from(vec!["wrong offsets"])),
        )
        .unwrap(),
    );
    let wrong_type_input = batch(
        vec![Arc::new(Field::new(
            "local",
            wrong.data_type().clone(),
            true,
        ))],
        vec![wrong],
    );
    assert!(matches!(
        encode_unit(&sender, &wrong_type_input, &mut observer),
        Err(CodecError::Invalid(_))
    ));
}

#[test]
fn exact_policy_refuses_runtime_dictionary_and_invalid_unit_tags() {
    let field = Arc::new(Field::new("s", DataType::Utf8, true));
    let mut observer = Observed::default();
    let recipe = exact(&[field], &mut observer);
    let dictionary = DictionaryArray::<Int32Type>::from_iter([Some("a")]);
    let input = batch(
        vec![Arc::new(Field::new(
            "local",
            dictionary.data_type().clone(),
            true,
        ))],
        vec![Arc::new(dictionary)],
    );
    assert!(matches!(
        encode_unit(&recipe, &input, &mut observer),
        Err(CodecError::Invalid(_))
    ));
    let plain = batch(
        vec![Arc::new(Field::new("local", DataType::Utf8, true))],
        vec![Arc::new(StringArray::from(vec!["plain"]))],
    );
    let mut wire = encode_unit(&recipe, &plain, &mut observer).unwrap();
    wire[36] = 1;
    assert!(matches!(
        decode_unit(&recipe, &wire, &mut observer),
        Err(CodecError::Invalid(_))
    ));
}
#[test]
fn nested_dictionary_ids_are_reconstructed_in_postorder() {
    let dictionary = Arc::new(DictionaryArray::<Int32Type>::from_iter([
        Some("a"),
        None,
        Some("b"),
    ])) as ArrayRef;
    let child = Arc::new(Field::new("inner", dictionary.data_type().clone(), true));
    let structure =
        Arc::new(StructArray::new(vec![child].into(), vec![dictionary], None)) as ArrayRef;
    let field = Arc::new(Field::new("root", structure.data_type().clone(), true));
    let mut observer = Observed::default();
    let recipe = exact(std::slice::from_ref(&field), &mut observer);
    let input = batch(vec![field], vec![structure]);
    let wire = encode_unit(&recipe, &input, &mut observer).unwrap();
    let output = decode_unit(&recipe, &wire, &mut observer).unwrap();
    assert_eq!(output.columns(), input.columns());
}
#[test]
fn sliced_struct_with_parent_null_round_trips() {
    let child = Arc::new(Field::new("value", DataType::Int64, true));
    let structure = StructArray::new(
        vec![child].into(),
        vec![Arc::new(Int64Array::from(vec![10, 20, 30, 40]))],
        Some(arrow::buffer::NullBuffer::from(vec![
            true, false, true, true,
        ])),
    )
    .slice(1, 2);
    let field = Arc::new(Field::new("r", structure.data_type().clone(), true));
    let mut observer = Observed::default();
    let recipe = exact(std::slice::from_ref(&field), &mut observer);
    let input = batch(vec![field], vec![Arc::new(structure)]);
    let wire = encode_unit(&recipe, &input, &mut observer).unwrap();
    assert_eq!(
        decode_unit(&recipe, &wire, &mut observer)
            .unwrap()
            .columns(),
        input.columns()
    );
}
#[test]
fn digest_trailing_message_and_geometry_mismatches_fail_before_array_decode() {
    let fields = vec![Arc::new(Field::new("n", DataType::Int64, true))];
    let mut observer = Observed::default();
    let recipe = exact(&fields, &mut observer);
    let input = batch(fields, vec![Arc::new(Int64Array::from(vec![1, 2]))]);
    let wire = encode_unit(&recipe, &input, &mut observer).unwrap();
    let mut wrong = wire.clone();
    wrong[4] ^= 1;
    assert!(decode_unit(&recipe, &wrong, &mut observer).is_err());
    assert_eq!(observer.decode_calls, 0);
    let mut trailing = wire.clone();
    trailing.extend_from_slice(&wire[37..]);
    assert!(decode_unit(&recipe, &trailing, &mut observer).is_err());
    assert_eq!(observer.decode_calls, 0);
    // Same frozen declaration but substitute an encoded two-field batch behind
    // its prefix; the geometry author must catch the extra nodes/buffers.
    let field = Arc::new(Field::new("v", DataType::Int64, true));
    let wider_recipe = exact(&[field.clone(), field.clone()], &mut observer);
    let wider = batch(
        vec![field.clone(), field],
        vec![
            Arc::new(Int64Array::from(vec![1, 2])),
            Arc::new(Int64Array::from(vec![3, 4])),
        ],
    );
    let wider_wire = encode_unit(&wider_recipe, &wider, &mut observer).unwrap();
    let mut malformed = wire[..37].to_vec();
    malformed.extend_from_slice(&wider_wire[38..]);
    assert!(matches!(
        decode_unit(&recipe, &malformed, &mut observer),
        Err(CodecError::Observer(Refusal::Geometry(_)))
    ));
    assert_eq!(observer.decode_calls, 0);
}

fn dictionary_unit(observer: &mut Observed) -> (BatchRecipe, Vec<u8>) {
    let recipe = recipe(
        &[Arc::new(Field::new("s", DataType::Utf8, true))],
        &[RepresentationPolicy::CanonicalOrInt32Utf8Dictionary],
        observer,
    );
    let dictionary = DictionaryArray::<Int32Type>::from_iter([Some("a"), None, Some("b")]);
    let input = batch(
        vec![Arc::new(Field::new(
            "local",
            dictionary.data_type().clone(),
            true,
        ))],
        vec![Arc::new(dictionary)],
    );
    let wire = encode_unit(&recipe, &input, observer).unwrap();
    (recipe, wire)
}

fn metadata_extent(wire: &[u8], offset: usize) -> usize {
    u32::from_le_bytes(wire[offset + 4..offset + 8].try_into().unwrap()) as usize
}

#[test]
fn each_message_metadata_is_verified_once_per_unit() {
    let mut sender = Observed::default();
    let (recipe, wire) = dictionary_unit(&mut sender);
    let header = 36 + recipe.schema().fields().len();
    let first = metadata_extent(&wire, header);
    let dictionary = arrow::ipc::root_as_message(&wire[header + 8..header + 8 + first]).unwrap();
    let second = header + 8 + first + dictionary.bodyLength() as usize;
    let mut receiver = Observed::default();
    decode_unit(&recipe, &wire, &mut receiver).unwrap();
    assert_eq!(receiver.decode_calls, 2);
    assert_eq!(
        receiver.metadata_bytes,
        first + metadata_extent(&wire, second)
    );
}

#[test]
fn a_damaged_record_batch_or_tail_never_decodes_the_leading_dictionary() {
    let mut sender = Observed::default();
    let (recipe, wire) = dictionary_unit(&mut sender);
    let mut trailing = wire.clone();
    trailing.push(0);
    for damaged in [&wire[..wire.len() - 1], &trailing] {
        let mut receiver = Observed::default();
        assert!(matches!(
            decode_unit(&recipe, damaged, &mut receiver),
            Err(CodecError::Invalid(_))
        ));
        assert_eq!(receiver.decode_calls, 0);
        assert!(receiver.copied_bodies.is_empty());
    }
}

#[test]
fn a_refused_message_index_stops_before_any_message_is_read() {
    let mut sender = Observed::default();
    let (recipe, wire) = dictionary_unit(&mut sender);
    let index = Layout::array::<crate::DecodeMessage<'_>>(1).unwrap();
    let mut receiver = Observed {
        refuse_layout: Some(index),
        ..Observed::default()
    };
    assert!(matches!(
        decode_unit(&recipe, &wire, &mut receiver),
        Err(CodecError::Observer(Refusal::Allocations))
    ));
    assert_eq!(receiver.metadata_bytes, 0);
    assert_eq!(receiver.decode_calls, 0);
    assert!(receiver.copied_bodies.is_empty());
}

#[test]
fn cancellation_and_alias_amplification_are_original_refusals() {
    let field = Arc::new(Field::new("x", DataType::Int64, true));
    let mut observer = Observed::default();
    let recipe = exact(&[field.clone(), field.clone()], &mut observer);
    let array = Arc::new(Int64Array::from(vec![1, 2, 3]));
    let weak = Arc::downgrade(&array);
    let one = array.get_buffer_memory_size();
    let input = batch(
        vec![field.clone(), field],
        vec![array.clone(), array.clone()],
    );
    drop(array);
    observer.max_source = Some(one);
    assert!(matches!(
        encode_unit(&recipe, &input, &mut observer),
        Err(CodecError::Observer(Refusal::SourceAmplification))
    ));
    observer.max_source = None;
    observer.cancel = true;
    assert!(matches!(
        encode_unit(&recipe, &input, &mut observer),
        Err(CodecError::Observer(Refusal::Cancelled))
    ));
    drop(input);
    assert!(weak.upgrade().is_none());
}
#[test]
fn depth_64_round_trips_and_65_is_rejected() {
    let mut array = Arc::new(Int64Array::from(vec![1])) as ArrayRef;
    for _ in 1..64 {
        let field = Arc::new(Field::new("n", array.data_type().clone(), true));
        array = Arc::new(StructArray::new(vec![field].into(), vec![array], None));
    }
    let field = Arc::new(Field::new("root", array.data_type().clone(), true));
    let mut observer = Observed::default();
    let recipe = exact(std::slice::from_ref(&field), &mut observer);
    let input = batch(vec![field.clone()], vec![array]);
    let wire = encode_unit(&recipe, &input, &mut observer).unwrap();
    assert_eq!(
        decode_unit(&recipe, &wire, &mut observer)
            .unwrap()
            .columns(),
        input.columns()
    );
    let deeper = Arc::new(Field::new(
        "root",
        DataType::Struct(vec![field].into()),
        true,
    ));
    let value = FunctionValueType::new(DataType::Int64, true);
    assert!(matches!(
        BatchRecipe::try_new(
            &[RecipeField {
                field: &deeper,
                value_type: &value,
                representation: RepresentationPolicy::Exact,
                nullability: CarrierNullabilityPolicy::Exact,
            }],
            &mut observer
        ),
        Err(CodecError::ValueType(ValueTypeError::TooDeep))
    ));
}

#[test]
fn logical_depth_64_maps_keep_entries_and_key_nodes() {
    use arrow::array::{Int32Array, MapArray};
    use arrow::buffer::OffsetBuffer;
    let mut array = Arc::new(Int64Array::from(vec![17])) as ArrayRef;
    for _ in 1..64 {
        let entries = StructArray::new(
            vec![
                Field::new("key", DataType::Int32, false),
                Field::new("value", array.data_type().clone(), true),
            ]
            .into(),
            vec![Arc::new(Int32Array::from(vec![1])), array],
            None,
        );
        let field = Arc::new(Field::new("entries", entries.data_type().clone(), false));
        array = Arc::new(MapArray::new(
            field,
            OffsetBuffer::from_lengths([1]),
            entries,
            None,
            false,
        ));
    }
    let field = Arc::new(Field::new("root", array.data_type().clone(), true));
    let mut observer = Observed::default();
    let recipe = exact(std::slice::from_ref(&field), &mut observer);
    let input = batch(vec![field], vec![array]);
    let wire = encode_unit(&recipe, &input, &mut observer).unwrap();
    let output = decode_unit(&recipe, &wire, &mut observer).unwrap();
    assert_eq!(input.columns(), output.columns());
    let mut nodes = 0;
    novarocks_scalar_types::validate_arrow_layout_structure_with_profile_observed::<Refusal>(
        output.column(0).data_type(),
        novarocks_scalar_types::ArrowTypeProfile::Value,
        |visit| {
            nodes += usize::from(matches!(
                visit,
                novarocks_scalar_types::ValueTypeVisit::TypeNode(_)
            ));
            Ok(())
        },
    )
    .unwrap();
    assert_eq!(
        nodes, 190,
        "Map key leaves and entries scaffolds remain real nodes"
    );
}

#[test]
fn prepared_carrier_cannot_change_declared_domain_parameters_or_child_identity() {
    let value = FunctionValueType::new(
        DataType::Struct(
            vec![Arc::new(Field::new(
                "child",
                DataType::Decimal128(20, 4),
                false,
            ))]
            .into(),
        ),
        true,
    );
    for (physical, accepted) in [
        (
            DataType::Struct(
                vec![Arc::new(Field::new(
                    "child",
                    DataType::Decimal128(20, 4),
                    true,
                ))]
                .into(),
            ),
            true,
        ),
        (
            DataType::Struct(
                vec![Arc::new(Field::new(
                    "renamed",
                    DataType::Decimal128(20, 4),
                    true,
                ))]
                .into(),
            ),
            false,
        ),
        (
            DataType::Struct(
                vec![Arc::new(Field::new(
                    "child",
                    DataType::Decimal128(20, 3),
                    true,
                ))]
                .into(),
            ),
            false,
        ),
    ] {
        let field = Arc::new(Field::new("root", physical, true));
        let result = BatchRecipe::try_new(
            &[RecipeField {
                field: &field,
                value_type: &value,
                representation: RepresentationPolicy::Exact,
                nullability: CarrierNullabilityPolicy::Permissive,
            }],
            &mut Observed::default(),
        );
        assert_eq!(result.is_ok(), accepted);
    }
}

// The original Buffer allocation is observed directly, including independent
// ArrayRef aliases; an encoder/decoder return alone is not its actual exit.
#[test]
fn decoded_body_lives_until_the_last_array_alias_really_exits() {
    let field = Arc::new(Field::new("n", DataType::Int64, false));
    let input = batch(
        vec![field.clone()],
        vec![Arc::new(Int64Array::from(vec![7, 11]))],
    );
    let mut sender = Observed::default();
    let recipe = exact(&[field], &mut sender);
    let wire = encode_unit(&recipe, &input, &mut sender).unwrap();
    let mut receiver = Observed::default();
    let decoded = decode_unit(&recipe, &wire, &mut receiver).unwrap();
    assert_eq!(receiver.copied_bodies.len(), 1);
    assert!(receiver.copied_bodies[0].strong_count() > 1);
    let alias = decoded.column(0).clone();
    drop(decoded);
    assert!(receiver.copied_bodies[0].strong_count() > 1);
    assert_eq!(
        alias
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(1),
        11
    );
    drop(alias);
    assert_eq!(receiver.copied_bodies[0].strong_count(), 1);
}

#[test]
fn cancellation_after_body_creation_releases_the_actual_decode_buffer() {
    let field = Arc::new(Field::new("n", DataType::Int64, false));
    let input = batch(
        vec![field.clone()],
        vec![Arc::new(Int64Array::from(vec![7]))],
    );
    let mut sender = Observed::default();
    let recipe = exact(&[field], &mut sender);
    let wire = encode_unit(&recipe, &input, &mut sender).unwrap();
    let mut receiver = Observed {
        cancel_after_body: true,
        ..Observed::default()
    };
    assert!(matches!(
        decode_unit(&recipe, &wire, &mut receiver),
        Err(CodecError::Observer(Refusal::Cancelled))
    ));
    assert_eq!(receiver.decode_calls, 0);
    assert_eq!(receiver.copied_bodies.len(), 1);
    assert_eq!(receiver.copied_bodies[0].strong_count(), 1);
}
