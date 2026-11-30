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

//! Iceberg/Parquet VARIANT physical wire conversion.

use arrow::array::{Array, ArrayRef, BinaryArray, BinaryViewArray, LargeBinaryArray, StructArray};
use arrow::error::ArrowError;
use novarocks_failure_contract::{FailureClass, FailureProjection, RepresentationBoundary};
use novarocks_spi::connector::{ConnectorError, ConnectorErrorKind};
use novarocks_value_arrays::{
    ByteLayout, ValueError, ValueFailure,
    build::{ValueBuilder, WriteFailure},
    variant::{VariantError, VariantRef, envelope_size},
};
use parquet::variant::{VariantArray, unshred_variant};

fn binary_value_at_any(array: &ArrayRef, row: usize) -> Result<Option<&[u8]>, ConnectorError> {
    if array.is_null(row) {
        return Ok(None);
    }
    if let Some(array) = array.as_any().downcast_ref::<BinaryArray>() {
        return Ok(Some(array.value(row)));
    }
    if let Some(array) = array.as_any().downcast_ref::<LargeBinaryArray>() {
        return Ok(Some(array.value(row)));
    }
    if let Some(array) = array.as_any().downcast_ref::<BinaryViewArray>() {
        return Ok(Some(array.value(row)));
    }
    Err(corrupt(format!(
        "expected a binary array for variant metadata/value, got {:?}",
        array.data_type()
    )))
}

/// Collapse an unshredded or shredded Parquet VARIANT struct into NovaRocks'
/// canonical `[size:u32 LE | metadata | value]` LargeBinary representation.
pub fn collapse_variant_struct_to_largebinary(
    source_array: &ArrayRef,
    column_name: &str,
    check_active: &mut dyn FnMut() -> Result<(), ConnectorError>,
) -> Result<ArrayRef, ConnectorError> {
    check_active()?;
    let struct_array = source_array
        .as_any()
        .downcast_ref::<StructArray>()
        .ok_or_else(|| {
            corrupt(format!(
                "expected StructArray for variant column `{column_name}`"
            ))
        })?;
    let has_typed_value = struct_array
        .fields()
        .iter()
        .any(|field| field.name() == "typed_value");

    let unshredded_holder;
    let (metadata_column, value_column): (ArrayRef, ArrayRef) = if has_typed_value {
        let variant = VariantArray::try_new(source_array.as_ref())
            .map_err(|error| shredded_failure(column_name, "invalid shredded layout", error))?;
        unshredded_holder = unshred_variant(&variant)
            .map_err(|error| shredded_failure(column_name, "unshred failed", error))?;
        (
            unshredded_holder.metadata_column().clone(),
            unshredded_holder.value_column().clone(),
        )
    } else {
        let mut metadata_index = None;
        let mut value_index = None;
        for (index, field) in struct_array.fields().iter().enumerate() {
            match field.name().as_str() {
                "metadata" => metadata_index = Some(index),
                "value" => value_index = Some(index),
                _ => {}
            }
        }
        let metadata_index = metadata_index.ok_or_else(|| {
            corrupt(format!(
                "variant column `{column_name}`: struct missing metadata field"
            ))
        })?;
        let value_index = value_index.ok_or_else(|| {
            corrupt(format!(
                "variant column `{column_name}`: struct missing value field"
            ))
        })?;
        (
            struct_array.column(metadata_index).clone(),
            struct_array.column(value_index).clone(),
        )
    };

    let row_value = |row| -> Result<Option<VariantRef<'_>>, ConnectorError> {
        if struct_array.is_null(row) {
            return Ok(None);
        }
        let metadata = binary_value_at_any(&metadata_column, row)?;
        let value = binary_value_at_any(&value_column, row)?;
        let (Some(metadata), Some(value)) = (metadata, value) else {
            return Err(corrupt(format!(
                "variant column `{column_name}` row {row}: missing metadata/value bytes"
            )));
        };
        VariantRef::from_parts(metadata, value)
            .map(Some)
            .map_err(|error| {
                format_failure(error).map_message(|message| {
                    format!("variant column `{column_name}` row {row}: {message}")
                })
            })
    };
    let mut total = 0_usize;
    for row in 0..struct_array.len() {
        check_active()?;
        if let Some(value) = row_value(row)? {
            let width = envelope_size(
                value.dictionary().bytes().len(),
                value.value().bytes().len(),
            )
            .map_err(format_failure)?;
            total = total.checked_add(width).ok_or_else(|| {
                construction_failure(ValueError::Representation(
                    ByteLayout::LargeBinary.representation(
                        RepresentationBoundary::SingleOutput,
                        None,
                        Some(ByteLayout::LargeBinary.extent_limit()),
                        Some(row as u64),
                    ),
                ))
            })?;
        }
    }
    let mut builder = ValueBuilder::new(ByteLayout::LargeBinary);
    let mut growth = |_| Ok(());
    let mut work = |_| check_active();
    builder
        .reserve_planned_observed(struct_array.len(), total, 0, &mut growth, &mut work)
        .map_err(value_failure)?;
    for row in 0..struct_array.len() {
        work(0)?;
        let mut writer = builder.begin_row();
        if let Some(value) = row_value(row)? {
            // The layout already reserves the final backing. Write directly
            // into it and keep the file's stop checks on segmented copies.
            let parts = value.envelope().map_err(format_failure)?;
            for part in parts.segments() {
                writer
                    .write_bytes(part, &mut growth, &mut work)
                    .map_err(write_failure)?;
            }
            writer
                .commit(&mut growth, &mut work)
                .map_err(write_failure)?;
        } else {
            writer
                .commit_null(&mut growth, &mut work)
                .map_err(write_failure)?;
        }
    }
    let output = builder
        .finish_observed(&mut growth, &mut work)
        .map_err(value_failure)?;
    Ok(output.array)
}

fn corrupt(message: String) -> ConnectorError {
    ConnectorError::new(ConnectorErrorKind::CorruptData, message)
}

fn shredded_failure(column: &str, action: &str, source: ArrowError) -> ConnectorError {
    let error = match source {
        ArrowError::OffsetOverflowError(_) | ArrowError::MemoryError(_) => {
            construction_failure(ValueError::Arrow(source))
        }
        _ => corrupt(source.to_string()),
    };
    error.map_message(|message| format!("variant column `{column}`: {action}: {message}"))
}

fn format_failure(error: VariantError) -> ConnectorError {
    let kind = match error {
        VariantError::EnvelopeSize { .. } => ConnectorErrorKind::ResourceExhausted,
        _ => ConnectorErrorKind::CorruptData,
    };
    ConnectorError::from_domain(kind, error)
}

fn construction_failure(error: ValueError) -> ConnectorError {
    let kind = match error.failure_fact().class() {
        FailureClass::Resource | FailureClass::Representation => {
            ConnectorErrorKind::ResourceExhausted
        }
        _ => ConnectorErrorKind::Internal,
    };
    ConnectorError::from_domain(kind, error)
}

fn value_failure(error: ValueFailure<ConnectorError>) -> ConnectorError {
    match error {
        ValueFailure::Caller(error) => error,
        ValueFailure::Value(error) => construction_failure(error),
    }
}

fn write_failure(error: WriteFailure<ConnectorError>) -> ConnectorError {
    match error {
        WriteFailure::Full => ConnectorError::new(
            ConnectorErrorKind::Internal,
            "Iceberg Variant output exceeded its checked layout",
        ),
        WriteFailure::Failure(error) => value_failure(error),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{RecordBatch, StringArray};
    use arrow::datatypes::{DataType, Field, Schema};
    use novarocks_value_arrays::variant::{Primitive, ValueKind};
    use parquet::variant::{ShreddedSchemaBuilder, json_to_variant, shred_variant};
    use std::sync::Arc;
    fn collapse_fn(source: &ArrayRef, name: &str) -> Result<ArrayRef, ConnectorError> {
        collapse_variant_struct_to_largebinary(source, name, &mut || Ok(()))
    }

    fn variant_struct_from_json(shredded: bool, rows: Vec<Option<&str>>) -> ArrayRef {
        let json: ArrayRef = Arc::new(StringArray::from(rows));
        let unshredded = json_to_variant(&json).expect("json_to_variant");
        let variant = if shredded {
            let shred_type = ShreddedSchemaBuilder::new()
                .with_path("a", &DataType::Int64)
                .expect("with_path")
                .build();
            shred_variant(&unshredded, &shred_type).expect("shred_variant")
        } else {
            unshredded
        };
        Arc::new(variant.into_inner()) as ArrayRef
    }

    /// Build the canonical 5-row test column from JSON, optionally shredded
    /// on path `a` as Int64. Rows: shredded int, shredded int, missing `a`,
    /// wrong-typed `a`, SQL NULL.
    fn test_variant_struct(shredded: bool) -> ArrayRef {
        variant_struct_from_json(
            shredded,
            vec![
                Some(r#"{"a": 1, "b": "x"}"#),
                Some(r#"{"a": 99, "b": "y"}"#),
                Some(r#"{"b": "no-a"}"#),
                Some(r#"{"a": "not-an-int"}"#),
                None,
            ],
        )
    }

    fn get_a_primitive(serialized: &[u8]) -> Option<Primitive<'_>> {
        let value = VariantRef::from_serialized(serialized).ok()?;
        let field = value
            .field_observed("a", |_| Ok::<(), VariantError>(()))
            .ok()??;
        match field.value().kind() {
            ValueKind::Primitive(primitive) => Some(primitive),
            _ => None,
        }
    }

    fn get_a_int(serialized: &[u8]) -> Option<i64> {
        match get_a_primitive(serialized)? {
            Primitive::Int8(value) => Some(i64::from(value)),
            Primitive::Int16(value) => Some(i64::from(value)),
            Primitive::Int32(value) => Some(i64::from(value)),
            Primitive::Int64(value) => Some(value),
            _ => None,
        }
    }

    fn get_a_str(serialized: &[u8]) -> Option<String> {
        let result = get_a_primitive(serialized)?.as_text().ok()??;
        Some(result.to_owned())
    }

    #[test]
    fn collapse_unshredded_struct_round_trips() {
        let col = test_variant_struct(false);
        let out = collapse_fn(&col, "v").expect("collapse");
        let out = out
            .as_any()
            .downcast_ref::<LargeBinaryArray>()
            .expect("LargeBinary");
        assert_eq!(out.len(), 5);
        assert_eq!(get_a_int(out.value(0)), Some(1));
        assert_eq!(get_a_int(out.value(1)), Some(99));
        assert_eq!(get_a_int(out.value(2)), None); // `a` missing
        assert!(
            !out.is_null(3),
            "row 3 (wrong-typed a) round-trips without error"
        );
        assert!(out.is_null(4)); // SQL NULL preserved
    }

    #[test]
    fn collapse_shredded_struct_matches_unshredded() {
        let shredded = collapse_fn(&test_variant_struct(true), "v").expect("collapse shredded");
        let plain = collapse_fn(&test_variant_struct(false), "v").expect("collapse plain");
        let shredded = shredded
            .as_any()
            .downcast_ref::<LargeBinaryArray>()
            .unwrap();
        let plain = plain.as_any().downcast_ref::<LargeBinaryArray>().unwrap();
        for row in 0..5 {
            assert_eq!(
                shredded.is_null(row),
                plain.is_null(row),
                "row {row} nullness"
            );
            if shredded.is_null(row) {
                continue;
            }
            // Byte-equality is NOT required (field order inside the rebuilt
            // object may differ); semantic equality on every field is.
            assert_eq!(
                get_a_int(shredded.value(row)),
                get_a_int(plain.value(row)),
                "row {row} $.a"
            );
        }
        // Row 3: `$.a` is a wrong-typed string ("not-an-int").  The int extractor
        // returns None for both paths (not a regression signal on its own).  These
        // three guards verify the *string* value actually survives the shredded
        // round-trip identically, catching any drop or corruption of that field.
        assert!(
            !shredded.is_null(3) && !plain.is_null(3),
            "row 3 present in both"
        );
        assert_eq!(
            get_a_str(shredded.value(3)),
            get_a_str(plain.value(3)),
            "row 3 $.a string preserved across shredded round-trip"
        );
        assert!(
            get_a_str(plain.value(3)).is_some(),
            "row 3 $.a should be a non-null string"
        );
    }

    #[test]
    fn collapse_preserves_wide_values_and_the_original_stop() {
        use arrow::datatypes::Fields;
        use novarocks_value_arrays::variant::EMPTY_METADATA;

        let width = 18_000_000_u32;
        let mut encoded = vec![16 << 2];
        encoded.extend_from_slice(&width.to_le_bytes());
        encoded.resize(5 + width as usize, b'a');
        let metadata: ArrayRef = Arc::new(BinaryArray::from_vec(vec![&EMPTY_METADATA]));
        let value: ArrayRef = Arc::new(BinaryArray::from_vec(vec![encoded.as_slice()]));
        let fields = Fields::from(vec![
            Field::new("metadata", DataType::Binary, false),
            Field::new("value", DataType::Binary, false),
        ]);
        let input: ArrayRef = Arc::new(StructArray::new(fields, vec![metadata, value], None));

        let output = collapse_fn(&input, "v").unwrap();
        let output = output.as_any().downcast_ref::<LargeBinaryArray>().unwrap();
        let root = VariantRef::from_serialized(output.value(0)).unwrap();
        let novarocks_value_arrays::variant::ValueKind::Primitive(text) = root.value().kind()
        else {
            panic!("expected a string");
        };
        assert_eq!(text.as_text().unwrap().unwrap().len(), width as usize);

        let expected = ConnectorError::observed_cancellation("original file stop");
        let mut checked = 0;
        let error = collapse_variant_struct_to_largebinary(&input, "v", &mut || {
            checked += 1;
            if checked >= 4 {
                Err(expected.clone())
            } else {
                Ok(())
            }
        })
        .unwrap_err();
        assert_eq!(error, expected);
    }

    #[test]
    fn collapse_keeps_format_and_representation_facts_distinct() {
        use novarocks_value_arrays::variant::MAX_PAYLOAD;

        let error = format_failure(VariantError::Invalid("truncated object"));
        assert_eq!(error.kind(), ConnectorErrorKind::CorruptData);
        assert_eq!(error.failure_fact().class(), FailureClass::Data);

        let size = envelope_size(MAX_PAYLOAD as usize, 1).unwrap_err();
        let expected = size.failure_fact();
        let error = format_failure(size);
        assert_eq!(error.failure_fact(), expected);
        assert_eq!(expected.class(), FailureClass::Representation);
        assert_eq!(
            expected.representation().unwrap().required,
            Some(MAX_PAYLOAD + 1)
        );
        let memory = ArrowError::MemoryError("allocation refused".into());
        let error = shredded_failure("v", "unshred failed", memory);
        assert_eq!(error.kind(), ConnectorErrorKind::ResourceExhausted);
        assert_eq!(error.failure_fact().class(), FailureClass::Resource);
    }

    #[test]
    fn collapse_rejects_missing_bytes_instead_of_silent_null() {
        use arrow::array::BinaryArray;
        use arrow::buffer::NullBuffer;
        use arrow::datatypes::{Field, Fields};
        // metadata present, value NULL, no typed_value: previously this row
        // silently became variant-null; it must now be a hard error.
        let metadata: ArrayRef = Arc::new(BinaryArray::from_opt_vec(vec![Some(&[0x01u8][..])]));
        let value: ArrayRef = Arc::new(BinaryArray::from_opt_vec(vec![None]));
        let fields = Fields::from(vec![
            Field::new("metadata", DataType::Binary, false),
            Field::new("value", DataType::Binary, true),
        ]);
        let struct_arr: ArrayRef = Arc::new(StructArray::new(
            fields,
            vec![metadata, value],
            None::<NullBuffer>,
        ));
        let err = collapse_fn(&struct_arr, "v").expect_err("must fail fast");
        assert!(err.message().contains("v"), "error names the column: {err}");
        assert!(
            err.message().contains("missing metadata/value"),
            "error says what is wrong: {err}"
        );
    }

    #[test]
    fn shredded_parquet_file_round_trips_to_engine_form() {
        use parquet::arrow::ArrowWriter;
        use parquet::arrow::arrow_reader::{ArrowReaderOptions, ParquetRecordBatchReaderBuilder};
        use std::collections::HashMap;
        use std::fs::File;

        let inner = test_variant_struct(true);
        let mut md = HashMap::new();
        md.insert(
            "ARROW:extension:name".to_string(),
            "arrow.parquet.variant".to_string(),
        );
        md.insert("ARROW:extension:metadata".to_string(), String::new());
        md.insert("PARQUET:field_id".to_string(), "2".to_string());
        let field = Field::new("v", inner.data_type().clone(), true).with_metadata(md);
        let schema = Arc::new(Schema::new(vec![field]));
        let batch = RecordBatch::try_new(schema.clone(), vec![inner]).expect("batch");

        let dir = std::env::temp_dir().join(format!(
            "nova_variant_read_test_{}_{}",
            std::process::id(),
            std::thread::current().name().unwrap_or("t").len()
        ));
        std::fs::create_dir_all(&dir).expect("mkdir");
        let path = dir.join("shredded.parquet");
        {
            let f = File::create(&path).expect("create");
            let mut w = ArrowWriter::try_new(f, schema, None).expect("writer");
            w.write(&batch).expect("write");
            w.close().expect("close");
        }

        let opts = ArrowReaderOptions::new().with_skip_arrow_metadata(true);
        let builder = ParquetRecordBatchReaderBuilder::try_new_with_options(
            File::open(&path).expect("open"),
            opts,
        )
        .expect("builder");
        let mut reader = builder.build().expect("build");
        let read_batch = reader.next().expect("one batch").expect("batch ok");

        // The file's variant column comes back as the shredded struct; the
        // engine conversion must reconstruct full variant rows from it.
        let out = collapse_fn(read_batch.column(0), "v").expect("convert from file");
        let col = out.as_any().downcast_ref::<LargeBinaryArray>().unwrap();
        assert_eq!(col.len(), 5);
        assert_eq!(get_a_int(col.value(0)), Some(1));
        assert_eq!(get_a_int(col.value(1)), Some(99));
        assert_eq!(get_a_int(col.value(2)), None);
        assert!(col.is_null(4));

        let _ = std::fs::remove_dir_all(&dir);
    }
}
