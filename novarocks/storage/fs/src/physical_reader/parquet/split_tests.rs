// SPDX-License-Identifier: Apache-2.0

//! Inspect the normalized private footer before range planning and page decoding.
use super::*;
use parquet::file::metadata::{ColumnChunkMetaData, FileMetaData};
use parquet::schema::{parser::parse_message_type, types::SchemaDescriptor};

fn footer(data: i64, dict: Option<i64>) -> ParquetMetaData {
    let schema = Arc::new(SchemaDescriptor::new(Arc::new(
        parse_message_type("message sample { REQUIRED INT64 id; REQUIRED INT64 value; }").unwrap(),
    )));
    let chunks = [(data, dict), (230, Some(-1))]
        .into_iter()
        .enumerate()
        .map(|(i, (start, dict))| {
            ColumnChunkMetaData::builder(schema.column(i))
                .set_data_page_offset(start)
                .set_dictionary_page_offset(dict)
                .set_total_compressed_size(40)
                .build()
                .unwrap()
        })
        .collect();
    let row = RowGroupMetaData::builder(schema.clone())
        .set_column_metadata(chunks)
        .set_num_rows(3)
        .build()
        .unwrap();
    ParquetMetaData::new(FileMetaData::new(1, 3, None, None, schema, None), vec![row])
}
#[test]
fn first_physical_chunk_controls_both_range_consumers() {
    for (dict, start) in [
        (None, 150),
        (Some(-1), 150),
        (Some(0), 150),
        (Some(80), 80),
        (Some(100), 100),
        (Some(150), 150),
        (Some(180), 150),
    ] {
        let m = normalize_chunks(footer(150, dict), 400).unwrap();
        assert_eq!(m.row_group(0).column(0).byte_range(), (start, 40));
        assert_eq!(m.row_group(0).column(1).byte_range(), (230, 40));
        for boundary in [100, start, start + 1] {
            for (offset, len, owner) in [
                (0, boundary, start < boundary),
                (boundary, 300 - boundary, start >= boundary),
                (300, 100, false),
            ] {
                let range = FileReadRange::bounded(offset, len).unwrap();
                let expected = if owner { vec![0] } else { vec![] };
                assert_eq!(row_groups_in_range(&m, range).unwrap(), expected);
                assert_eq!(
                    select_row_groups(&m, range, None, &[])
                        .unwrap()
                        .iter()
                        .map(|g| g.ordinal)
                        .collect::<Vec<_>>(),
                    expected
                );
            }
        }
    }
}
#[test]
fn unusable_data_offsets_fail_before_chunk_access() {
    for data in [-1, 0, 400] {
        assert!(normalize_chunks(footer(data, None), 400).is_err());
    }
}
