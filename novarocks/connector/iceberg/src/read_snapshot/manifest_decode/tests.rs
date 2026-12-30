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

use super::*;
use crate::iceberg::spec::{
    DataContentType, NestedField, PartitionSpec, SortOrder, Struct, TableMetadataBuilder,
};
use crate::iceberg::table::Table;
use crate::read_snapshot::{
    ObservationSource, build_read_snapshot_at_from,
    tests::{file, table_with_manifests},
};
use novarocks_connector_types::ConnectorErrorKind;
use std::collections::HashMap;
use std::sync::Arc;

type Bounds = (Vec<(i32, Datum)>, Vec<(i32, Datum)>);

async fn fixture(ty: PrimitiveType, manifests: Vec<Vec<Bounds>>) -> Table {
    let schema = Schema::builder()
        .with_fields([
            Arc::new(NestedField::optional(1, "ts", ty.into())),
            Arc::new(NestedField::optional(2, "other", PrimitiveType::Int.into())),
        ])
        .build()
        .unwrap();
    let metadata = TableMetadataBuilder::new(
        schema,
        PartitionSpec::unpartition_spec().into_unbound(),
        SortOrder::unsorted_order(),
        "memory:///table".into(),
        FormatVersion::V3,
        HashMap::new(),
    )
    .unwrap()
    .build()
    .unwrap()
    .metadata;
    let manifests = manifests
        .into_iter()
        .enumerate()
        .map(|(i, rows)| {
            (
                0,
                rows.into_iter()
                    .enumerate()
                    .map(|(j, (lower, upper))| {
                        (
                            file(
                                &format!("memory:///{i}-{j}.parquet"),
                                DataContentType::Data,
                                Struct::empty(),
                            )
                            .lower_bounds(lower.into_iter().collect())
                            .upper_bounds(upper.into_iter().collect())
                            .build()
                            .unwrap(),
                            5,
                        )
                    })
                    .collect(),
            )
        })
        .collect();
    table_with_manifests(metadata, manifests, None).await
}

async fn bytes(table: &Table) -> Vec<u8> {
    table
        .file_io()
        .new_input("memory:///manifest-0.avro")
        .unwrap()
        .read()
        .await
        .unwrap()
        .to_vec()
}

#[tokio::test]
async fn only_v3_unzoned_rewritten_date_bounds_are_a_reader_limitation() {
    for ty in [PrimitiveType::Timestamp, PrimitiveType::TimestampNs] {
        for (low, high) in [(true, false), (false, true), (true, true)] {
            let old = || vec![(1, Datum::date(-1))];
            let table = fixture(
                ty.clone(),
                vec![vec![(
                    if low { old() } else { vec![] },
                    if high { old() } else { vec![] },
                )]],
            )
            .await;
            let bytes = bytes(&table).await;
            let error = parse(&bytes, FormatVersion::V3).unwrap_err();
            assert_eq!(error.kind(), ErrorKind::FeatureUnsupported);
            assert!(
                error
                    .source()
                    .unwrap()
                    .source()
                    .unwrap()
                    .is::<TryFromSliceError>()
            );
            assert_eq!(
                parse(&bytes, FormatVersion::V2).unwrap_err().kind(),
                ErrorKind::DataInvalid
            );
            let error = build_read_snapshot_at_from(&table, 77, ObservationSource::Control(None))
                .await
                .err()
                .unwrap();
            assert_eq!(error.kind(), ConnectorErrorKind::Unsupported);
        }
        let table = fixture(
            ty,
            vec![vec![
                (vec![], vec![]),
                (vec![(1, Datum::timestamp_micros(-1))], vec![]),
            ]],
        )
        .await;
        assert_eq!(
            parse(&bytes(&table).await, FormatVersion::V3)
                .unwrap()
                .entries()
                .len(),
            2
        );
    }
    for ty in [
        PrimitiveType::Date,
        PrimitiveType::Timestamptz,
        PrimitiveType::TimestamptzNs,
    ] {
        let table = fixture(ty.clone(), vec![vec![(vec![(1, Datum::date(0))], vec![])]]).await;
        let result = parse(&bytes(&table).await, FormatVersion::V3);
        if ty == PrimitiveType::Date {
            result.unwrap();
        } else {
            assert_eq!(result.unwrap_err().kind(), ErrorKind::DataInvalid);
        }
    }
}

#[tokio::test]
async fn respect_first_error_across_bounds_entries_and_manifests() {
    let bad = vec![(2, Datum::binary([1, 2]))];
    let old = vec![(1, Datum::date(-1))];
    for (first, second, expected) in [
        (bad.clone(), old.clone(), ErrorKind::DataInvalid),
        (old.clone(), bad.clone(), ErrorKind::FeatureUnsupported),
    ] {
        for rows in [
            vec![(first.clone(), second.clone())],
            vec![(vec![], first.clone()), (second.clone(), vec![])],
        ] {
            let table = fixture(PrimitiveType::Timestamp, vec![rows]).await;
            assert_eq!(
                parse(&bytes(&table).await, FormatVersion::V3)
                    .unwrap_err()
                    .kind(),
                expected
            );
        }
        let table = fixture(
            PrimitiveType::Timestamp,
            vec![vec![(first, vec![])], vec![(second, vec![])]],
        )
        .await;
        let error = build_read_snapshot_at_from(&table, 77, ObservationSource::Control(None))
            .await
            .err()
            .unwrap();
        assert_eq!(
            error.kind() == ConnectorErrorKind::Unsupported,
            expected == ErrorKind::FeatureUnsupported
        );
    }
}

#[tokio::test]
async fn first_bad_value_in_the_same_avro_array_owns_the_error() {
    let table = fixture(
        PrimitiveType::Timestamp,
        vec![vec![(
            vec![(1, Datum::date(0)), (2, Datum::binary([7]))],
            vec![],
        )]],
    )
    .await;
    let bytes = bytes(&table).await;
    let mut reader = Reader::new(bytes.as_slice()).unwrap();
    let mut entry = reader.next().unwrap().unwrap();
    let Value::Record(ref mut row) = entry else {
        panic!()
    };
    let Value::Record(data) = &mut row.iter_mut().find(|v| v.0 == "data_file").unwrap().1 else {
        panic!()
    };
    let Value::Union(_, bounds) = &mut data.iter_mut().find(|v| v.0 == "lower_bounds").unwrap().1
    else {
        panic!()
    };
    let Value::Array(items) = bounds.as_mut() else {
        panic!()
    };
    items.reverse();
    let mut writer = apache_avro::Writer::new(reader.writer_schema(), Vec::new());
    for (name, value) in reader.user_metadata() {
        writer
            .add_user_metadata(name.clone(), value.clone())
            .unwrap();
    }
    writer.append(entry).unwrap();
    let reversed = writer.into_inner().unwrap();
    let kinds = [bytes.as_slice(), reversed.as_slice()]
        .map(|input| parse(input, FormatVersion::V3).unwrap_err().kind());
    assert!(kinds.contains(&ErrorKind::FeatureUnsupported));
    assert!(kinds.contains(&ErrorKind::DataInvalid));
}
