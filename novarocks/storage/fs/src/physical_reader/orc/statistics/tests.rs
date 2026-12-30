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

use std::sync::Arc;

use novarocks_connector_types::{Bound, ConnectorValue, Range, ValueSet};
use orc_rust::{
    proto::{BucketStatistics, IntegerStatistics, StripeStatistics},
    reader::metadata::read_metadata,
};

use super::*;
use crate::{FileCancellation, TokioFileIoRuntime, TokioFileIoSpawner};

fn integer(minimum: Option<i64>, maximum: Option<i64>) -> ColumnStatistics {
    ColumnStatistics {
        int_statistics: Some(IntegerStatistics {
            minimum,
            maximum,
            sum: None,
        }),
        ..Default::default()
    }
}

fn interval(low: Bound, high: Bound) -> Domain {
    let range = Range::try_new(Type::Integer, low, high).unwrap();
    Domain::new(
        ValueSet::of_ranges(Type::Integer, vec![range]).unwrap(),
        false,
    )
}

#[test]
fn missing_bounds_stay_open_and_present_bounds_are_inclusive() {
    use Bound::{Exclusive, Inclusive, Unbounded};
    use ConnectorValue::Integer;
    let upper = Evidence::extract(Some(&integer(None, Some(12))));
    assert!(
        !upper
            .excludes(&interval(Inclusive(Integer(12)), Unbounded), 2)
            .unwrap()
    );
    assert!(
        upper
            .excludes(&interval(Exclusive(Integer(12)), Unbounded), 2)
            .unwrap()
    );
    let negative = interval(Unbounded, Exclusive(Integer(0)));
    assert!(!upper.excludes(&negative, 2).unwrap());
    assert!(!Evidence::extract(None).excludes(&negative, 2).unwrap());
    let zero = Evidence::extract(Some(&integer(Some(0), None)));
    assert!(zero.excludes(&negative, 2).unwrap());

    let wide = Evidence::extract(Some(&integer(Some(i64::MIN), Some(12))));
    assert!(!wide.excludes(&negative, 2).unwrap());
    assert!(
        wide.excludes(&interval(Exclusive(Integer(12)), Unbounded), 2)
            .unwrap()
    );
    let exact = Evidence::extract(Some(&integer(Some(i64::MAX), Some(i64::MAX))));
    assert!(
        exact
            .excludes(
                &Domain::single_value(ConnectorValue::BigInt(i64::MAX - 1)).unwrap(),
                2
            )
            .unwrap()
    );
    assert!(!exact.excludes(&negative, 2).unwrap());
}

fn boolean(non_null: Option<u64>, bucket: Option<Vec<u64>>) -> Evidence {
    Evidence::extract(Some(&ColumnStatistics {
        number_of_values: non_null,
        bucket_statistics: bucket.map(|count| BucketStatistics { count }),
        ..Default::default()
    }))
}

#[test]
fn boolean_buckets_need_both_counts() {
    let yes = Domain::single_value(ConnectorValue::Boolean(true)).unwrap();
    let no = Domain::single_value(ConnectorValue::Boolean(false)).unwrap();
    for unknown in [
        boolean(Some(2), None),
        boolean(Some(2), Some(vec![])),
        boolean(None, Some(vec![0])),
        boolean(None, Some(vec![2])),
        boolean(Some(2), Some(vec![1])),
    ] {
        assert!(!unknown.excludes(&yes, 2).unwrap());
        assert!(!unknown.excludes(&no, 2).unwrap());
    }
    let false_only = boolean(Some(1), Some(vec![0]));
    assert!(false_only.excludes(&yes, 2).unwrap());
    assert!(!false_only.excludes(&no, 2).unwrap());
    assert!(
        !false_only
            .excludes(&Domain::only_null(Type::Boolean), 2)
            .unwrap()
    );
    let true_only = boolean(Some(2), Some(vec![2]));
    assert!(true_only.excludes(&no, 2).unwrap());
    assert!(!true_only.excludes(&yes, 2).unwrap());
}

#[test]
fn nullable_domains_use_explicit_counts_or_null_flags_only() {
    let null = Domain::only_null(Type::Boolean);
    let not_null = Domain::not_null(Type::Boolean);
    for (count, flag, skip_null, skip_non_null) in [
        (None, None, false, false),
        (None, Some(false), true, false),
        (None, Some(true), false, false),
        (Some(2), None, true, false),
        (Some(0), None, false, true),
        (Some(1), Some(true), false, false),
    ] {
        let evidence = Evidence::extract(Some(&ColumnStatistics {
            number_of_values: count,
            has_null: flag,
            ..Default::default()
        }));
        assert_eq!(evidence.excludes(&null, 2).unwrap(), skip_null);
        assert_eq!(evidence.excludes(&not_null, 2).unwrap(), skip_non_null);
    }
}

#[test]
fn contradictory_evidence_fails_instead_of_excluding_a_stripe() {
    let inverted = Evidence::extract(Some(&integer(Some(2), Some(1))));
    assert_eq!(
        inverted
            .excludes(&Domain::not_null(Type::Integer), 2)
            .unwrap_err()
            .kind(),
        FileErrorKind::Corrupt
    );
    for invalid in [
        boolean(Some(3), None),
        boolean(Some(1), Some(vec![2])),
        boolean(None, Some(vec![3])),
        Evidence {
            non_null: Some(2),
            has_null: Some(true),
            ..Default::default()
        },
        Evidence {
            non_null: Some(0),
            has_null: Some(false),
            ..Default::default()
        },
    ] {
        assert_eq!(
            invalid
                .excludes(&Domain::not_null(Type::Boolean), 2)
                .unwrap_err()
                .kind(),
            FileErrorKind::Corrupt
        );
    }
}

fn physical(kind: i32, subtypes: Vec<u32>) -> OrcType {
    OrcType {
        kind,
        subtypes,
        field_names: vec![],
        maximum_length: None,
        precision: None,
        scale: None,
        attributes: vec![],
    }
}

#[test]
fn predicates_use_wire_type_ids_and_original_directory_ordinals() {
    let types = [
        physical(Kind::Struct as i32, vec![1, 3, 4]),
        physical(Kind::List as i32, vec![2]),
        physical(Kind::Int as i32, vec![]),
        physical(Kind::Int as i32, vec![]),
        physical(999, vec![]),
    ];
    let exact = OrcRootPredicate::new(
        1,
        Domain::single_value(ConnectorValue::Integer(14)).unwrap(),
    );
    assert_eq!(type_id(&types, &exact).unwrap(), Some(3));
    let promoted = OrcRootPredicate::new(1, Domain::only_null(Type::BigInt));
    assert_eq!(type_id(&types, &promoted).unwrap(), None);
    let unknown = OrcRootPredicate::new(2, Domain::only_null(Type::Boolean));
    assert_eq!(type_id(&types, &unknown).unwrap(), None);
    let metadata = Metadata {
        stripe_stats: [12, 14]
            .map(|high| StripeStatistics {
                col_stats: vec![
                    ColumnStatistics::default(),
                    ColumnStatistics::default(),
                    integer(None, Some(1)),
                    integer(None, Some(high)),
                ],
            })
            .into(),
    };
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let context = FileReadContext {
        cancellation: FileCancellation::new(),
        deadline: None,
        runtime: Arc::new(TokioFileIoRuntime::new(runtime.handle().clone())),
        io_spawner: Arc::new(TokioFileIoSpawner::new(runtime.handle().clone())),
        turn: None,
        range: None,
    };
    let mut stripe = OrcStripe {
        ordinal: 1,
        offset: 3,
        index_length: 0,
        data_length: 1,
        footer_length: 1,
        first_row: 0,
        row_count: 2,
    };
    let mut original = (((metadata.encoded_len() as u32) << 1) | 1).to_le_bytes()[..3].to_vec();
    metadata.encode(&mut original).unwrap();
    let original = Bytes::from(original);
    let pruning = Pruning::bind(
        Some(Retained::Plain(metadata)),
        &types,
        &[unknown, exact.clone()],
        &context,
    )
    .unwrap();
    assert!(!pruning.should_skip(&stripe).unwrap());
    stripe.ordinal = 0;
    assert!(pruning.should_skip(&stripe).unwrap());
    stripe.ordinal = 2;
    assert_eq!(
        pruning.should_skip(&stripe).unwrap_err().kind(),
        FileErrorKind::Corrupt
    );

    // Use the same stats in an original block of a compressed stream.
    let mut file = Bytes::from_static(include_bytes!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/data/writer-corpus/orc/bool_stripe_true_zlib.orc"
    )));
    let codec = read_metadata(&mut file).unwrap().compression().unwrap();
    let compressed = Pruning::bind(
        Some(Retained::Compressed(original.clone(), codec)),
        &types,
        std::slice::from_ref(&exact),
        &context,
    )
    .unwrap();
    assert!(original.is_unique());
    stripe.ordinal = 0;
    assert!(compressed.should_skip(&stripe).unwrap());

    // This block holds invalid protobuf. Only a matching predicate can
    // trigger decoding, and every exit must release the retained bytes.
    let bytes = Bytes::from(vec![3, 0, 0, 0xff]);
    let retained = || Some(Retained::Compressed(bytes.clone(), codec));
    let unused = Pruning::bind(retained(), &types, &[promoted], &context).unwrap();
    assert!(!unused.should_skip(&stripe).unwrap());
    assert!(bytes.is_unique());
    let invalid = Pruning::bind(retained(), &types, std::slice::from_ref(&exact), &context);
    assert!(matches!(invalid, Err(e) if e.kind() == FileErrorKind::Corrupt));
    assert!(bytes.is_unique());
    context.cancellation.cancel();
    let cancelled = Pruning::bind(retained(), &types, &[exact], &context);
    assert!(matches!(cancelled, Err(e) if e.kind() == FileErrorKind::Cancelled));
    assert!(bytes.is_unique());
}
