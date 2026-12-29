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

//! Inspect the private index choice and bitmap length on real materialized leaves.

use std::collections::BTreeSet;

use novarocks_execution::runtime_filter::{
    LogicalVersion, RuntimeFilterMembershipSchema, RuntimeFilterNullSemantics,
};
use novarocks_execution_types::filter_domain::{MembershipValues, ValueDomainDelta};

use super::*;
use crate::runtime_filter::artifact::{ArtifactKind, ConsumerArtifactProfile};
use crate::runtime_filter::materializer::{
    MaterializationAdmission, MaterializationOutcome, materialize_membership,
};

fn prepare(values: MembershipValues) -> IntegerIndex {
    let ty = values.data_type();
    let schema =
        RuntimeFilterMembershipSchema::new(&ty, RuntimeFilterNullSemantics::NeverMatches).unwrap();
    let profile =
        ConsumerArtifactProfile::new(BTreeSet::from([ArtifactKind::ValueSet]), None).unwrap();
    let MaterializationOutcome::Published(bundle) = materialize_membership(
        7,
        &ValueDomainDelta::new(values, false),
        &schema,
        LogicalVersion::FIRST,
        &profile,
        MaterializationAdmission::new(4096),
    ) else {
        panic!("integer fixture must fit the materialization budget");
    };
    IntegerIndex::prepare(&bundle.artifacts()[0].1, &ty)
        .unwrap()
        .expect("nonempty integer set")
}

#[test]
fn small_maps_and_four_words_per_key_include_the_upper_boundary() {
    for (count, span, words) in [(2, 2048, 32), (16, 4096, 64)] {
        for end in [span - 1, span] {
            let keys = (0..count - 1).chain([end]);
            let index = prepare(MembershipValues::int32(keys));
            match &index {
                IntegerIndex::Int32(Index::Bitmap { words: bits, .. }) if end == span - 1 => {
                    assert_eq!(bits.len(), words);
                }
                IntegerIndex::Int32(Index::Hash(_)) if end == span => {}
                _ => panic!("wrong index for {count} keys ending at {end}"),
            }
            let probes = [0, -1, end, end - 1, end + 1, end];
            let mut hits = [u64::MAX];
            index
                .probe(MembershipValuesRef::Int32(&probes), &mut hits, None)
                .unwrap();
            assert_eq!(hits, [0b10_0101]);
        }
    }
}

#[test]
fn bitmap_offsets_cover_signed_extremes_and_internal_holes() {
    let index = prepare(MembershipValues::int8([i8::MIN, -1, 1, i8::MAX]));
    let IntegerIndex::Int8(Index::Bitmap { words, .. }) = &index else {
        panic!("the full i8 domain fits in four words");
    };
    assert_eq!(words.len(), 4);
    let mut hits = [0];
    let probes = [i8::MIN, -127, -1, 0, 1, 126, i8::MAX];
    index
        .probe(MembershipValuesRef::Int8(&probes), &mut hits, None)
        .unwrap();
    assert_eq!(hits, [0b101_0101]);

    let singleton = prepare(MembershipValues::int16([-7]));
    assert!(matches!(
        &singleton,
        IntegerIndex::Int16(Index::Bitmap { words, .. }) if words.len() == 1
    ));
    singleton
        .probe(MembershipValuesRef::Int16(&[-8, -7, -6]), &mut hits, None)
        .unwrap();
    assert_eq!(hits, [0b010]);
}

#[test]
fn sparse_indices_retain_all_key_bits_including_the_full_i64_span() {
    let small = prepare(MembershipValues::int16([i16::MIN, i16::MAX]));
    assert!(matches!(small, IntegerIndex::Int16(Index::Hash(_))));
    let mut hits = [0];
    let probes = [i16::MIN, 0, -1, i16::MAX];
    small
        .probe(MembershipValuesRef::Int16(&probes), &mut hits, None)
        .unwrap();
    assert_eq!(hits, [0b1001]);

    let wide = prepare(MembershipValues::int64([i64::MIN, 0, i64::MAX]));
    assert!(matches!(wide, IntegerIndex::Int64(Index::Hash(_))));
    let probes = [i64::MAX, -1, 0, i64::MIN, i64::MIN + 1, 1 << 32, i64::MAX];
    wide.probe(MembershipValuesRef::Int64(&probes), &mut hits, None)
        .unwrap();
    assert_eq!(hits, [0b100_1101]);
}

#[test]
fn narrow_bitmap_near_i64_max_packs_hits_across_words_and_work_windows() {
    let index = prepare(MembershipValues::int64([i64::MAX - 64, i64::MAX]));
    assert!(matches!(
        &index,
        IntegerIndex::Int64(Index::Bitmap { words, .. }) if words.len() == 2
    ));
    let mut probes = [i64::MIN; 257];
    probes[63] = i64::MAX;
    probes[64] = i64::MAX - 64;
    probes[255] = i64::MAX - 1;
    probes[256] = i64::MAX;
    let mut hits = [u64::MAX; 5];
    index
        .probe(MembershipValuesRef::Int64(&probes), &mut hits, None)
        .unwrap();
    assert_eq!(hits, [1 << 63, 1, 0, 0, 1]);
}
