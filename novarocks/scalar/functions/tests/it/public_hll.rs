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

use crate::fixtures::RecipeControl as Control;
use novarocks_failure_types::{FailureProjection, kernel_reason};
use novarocks_functions::public_hll::{
    DEFAULT_BUCKET_COUNT, EMPTY_DEFAULT, HllReadError, PublicHll,
};
use novarocks_functions::{
    AggregateStateAllocator, KernelFailure, UnaccountedAggregateStateAllocator,
};
use std::{
    alloc::Layout,
    ptr::NonNull,
    sync::{Arc, Mutex},
};

fn cardinality(bytes: &[u8]) -> Result<i64, HllReadError> {
    PublicHll::cardinality_bytes(bytes, |_| Ok(()))
}

fn new() -> PublicHll {
    PublicHll::new(
        DEFAULT_BUCKET_COUNT,
        Arc::new(UnaccountedAggregateStateAllocator),
        &Control,
    )
    .unwrap()
}

fn from_bytes(bytes: &[u8]) -> PublicHll {
    PublicHll::from_bytes(
        bytes,
        Arc::new(UnaccountedAggregateStateAllocator),
        &Control,
    )
    .unwrap()
}

fn hex(raw: &str) -> Vec<u8> {
    hex::decode(raw).unwrap()
}

#[test]
fn trino484_empty_and_each_selected_hash_domain() {
    let mut hll = new();
    assert_eq!(hll.bucket_count(), 4096);
    assert_eq!(hll.serialize(&Control).unwrap().as_slice(), EMPTY_DEFAULT);
    assert_eq!(hll.cardinality(&Control), Ok(0));

    hll.add_bigint(7, &Control).unwrap();
    hll.add_bigint(7, &Control).unwrap();
    assert_eq!(
        hll.serialize(&Control).unwrap().as_slice(),
        hex("020C01008129E130")
    );
    assert_eq!(hll.cardinality(&Control), Ok(1));

    for (value, expected) in [
        (7.0, "020C01008038A004"),
        (-0.0, "020C0100C09D1501"),
        (0.0, "020C01008063DF28"),
        (f64::from_bits(0x7ff1_0000_0000_4321), "020C0100410CEE36"),
        (f64::from_bits(0xfff7_1234_4321_4321), "020C0100410CEE36"),
    ] {
        let mut hll = new();
        hll.add_double(value, &Control).unwrap();
        assert_eq!(hll.serialize(&Control).unwrap().as_slice(), hex(expected));
    }

    let text = format!("{}{}🌏\0", "甲aW".repeat(100), "海".repeat(87));
    assert_eq!(text.len(), 766);
    for (value, expected) in [
        ("7", "020C010042ACBCDC"),
        ("", "020C010026000000"),
        (text.as_str(), "020C0100C19059FF"),
    ] {
        let mut hll = new();
        hll.add_varchar(value.as_bytes(), &Control).unwrap();
        assert_eq!(hll.serialize(&Control).unwrap().as_slice(), hex(expected));
    }
}

#[test]
fn matches_trino484_at_the_sparse_to_dense_boundary() {
    let mut hll = new();
    for value in 0..511 {
        hll.add_bigint(value, &Control).unwrap();
    }
    let bytes = hll.serialize(&Control).unwrap();
    assert_eq!(bytes[..2], [2, 12]);
    assert_eq!(bytes.len(), 2048);
    assert_eq!(hll.cardinality(&Control), Ok(511));

    hll.add_bigint(511, &Control).unwrap();
    let bytes = hll.serialize(&Control).unwrap();
    assert_eq!(bytes[..2], [3, 12]);
    assert_eq!(bytes.len(), 2053);
    assert_eq!(cardinality(&bytes), Ok(501));

    let mut wider =
        PublicHll::new(8192, Arc::new(UnaccountedAggregateStateAllocator), &Control).unwrap();
    for value in 0..521 {
        wider.add_bigint(value, &Control).unwrap();
    }
    for value in 512..521 {
        hll.add_bigint(value, &Control).unwrap();
    }
    let mut archived_sparse = wider.serialize(&Control).unwrap();
    assert_eq!(archived_sparse[..2], [2, 13]);
    archived_sparse[1] = 12;
    let mut reopened = from_bytes(&archived_sparse);
    reopened.add_bigint(127, &Control).unwrap();
    assert_eq!(
        reopened.serialize(&Control).unwrap(),
        hll.serialize(&Control).unwrap()
    );
}

#[test]
fn trino484_sparse_dense_and_distributed_bytes() {
    let sparse = hex(TRINO_0_TO_39);
    let dense = hex(TRINO_0_TO_8191);
    for (end, expected_count, fixture) in [(40, 40, &sparse), (8192, 8090, &dense)] {
        let mut fresh = new();
        for value in 0..end {
            fresh.add_bigint(value, &Control).unwrap();
        }
        assert_eq!(fresh.serialize(&Control).unwrap().as_slice(), fixture);
        assert_eq!(fresh.cardinality(&Control), Ok(expected_count));
        assert_eq!(cardinality(fixture), Ok(expected_count));

        let restored = from_bytes(fixture);
        assert_eq!(restored.serialize(&Control).unwrap().as_slice(), fixture);
        assert_eq!(restored.cardinality(&Control), Ok(expected_count));
    }

    let mut merged = from_bytes(&sparse);
    for start in (0..8192).step_by(2000) {
        let mut daily = new();
        for value in start..(start + 2000).min(8192) {
            daily.add_bigint(value, &Control).unwrap();
        }
        merged
            .merge_bytes(daily.serialize(&Control).unwrap().as_slice(), &Control)
            .unwrap();
    }
    assert_eq!(merged.serialize(&Control).unwrap().as_slice(), &dense);
    assert_eq!(merged.cardinality(&Control), Ok(8090));
}

#[test]
fn sparse_mixed_precisions_and_real_dense_conflict() {
    let mut left =
        PublicHll::new(2048, Arc::new(UnaccountedAggregateStateAllocator), &Control).unwrap();
    left.add_bigint(7, &Control).unwrap();
    let mut right = new();
    right.add_bigint(8, &Control).unwrap();
    left.merge_bytes(right.serialize(&Control).unwrap().as_slice(), &Control)
        .unwrap();
    assert_eq!(left.bucket_count(), 2048);
    assert_eq!(left.cardinality(&Control), Ok(2));

    let dense = hex(TRINO_0_TO_8191);
    let original = left.serialize(&Control).unwrap();
    let error = left.merge_bytes(&dense, &Control).unwrap_err();
    assert!(error.to_string().contains("2048 vs 4096"));
    assert_eq!(left.serialize(&Control).unwrap(), original);
    let error = from_bytes(&dense)
        .merge_bytes(&original, &Control)
        .unwrap_err();
    assert!(error.to_string().contains("4096 vs 2048"));

    for value in 0..8192 {
        left.add_bigint(value, &Control).unwrap();
    }
    let bytes = left.serialize(&Control).unwrap();
    assert_eq!(bytes[..2], [3, 11]);
    assert_eq!(from_bytes(&bytes).bucket_count(), 2048);
    assert_eq!(cardinality(&bytes), Ok(left.cardinality(&Control).unwrap()));
}

#[test]
fn archived_dense_payload_and_overflow_register() {
    // p=4, baseline 0 and one rank 17 encoded as nibble 15 plus overflow 2.
    let old = hex("010400F000000000000000000002");
    let new = hex("030400F0000000000000000100000002");
    for bytes in [&old, &new] {
        let hll = from_bytes(bytes);
        assert_eq!(hll.serialize(&Control).unwrap().as_slice(), &new);
        assert_eq!(cardinality(bytes), Ok(1));
    }
    let mut hll = from_bytes(&old);
    hll.add_hash(1 << 59, &Control).unwrap();
    let produced = hll.serialize(&Control).unwrap();
    assert_eq!(produced.as_slice(), &new);
}

#[test]
fn preserves_a_sparse_wire_precision_beyond_the_dense_limit() {
    let source = hex("021A01008129E130");
    let mut hll = from_bytes(&source);
    assert_eq!(hll.bucket_count(), 1 << 26);
    assert_eq!(hll.serialize(&Control).unwrap().as_slice(), source);
    assert_eq!(cardinality(&source), Ok(1));

    hll.merge_bytes(&hex("020C010042ACBCDC"), &Control).unwrap();
    assert_eq!(hll.bucket_count(), 1 << 26);
    assert_eq!(hll.cardinality(&Control), Ok(2));
}

#[test]
fn archival_sparse_growth_cannot_publish_an_unrepresentable_count() {
    let mut bytes = vec![2, 26, 0xfe, 0x7f];
    let last_prefix = i16::MAX as u32 - 1;
    for prefix in 0..last_prefix {
        bytes.extend_from_slice(&(prefix << 6).to_le_bytes());
    }
    let mut hll = from_bytes(&bytes);
    let last_hash = (u64::from(last_prefix) << (u64::BITS - 26)) | (1 << 37);
    hll.add_hash(last_hash, &Control).unwrap();
    bytes[2] = 0xff;
    bytes.extend_from_slice(&(last_prefix << 6).to_le_bytes());
    let new_prefix = i16::MAX as u32;
    assert!(matches!(
        hll.add_hash(u64::from(new_prefix) << (u64::BITS - 26), &Control),
        Err(err) if err.failure_fact().reason() == kernel_reason::INVALID_HYPER_LOG_LOG
    ));

    let mut another = vec![2, 12, 1, 0];
    another.extend_from_slice(&(new_prefix << 6).to_le_bytes());
    assert!(matches!(
        hll.merge_bytes(&another, &Control),
        Err(err) if err.failure_fact().reason() == kernel_reason::INVALID_HYPER_LOG_LOG
    ));
    assert_eq!(hll.serialize(&Control).unwrap().as_slice(), bytes);
}

#[test]
fn consumer_rejects_malformed_extent_and_registers() {
    for malformed in [
        "",
        "FF",
        "020C0000FF",
        "010203",
        "000C0000",
        "02000000",
        "021B0000",
        "020CFFFF",
        "020C0100000000",
        "020C010027000000",
        "020C02008129E1308129E130",
        "030400F0000000000000000100100002",
        "030400F0000000000000000100000000",
        "03040000000000000000000100000002",
        "030400F0000000000000000200000000000201",
        "030400F000000000000000000000",
        "4E48020C010000",
    ] {
        let bytes = hex(malformed);
        assert!(
            matches!(cardinality(&bytes), Err(HllReadError::Invalid(_))),
            "{malformed}"
        );
    }
}

#[derive(Default)]
struct Tracking {
    live: usize,
    peak: usize,
    limit: Option<usize>,
    declined: Option<(usize, usize)>,
}

#[derive(Default)]
struct TrackingHost(Mutex<Tracking>);

impl AggregateStateAllocator for TrackingHost {
    fn allocate(&self, layout: Layout) -> Result<NonNull<u8>, KernelFailure> {
        let mut state = self.0.lock().unwrap();
        let peak = state.live + layout.size();
        if state.limit.is_some_and(|limit| peak > limit) {
            state.declined = Some((state.live, layout.size()));
            return Err(KernelFailure::ResourceExhausted);
        }
        let result = UnaccountedAggregateStateAllocator.allocate(layout)?;
        state.live = peak;
        state.peak = state.peak.max(peak);
        Ok(result)
    }

    unsafe fn release(&self, pointer: NonNull<u8>, layout: Layout) {
        self.0.lock().unwrap().live -= layout.size();
        // SAFETY: this forwards the exact block allocated above.
        unsafe { UnaccountedAggregateStateAllocator.release(pointer, layout) }
    }
}

#[test]
fn promotion_reserves_actual_coexisting_backing_and_refunds() {
    let host = Arc::new(TrackingHost::default());
    let mut hll = PublicHll::new(4096, host.clone(), &Control).unwrap();
    for prefix in 0..511 {
        hll.add_hash(prefix << 38, &Control).unwrap();
    }
    let retained = hll.retained_bytes();
    {
        let mut state = host.0.lock().unwrap();
        assert_eq!(state.live, retained);
        state.limit = Some(retained + 4095);
    }
    assert_eq!(
        hll.add_hash(511 << 38, &Control),
        Err(KernelFailure::ResourceExhausted)
    );
    assert_eq!(hll.cardinality(&Control), Ok(511));
    assert_eq!(hll.retained_bytes(), retained);
    {
        let mut state = host.0.lock().unwrap();
        assert_eq!(state.declined, Some((retained, 4096)));
        assert_eq!(state.live, retained);
        state.limit = Some(retained + 4096);
    }
    hll.add_hash(511 << 38, &Control).unwrap();
    {
        let state = host.0.lock().unwrap();
        assert_eq!(state.peak, retained + 4096);
        assert_eq!(state.live, hll.retained_bytes());
    }
    drop(hll);
    assert_eq!(host.0.lock().unwrap().live, 0);
}

#[test]
fn trino484_low_precision_counts_and_bias_failure_are_distinct() {
    for p in 1..=26 {
        let mut source = hex("021A01008129E130");
        source[1] = p;
        let sparse = from_bytes(&source);
        assert_eq!(sparse.bucket_count(), 1 << p);
        assert_eq!(cardinality(&source), Ok(1));
        assert_eq!(sparse.serialize(&Control).unwrap().as_slice(), source);
    }
    for p in 1..=16 {
        // Trino 484 p=1 empty and saturated bytes are 030100000000 and 030101000000.
        let mut dense = vec![3, p, 0];
        dense.resize(5 + (1 << (p - 1)), 0);
        assert_eq!(cardinality(&dense), Ok(0));
        assert_eq!(
            from_bytes(&dense).serialize(&Control).unwrap().as_slice(),
            dense
        );
        dense[2] = 1;
        if p < 4 {
            assert!(matches!(cardinality(&dense), Err(HllReadError::Invalid(_))));
            let failure = from_bytes(&dense).cardinality(&Control).unwrap_err();
            assert_eq!(
                failure.failure_fact().reason(),
                kernel_reason::INVALID_HYPER_LOG_LOG
            );
        } else {
            assert!(cardinality(&dense).unwrap() > 0);
        }
    }
    // One empty bucket still takes the linear-count path, even for the maximum rank.
    assert_eq!(cardinality(&hex("030100F00100000031")), Ok(1));
}

#[test]
fn trino484_mixed_sparse_keeps_left_precision_and_dense_rejects_conflicts() {
    let a = hex("020C01008129E130");
    let b = hex("020B01008038A004");
    for (left, right, expected) in [
        (&a, &b, "020C02008038A0048129E130"),
        (&b, &a, "020B02008038A0048129E130"),
    ] {
        let mut hll = from_bytes(left);
        hll.merge_bytes(right, &Control).unwrap();
        assert_eq!(hll.serialize(&Control).unwrap().as_slice(), hex(expected));
    }

    let mut left = from_bytes(&hex("030100000000"));
    let right = hex("03020000000000");
    let failure = left.merge_state_bytes(&right, &Control).unwrap_err();
    assert_eq!(
        failure.failure_fact().reason(),
        kernel_reason::INVALID_HYPER_LOG_LOG
    );
}

#[test]
fn external_input_and_internal_state_keep_separate_failure_classes() {
    let host = Arc::new(UnaccountedAggregateStateAllocator);
    let malformed = &[0xff];
    let error = PublicHll::from_bytes(malformed, host.clone(), &Control)
        .err()
        .unwrap();
    assert_eq!(
        error.failure_fact().reason(),
        kernel_reason::INVALID_HYPER_LOG_LOG
    );
    assert!(matches!(
        PublicHll::from_state_bytes(malformed, host, &Control),
        Err(KernelFailure::Internal(_))
    ));
    let mut hll = new();
    let error = hll.merge_bytes(malformed, &Control).unwrap_err();
    assert_eq!(
        error.failure_fact().reason(),
        kernel_reason::INVALID_HYPER_LOG_LOG
    );
    assert!(matches!(
        hll.merge_state_bytes(malformed, &Control),
        Err(KernelFailure::Internal(_))
    ));
    assert_eq!(hll.cardinality(&Control), Ok(0));
}

#[test]
fn borrowed_estimate_preserves_interruption_while_scanning_registers() {
    let bytes = hex(TRINO_0_TO_8191);
    let mut observed = 0;
    let result = PublicHll::cardinality_bytes(&bytes, |units| {
        observed += units;
        if observed > bytes.len() {
            return Err(KernelFailure::Cancelled);
        }
        Ok(())
    });
    assert_eq!(result, Err(HllReadError::Call(KernelFailure::Cancelled)));
}

// Trino 484 to_hex(CAST(approx_set(x) AS varbinary)) over
// UNNEST(sequence(BIGINT '0', BIGINT 'N')) t(x).
const TRINO_0_TO_39: &str = concat!(
    "020C28008003440040ECC9064446E608012EC40CC0C5D40F00342F12861D341B4479882580AE15288063DF28",
    "0046AE2C8129E1300063AE3882D2873901B02A4541FC3B4F00FDDB5300583D5B413E9A5D4115D35D01C1CA60",
    "82A93B610262147C82CC957C41A2F28100AAF28981D46A8AC088EB91C2F7E19580BB209D42BA62A7819E0CA9",
    "8058F7AD01D219B400E5ECBB80BDE4BF802008DE400EC3EC8165E5ED81E249F2",
);
const TRINO_0_TO_8191: &str = concat!(
    "030C003241231172011123151111100704021171223243011143330312502403112212402010432284231132",
    "3001244212510612321471232311412121220733003452513112233423702170690341321615302214412421",
    "3070232121412536233411111661223221203442302012502123670342206333012321113244104324331101",
    "3201213134334204230311131001303380370111446112142446142211004025010242024011314701311203",
    "3020331133032233424441032011242234350132010383605413022111023232553622200016032146732257",
    "320160911031212442222100022242334020822120312532203133324511004533113B425154322022232522",
    "1321D31B33314523120232122331051154142042451324831211004514114200102472222253211112120420",
    "1302121262024420411242122002041236231071367110502321124420452737114211321642245329323112",
    "82415225365135022110123320313355026122210636417225001222A3123752111221012155713700214220",
    "1163668135521527311105010123422518403173103025253661202041142323154212210240221837142234",
    "4012224262303921411322130023108142302514331873203262321321235441241104213014211112041201",
    "1612322163233123150123210102423401332147122214012262121313314012122214022221343220243822",
    "5219010315421132034202470041221223357321022524033220041213215293332227143023101033141C41",
    "3302301230332542323204420222521340221045112530413032103112341631121322430431211234123341",
    "2411141432210332261343112121133203217424228421113113080121233124564311401142300431430311",
    "4352541103120112122022230241104535010111011023401101150110111031470511512444012043031213",
    "B202001114133103115221531101223340230212214334401131505313331103221622092172321215212022",
    "3113612235671103022122010213020324321713551116033440121312330227640241324213106403306124",
    "353B300410021614312513442221234234032254121023202320111711014308143562612223131331211510",
    "3211233232512400243523326223425432133021313133012046301002271231061044454130112511162324",
    "2024113225210230313201013080503342332115211122312224245512103320315451203210354112342090",
    "2531214031313313325003301142071212240541131422312222433141103331211102160153121104421422",
    "1131121300210823136130210526203561422020405312270321231241310162112243121022010251202551",
    "3314333000122032052211111522514131116531241220213043024012011311012B23622511024232530641",
    "1024223002282035231030120225212213240024422432075401122013042521744112164102353341233121",
    "1234C24510313611101330253012049221162542152135512217631212043333012213133110100213252025",
    "1411160303342081012124104224032222202310001133330522412222302213623322231172233632211161",
    "301231040361331221232219112342344420054210145132431417231321202112213A141144321331010112",
    "2133117312122414332131123501253212213122240210430420223150401011035324011451033612105522",
    "4100433210050262232246130349141012512021433124110632661211313173803103310312544122511512",
    "4222020633373420133111304734113242214722244033113043230300347132210252301110322022221504",
    "2200341520123042121542125014111352112320302333211132231261312230282230241641111001362202",
    "4131801111172001011000210223022354217310225102245332206224131525131561231111562220221342",
    "1134330133122222016312351455752521650631441323225233243345540112021042402411532232153102",
    "2140323321404402132362011254100621312243130195320400451611130321223243220131210301432232",
    "2221500133002431312333104134431131224311131234303340463322111201122301506210474110110123",
    "1034435514144131002523102310317304021241305211440114010112111132121605154112110022114731",
    "3233210123314011313404231321102223410021232234130334303232011041323127360212201201121255",
    "22023220542400504420200305131131451453236741031211475141132373301324E3367302125201111322",
    "02324023320304227352253020341111620115242221810026033250605643135521137213A2251711411154",
    "3452322020208340202162440038425714215110211126122401443003211120401223172230223530109311",
    "3043100151442222513622332020104423030021221222161241348010201732435B11333220421541221325",
    "2422610322152253114432031012402142250302105402223241100014322121103503102402233252214124",
    "4305152113460424322831122152525124625131024124212642132024411253125223022022130222024123",
    "2205301020112212011224106543013532142044123233422443026434240101325323111203648228253114",
    "331024443241451142212201012824223234115022344024153B221235123704654253211230541240211121",
    "1441021211337122213113151561353121161332432232220110260000",
);
