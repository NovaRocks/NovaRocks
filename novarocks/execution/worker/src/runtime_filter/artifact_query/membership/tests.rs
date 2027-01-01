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

//! Literal probes through the real materializer and retained resident index.
//! Queries have no row-mask/effect API; source effect integration is separate.

use super::*;
use crate::runtime_filter::artifact::ArtifactRetainedBudget;
use crate::runtime_filter::materializer::{
    MaterializationAdmission, MaterializationOutcome, materialize_membership,
};

use novarocks_execution::runtime_filter::{KernelFailure, LogicalVersion};
use novarocks_execution_types::{filter_domain::MembershipValues, filter_domain::ValueDomainDelta};
use std::sync::atomic::{AtomicU32, Ordering};

struct Control {
    units: AtomicU32,
    refuse_at: Option<u32>,
    cause: KernelFailure,
}
impl Control {
    fn running() -> Self {
        Self {
            units: AtomicU32::new(0),
            refuse_at: None,
            cause: KernelFailure::Cancelled,
        }
    }
}
impl KernelEvaluationControl for Control {
    fn checkpoint(&self, units: u32) -> Result<(), KernelFailure> {
        assert!(units <= novarocks_execution::runtime_filter::MAX_UNOBSERVED_KERNEL_WORK);
        let total = self.units.fetch_add(units, Ordering::SeqCst) + units;
        if self.refuse_at.is_some_and(|limit| total >= limit) {
            Err(self.cause.clone())
        } else {
            Ok(())
        }
    }
    fn wait(&self, _: std::time::Duration) -> Result<(), KernelFailure> {
        panic!("resident membership queries never wait")
    }
}

fn query(
    values: MembershipValues,
    contains_null: bool,
    nulls: RuntimeFilterNullSemantics,
) -> (WorkerMembershipQuery, Arc<ArtifactRetainedBudget>) {
    let ty = values.data_type();
    let schema = RuntimeFilterMembershipSchema::new(&ty, nulls).unwrap();
    let profile = ConsumerArtifactProfile::new(
        BTreeSet::from([ArtifactKind::ValueSet, ArtifactKind::EmptyDomain]),
        None,
    )
    .unwrap();
    let budget = Arc::new(ArtifactRetainedBudget::new(64 << 20));
    let MaterializationOutcome::Published(bundle) = materialize_membership(
        7,
        &ValueDomainDelta::new(values, contains_null),
        &schema,
        LogicalVersion::FIRST,
        &profile,
        MaterializationAdmission::with_retained_budget(64 << 20, budget.clone()),
    ) else {
        panic!("the declared membership domain must materialize")
    };
    let query = WorkerMembershipQuery::membership(&bundle, ty, nulls).unwrap();
    drop(bundle);
    assert!(
        budget.retained_bytes() > 0,
        "the query retains the materializer's actual resident owner"
    );
    (query, budget)
}

fn check(q: &WorkerMembershipQuery, values: MembershipValuesRef<'_>, expected: u64) {
    let control = Control::running();
    for mode in [None, Some(&control as &dyn KernelEvaluationControl)] {
        let mut bits = [u64::MAX];
        q.probe(values, &mut bits, mode).unwrap();
        assert_eq!(bits, [expected]);
    }
    assert!(control.units.load(Ordering::SeqCst) > 0);
}

#[test]
fn membership_controlled_query_fixed_types_preserve_literal_membership() {
    use MembershipValuesRef as V;
    use arrow::datatypes::TimeUnit;
    fn verify(set: MembershipValues, keys: MembershipValuesRef<'_>, expected: u64) {
        let (q, budget) = query(set, false, RuntimeFilterNullSemantics::NeverMatches);
        let retained = budget.retained_bytes();
        check(&q, keys, expected);
        assert_eq!(budget.retained_bytes(), retained);
        drop(q);
        assert_eq!(budget.retained_bytes(), 0);
    }
    verify(
        MembershipValues::boolean([true]),
        V::Boolean {
            bytes: &[0x80, 2],
            offset: 7,
            len: 3,
        },
        5,
    );
    verify(MembershipValues::int8([-3, 7]), V::Int8(&[7, 0, -3]), 5);
    verify(
        MembershipValues::int16([-300, 700]),
        V::Int16(&[-300, 0, 700]),
        5,
    );
    verify(
        MembershipValues::int32([-30000, 70000]),
        V::Int32(&[70000, 0, -30000]),
        5,
    );
    verify(
        MembershipValues::int64([i64::MIN, 9, i64::MAX]),
        V::Int64(&[i64::MIN, 8, i64::MAX]),
        5,
    );
    verify(
        MembershipValues::large_int([i128::MIN, 9, i128::MAX]),
        V::LargeInt(&[
            i128::MAX.to_be_bytes(),
            8i128.to_be_bytes(),
            i128::MIN.to_be_bytes(),
        ]),
        5,
    );
    verify(
        MembershipValues::float32([-0.0, f32::NAN, 3.5]),
        V::Float32(&[0.0, f32::NAN, 2.0, -0.0]),
        11,
    );
    verify(
        MembershipValues::float64([-0.0, f64::NAN, 3.5]),
        V::Float64(&[0.0, f64::NAN, 2.0, -0.0]),
        11,
    );
    verify(
        MembershipValues::date32([-10, 20]),
        V::Int32(&[20, 0, -10]),
        5,
    );
    for unit in [
        TimeUnit::Second,
        TimeUnit::Millisecond,
        TimeUnit::Microsecond,
        TimeUnit::Nanosecond,
    ] {
        verify(
            MembershipValues::timestamp(unit, None::<String>, [-10, 20]),
            V::Int64(&[-10, 0, 20]),
            5,
        );
    }
    for scale in [0, 2] {
        verify(
            MembershipValues::decimal128(18, scale, [-99, 125]).unwrap(),
            V::Decimal128(&[125, 0, -99]),
            5,
        );
    }
}
#[test]
fn membership_controlled_query_empty_null_only_and_null_semantics_are_exact() {
    for (values, contains_null, nulls, expected_null, expected_nine) in [
        (
            MembershipValues::int64([]),
            false,
            RuntimeFilterNullSemantics::NeverMatches,
            false,
            false,
        ),
        (
            MembershipValues::int64([]),
            true,
            RuntimeFilterNullSemantics::NullSafeEqual,
            true,
            false,
        ),
        (
            MembershipValues::int64([9]),
            false,
            RuntimeFilterNullSemantics::NullSafeEqual,
            false,
            true,
        ),
        (
            MembershipValues::int64([9]),
            true,
            RuntimeFilterNullSemantics::NullSafeEqual,
            true,
            true,
        ),
    ] {
        let (query, budget) = query(values, contains_null, nulls);

        assert_eq!(query.matches_null(), Ok(expected_null));
        assert_eq!(query.has_non_null_matches(), Ok(expected_nine));
        check(
            &query,
            MembershipValuesRef::Int64(&[9]),
            u64::from(expected_nine),
        );
        drop(query);
        assert_eq!(budget.retained_bytes(), 0);
    }
}
#[test]
fn membership_controlled_query_utf8_preserves_exact_bytes_and_original_wrong_type_refusal() {
    let text = format!("{}海港🦀é", "x".repeat(255));
    let keys = ["", "a\0港", "é", "海", &text, "a", "港"];
    let (q, budget) = query(
        MembershipValues::utf8(keys[..5].iter().copied()),
        true,
        RuntimeFilterNullSemantics::NullSafeEqual,
    );
    check(&q, MembershipValuesRef::Utf8(&keys.map(Some)), 31);
    let c = Control::running();
    for mode in [None, Some(&c as &dyn KernelEvaluationControl)] {
        assert_eq!(
            q.probe(MembershipValuesRef::Int64(&[9]), &mut [0], mode),
            Err(RuntimeFilterArtifactQueryError::Unsupported.into())
        );
    }
    drop(q);
    assert_eq!(budget.retained_bytes(), 0);
}
#[test]
fn membership_controlled_query_long_comparison_preserves_first_cause() {
    let text = "x".repeat(1 << 16);
    let (q, budget) = query(
        MembershipValues::utf8([text.as_str()]),
        true,
        RuntimeFilterNullSemantics::NullSafeEqual,
    );
    let retained = budget.retained_bytes();
    let keys = [Some(text.as_str())];
    for cause in [
        KernelFailure::Cancelled,
        KernelFailure::DeadlineExceeded,
        KernelFailure::ResourceExhausted,
    ] {
        let control = Control {
            refuse_at: Some(512),
            cause: cause.clone(),
            ..Control::running()
        };
        assert_eq!(
            q.probe(MembershipValuesRef::Utf8(&keys), &mut [0], Some(&control)),
            Err(RuntimeFilterControlledQueryError::Kernel(cause))
        );
        assert!((512..768).contains(&control.units.load(Ordering::SeqCst)));
        assert_eq!(budget.retained_bytes(), retained);
    }
    check(&q, MembershipValuesRef::Utf8(&keys), 1);
    drop(q);
    assert_eq!(budget.retained_bytes(), 0);
}

#[test]
fn membership_controlled_integer_queries_observe_full_blocks_and_the_tail() {
    for values in [
        MembershipValues::int64([1, 2]),
        MembershipValues::int64([1, i64::MAX]),
    ] {
        let (q, budget) = query(values, false, RuntimeFilterNullSemantics::NeverMatches);
        for limit in [256, 257] {
            let control = Control {
                refuse_at: Some(limit),
                ..Control::running()
            };
            let mut words = [0; 5];
            assert_eq!(
                q.probe(
                    MembershipValuesRef::Int64(&[1; 257]),
                    &mut words,
                    Some(&control)
                ),
                Err(RuntimeFilterControlledQueryError::Kernel(
                    KernelFailure::Cancelled
                ))
            );
            assert_eq!(control.units.load(Ordering::SeqCst), limit);
        }
        check(&q, MembershipValuesRef::Int64(&[1, 0]), 1);
        drop(q);
        assert_eq!(budget.retained_bytes(), 0);
    }
}

#[test]
fn file_bounds_borrow_the_extrema_but_point_probes_still_reject_holes() {
    use novarocks_connector_types::ConnectorValue as Value;
    let never = RuntimeFilterNullSemantics::NeverMatches;
    let (dates, _owner) = query(MembershipValues::date32([-3, 2, 19]), false, never);
    assert_eq!(
        dates.enclosing_values(),
        Ok((Value::Date(-3), Value::Date(19)))
    );
    let day = ConnectorScalarValue::Date32(5);
    assert_eq!(dates.non_null_range_may_match(&day, &day), Ok(false));
    let (names, _owner) = query(MembershipValues::utf8(["ab", "α"]), false, never);
    assert_eq!(
        names.enclosing_values(),
        Ok((Value::Varchar("ab".into()), Value::Varchar("α".into())))
    );
    let (floats, _owner) = query(MembershipValues::float32([1.0, f32::NAN]), false, never);
    assert_eq!(
        floats.enclosing_values(),
        Err(RuntimeFilterArtifactQueryError::Unsupported)
    );
}
