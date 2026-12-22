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

//! Exercise otherwise unreachable sequence and allocation boundaries.

use super::*;
use novarocks_failure_types::{FailureClass, FailureProjection};
use std::error::Error;

#[test]
fn zero_payload_still_uses_a_data_position_and_sequence_never_wraps() {
    let mut s = OrderedRetainedStream::new();
    s.publish_data(0, false).unwrap();
    assert_eq!(s.snapshot().data_positions, 1);
    assert_eq!(s.offer(0), Err(StreamError::WantedZero));
    let mut s = OrderedRetainedStream::new();
    s.next_sequence = u64::MAX;
    let before = s.snapshot();
    assert_eq!(s.publish_data(1, true), Err(StreamError::SequenceOverflow));
    assert_eq!(s.snapshot(), before);
    assert_eq!(s.publish_end().unwrap().end_sequence, Some(u64::MAX));
}

#[test]
fn actual_queue_backing_width_refusal_keeps_the_sdk_cause_and_is_not_an_arrow_extent() {
    let mut stream = OrderedRetainedStream::new();
    let before = stream.snapshot();
    let cause = stream.reserve_metadata(usize::MAX).unwrap_err();
    assert_eq!(stream.snapshot(), before);
    assert!(matches!(cause, StreamError::MetadataBacking(_)));
    let fact = cause.failure_fact();
    assert_eq!(fact.class(), FailureClass::Resource);
    assert_eq!(fact.reason().code(), 210);
    assert_eq!(
        fact.resource().unwrap().requested,
        u64::try_from(usize::MAX).ok()
    );
    assert_eq!(fact.representation(), None);
    let mut source = cause.source();
    let mut saw_sdk = false;
    while let Some(error) = source {
        saw_sdk |= error
            .downcast_ref::<std::collections::TryReserveError>()
            .is_some();
        source = error.source();
    }
    assert!(saw_sdk);
    stream.publish_data(1, false).unwrap();
    let before = stream.snapshot();
    let cause = stream.reserve_metadata(usize::MAX).unwrap_err();
    assert_eq!(stream.snapshot(), before);
    assert_eq!(cause, StreamError::MetadataArithmetic);
    assert_eq!(cause.failure_fact().class(), FailureClass::Resource);
    assert_eq!(cause.failure_fact().reason().code(), 201);
    assert_eq!(cause.failure_fact().representation(), None);
}

#[test]
fn all_queue_growth_precedes_commit() {
    for data_with_end in [false, true] {
        let mut s = OrderedRetainedStream::new();
        assert_eq!(s.items.capacity(), 0);
        s.publish_data(1, false).unwrap();
        while s.items.len() < s.items.capacity() {
            s.publish_data(1, false).unwrap();
        }
        let previous = s.items.capacity();
        let prepared = if data_with_end {
            s.prepare_data(1, true).unwrap()
        } else {
            s.prepare_end().unwrap()
        };
        let reserved = s.items.capacity();
        assert!(reserved > previous);
        s.commit(prepared).unwrap();
        assert_eq!(s.items.capacity(), reserved);
    }
}
