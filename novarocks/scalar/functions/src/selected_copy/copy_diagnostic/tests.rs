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

//! Observe the private diagnostic transfer before it becomes a public copy error.

use super::*;
use crate::source_custody_direct_tests::Host;
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

#[derive(Debug)]
struct Counted {
    calls: Arc<AtomicUsize>,
    fail: bool,
}

impl fmt::Display for Counted {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        assert_eq!(self.calls.fetch_add(1, Ordering::SeqCst), 0);
        if self.fail {
            return Err(fmt::Error);
        }
        out.write_str("invalid ")?;
        out.write_str("東京\0α")
    }
}

impl std::error::Error for Counted {}

#[test]
fn by_copy_original_data_formats_once_and_retains_only_complete_utf8_payload() {
    let calls = Arc::new(AtomicUsize::new(0));
    let error = ArrowError::ExternalError(Box::new(Counted {
        calls: calls.clone(),
        fail: false,
    }));
    let expected = "External error: invalid 東京\0α";
    let facts = OriginalTakeDiagnosticFacts::from_original_geometry(expected.len(), expected.len());
    let host = Arc::new(Host::default());
    let charge = OpaqueRetainedCharge::try_new(host.clone()).unwrap();
    let mut reservation = charge
        .reserve_operation(facts.operation_peak_bytes())
        .unwrap();
    let data = facts.retain(error, charge, &mut reservation).unwrap();
    assert_eq!(data.text(), expected);
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(data.retained_bytes(), expected.len());
    assert_eq!(reservation.remaining_bytes(), 0);
    drop(reservation);
    {
        let ledger = host.ledger.lock().unwrap();
        assert_eq!(ledger.events, [(true, expected.len())]);
        assert_eq!(ledger.opaque, expected.len());
    }
    drop(data);
    host.zero();
}

#[test]
fn by_copy_original_data_keeps_format_failure_and_checks_message_length() {
    for fail in [true, false] {
        let calls = Arc::new(AtomicUsize::new(0));
        let error = ArrowError::ExternalError(Box::new(Counted {
            calls: calls.clone(),
            fail,
        }));
        let facts = OriginalTakeDiagnosticFacts::from_original_geometry(1, 1);
        let host = Arc::new(Host::default());
        let charge = OpaqueRetainedCharge::try_new(host.clone()).unwrap();
        let mut reservation = charge.reserve_operation(1).unwrap();
        let cause = facts.retain(error, charge, &mut reservation).unwrap_err();
        let expected = if fail {
            "original copy diagnostic extent is not representable"
        } else {
            "original copy diagnostic exceeded its message extent"
        };
        assert_eq!(cause, crate::kernel_control::invalid(expected));
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert_eq!(reservation.remaining_bytes(), 1);
        drop(reservation);
        host.zero();
    }
}
