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

//! Check the bytes attributed to each diagnostic payload.

use super::*;
use novarocks_scalar_types::CompileCheckpoints;
use novarocks_scalar_types::{CompileControlError, CompilePhase, PureCompileControl};
use std::sync::Mutex;

struct Trace {
    calls: Mutex<Vec<u32>>,
    fail: Option<(usize, CompileControlError)>,
}
impl PureCompileControl for Trace {
    fn checkpoint(&self, _: CompilePhase, completed: u32) -> Result<(), CompileControlError> {
        let mut calls = self.calls.lock().unwrap();
        calls.push(completed);
        if let Some((index, cause)) = self.fail.clone()
            && index == calls.len() - 1
        {
            return Err(cause);
        }
        Ok(())
    }
}
fn control() -> Trace {
    Trace {
        calls: Mutex::new(Vec::new()),
        fail: None,
    }
}

#[test]
fn diagnostic_lengths_count_each_nonempty_payload_once() {
    let c = control();
    let mut work = CompileCheckpoints::try_new(&c, CompilePhase::Decode).unwrap();
    assert_eq!(
        string_requests(0, &mut work).unwrap(),
        ReaderDiagnosticRequests::default()
    );
    let one = string_requests(1, &mut work).unwrap();
    assert_eq!(one.request_bytes_upper_bound, 1);
    assert_eq!(one.allocation_requests_upper_bound, 1);
    assert_eq!(
        string_requests(100, &mut work)
            .unwrap()
            .request_bytes_upper_bound,
        100
    );
    assert!(string_requests(usize::MAX, &mut work).is_err());
    assert_eq!(
        string_requests(isize::MAX as usize, &mut work)
            .unwrap()
            .request_bytes_upper_bound,
        isize::MAX as usize
    );
    assert!(
        ReaderDiagnosticRequests {
            request_bytes_upper_bound: usize::MAX,
            allocation_requests_upper_bound: 0
        }
        .plus(one)
        .is_err()
    );
}

#[test]
fn decimal_scale_minus_128_keeps_the_original_destination_requests() {
    assert_eq!(scaled_length(78, -128).unwrap(), 206);
    assert_eq!(scaled_length(77, -128).unwrap(), 205);
    assert_eq!(scaled_length(40, 38).unwrap(), 41);
    let c = control();
    let mut work = CompileCheckpoints::try_new(&c, CompilePhase::Decode).unwrap();
    let scaled = decimal_error("Decimal256", 78, 76, -128, &mut work).unwrap();
    let plain = decimal_error("Decimal256", 78, 76, 0, &mut work).unwrap();
    assert!(scaled.request_bytes_upper_bound > plain.request_bytes_upper_bound);
}

#[test]
fn independent_original_error_templates_fit_the_rendered_lengths() {
    let c = control();
    let mut work = CompileCheckpoints::try_new(&c, CompilePhase::Decode).unwrap();
    let digits = decimal_digits(usize::MAX, &mut work).unwrap();
    let mut bad = vec![0xf0u8];
    bad.push(0x9f);
    let error = std::str::from_utf8(&bad).unwrap_err();
    assert!(error.to_string().len() <= utf8_error_length(digits, &mut work).unwrap());
    let row = usize::MAX;
    let range = 0..usize::MAX;
    let rendered = format!("Invalid UTF8 sequence at string index {row} ({range:?}): {error}");
    let bound = length(
        "Invalid UTF8 sequence at string index  (): ",
        &[
            digits,
            2 * digits + 2,
            utf8_error_length(digits, &mut work).unwrap(),
        ],
        &mut work,
    )
    .unwrap();
    assert!(rendered.len() <= bound);
    let name = "列🦀".repeat(320);
    let rendered = format!("Column '{name}' is declared as non-nullable but contains null values");
    assert_eq!(
        rendered.len(),
        length(
            "Column '' is declared as non-nullable but contains null values",
            &[name.len()],
            &mut work
        )
        .unwrap()
    );
    let scaled = format!("{}{}", i128::MIN, "0".repeat(128));
    assert_eq!(scaled.len(), scaled_length(40, -128).unwrap());
}

#[test]
fn formula_work_keeps_original_quantum_refusal_without_a_tail_recheck() {
    for cause in [
        CompileControlError::Cancelled,
        CompileControlError::DeadlineExceeded,
        CompileControlError::ResourceExhausted,
    ] {
        let c = Trace {
            calls: Mutex::new(Vec::new()),
            fail: Some((1, cause.clone())),
        };
        let mut work = CompileCheckpoints::try_new(&c, CompilePhase::Decode).unwrap();
        let error = (0..320)
            .try_for_each(|_| string_requests(100, &mut work).map(|_| ()))
            .unwrap_err();
        assert!(matches!(error, FlatPoolResourceError::Control(actual) if actual == cause));
        assert_eq!(*c.calls.lock().unwrap(), vec![0, 256]);
        assert_eq!(work.step(), Err(cause));
        assert_eq!(*c.calls.lock().unwrap(), vec![0, 256]);
    }
}
