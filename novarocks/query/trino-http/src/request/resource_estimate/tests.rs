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
use axum::http::{HeaderValue, StatusCode};

fn parse(lines: &[&str]) -> Result<RequestEstimates, RequestRejection> {
    let mut headers = HeaderMap::new();
    for line in lines {
        headers.append(
            "x-trino-resource-estimate",
            HeaderValue::from_str(line).unwrap(),
        );
    }
    decode(&headers)
}

#[test]
fn repeated_lines_decode_before_last_exact_name_wins() {
    let estimates = parse(&[
        " , CPU_TIME = bad, EXECUTION_TIME = 1%73, ,",
        "CPU_TIME = 2s, PEAK_MEMORY = 1GB ",
    ])
    .unwrap();
    assert_eq!(estimates.execution_millis, Some(1_000));
    assert_eq!(estimates.cpu_millis, Some(2_000));
    assert_eq!(estimates.peak_bytes, Some(1_073_741_824));
    assert_eq!(parse(&["CPU_TIME=1%73"]).unwrap().cpu_millis, Some(1_000));
    for lines in [
        &["CPU_TIME=%zz", "CPU_TIME=2s"][..],
        &["CPU_TIME=1s=2s,CPU_TIME=3s"],
        &["CPU_TIME=1s,CPU_TIME"],
        &["CPU%5FTIME=2s"],
    ] {
        assert_eq!(parse(lines).unwrap_err().status, StatusCode::BAD_REQUEST);
    }
}

#[test]
fn distinct_spellings_must_agree_in_the_requested_units() {
    let estimates = parse(&[
        "CPU_TIME=1s,cpu_time=1000ms, Execution_Time=499us",
        "EXECUTION_TIME=0ms, peak_memory=1MB, PEAK_MEMORY=1048576B",
    ])
    .unwrap();
    assert_eq!(estimates.execution_millis, Some(0));
    assert_eq!(estimates.cpu_millis, Some(1_000));
    assert_eq!(estimates.peak_bytes, Some(1_048_576));
    for line in [
        "CPU_TIME=1s,cpu_time=2s",
        "cpu_time=2s,CPU_TIME=1s",
        "CPU_TIME=bad,cpu_time=2s",
        "Execution_Time=499us,EXECUTION_TIME=500us",
        "PEAK_MEMORY=1MB,peak_memory=1B",
    ] {
        assert_eq!(parse(&[line]).unwrap_err().status, StatusCode::BAD_REQUEST);
    }
}

#[test]
fn zero_and_rounded_millis_are_distinct_from_an_absent_estimate() {
    assert_eq!(parse(&[]).unwrap(), RequestEstimates::default());
    assert_eq!(parse(&[" , , "]).unwrap(), RequestEstimates::default());
    for (value, millis) in [("0s", 0), ("499us", 0), ("500us", 1)] {
        let estimates = parse(&[&format!("CPU_TIME={value}")]).unwrap();
        assert_eq!(
            estimates,
            RequestEstimates {
                cpu_millis: Some(millis),
                ..Default::default()
            }
        );
    }
    assert_eq!(parse(&["PEAK_MEMORY=0B"]).unwrap().peak_bytes, Some(0));
    assert_eq!(
        parse(&["PEAK_MEMORY=9223372036854775807B"])
            .unwrap()
            .peak_bytes,
        Some(i64::MAX as u64)
    );
}
