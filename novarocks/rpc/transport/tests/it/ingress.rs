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

use hyper::body::Body;
use novarocks_rpc_transport::ingress::IngressRejection;
use tonic::Status;

#[test]
fn refusal_survives_a_trailers_only_response() {
    use IngressRejection::*;
    for (reason, busy) in [
        (BodyLimit, false),
        (RequestPreflight, false),
        (WaitingCapacity, true),
        (DataJobsFull, true),
        (HandoffBlocked, true),
    ] {
        let status = reason.status("arbitrary detail");
        assert_eq!(IngressRejection::from_status(&status), Some(reason));
        let response = status.into_http();
        assert!(response.body().is_end_stream());
        let decoded = Status::from_header_map(response.headers()).unwrap();
        assert_eq!(IngressRejection::from_status(&decoded), Some(reason));
        assert_eq!(reason.is_busy(), busy);
    }
}

#[test]
fn ambiguous_or_unrelated_status_does_not_prove_a_refusal() {
    let key = "x-novarocks-ingress-rejection";
    let mut wrong_code = Status::deadline_exceeded("data_jobs_full");
    wrong_code
        .metadata_mut()
        .insert(key, "data_jobs_full".parse().unwrap());
    let mut unknown = Status::resource_exhausted("body_limit");
    unknown
        .metadata_mut()
        .insert(key, "unknown".parse().unwrap());
    let mut repeated = IngressRejection::DataJobsFull.status("busy");
    repeated
        .metadata_mut()
        .append(key, "body_limit".parse().unwrap());
    for status in [
        wrong_code,
        unknown,
        repeated,
        Status::resource_exhausted("data_jobs_full"),
    ] {
        assert_eq!(IngressRejection::from_status(&status), None);
    }
}
