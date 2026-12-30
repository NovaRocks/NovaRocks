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

use novarocks_cluster_types::{NodeReading, testkit::worker_process_id};
use novarocks_rpc_codec::{ProtocolErrorKind, node_status};
use std::time::Duration;

fn reading() -> NodeReading {
    NodeReading {
        processors: 8,
        uptime: Duration::from_millis(90_500),
        process_cpu_load: Some(0.25),
        system_cpu_load: Some(1.0),
        memory_limit_bytes: u64::MAX,
        allocator_bytes: Some(0),
        other_resident_bytes: Some(7),
    }
}

#[test]
fn a_node_reading_keeps_zero_apart_from_unknown() {
    let process = worker_process_id();
    let unknown = NodeReading {
        process_cpu_load: None,
        system_cpu_load: None,
        allocator_bytes: None,
        other_resident_bytes: None,
        ..reading()
    };
    for sent in [reading(), unknown] {
        let reply = node_status::respond(process, sent);
        assert_eq!(node_status::decode(process, reply).unwrap(), sent);
    }
    let reply = node_status::respond(process, reading());
    for (field, broken) in [
        ("processors", {
            let mut reply = reply.clone();
            reply.processors = None;
            reply
        }),
        ("memory_limit_bytes", {
            let mut reply = reply.clone();
            reply.memory_limit_bytes = None;
            reply
        }),
        ("process_cpu_load", {
            let mut reply = reply.clone();
            reply.process_cpu_load = Some(f64::NAN);
            reply
        }),
        ("system_cpu_load", {
            let mut reply = reply;
            reply.system_cpu_load = Some(1.5);
            reply
        }),
    ] {
        let error = node_status::decode(process, broken).unwrap_err();
        assert!(error.to_string().contains(field), "{error}");
    }
}

#[test]
fn a_node_reading_belongs_to_the_asked_process() {
    let (process, other) = (worker_process_id(), worker_process_id());
    let request = node_status::request(process);
    node_status::check_request(&request, process).unwrap();
    for error in [
        node_status::check_request(&request, other).unwrap_err(),
        node_status::decode(process, node_status::respond(other, reading())).unwrap_err(),
    ] {
        assert_eq!(error.kind(), &ProtocolErrorKind::Conflict);
    }
}
