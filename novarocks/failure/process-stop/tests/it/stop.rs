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

use novarocks_observation_markers::PROCESS_STOP;
use novarocks_process_stop::{Category, stop};
use std::os::unix::process::ExitStatusExt;

#[test]
fn shared_corruption_reports_the_component_before_aborting() {
    const CHILD: &str = "NOVA_PROCESS_STOP_CHILD";
    if std::env::var_os(CHILD).is_some() {
        stop(
            Category::SharedCorruption,
            "shared_queue",
            "invalid placement",
        );
    }
    let output = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "stop::shared_corruption_reports_the_component_before_aborting",
            "--nocapture",
        ])
        .env(CHILD, "1")
        .output()
        .unwrap();
    let log = String::from_utf8_lossy(&output.stderr);
    assert_eq!(output.status.signal(), Some(6), "{log}");
    assert!(log.contains(&format!("{PROCESS_STOP} category=shared_corruption component=shared_queue detail=invalid placement")), "{log}");
}
