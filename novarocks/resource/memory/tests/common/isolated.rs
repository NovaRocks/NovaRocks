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

//! Run a test that needs untouched process state in its own libtest process.

use std::process::Command;

const CHILD: &str = "NOVA_MEMORY_TEST_CHILD";
const ENTERED: &str = "memory-test-child-entered:";

pub fn run(module: &str, name: &str, body: fn()) {
    // The model runner starts a separate interpreter for each isolated test.
    if cfg!(miri) {
        return body();
    }
    let path = match module.split_once("::") {
        Some((_, suffix)) => format!("{suffix}::{name}"),
        None => name.to_owned(),
    };
    let marker = format!("{ENTERED} {path}");
    if std::env::var_os(CHILD).as_deref() == Some(std::ffi::OsStr::new(&path)) {
        eprintln!("{marker}");
        return body();
    }

    let output = Command::new(std::env::current_exe().expect("current test executable"))
        .args(["--exact", &path, "--nocapture"])
        .env(CHILD, &path)
        .output()
        .expect("start isolated memory test");
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.lines().any(|line| line == marker),
        "child did not enter {path}\n{stdout}\n{stderr}"
    );
    assert!(
        output.status.success(),
        "{path} exited with {}\n{stdout}\n{stderr}",
        output.status
    );
}
