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

mod be_type_metadata_funding;
mod bitwise_runtime_funding;
mod deployment_config;
mod int64_shift_runtime_funding;
mod json_object_invocation_runtime_funding;
mod narrow_shift_runtime_funding;
mod project_metadata_funding;
mod role_catalogs;
mod role_encoding;
mod role_environment;
mod statement_time;
mod window_output_schema_funding;

#[path = "../support/pooled_runtime.rs"]
mod pooled_runtime;
#[path = "../support/shift_runtime_funding_helpers.rs"]
mod shift_helpers;
#[path = "../support/shift_runtime_funding.rs"]
mod shift_support;
#[path = "../support/worker_preparation.rs"]
mod worker_preparation;

/// Process totals include allocations from unrelated tests in a parallel libtest run.
fn run_with_process_counters(module: &str, name: &str, body: fn()) {
    const CHILD: &str = "NOVAROCKS_SERVER_FUNDING_CHILD";
    const ENTERED: &str = "server-funding-child-entered:";
    let (_, module) = module.split_once("::").expect("funding test module");
    let path = format!("{module}::{name}");
    let marker = format!("{ENTERED} {path}");
    if std::env::var_os(CHILD).as_deref() == Some(std::ffi::OsStr::new(&path)) {
        eprintln!("{marker}");
        return body();
    }

    let output = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", &path, "--nocapture"])
        .env(CHILD, &path)
        .output()
        .expect("start funding test in its own process");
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

/// Look up only callable roots in the actual installed units.
fn call_roots(
    program: &novarocks_local_program::LocalProgram,
) -> impl Iterator<
    Item = (
        novarocks_local_program::ProgramRootRef,
        &novarocks_functions::PureCallSpecialization,
    ),
> {
    program.units().iter().enumerate().flat_map(|(u, unit)| {
        unit.roots()
            .iter()
            .enumerate()
            .filter_map(move |(r, root)| {
                let call = unit.calls().get(&root.use_id)?;
                Some((
                    novarocks_local_program::testkit::root(u, u32::try_from(r).unwrap()),
                    call,
                ))
            })
    })
}
