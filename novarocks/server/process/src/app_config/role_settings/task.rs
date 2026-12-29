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

use anyhow::Result;
use novarocks_cluster_types::ClusterRole;
use novarocks_config_value::parse_duration;
use novarocks_query::sql::session::registry::SessionPropertyDefaultVisibility as Visibility;

use super::{invalid, public_default, public_record};
use crate::app_config::RuntimeConfig;
use crate::deployment_config::{
    DefaultSource, FilePurpose, RoleDirectory, RuntimeState, public_declaration,
};

fn positive_count(text: &str) -> Option<i32> {
    text.parse::<i32>().ok().filter(|count| *count > 0)
}

pub(super) fn thread_count(text: &str, cores: usize) -> Option<i32> {
    if let Some(multiple) = text.strip_suffix('C') {
        let multiple = positive_count(multiple.trim_matches(|c| c <= '\u{20}'))?;
        multiple.checked_mul(i32::try_from(cores).ok()?)
    } else {
        positive_count(text)
    }
}

/// Only an explicit role value can supply a session default or a worker override.
pub(super) fn read_concurrency(input: &mut RoleDirectory) -> Result<Option<(i32, Visibility)>> {
    let declaration = public_declaration("task.concurrency");
    let Some(value) = input.take_public(declaration)? else {
        input.record_default(
            FilePurpose::Server,
            declaration.key,
            RuntimeState::Effective("automatic".into()),
            DefaultSource::DerivedByOwner,
            declaration.description,
        );
        return Ok(None);
    };
    let concurrency = positive_count(value.as_str())
        .filter(|value| value.count_ones() == 1)
        .ok_or_else(|| invalid(input, &value, "Expected a positive power of two"))?;
    let visibility = if value.is_sensitive() {
        Visibility::Private
    } else {
        Visibility::Public
    };
    public_record(
        input,
        declaration.key,
        &value,
        concurrency,
        declaration.description,
    );
    Ok(Some((concurrency, visibility)))
}

/// Both roles validate the public task keys. Only workers have a driver pool.
pub(super) fn apply_driver_settings(
    input: &mut RoleDirectory,
    runtime: &mut RuntimeConfig,
) -> Result<()> {
    let worker = input.role() == ClusterRole::Worker;
    let threads = public_declaration("task.max-worker-threads");
    // Before any driver setting is applied, this is the process CPU count.
    let cores = runtime.driver_threads;
    match input.take_public(threads)? {
        Some(value) => {
            let count = thread_count(value.as_str(), cores).ok_or_else(|| {
                invalid(
                    input,
                    &value,
                    "Expected a thread count or CPU multiple such as 2C yielding 1 to 2147483647 threads",
                )
            })?;
            if worker {
                runtime.driver_threads = count as usize;
                public_record(input, threads.key, &value, count, threads.description);
            } else {
                input.record_value(
                    threads.key,
                    &value,
                    RuntimeState::AcceptedNoEffect,
                    threads.description,
                );
            }
        }
        None if worker => input.record_default(
            FilePurpose::Server,
            threads.key,
            RuntimeState::Effective(cores.to_string()),
            DefaultSource::DerivedByOwner,
            threads.description,
        ),
        None => {}
    }
    for key in [
        "task.max-drivers-per-task",
        "task.min-drivers",
        "task.min-drivers-per-task",
        "task.initial-splits-per-node",
    ] {
        let declaration = public_declaration(key);
        let effective = worker && key == "task.max-drivers-per-task";
        if let Some(value) = input.take_public(declaration)? {
            let count = positive_count(value.as_str()).ok_or_else(|| {
                invalid(input, &value, "Expected an integer from 1 to 2147483647")
            })?;
            if effective {
                runtime.max_drivers_per_task = count;
                public_record(input, key, &value, count, declaration.description);
            } else {
                input.record_value(
                    key,
                    &value,
                    RuntimeState::AcceptedNoEffect,
                    declaration.description,
                );
            }
        } else if effective {
            public_default(
                input,
                key,
                runtime.max_drivers_per_task,
                declaration.description,
            );
        }
    }
    let interval = public_declaration("task.split-concurrency-adjustment-interval");
    if let Some(value) = input.take_public(interval)? {
        if !parse_duration(value.as_str()).is_ok_and(|duration| duration.millis() >= 1.0) {
            return Err(invalid(input, &value, "Expected a duration of at least 1ms").into());
        }
        input.record_value(
            interval.key,
            &value,
            RuntimeState::AcceptedNoEffect,
            interval.description,
        );
    }
    Ok(())
}
