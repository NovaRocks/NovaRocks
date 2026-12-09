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

//! Shared declarations consumed by scenario owners in the same domain. This
//! module declares no scenarios; discovery continues to use `scenarios::all`.

use crate::scenario::ScenarioHeavyReason;
use crate::scenario::{ScenarioEnv, ScenarioEnvRequirement};

pub(super) const PAIMON_SUSPENDED: &str =
    "Paimon provider is suspended until paimon-rust and its readers support Arrow 60 and zstd 0.14";

pub(super) const PRIVATE_REST: ScenarioHeavyReason = ScenarioHeavyReason {
    reason: "fixture",
    detail: "Starts a private Docker Iceberg REST warehouse with the original invocation budget.",
};

pub(super) const PRIVATE_REST_SPARK: ScenarioHeavyReason = ScenarioHeavyReason {
    reason: "fixture",
    detail: "Requires private Docker REST, object store and Spark to generate and verify deterministic data within the invocation.",
};

pub(super) const PROVIDER_FIXTURE: ScenarioHeavyReason = ScenarioHeavyReason {
    reason: "fixture",
    detail: "Requires an isolated Docker provider fixture or an explicitly supplied external catalog fixture.",
};

pub(super) const PREPARED_DATASET: ScenarioHeavyReason = ScenarioHeavyReason {
    reason: "dataset",
    detail: "Requires an explicitly prepared provider dataset or independently generated oracle receipt.",
};

pub(super) const EXPLICIT_DISTRIBUTED: ScenarioHeavyReason = ScenarioHeavyReason {
    reason: "cost",
    detail: "Explicit distributed lifecycle, protocol-fault or concurrency scenario outside the default functional baseline.",
};

pub(super) const DOCKER_ENVIRONMENT: &[ScenarioEnv] = &[
    ScenarioEnv::optional_value("DOCKER_CONTEXT", "Docker context override"),
    ScenarioEnv::optional_value("DOCKER_HOST", "Docker endpoint override"),
    ScenarioEnv::optional_value("DOCKER_TLS_VERIFY", "Docker TLS verification override"),
    ScenarioEnv::optional_value(
        "DOCKER_CERT_PATH",
        "Docker TLS credential directory override",
    ),
    ScenarioEnv::optional_value("DOCKER_CONFIG", "Docker configuration directory override"),
    ScenarioEnv::optional_value("NOVA_FIXTURE_STORE", "fixture store override"),
    ScenarioEnv::optional_value(
        "XDG_CONFIG_HOME",
        "fixture configuration directory override",
    ),
    ScenarioEnv::optional_value("XDG_CACHE_HOME", "fixture cache directory override"),
    ScenarioEnv::optional_value("XDG_STATE_HOME", "fixture state directory override"),
];

pub(super) const SHARED_MINIO_PUBLICATION_OVERRIDE: ScenarioEnv = ScenarioEnv::new(
    "NOVA_ENV_REST_ENV_FILE",
    "file-content",
    ScenarioEnvRequirement::Optional,
    "override the attached machine MinIO publication",
);
