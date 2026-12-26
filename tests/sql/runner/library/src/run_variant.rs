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

use crate::case_conditions::{CaseRequirements, RestIsolation};
use crate::config::FixtureStorageKind;
use crate::suite_manifest::PreparedDatasetRequirement;
use anyhow::{Result, ensure};
use novarocks_cluster_harness::LaunchProfile;
use std::collections::BTreeMap;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum RestFixture {
    Shared,
    Mv,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct FixtureVariant {
    pub rest: RestFixture,
    pub prepared_dataset: Option<PreparedDatasetRequirement>,
    pub publication_proxy: bool,
    pub mv_hook: bool,
}

impl FixtureVariant {
    fn bind(requirements: &CaseRequirements, storage: FixtureStorageKind) -> Result<Self> {
        let rest = match requirements.conditions.rest_isolation {
            Some(RestIsolation::Mv) => RestFixture::Mv,
            _ => RestFixture::Shared,
        };
        let exclusive = rest == RestFixture::Mv;
        ensure!(
            requirements.conditions.prepared_dataset.is_none()
                || (!exclusive && storage == FixtureStorageKind::Minio),
            "prepared_dataset requires the shared MinIO fixture"
        );
        ensure!(
            storage == FixtureStorageKind::Minio || !requirements.requires_minio_static_credentials,
            "Iceberg orphan fixture requires MinIO static credentials"
        );
        Ok(Self {
            rest,
            prepared_dataset: requirements.conditions.prepared_dataset.clone(),
            publication_proxy: requirements.publication_proxy,
            mv_hook: requirements.mv_hook,
        })
    }

    pub(crate) fn label(&self) -> String {
        let mut label = if let Some(requirement) = &self.prepared_dataset {
            format!(
                "dataset/{}/{}",
                requirement.dataset.as_str(),
                requirement.scale
            )
        } else {
            match self.rest {
                RestFixture::Shared => "shared-rest".to_owned(),
                RestFixture::Mv => "mv-rest".to_owned(),
            }
        };
        if self.publication_proxy {
            label.push_str("+publication");
        }
        if self.mv_hook {
            label.push_str("+mv-hook");
        }
        label
    }

    pub(crate) fn exclusive(&self) -> bool {
        self.rest == RestFixture::Mv
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct RunVariant {
    pub fixture: FixtureVariant,
    pub profile: LaunchProfile,
}

impl RunVariant {
    pub(crate) fn bind(
        requirements: &CaseRequirements,
        storage: FixtureStorageKind,
        requested_profile: Option<LaunchProfile>,
    ) -> Result<Self> {
        let fixture = FixtureVariant::bind(requirements, storage)?;
        let preferred = default_profile(requirements);
        let profile = requested_profile.unwrap_or(preferred);
        ensure!(
            requirements.conditions.prepared_dataset.is_none()
                || profile == LaunchProfile::Performance,
            "prepared_dataset requires the performance launch profile"
        );
        ensure!(
            !requirements.fault_profile || profile == LaunchProfile::FaultScenario,
            "development controls require the fault-scenario launch profile"
        );
        Ok(Self { fixture, profile })
    }
}

pub(crate) fn default_profile(requirements: &CaseRequirements) -> LaunchProfile {
    if requirements.conditions.prepared_dataset.is_some() {
        LaunchProfile::Performance
    } else {
        LaunchProfile::FaultScenario
    }
}

pub(crate) fn offline_fixture_label(requirements: &CaseRequirements) -> String {
    FixtureVariant::bind(requirements, FixtureStorageKind::Minio)
        .expect("all declared SQL fixture variants support MinIO")
        .label()
}

pub(crate) fn fixture_by_storage(
    requirements: &CaseRequirements,
) -> BTreeMap<&'static str, String> {
    [
        ("minio", FixtureStorageKind::Minio),
        ("aliyun-oss", FixtureStorageKind::NodeLocal),
    ]
    .into_iter()
    .filter_map(|(label, storage)| {
        FixtureVariant::bind(requirements, storage)
            .ok()
            .map(|fixture| (label, fixture.label()))
    })
    .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::preconfigured_catalogs::CatalogPurpose;

    #[test]
    fn exclusive_mv_respects_the_selected_store() {
        let mut requirements = CaseRequirements::default();
        requirements.conditions.rest_isolation = Some(RestIsolation::Mv);
        assert_eq!(fixture_by_storage(&requirements)["aliyun-oss"], "mv-rest");
        requirements.requires_minio_static_credentials = true;
        let supported = fixture_by_storage(&requirements);
        assert!(!supported.contains_key("aliyun-oss"));
        assert_eq!(supported["minio"], "mv-rest");
    }

    #[test]
    fn performance_profile_requires_clean_cases() {
        let storage = FixtureStorageKind::Minio;
        let mut requirements = CaseRequirements::default();
        let profile = Some(LaunchProfile::Performance);
        assert_eq!(
            RunVariant::bind(&requirements, storage, profile)
                .unwrap()
                .profile,
            LaunchProfile::Performance
        );
        requirements.fault_profile = true;
        assert!(RunVariant::bind(&requirements, storage, profile).is_err());
        assert_eq!(
            RunVariant::bind(&requirements, storage, None)
                .unwrap()
                .profile,
            LaunchProfile::FaultScenario
        );
    }

    #[test]
    fn ordinary_rest_publication_label_uses_the_actual_storage() {
        let mut req = CaseRequirements::default();
        req.conditions.catalogs = Some(vec![CatalogPurpose::Rest]);
        req.publication_proxy = true;
        assert_eq!(offline_fixture_label(&req), "shared-rest+publication");
        let labels = fixture_by_storage(&req);
        assert_eq!(labels["minio"], "shared-rest+publication");
        assert_eq!(labels["aliyun-oss"], "shared-rest+publication");
        req.conditions.rest_isolation = Some(RestIsolation::Mv);
        req.mv_hook = true;
        let labels = fixture_by_storage(&req);
        assert_eq!(labels["minio"], "mv-rest+publication+mv-hook");
        assert_eq!(labels["aliyun-oss"], "mv-rest+publication+mv-hook");
    }
}
