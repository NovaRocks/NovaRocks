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

//! Freeze one completed SQL plan into v2 FragmentPackage wire bytes.
//!
//! SQL freezes expression units and relational calls before extraction. Each scan's
//! frozen read is authored from the plan and the freeze that produced it; each
//! written target's frozen recipe is authored from the write session that
//! sealed it; the original extraction law publishes the checked packages; the
//! v2 sender encodes them.
//!
//! The host provides the [`CompiledPackageCarrier`] plan and wire limits and
//! the generated receiver resource model alongside the compiled backend.

use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;

use super::CompletedPhysicalPlanCandidate;
use novarocks_connector_types::ConnectorWriteRecipeDraft;
use novarocks_physical_plan::{
    ConnectorReadOccurrenceId, FragmentId, FragmentPackage, WriteTargetOrdinal,
    map_fragment_packages_input_derived,
};
#[cfg(any(test, feature = "test-support"))]
use novarocks_plan_codec::physical_package_v2::PackageDecodeLimits;
use novarocks_plan_codec::physical_package_v2::PackageFreezeError;
use novarocks_plan_codec::resource_preflight_v2::{
    DecodeProjectionLimits, FragmentDecodeResourceModel,
};
use novarocks_scalar_types::PureCompileControl;

use super::package_reads::FrozenReadEncoding;
use super::package_reads::author_frozen_reads;

/// Host-owned configuration of the compiled package carrier.
///
/// The immutable generated receiver model and its wire ceilings are supplied
/// by the one startup composition.
#[derive(Clone)]
pub struct CompiledPackageCarrier {
    receiver_model: Arc<FragmentDecodeResourceModel>,
    receiver_limits: DecodeProjectionLimits,
}

impl CompiledPackageCarrier {
    pub fn new(
        receiver_model: Arc<FragmentDecodeResourceModel>,
        receiver_limits: DecodeProjectionLimits,
    ) -> Self {
        Self {
            receiver_model,
            receiver_limits,
        }
    }

    /// The same immutable generated model the host supplied to its receiver.
    pub fn receiver_model(&self) -> &Arc<FragmentDecodeResourceModel> {
        &self.receiver_model
    }

    pub const fn receiver_limits(&self) -> DecodeProjectionLimits {
        self.receiver_limits
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn for_test() -> Self {
        let control = novarocks_sql::compiler::SqlCompileControl::unbounded();
        Self::new(
            Arc::new(FragmentDecodeResourceModel::try_new(&control).expect("test package model")),
            PackageDecodeLimits::FROZEN.wire,
        )
    }
}

impl fmt::Debug for CompiledPackageCarrier {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CompiledPackageCarrier")
            .field("receiver_limits", &self.receiver_limits)
            .finish_non_exhaustive()
    }
}

/// Every fragment's v2 package bytes under the original plan limits. `encodings` are
/// what the freeze of each of the plan's connector reads kept; `writes` is the
/// frozen recipe of exactly each target the plan writes.
#[cfg(any(test, feature = "test-support"))]
pub fn freeze_fragment_packages(
    candidate: &CompletedPhysicalPlanCandidate,
    encodings: &BTreeMap<ConnectorReadOccurrenceId, FrozenReadEncoding>,
    writes: &BTreeMap<WriteTargetOrdinal, ConnectorWriteRecipeDraft>,
    control: &dyn PureCompileControl,
) -> Result<BTreeMap<FragmentId, Vec<u8>>, PackageFreezeError> {
    let carrier = CompiledPackageCarrier::new(
        Arc::new(FragmentDecodeResourceModel::try_new(control)?),
        PackageDecodeLimits::FROZEN.wire,
    );
    map_checked_packages(candidate, encodings, writes, control, |package| {
        encode_checked_package(&package, &carrier, control)
    })
    .map(|(packages, _)| packages)
}

/// Every fragment's checked v2 package, before encoding. The extraction law
/// routes each writer's recipe by its target ordinal and refuses a missing or
/// unused one.
#[cfg(any(test, feature = "test-support"))]
pub fn extract_checked_packages(
    candidate: &CompletedPhysicalPlanCandidate,
    encodings: &BTreeMap<ConnectorReadOccurrenceId, FrozenReadEncoding>,
    writes: &BTreeMap<WriteTargetOrdinal, ConnectorWriteRecipeDraft>,
    control: &dyn PureCompileControl,
) -> Result<BTreeMap<FragmentId, FragmentPackage>, PackageFreezeError> {
    map_checked_packages(candidate, encodings, writes, control, Ok).map(|(packages, _)| packages)
}

struct PackageProjectionError<E>(E);

impl<E: From<PackageFreezeError>> From<novarocks_physical_plan::FragmentPackageExtractionError>
    for PackageProjectionError<E>
{
    fn from(error: novarocks_physical_plan::FragmentPackageExtractionError) -> Self {
        Self(
            match error {
                novarocks_physical_plan::FragmentPackageExtractionError::Control(cause) => {
                    PackageFreezeError::Control(cause)
                }
                other => PackageFreezeError::Extraction(format!("{other:?}")),
            }
            .into(),
        )
    }
}

// Design: ADR-0429 (docs/adr/ADR-0429-freeze-static-plans-before-placing-tasks.md)
pub fn map_checked_packages<T, E: From<PackageFreezeError>>(
    candidate: &CompletedPhysicalPlanCandidate,
    encodings: &BTreeMap<ConnectorReadOccurrenceId, FrozenReadEncoding>,
    writes: &BTreeMap<WriteTargetOrdinal, ConnectorWriteRecipeDraft>,
    control: &dyn PureCompileControl,
    mut project: impl FnMut(FragmentPackage) -> Result<T, E>,
) -> Result<
    (
        BTreeMap<FragmentId, T>,
        Vec<novarocks_physical_plan::RuntimeFilterBinding>,
    ),
    E,
> {
    let plan = candidate.plan();
    let scans = author_frozen_reads(plan, encodings, control)?;
    map_fragment_packages_input_derived(plan, &scans, writes, control, |package| {
        project(package).map_err(PackageProjectionError)
    })
    .map_err(|error| error.0)
}

/// The exact wire bytes of one checked package.
#[cfg(any(test, feature = "test-support"))]
pub fn encode_checked_package(
    package: &FragmentPackage,
    carrier: &CompiledPackageCarrier,
    control: &dyn PureCompileControl,
) -> Result<Vec<u8>, PackageFreezeError> {
    novarocks_plan_codec::physical_package_v2::freeze_fragment_package(
        package,
        carrier.receiver_model(),
        carrier.receiver_limits(),
        control,
    )
}
