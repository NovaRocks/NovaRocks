// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

//! Package version identity.
//! These contributions join a caller invoice; they are not allocation grants.

use crate::physical_node_v2::{self as resource, Model, NodeCodecError};
use novarocks_physical_plan as p;
use novarocks_proto::physical_package_v2 as wire;
use novarocks_scalar_types::{CompileCheckpoints, CompileControlError};
use std::{fmt, mem::size_of};

pub use crate::physical_node_v2::{
    NodeProjectionFacts as PackageMetadataProjectionFacts,
    NodeProjectionLimits as PackageMetadataProjectionLimits,
};

#[derive(Debug)]
pub enum PackageMetadataCodecError {
    Control(CompileControlError),
    Identity(p::IdentityError),
    Projection(NodeCodecError),
    InvalidShape(&'static str),
}
type Error = PackageMetadataCodecError;
impl From<CompileControlError> for Error {
    fn from(error: CompileControlError) -> Self {
        Self::Control(error)
    }
}
impl From<NodeCodecError> for Error {
    fn from(error: NodeCodecError) -> Self {
        match error {
            NodeCodecError::Control(cause) => Self::Control(cause),
            error => Self::Projection(error),
        }
    }
}
impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Control(error) => error.fmt(f),
            Self::Identity(error) => error.fmt(f),
            Self::Projection(error) => error.fmt(f),
            Self::InvalidShape(message) => f.write_str(message),
        }
    }
}
impl std::error::Error for PackageMetadataCodecError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Control(source) => Some(source),
            Self::Identity(source) => Some(source),
            Self::Projection(source) => Some(source),
            _ => None,
        }
    }
}

pub struct EncodedPackageMetadata {
    pub plan_version: Vec<u8>,
}
pub struct DecodedPackageMetadata {
    pub version: p::PlanVersionId,
}
fn gate(
    model: &Model,
    source: usize,
    limits: Option<PackageMetadataProjectionLimits>,
    admit: &mut impl FnMut(&PackageMetadataProjectionFacts) -> Result<(), CompileControlError>,
) -> Result<PackageMetadataProjectionFacts, Error> {
    // All known numerical axes and the parent's cumulative invoice precede
    // the next completed observation, including after lengths are captured.
    let facts = model.numerical_facts(source, 0, limits)?;
    admit(&facts)?;
    Ok(facts)
}
fn source_floor(source: usize, known: usize) -> Result<(), Error> {
    if source < known {
        Err(Error::InvalidShape(
            "package metadata source invoice is understated",
        ))
    } else {
        Ok(())
    }
}

/// Borrow one actual package and the caller's existing Encode checkpoints.
/// No namespace, allocation scope, entry or footer is minted here.
pub fn encode_package_metadata_observed(
    input: &p::FragmentPackage,
    source_retained_bytes: usize,
    limits: impl Into<Option<PackageMetadataProjectionLimits>>,
    admit: &mut impl FnMut(&PackageMetadataProjectionFacts) -> Result<(), CompileControlError>,
    work: &mut CompileCheckpoints<'_>,
) -> Result<(EncodedPackageMetadata, PackageMetadataProjectionFacts), Error> {
    let limits = limits.into();
    let mut model = Model::default();
    model.request::<u8>(16, 1)?;
    let facts = gate(&model, source_retained_bytes, limits, admit)?;
    let known = size_of::<p::FragmentPackage>();
    if limits.is_some() {
        source_floor(source_retained_bytes, known)?;
    }
    work.step()?;
    let mut plan_version = resource::reserve(16, work)?;
    for byte in input.version().as_bytes() {
        plan_version.push(*byte);
        work.step()?;
    }
    Ok((EncodedPackageMetadata { plan_version }, facts))
}

/// Validate the original plan identity.
pub fn decode_package_metadata_observed(
    input: &wire::FragmentPackage,
    source_retained_bytes: usize,
    limits: impl Into<Option<PackageMetadataProjectionLimits>>,
    admit: &mut impl FnMut(&PackageMetadataProjectionFacts) -> Result<(), CompileControlError>,
    work: &mut CompileCheckpoints<'_>,
) -> Result<(DecodedPackageMetadata, PackageMetadataProjectionFacts), Error> {
    let limits = limits.into();
    let facts = gate(&Model::default(), source_retained_bytes, limits, admit)?;
    let bytes: [u8; 16] = input
        .plan_version
        .as_slice()
        .try_into()
        .map_err(|_| Error::InvalidShape("plan version must contain exactly 16 bytes"))?;
    let version = p::PlanVersionId::try_new(bytes).map_err(Error::Identity)?;
    let known = resource::add(
        size_of::<wire::FragmentPackage>(),
        input.plan_version.capacity(),
    )?;
    if limits.is_some() {
        source_floor(source_retained_bytes, known)?;
    }
    work.step()?;
    Ok((DecodedPackageMetadata { version }, facts))
}

#[cfg(test)]
mod tests;
