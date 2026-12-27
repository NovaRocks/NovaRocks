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

//! Freeze the static plan once and preflight the exact bytes sent to every placement.
use super::{PackageEncodeError, PhysicalEncodeError, encode_fragment_package_with_creator};
use crate::resource_preflight_v2::{
    DecodeProjectionLimits, FragmentDecodeResourceModel, ResourceModelError,
};
use novarocks_physical_plan::FragmentPackage;
use novarocks_scalar_types::{
    CompileControlError, CompilePhase, PureCompileControl, ValueSchemaCreation,
    ValueTypeStorageLifetime,
};
use prost::Message;
use std::fmt;

#[derive(Debug)]
pub enum PackageFreezeError {
    Control(CompileControlError),
    Extraction(String),
    Encode(PackageEncodeError),
    Receiver(ResourceModelError),
    /// A carrier fact the plan states inconsistently.
    Facts(String),
    /// A frozen connector read the package cannot carry as frozen.
    Read(String),
    /// A frozen writer recipe the package cannot carry as frozen.
    Write(String),
}
impl fmt::Display for PackageFreezeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Control(cause) => cause.fmt(f),
            Self::Extraction(detail) => write!(f, "fragment package extraction: {detail}"),
            Self::Encode(error) => error.fmt(f),
            Self::Receiver(error) => error.fmt(f),
            Self::Facts(detail) => write!(f, "package carrier facts: {detail}"),
            Self::Read(detail) => write!(f, "frozen connector read: {detail}"),
            Self::Write(detail) => write!(f, "frozen writer recipe: {detail}"),
        }
    }
}
impl std::error::Error for PackageFreezeError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Control(cause) => Some(cause),
            Self::Encode(source) => Some(source),
            Self::Receiver(source) => Some(source),
            _ => None,
        }
    }
}
impl novarocks_failure_types::FailureProjection for PackageFreezeError {
    fn failure_fact(&self) -> novarocks_failure_types::FailureFact {
        use novarocks_failure_types::{FailureClass, FailureFact, FailureReason, domain};
        let code = match self {
            Self::Control(cause) => return cause.failure_fact(),
            Self::Encode(source) => return source.failure_fact(),
            Self::Receiver(source) => return source.failure_fact(),
            Self::Extraction(_) => 200,
            Self::Facts(_) => 201,
            Self::Read(_) => 202,
            Self::Write(_) => 203,
        };
        FailureFact::new(
            FailureClass::Invariant,
            FailureReason::new(domain::QUERY, std::num::NonZeroU16::new(code).unwrap()),
        )
    }
}

/// A completed plan the compiled carrier cannot freeze is refused through the
/// encoder's own error, keeping a caller's control cause primary.
impl From<PackageFreezeError> for PhysicalEncodeError {
    fn from(error: PackageFreezeError) -> Self {
        match error {
            PackageFreezeError::Control(cause) => Self::Control(cause),
            other => Self::from_domain(other),
        }
    }
}

impl From<CompileControlError> for PackageFreezeError {
    fn from(cause: CompileControlError) -> Self {
        Self::Control(cause)
    }
}

impl From<ResourceModelError> for PackageFreezeError {
    fn from(error: ResourceModelError) -> Self {
        match error {
            ResourceModelError::Control(cause) => Self::Control(cause),
            other => Self::Receiver(other),
        }
    }
}

/// A receiver refusal already owns its original typed cause; it is not a
/// successful encode whose ordinary tail may replace that cause.
pub fn is_receiver_refusal(error: &PhysicalEncodeError) -> bool {
    match error {
        PhysicalEncodeError::Source(source) => matches!(
            source.downcast_ref::<PackageFreezeError>(),
            Some(PackageFreezeError::Receiver(_))
        ),
        _ => false,
    }
}

/// Projects the checked package and qualifies the exact bytes for the receiver.
pub fn freeze_fragment_package(
    package: &FragmentPackage,
    receiver: &FragmentDecodeResourceModel,
    limits: DecodeProjectionLimits,
    control: &dyn PureCompileControl,
) -> Result<Vec<u8>, PackageFreezeError> {
    use crate::host_projection_v2::ProjectionFailure;

    // ADR-0276: allocation requests observe planning control. They never
    // acquire a client or internal result window.
    let mut request = |_| control.checkpoint(CompilePhase::LowerProgram, 0);
    let mut opaque = |_| control.checkpoint(CompilePhase::LowerProgram, 0);
    let mut creation =
        ValueSchemaCreation::new(ValueTypeStorageLifetime::pure(), &mut request, &mut opaque);
    let wire =
        encode_fragment_package_with_creator(package, &mut creation, control).map_err(|error| {
            match error {
                ProjectionFailure::Host(cause)
                | ProjectionFailure::Codec(PackageEncodeError::Control(cause)) => {
                    PackageFreezeError::Control(cause)
                }
                ProjectionFailure::Codec(other) => PackageFreezeError::Encode(other),
            }
        })?;
    let bytes = encode_freeze_buffer(&wire, &mut creation)?;
    receiver.preflight(&bytes, limits, control)?;
    Ok(bytes)
}

/// Encodes either freeze layer into a buffer whose entire capacity was reserved.
fn encode_freeze_buffer(
    message: &impl Message,
    creation: &mut ValueSchemaCreation<'_, CompileControlError>,
) -> Result<Vec<u8>, PackageFreezeError> {
    let len = message.encoded_len();
    let layout = std::alloc::Layout::array::<u8>(len).map_err(|_| {
        PackageFreezeError::Control(CompileControlError::from_domain(
            novarocks_scalar_types::owned_resources::layout::LayoutResourceError::Arithmetic,
        ))
    })?;
    creation
        .request_layout(layout)
        .map_err(PackageFreezeError::Control)?;
    let mut bytes = reserve_freeze_buffer(len)?;
    message
        .encode(&mut bytes)
        .map_err(|error| PackageFreezeError::Facts(format!("encode frozen buffer: {error}")))?;
    Ok(bytes)
}

fn reserve_freeze_buffer(len: usize) -> Result<Vec<u8>, PackageFreezeError> {
    let mut bytes = Vec::new();
    bytes
        .try_reserve_exact(len)
        .map_err(|_| PackageFreezeError::Control(CompileControlError::ResourceExhausted))?;
    Ok(bytes)
}

#[cfg(test)]
mod error_projection_tests {
    use super::super::PackageDecodeLimits;
    use super::*;
    struct Control;
    impl PureCompileControl for Control {
        fn checkpoint(&self, _: CompilePhase, _: u32) -> Result<(), CompileControlError> {
            Ok(())
        }
    }

    #[test]
    fn whole_freeze_buffer_reservation_failure_is_typed_resource() {
        use novarocks_failure_types::{FailureClass, FailureProjection};

        let error = reserve_freeze_buffer(isize::MAX as usize + 1).unwrap_err();
        assert_eq!(error.failure_fact().class(), FailureClass::Resource);
        assert_eq!(
            PhysicalEncodeError::from(error),
            PhysicalEncodeError::Control(CompileControlError::ResourceExhausted)
        );
    }

    #[test]
    fn receiver_refusals_keep_original_resource_data_and_schema_authors() {
        use novarocks_failure_types::{FailureClass, FailureProjection};
        use std::error::Error;
        for (original, class) in [
            (
                ResourceModelError::Limit("protobuf field occurrences exceed caller limit"),
                FailureClass::Resource,
            ),
            (ResourceModelError::Malformed, FailureClass::Data),
            (
                ResourceModelError::Schema("missing resource schema root"),
                FailureClass::Invariant,
            ),
        ] {
            let expected = original.failure_fact();
            let encoded = PhysicalEncodeError::from(PackageFreezeError::from(original.clone()));
            assert!(is_receiver_refusal(&encoded));
            assert_eq!(encoded.failure_fact(), expected);
            assert_eq!(expected.class(), class);
            let PhysicalEncodeError::Source(source) = &encoded else {
                panic!("original freeze author");
            };
            let freeze = source.downcast_ref::<PackageFreezeError>().unwrap();
            assert_eq!(
                freeze
                    .source()
                    .unwrap()
                    .downcast_ref::<ResourceModelError>(),
                Some(&original)
            );
            assert_eq!(encoded.to_string(), original.to_string());
        }
    }

    #[test]
    fn receiver_preflight_keeps_malformed_prefix_separate_from_a_capacity_refusal() {
        let control = Control;
        let model = FragmentDecodeResourceModel::try_new(&control).unwrap();
        // Resource preflight retains a malformed prefix's accounted work.
        // It does not replace Prost's later format verdict with a capacity error.
        let projection = model
            .preflight(&[0x80], PackageDecodeLimits::FROZEN.wire, &control)
            .unwrap();
        assert_eq!(
            projection.status,
            crate::resource_preflight_v2::ResourceCursorStatus::MalformedPrefix
        );
        let mut receiver = PackageDecodeLimits::FROZEN.wire;
        receiver.max_input_bytes = 0;
        assert!(matches!(
            model.preflight(&[0x80], receiver, &control),
            Err(ResourceModelError::Limit(_))
        ));
    }

    #[test]
    fn package_freeze_preserves_original_control_causes() {
        for cause in [
            CompileControlError::Cancelled,
            CompileControlError::DeadlineExceeded,
            CompileControlError::ResourceExhausted,
        ] {
            assert_eq!(
                PhysicalEncodeError::from(PackageFreezeError::Control(cause.clone())),
                PhysicalEncodeError::Control(cause)
            );
        }
    }
}
