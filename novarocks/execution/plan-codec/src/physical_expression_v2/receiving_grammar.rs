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

//! Closed receiving projections using the original Physical expression vocabulary.
//! Observation, source references and complete frame semantics belong to the caller.

use super::ExpressionCodecError;
use novarocks_expression_types::RootOrdinal;
use novarocks_physical_plan as p;
use novarocks_proto::physical_package_v2 as wire;

fn shape(message: &'static str) -> ExpressionCodecError {
    ExpressionCodecError::InvalidShape(message)
}

pub(crate) fn decode_window_units(units: i32) -> Result<p::WindowFrameUnits, ExpressionCodecError> {
    use wire::WindowFrameUnits as W;
    Ok(match W::try_from(units) {
        Ok(W::Rows) => p::WindowFrameUnits::Rows,
        Ok(W::Range) => p::WindowFrameUnits::Range,
        Ok(W::Groups) => p::WindowFrameUnits::Groups,
        Ok(W::Unspecified) | Err(_) => {
            return Err(shape(
                "window frame unit or exclusion is unknown or unspecified",
            ));
        }
    })
}

pub(crate) fn decode_window_exclusion(
    exclusion: i32,
) -> Result<p::WindowFrameExclusion, ExpressionCodecError> {
    use wire::WindowFrameExclusion as W;
    Ok(match W::try_from(exclusion) {
        Ok(W::NoOthers) => p::WindowFrameExclusion::NoOthers,
        Ok(W::CurrentRow) => p::WindowFrameExclusion::CurrentRow,
        Ok(W::Group) => p::WindowFrameExclusion::Group,
        Ok(W::Ties) => p::WindowFrameExclusion::Ties,
        Ok(W::Unspecified) | Err(_) => {
            return Err(shape(
                "window frame unit or exclusion is unknown or unspecified",
            ));
        }
    })
}

fn decode_range(
    value: &wire::WindowRangeOffset,
) -> Result<p::WindowFrameOffset, ExpressionCodecError> {
    Ok(p::WindowFrameOffset::Range {
        boundary: RootOrdinal::new(
            value
                .boundary_root
                .ok_or_else(|| shape("window RANGE boundary root is absent"))?,
        ),
        comparison_key: RootOrdinal::new(
            value
                .comparison_key_root
                .ok_or_else(|| shape("window RANGE comparison key root is absent"))?,
        ),
    })
}

pub(crate) fn decode_window_bound(
    bound: &wire::WindowBound,
) -> Result<p::WindowBound, ExpressionCodecError> {
    use wire::window_bound::Kind as K;
    Ok(
        match bound
            .kind
            .as_ref()
            .ok_or_else(|| shape("window bound kind is absent"))?
        {
            K::UnboundedPreceding(_) => p::WindowBound::UnboundedPreceding,
            K::PrecedingCountRoot(root) => {
                p::WindowBound::Preceding(p::WindowFrameOffset::Count(RootOrdinal::new(*root)))
            }
            K::PrecedingRange(value) => p::WindowBound::Preceding(decode_range(value)?),
            K::CurrentRow(_) => p::WindowBound::CurrentRow,
            K::FollowingCountRoot(root) => {
                p::WindowBound::Following(p::WindowFrameOffset::Count(RootOrdinal::new(*root)))
            }
            K::FollowingRange(value) => p::WindowBound::Following(decode_range(value)?),
            K::UnboundedFollowing(_) => p::WindowBound::UnboundedFollowing,
        },
    )
}

pub(crate) fn decode_window_frame(
    frame: &wire::WindowFrame,
) -> Result<p::WindowFrame, ExpressionCodecError> {
    // The original receiving reference pass checks ordered start/end presence
    // and kinds before its later units/exclusion validation. Preserve that
    // ordinary-error order for this complete projection as well.
    let start = decode_window_bound(
        frame
            .start
            .as_ref()
            .ok_or_else(|| shape("window frame bound is absent"))?,
    )?;
    let end = decode_window_bound(
        frame
            .end
            .as_ref()
            .ok_or_else(|| shape("window frame bound is absent"))?,
    )?;
    Ok(p::WindowFrame {
        start,
        end,
        units: decode_window_units(frame.units)?,
        exclusion: decode_window_exclusion(frame.exclusion)?,
    })
}

#[cfg(test)]
mod tests;
