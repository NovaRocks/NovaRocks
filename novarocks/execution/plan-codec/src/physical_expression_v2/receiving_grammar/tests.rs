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

//! Check the receiving grammar before expression materialization.

use super::*;
use novarocks_proto::physical_control_v2::Empty;

fn error<T>(result: Result<T, ExpressionCodecError>, expected: &'static str) {
    assert!(
        matches!(result, Err(ExpressionCodecError::InvalidShape(actual)) if actual == expected)
    );
}
fn bound(kind: wire::window_bound::Kind) -> wire::WindowBound {
    wire::WindowBound { kind: Some(kind) }
}

#[test]
fn receiving_frames_cover_units_exclusions_and_all_sparse_raw_bounds() {
    use wire::window_bound::Kind as K;
    for (wire, expected) in [
        (wire::WindowFrameUnits::Rows, p::WindowFrameUnits::Rows),
        (wire::WindowFrameUnits::Range, p::WindowFrameUnits::Range),
        (wire::WindowFrameUnits::Groups, p::WindowFrameUnits::Groups),
    ] {
        assert_eq!(decode_window_units(wire as i32).unwrap(), expected);
    }
    for (wire, expected) in [
        (
            wire::WindowFrameExclusion::NoOthers,
            p::WindowFrameExclusion::NoOthers,
        ),
        (
            wire::WindowFrameExclusion::CurrentRow,
            p::WindowFrameExclusion::CurrentRow,
        ),
        (
            wire::WindowFrameExclusion::Group,
            p::WindowFrameExclusion::Group,
        ),
        (
            wire::WindowFrameExclusion::Ties,
            p::WindowFrameExclusion::Ties,
        ),
    ] {
        assert_eq!(decode_window_exclusion(wire as i32).unwrap(), expected);
    }
    for (wire, expected) in [
        (
            K::UnboundedPreceding(Empty {}),
            p::WindowBound::UnboundedPreceding,
        ),
        (
            K::PrecedingCountRoot(0),
            p::WindowBound::Preceding(p::WindowFrameOffset::Count(RootOrdinal::new(0))),
        ),
        (
            K::PrecedingRange(wire::WindowRangeOffset {
                boundary_root: Some(u32::MAX),
                comparison_key_root: Some(0),
            }),
            p::WindowBound::Preceding(p::WindowFrameOffset::Range {
                boundary: RootOrdinal::new(u32::MAX),
                comparison_key: RootOrdinal::new(0),
            }),
        ),
        (K::CurrentRow(Empty {}), p::WindowBound::CurrentRow),
        (
            K::FollowingRange(wire::WindowRangeOffset {
                boundary_root: Some(0),
                comparison_key_root: Some(u32::MAX),
            }),
            p::WindowBound::Following(p::WindowFrameOffset::Range {
                boundary: RootOrdinal::new(0),
                comparison_key: RootOrdinal::new(u32::MAX),
            }),
        ),
        (
            K::FollowingCountRoot(u32::MAX),
            p::WindowBound::Following(p::WindowFrameOffset::Count(RootOrdinal::new(u32::MAX))),
        ),
        (
            K::UnboundedFollowing(Empty {}),
            p::WindowBound::UnboundedFollowing,
        ),
    ] {
        assert_eq!(decode_window_bound(&bound(wire)).unwrap(), expected);
    }
    let raw = wire::WindowFrame {
        units: wire::WindowFrameUnits::Groups as i32,
        exclusion: wire::WindowFrameExclusion::Ties as i32,
        start: Some(bound(K::FollowingCountRoot(u32::MAX))),
        end: Some(bound(K::PrecedingCountRoot(0))),
    };
    assert_eq!(
        decode_window_frame(&raw).unwrap(),
        p::WindowFrame {
            units: p::WindowFrameUnits::Groups,
            exclusion: p::WindowFrameExclusion::Ties,
            start: p::WindowBound::Following(p::WindowFrameOffset::Count(RootOrdinal::new(
                u32::MAX
            ))),
            end: p::WindowBound::Preceding(p::WindowFrameOffset::Count(RootOrdinal::new(0))),
        }
    );
    // This projection deliberately preserves bounds the semantic owner may
    // reject; it does not infer offsets or reorder start/end.
}

#[test]
fn receiving_frame_presence_and_closed_errors_keep_original_order() {
    use wire::window_bound::Kind as K;
    for raw in [0, -1, i32::MAX] {
        error(
            decode_window_units(raw),
            "window frame unit or exclusion is unknown or unspecified",
        );
        error(
            decode_window_exclusion(raw),
            "window frame unit or exclusion is unknown or unspecified",
        );
    }
    error(
        decode_window_bound(&wire::WindowBound { kind: None }),
        "window bound kind is absent",
    );
    error(
        decode_window_bound(&bound(K::PrecedingRange(wire::WindowRangeOffset {
            boundary_root: None,
            comparison_key_root: Some(0),
        }))),
        "window RANGE boundary root is absent",
    );
    error(
        decode_window_bound(&bound(K::FollowingRange(wire::WindowRangeOffset {
            boundary_root: Some(0),
            comparison_key_root: None,
        }))),
        "window RANGE comparison key root is absent",
    );
    let mut frame = wire::WindowFrame {
        units: 0,
        exclusion: 0,
        start: None,
        end: None,
    };
    error(decode_window_frame(&frame), "window frame bound is absent");
    frame.start = Some(wire::WindowBound { kind: None });
    error(decode_window_frame(&frame), "window bound kind is absent");
    frame.start = Some(bound(K::CurrentRow(Empty {})));
    error(decode_window_frame(&frame), "window frame bound is absent");
    frame.end = Some(wire::WindowBound { kind: None });
    error(decode_window_frame(&frame), "window bound kind is absent");
    frame.end = Some(bound(K::UnboundedFollowing(Empty {})));
    error(
        decode_window_frame(&frame),
        "window frame unit or exclusion is unknown or unspecified",
    );
    frame.units = wire::WindowFrameUnits::Rows as i32;
    error(
        decode_window_frame(&frame),
        "window frame unit or exclusion is unknown or unspecified",
    );
}
