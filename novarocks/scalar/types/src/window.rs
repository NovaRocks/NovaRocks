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

//! Carrier-neutral frame vocabulary. Offset ownership belongs to the phase:
//! planner expressions before compilation, checked input roots after preparation.

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum WindowFrameUnits {
    Rows,
    Range,
    Groups,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum WindowBound<Offset> {
    UnboundedPreceding,
    Preceding(Offset),
    CurrentRow,
    Following(Offset),
    UnboundedFollowing,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct WindowFrame<Offset> {
    pub units: WindowFrameUnits,
    pub start: WindowBound<Offset>,
    pub end: WindowBound<Offset>,
    pub exclusion: WindowFrameExclusion,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum WindowFrameExclusion {
    NoOthers,
    CurrentRow,
    Group,
    Ties,
}

/// The projection supplies one BIGINT distance for ROWS/GROUPS. A RANGE
/// boundary and its comparison key share one type, independently per end.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum WindowFrameOffset<R> {
    Count(R),
    Range { boundary: R, comparison_key: R },
}

impl<T> WindowBound<T> {
    pub fn shape(&self) -> WindowBound<()> {
        match self {
            Self::UnboundedPreceding => WindowBound::UnboundedPreceding,
            Self::Preceding(_) => WindowBound::Preceding(()),
            Self::CurrentRow => WindowBound::CurrentRow,
            Self::Following(_) => WindowBound::Following(()),
            Self::UnboundedFollowing => WindowBound::UnboundedFollowing,
        }
    }
}
impl<T> WindowFrame<T> {
    /// Specialization depends on the frame shape. The window operator owns
    /// the actual offsets, which may differ across rows of one call.
    pub fn shape(&self) -> WindowFrame<()> {
        WindowFrame {
            units: self.units,
            start: self.start.shape(),
            end: self.end.shape(),
            exclusion: self.exclusion,
        }
    }
}
