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

//! Index-linked program for the expanded Trino Joni pattern domain. Limits on
//! mutable search state belong to the original host and search continuation.

use novarocks_functions::joni_unicode as unicode;

use allocator_api2::vec::Vec as HostVec;
use novarocks_functions::aggregate_host_allocator::HostAggregateAllocator;
use novarocks_functions::kernel_input::EvaluationCheckpoints;
use novarocks_functions::{AggregateStateAllocator, KernelFailure};
use std::sync::Arc;

use super::super::{parse, push_observed};
use parse::PatternRejection;

pub(in crate::regexp::f10) use unicode::{
    digit as digit_char, fold as case_fold, multi_case_folds, property as property_id,
    word as word_char,
};
pub(in crate::regexp::f10) fn fold_case_eq(left: char, right: char) -> bool {
    left == right || case_fold(left) == case_fold(right)
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(in crate::regexp::f10) enum JoniAnchor {
    StartText,
    StartLine,
    EndText,
    EndTextOrFinalLf,
    EndLine,
    WordBoundary { positive: bool },
    SearchStart,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(in crate::regexp::f10) enum JoniAssertion {
    Ahead {
        positive: bool,
    },
    Behind {
        positive: bool,
        start: usize,
        end: usize,
    },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(in crate::regexp::f10) struct LookbehindBranch {
    pub(in crate::regexp::f10) instruction: usize,
    pub(in crate::regexp::f10) characters: usize,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(in crate::regexp::f10) enum JoniInstruction {
    Empty,
    Never,
    RawByte(u8),
    Literal {
        ch: char,
        ignore_case: bool,
    },
    FoldedLiteral {
        start: usize,
        end: usize,
    },
    Dot {
        all: bool,
    },
    Class(usize),
    Anchor(JoniAnchor),
    Sequence {
        left: usize,
        right: usize,
    },
    Alternative {
        first: usize,
        second: usize,
    },
    Capture {
        group: usize,
        body: usize,
    },
    Backref {
        group: usize,
        ignore_case: bool,
    },
    Repeat {
        body: usize,
        min: u32,
        max: Option<u32>,
        greedy: bool,
    },
    Atomic {
        body: usize,
    },
    Look {
        body: usize,
        assertion: JoniAssertion,
    },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(in crate::regexp::f10) enum ClassNode {
    Empty,
    Range { first: u32, last: u32 },
    ByteRange { first: u8, last: u8 },
    Property(unicode::Property),
    Union { left: usize, right: usize },
    Intersection { left: usize, right: usize },
    Negate(usize),
    IgnoreCase(usize),
}

pub(in crate::regexp::f10) struct JoniProgram {
    pub(in crate::regexp::f10) root: usize,
    pub(in crate::regexp::f10) instructions: HostVec<JoniInstruction, HostAggregateAllocator>,
    pub(in crate::regexp::f10) capture_count: usize,
    pub(in crate::regexp::f10) lookbehind: HostVec<LookbehindBranch, HostAggregateAllocator>,
    pub(in crate::regexp::f10) folded_literals: HostVec<u32, HostAggregateAllocator>,
    pub(in crate::regexp::f10) classes: HostVec<ClassNode, HostAggregateAllocator>,
}

// A raw escape can leave the cursor inside a UTF-8 scalar. Joni tests
// such a byte against the single-byte set, without assigning it a Unicode
// property or treating it as the same-numbered Latin-1 scalar.
#[derive(Clone, Copy)]
pub(in crate::regexp::f10) struct ClassInput {
    lead: u8,
    scalar: Option<char>,
}

impl ClassInput {
    pub(in crate::regexp::f10) fn continuation(byte: u8) -> Self {
        Self {
            lead: byte,
            scalar: None,
        }
    }
}

impl From<char> for ClassInput {
    fn from(ch: char) -> Self {
        Self {
            lead: ch.encode_utf8(&mut [0; 4]).as_bytes()[0],
            scalar: Some(ch),
        }
    }
}

impl JoniProgram {
    pub(in crate::regexp::f10) fn compile(
        pattern: &str,
        pattern_width: Option<usize>,
        host: Arc<dyn AggregateStateAllocator>,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<Result<Self, PatternRejection>, KernelFailure> {
        work.flush()?;
        let allocator = HostAggregateAllocator::try_new_with_journal(host)?;
        parse::joni::compile(pattern, pattern_width, &allocator, work)
    }

    pub(in crate::regexp::f10) fn matches_class(
        &self,
        root: usize,
        ch: impl Into<ClassInput>,
        scratch: &mut JoniClassScratch,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<bool, KernelFailure> {
        scratch.matches(&self.classes, root, ch, work)
    }
}

#[derive(Clone, Copy)]
enum ClassFrame {
    Test { node: usize, ch: ClassInput },
    Union { right: usize, ch: ClassInput },
    Intersection { right: usize, ch: ClassInput },
    Negate,
}

pub(in crate::regexp::f10) struct JoniClassScratch {
    frames: HostVec<ClassFrame, HostAggregateAllocator>,
}

impl JoniClassScratch {
    pub(in crate::regexp::f10) fn new(allocator: &HostAggregateAllocator) -> Self {
        Self {
            frames: HostVec::new_in(allocator.clone()),
        }
    }

    pub(in crate::regexp::f10) fn matches(
        &mut self,
        nodes: &[ClassNode],
        root: usize,
        ch: impl Into<ClassInput>,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<bool, KernelFailure> {
        use ClassFrame as F;
        use ClassNode as N;

        self.frames.clear();
        push_observed(
            &mut self.frames,
            F::Test {
                node: root,
                ch: ch.into(),
            },
            work,
        )?;
        let mut result = false;
        while let Some(frame) = self.frames.pop() {
            work.step()?;
            match frame {
                F::Test { node, ch } => match nodes[node] {
                    N::Empty => result = false,
                    N::Range { first, last } => {
                        result = ch
                            .scalar
                            .is_some_and(|c| (first..=last).contains(&u32::from(c)))
                    }
                    N::ByteRange { first, last } => {
                        result = (first..=last).contains(&ch.lead);
                    }
                    N::Property(property) => {
                        result = ch.scalar.is_some_and(|c| property.contains(c))
                    }
                    N::Union { left, right } => {
                        push_observed(&mut self.frames, F::Union { right, ch }, work)?;
                        push_observed(&mut self.frames, F::Test { node: left, ch }, work)?;
                    }
                    N::Intersection { left, right } => {
                        push_observed(&mut self.frames, F::Intersection { right, ch }, work)?;
                        push_observed(&mut self.frames, F::Test { node: left, ch }, work)?;
                    }
                    N::Negate(child) => {
                        push_observed(&mut self.frames, F::Negate, work)?;
                        push_observed(&mut self.frames, F::Test { node: child, ch }, work)?;
                    }
                    N::IgnoreCase(child) => {
                        // Short-circuit OR across exact scalar representatives.
                        for folded in ch
                            .scalar
                            .into_iter()
                            .flat_map(|c| unicode::equivalents(case_fold(c)))
                            .filter(|&c| Some(c) != ch.scalar)
                        {
                            push_observed(
                                &mut self.frames,
                                F::Union {
                                    right: child,
                                    ch: folded.into(),
                                },
                                work,
                            )?;
                        }
                        push_observed(&mut self.frames, F::Test { node: child, ch }, work)?;
                    }
                },
                F::Union { right, ch } if !result => {
                    push_observed(&mut self.frames, F::Test { node: right, ch }, work)?;
                }
                F::Intersection { right, ch } if result => {
                    push_observed(&mut self.frames, F::Test { node: right, ch }, work)?;
                }
                F::Negate => result = !result,
                _ => (),
            }
        }
        Ok(result)
    }
}
