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

//! Iterative Joni character-class sets, including nested negation and intersection.

use super::super::super::program::joni::{ClassNode, JoniClassScratch, multi_case_folds};
use super::{
    I, ParseResult, Parser, RAW_CLASS_BYTE, Width, case_fold, data, property_id, push_observed,
};
use allocator_api2::vec::Vec as HostVec;

#[derive(Clone, Copy)]
enum Atom {
    Scalar(u32),
    Node(usize),
}

#[derive(Clone, Copy, Default)]
struct Frame {
    atom: Option<Atom>,
    range_start: Option<u32>,
    // A shorthand contributes its set without replacing the previous
    // scalar lower bound. At the start of a class that bound is zero.
    previous: u32,
    completed_range: bool,
    union: Option<usize>,
    intersection: Option<usize>,
    negated: bool,
    seen: bool,
}

impl Parser<'_, '_, '_> {
    pub(super) fn class(&mut self) -> ParseResult<usize> {
        let mut frames = HostVec::new_in(self.program.classes.allocator().clone());
        let negated = self.eat('^')?;
        let mut frame = Frame {
            negated,
            ..Frame::default()
        };
        while let Some(ch) = self.next()? {
            let atom = match ch {
                ']' if frame.seen => {
                    let node = self.finish_class_union(&mut frame)?;
                    // Apply folding to the final set, after nested set operations
                    // and before the outer negation. Standalone shorthands stay exact.
                    let node = if frames.is_empty() && self.frame.mode.ignore_case {
                        self.class_node(ClassNode::IgnoreCase(node))?
                    } else {
                        node
                    };
                    let node = if frame.negated {
                        self.class_node(ClassNode::Negate(node))?
                    } else {
                        node
                    };
                    let Some(parent) = frames.pop() else {
                        return self.class_instruction(node, negated);
                    };
                    frame = parent;
                    // A nested set is unioned immediately, without replacing
                    // a pending scalar or becoming the start of a range.
                    self.class_union(&mut frame, node)?;
                    frame.seen = true;
                    continue;
                }
                '[' => {
                    if let Some(node) = self.posix()? {
                        Atom::Node(node)
                    } else {
                        let nested_negated = self.eat('^')?;
                        push_observed(&mut frames, frame, self.work)?;
                        frame = Frame {
                            negated: nested_negated,
                            ..Frame::default()
                        };
                        continue;
                    }
                }
                '&' if self.eat('&')? => {
                    let intersection = self.finish_class_union(&mut frame)?;
                    frame.intersection = Some(intersection);
                    frame.completed_range = false;
                    // An empty side is a valid empty set, including before the closing bracket.
                    frame.seen = true;
                    continue;
                }
                '-' if frame.range_start.is_none()
                    && self.input.peek() != Some(']')
                    && !self.input.remaining.starts_with("&&") =>
                {
                    // Joni permits a second dash after a completed range.
                    // [a-b-d] adds d, but neither c nor the interior dash.
                    if frame.completed_range {
                        frame.completed_range = false;
                        continue;
                    }
                    if let Some(previous) = frame.atom {
                        let start = match previous {
                            Atom::Scalar(value) => value,
                            Atom::Node(_) => {
                                self.flush_class_atom(&mut frame)?;
                                frame.previous
                            }
                        };
                        frame.atom = None;
                        frame.range_start = Some(start);
                        continue;
                    }
                    Atom::Scalar(u32::from('-'))
                }
                '\\' => {
                    let escaped = self.required("end pattern at escape")?;
                    match escaped {
                        'd' | 'D' | 'w' | 'W' | 's' | 'S' => Atom::Node(self.shorthand(escaped)?),
                        'p' | 'P' if self.input.peek() == Some('{') => {
                            Atom::Node(self.shorthand(escaped)?)
                        }
                        other => Atom::Scalar(self.escaped_scalar(other, true)?),
                    }
                }
                other => Atom::Scalar(u32::from(other)),
            };
            self.class_atom(&mut frame, atom)?;
        }
        Err(data("premature end of char-class"))
    }

    fn class_atom(&mut self, frame: &mut Frame, atom: Atom) -> ParseResult<()> {
        frame.seen = true;
        if let Atom::Scalar(value) = atom {
            frame.previous = value;
        }
        if let Some(first) = frame.range_start.take() {
            let Atom::Scalar(last) = atom else {
                return Err(data("invalid character class range"));
            };
            let node = self.class_node(class_range(first, last)?)?;
            self.class_union(frame, node)?;
            frame.completed_range = true;
        } else {
            frame.completed_range = false;
            self.flush_class_atom(frame)?;
            frame.atom = Some(atom);
        }
        Ok(())
    }

    fn flush_class_atom(&mut self, frame: &mut Frame) -> ParseResult<()> {
        if let Some(atom) = frame.atom.take() {
            let node = match atom {
                Atom::Scalar(value) => self.class_node(class_range(value, value)?)?,
                Atom::Node(node) => node,
            };
            self.class_union(frame, node)?;
        }
        Ok(())
    }

    fn class_union(&mut self, frame: &mut Frame, right: usize) -> ParseResult<()> {
        frame.union = Some(match frame.union {
            Some(left) => self.class_node(ClassNode::Union { left, right })?,
            None => right,
        });
        Ok(())
    }

    fn finish_class_union(&mut self, frame: &mut Frame) -> ParseResult<usize> {
        if frame.range_start.is_some() {
            return Err(data("invalid character class range"));
        }
        self.flush_class_atom(frame)?;
        let right = match frame.union.take() {
            Some(node) => node,
            None => self.class_node(ClassNode::Empty)?,
        };
        match frame.intersection.take() {
            Some(left) => self.class_node(ClassNode::Intersection { left, right }),
            None => Ok(right),
        }
    }

    fn class_node(&mut self, node: ClassNode) -> ParseResult<usize> {
        let index = self.program.classes.len();
        push_observed(&mut self.program.classes, node, self.work)?;
        Ok(index)
    }

    fn class_instruction(&mut self, node: usize, negated: bool) -> ParseResult<usize> {
        let mut instruction = self.emit(I::Class(node), Width::ONE)?;
        if self.frame.mode.ignore_case && !negated {
            let mut scratch = JoniClassScratch::new(self.program.classes.allocator());
            for ch in multi_case_folds() {
                self.work.step()?;
                if !scratch.matches(&self.program.classes, node, ch, self.work)? {
                    continue;
                }
                let folded = case_fold(ch);
                let start = self.program.folded_literals.len();
                for &value in folded.codes() {
                    push_observed(&mut self.program.folded_literals, value, self.work)?;
                }
                let extra = self.emit(
                    I::FoldedLiteral {
                        start,
                        end: self.program.folded_literals.len(),
                    },
                    Width::ONE,
                )?;
                instruction = self.alternative(instruction, extra)?;
            }
        }
        Ok(instruction)
    }

    fn posix(&mut self) -> ParseResult<Option<usize>> {
        let saved = self.input;
        if !self.eat(':')? {
            return Ok(None);
        }
        let negated = self.eat('^')?;
        let start = self.input;
        while self.input.peek().is_some_and(|ch| ch.is_ascii_alphabetic()) {
            self.next()?;
        }
        let name = start.before(self.input);
        if !self.eat(':')? || !self.eat(']')? {
            self.input = saved;
            return Ok(None);
        }
        if !matches!(
            name,
            "alnum"
                | "alpha"
                | "ascii"
                | "blank"
                | "cntrl"
                | "digit"
                | "graph"
                | "lower"
                | "print"
                | "punct"
                | "space"
                | "upper"
                | "word"
                | "xdigit"
        ) {
            return Err(data("invalid POSIX bracket type"));
        }
        let id = property_id(name).expect("standard POSIX character type in the pinned table");
        let node = self.class_node(ClassNode::Property(id))?;
        Ok(Some(if negated {
            self.class_node(ClassNode::Negate(node))?
        } else {
            node
        }))
    }

    pub(super) fn escaped_class(&mut self, kind: char) -> ParseResult<usize> {
        let node = self.shorthand(kind)?;
        self.emit(I::Class(node), Width::ONE)
    }

    fn shorthand(&mut self, kind: char) -> ParseResult<usize> {
        let range = |first, last| ClassNode::Range {
            first: u32::from(first),
            last: u32::from(last),
        };
        let node = match kind.to_ascii_lowercase() {
            'd' => self.class_node(range('0', '9'))?,
            's' => {
                let layout = self.class_node(range('\t', '\r'))?;
                let space = self.class_node(range(' ', ' '))?;
                self.class_node(ClassNode::Union {
                    left: layout,
                    right: space,
                })?
            }
            'w' => {
                let digit = self.class_node(range('0', '9'))?;
                let lower = self.class_node(range('a', 'z'))?;
                let upper = self.class_node(range('A', 'Z'))?;
                let underscore = self.class_node(range('_', '_'))?;
                let letter = self.class_node(ClassNode::Union {
                    left: lower,
                    right: upper,
                })?;
                let number_and_letter = self.class_node(ClassNode::Union {
                    left: digit,
                    right: letter,
                })?;
                self.class_node(ClassNode::Union {
                    left: number_and_letter,
                    right: underscore,
                })?
            }
            'p' => {
                let property = self.property()?;
                self.class_node(ClassNode::Property(property))?
            }
            _ => unreachable!("known character class shorthand"),
        };
        if kind.is_ascii_uppercase() {
            self.class_node(ClassNode::Negate(node))
        } else {
            Ok(node)
        }
    }
}

fn class_range(first: u32, last: u32) -> ParseResult<ClassNode> {
    let lower = first & !RAW_CLASS_BYTE;
    let upper = last & !RAW_CLASS_BYTE;
    if lower > upper {
        return Err(data("empty range in char class"));
    }
    let first_byte = first < 128 || first & RAW_CLASS_BYTE != 0;
    let last_byte = last < 128 || last & RAW_CLASS_BYTE != 0;
    if first_byte && last_byte {
        Ok(ClassNode::ByteRange {
            first: lower as u8,
            last: upper as u8,
        })
    } else {
        Ok(ClassNode::Range {
            first: lower,
            last: upper,
        })
    }
}
