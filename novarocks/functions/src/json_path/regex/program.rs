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
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use super::class;
use super::parse::{Anchor, Node, Parsed, Reference, Repeat};
use super::{JsonRegexCompileError as Error, Stored, append};
use crate::aggregate_host_allocator::HostAggregateAllocator;
use novarocks_function_contract::json_path::JsonPathRegexFlags;
use novarocks_type_contract::CompileCheckpoints;

#[derive(Clone, Copy)]
pub(super) enum Instruction {
    Rune(char),
    Text {
        start: usize,
        end: usize,
    },
    Dot,
    Ascii {
        set: class::AsciiSet,
        negated: bool,
    },
    Class {
        start: usize,
        end: usize,
        bracketed: bool,
    },
    Anchor(Anchor),
    Branch {
        other: usize,
    },
    Jump {
        target: usize,
    },
    CaptureBegin(usize),
    CaptureEnd(usize),
    RepeatBegin {
        slot: usize,
        repeat: Repeat,
        exit: usize,
    },
    RepeatEnd {
        slot: usize,
        begin: usize,
    },
    RepeatExit(usize),
    Reference(Reference),
    Accept,
}

pub(super) struct Program {
    pub code: Stored<Instruction>,
    pub text: Stored<char>,
    pub classes: Stored<class::Step>,
    pub flags: JsonPathRegexFlags,
    pub groups: usize,
    pub repeats: usize,
}

#[derive(Clone, Copy)]
enum Work {
    Node(usize),
    Alternate { branch: usize, other: usize },
    PatchJump(usize),
    EndCapture(usize),
    EndRepeat { begin: usize, slot: usize },
}

impl Program {
    pub(super) fn compile(
        parsed: Parsed,
        flags: JsonPathRegexFlags,
        allocator: &HostAggregateAllocator,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<Self, Error> {
        let mut program = Self {
            code: Stored::new_in(allocator.clone()),
            text: parsed.text,
            classes: parsed.classes,
            flags,
            groups: parsed.groups,
            repeats: 0,
        };
        let mut pending = Stored::new_in(allocator.clone());
        append(&mut pending, Work::Node(parsed.root), work)?;
        while let Some(item) = pending.pop() {
            work.step()?;
            match item {
                Work::Node(node) => program.lower(parsed.nodes[node], &mut pending, work)?,
                Work::Alternate { branch, other } => {
                    let jump = append(&mut program.code, Instruction::Jump { target: 0 }, work)?;
                    program.code[branch] = Instruction::Branch {
                        other: program.code.len(),
                    };
                    append(&mut pending, Work::PatchJump(jump), work)?;
                    append(&mut pending, Work::Node(other), work)?;
                }
                Work::PatchJump(index) => {
                    program.code[index] = Instruction::Jump {
                        target: program.code.len(),
                    };
                }
                Work::EndCapture(group) => {
                    append(&mut program.code, Instruction::CaptureEnd(group), work)?;
                }
                Work::EndRepeat { begin, slot } => {
                    append(
                        &mut program.code,
                        Instruction::RepeatEnd { slot, begin },
                        work,
                    )?;
                    let exit = append(&mut program.code, Instruction::RepeatExit(slot), work)?;
                    let Instruction::RepeatBegin { exit: target, .. } = &mut program.code[begin]
                    else {
                        unreachable!("repeat was entered before lowering its child");
                    };
                    *target = exit;
                }
            }
        }
        append(&mut program.code, Instruction::Accept, work)?;
        Ok(program)
    }

    fn lower(
        &mut self,
        node: Node,
        pending: &mut Stored<Work>,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<(), Error> {
        let code = &mut self.code;
        let instruction = match node {
            Node::Empty => return Ok(()),
            Node::Rune(ch) => Instruction::Rune(ch),
            Node::Text { start, end } => Instruction::Text { start, end },
            Node::Dot => Instruction::Dot,
            Node::Ascii { set, negated } => Instruction::Ascii { set, negated },
            Node::Class {
                start,
                end,
                bracketed,
            } => Instruction::Class {
                start,
                end,
                bracketed,
            },
            Node::Anchor(anchor) => Instruction::Anchor(anchor),
            Node::Reference(reference) => Instruction::Reference(reference),
            Node::Pair { left, right } => {
                append(pending, Work::Node(right), work)?;
                append(pending, Work::Node(left), work)?;
                return Ok(());
            }
            Node::Alternate { preferred, other } => {
                let branch = append(code, Instruction::Branch { other: 0 }, work)?;
                append(pending, Work::Alternate { branch, other }, work)?;
                append(pending, Work::Node(preferred), work)?;
                return Ok(());
            }
            Node::Capture { child, group } => {
                append(code, Instruction::CaptureBegin(group), work)?;
                append(pending, Work::EndCapture(group), work)?;
                append(pending, Work::Node(child), work)?;
                return Ok(());
            }
            Node::Repeat { child, repeat } => {
                let slot = self.repeats;
                self.repeats += 1;
                let begin = append(
                    code,
                    Instruction::RepeatBegin {
                        slot,
                        repeat,
                        exit: 0,
                    },
                    work,
                )?;
                append(pending, Work::EndRepeat { begin, slot }, work)?;
                append(pending, Work::Node(child), work)?;
                return Ok(());
            }
        };
        append(code, instruction, work)?;
        Ok(())
    }
}
