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

use super::parse::Parser;
use super::{JsonRegexCompileError as Error, Stored, append, unicode};

#[derive(Clone, Copy)]
pub(super) enum AsciiSet {
    Digit,
    Word,
    Space,
}

#[derive(Clone, Copy)]
pub(super) enum Step {
    Empty,
    RuneRange {
        first: u32,
        last: u32,
    },
    Ascii {
        set: AsciiSet,
        negated: bool,
    },
    Property {
        property: unicode::Property,
        negated: bool,
    },
    Union,
    Intersect,
    Not,
}

#[derive(Clone, Copy)]
pub(super) enum Atom {
    Rune(u32),
    Set(Step),
}

#[derive(Clone, Copy, Default)]
struct Frame {
    negated: bool,
    union: bool,
    intersection: bool,
    read_any: bool,
}

pub(super) fn parse(parser: &mut Parser<'_, '_, '_>) -> Result<(), Error> {
    let mut frames = Stored::new_in(parser.data.classes.allocator().clone());
    let mut frame = open(parser)?;
    while let Some(ch) = parser.next()? {
        match ch {
            ']' if frame.read_any => {
                finish(parser, frame)?;
                let Some(mut parent) = frames.pop() else {
                    return Ok(());
                };
                append_operand(parser, &mut parent)?;
                frame = parent;
            }
            '&' if parser.eat('&')? => {
                if !frame.union {
                    emit(parser, Step::Empty)?;
                }
                finish_union(parser, &frame)?;
                frame.intersection = true;
                frame.read_any = true;
                frame.union = false;
            }
            '[' => {
                append(&mut frames, frame, parser.work)?;
                frame = open(parser)?;
            }
            _ => {
                let step = term(parser, ch)?;
                emit(parser, step)?;
                append_operand(parser, &mut frame)?;
            }
        }
    }
    Err(Error::Invalid(
        "unclosed regular expression character class",
    ))
}

fn open(parser: &mut Parser<'_, '_, '_>) -> Result<Frame, Error> {
    Ok(Frame {
        negated: parser.eat('^')?,
        ..Frame::default()
    })
}

fn append_operand(parser: &mut Parser<'_, '_, '_>, frame: &mut Frame) -> Result<(), Error> {
    if frame.union {
        emit(parser, Step::Union)?;
    }
    frame.read_any = true;
    frame.union = true;
    Ok(())
}

fn finish_union(parser: &mut Parser<'_, '_, '_>, frame: &Frame) -> Result<(), Error> {
    if frame.intersection {
        emit(parser, Step::Intersect)?;
    }
    Ok(())
}

fn finish(parser: &mut Parser<'_, '_, '_>, frame: Frame) -> Result<(), Error> {
    if !frame.union {
        emit(parser, Step::Empty)?;
    }
    finish_union(parser, &frame)?;
    if frame.negated {
        emit(parser, Step::Not)?;
    }
    Ok(())
}

fn term(parser: &mut Parser<'_, '_, '_>, ch: char) -> Result<Step, Error> {
    let first = class_atom(parser, ch)?;
    let Some(rest) = parser.rest.strip_prefix('-') else {
        return Ok(single(first));
    };
    if rest.starts_with(']') || rest.starts_with('[') || rest.starts_with("&&") || rest.is_empty() {
        return Ok(single(first));
    }
    parser.next()?;
    let next = parser.next()?.expect("a class range has an upper endpoint");
    match (first, class_atom(parser, next)?) {
        (Atom::Rune(first), Atom::Rune(last)) if first <= last => {
            Ok(Step::RuneRange { first, last })
        }
        (Atom::Rune(_), Atom::Rune(_)) => Err(Error::Invalid(
            "reversed regular expression character range",
        )),
        _ => Err(Error::Invalid(
            "a regular expression range requires character endpoints",
        )),
    }
}

fn single(atom: Atom) -> Step {
    match atom {
        Atom::Rune(ch) => Step::RuneRange {
            first: ch,
            last: ch,
        },
        Atom::Set(step) => step,
    }
}

fn class_atom(parser: &mut Parser<'_, '_, '_>, ch: char) -> Result<Atom, Error> {
    if ch != '\\' {
        return Ok(Atom::Rune(u32::from(ch)));
    }
    let ch = parser
        .next()?
        .ok_or(Error::Invalid("incomplete regular expression class escape"))?;
    if matches!(ch, '1'..='7') {
        return octal(parser, ch, 2);
    }
    escape(parser, ch)
}

fn emit(parser: &mut Parser<'_, '_, '_>, step: Step) -> Result<(), Error> {
    append(&mut parser.data.classes, step, parser.work).map(drop)
}

pub(super) fn escape(parser: &mut Parser<'_, '_, '_>, ch: char) -> Result<Atom, Error> {
    let negated = ch.is_ascii_uppercase();
    let set = match ch {
        'd' | 'D' => Some(AsciiSet::Digit),
        'w' | 'W' => Some(AsciiSet::Word),
        's' | 'S' => Some(AsciiSet::Space),
        _ => None,
    };
    if let Some(set) = set {
        return Ok(Atom::Set(Step::Ascii { set, negated }));
    }
    if matches!(ch, 'p' | 'P') {
        let property = if parser.eat('{')? {
            let name = parser.until('}', "unclosed regular expression Unicode property")?;
            unicode::property(name)
        } else {
            let mut name = [0; 4];
            let ch = parser.next()?.ok_or(Error::Invalid(
                "missing regular expression Unicode property",
            ))?;
            unicode::property(ch.encode_utf8(&mut name))
        }
        .ok_or(Error::Invalid(
            "unknown regular expression Unicode property",
        ))?;
        return Ok(Atom::Set(Step::Property { property, negated }));
    }
    let rune = match ch {
        'a' => '\u{7}',
        'b' => '\u{8}',
        'e' => '\u{1b}',
        'f' => '\u{c}',
        'n' => '\n',
        'r' => '\r',
        't' => '\t',
        'v' => '\u{b}',
        'c' => control_escape(parser)?,
        'x' => return hexadecimal(parser),
        '0' => return octal(parser, ch, 2),
        '1'..='7' => return octal(parser, ch, 2),
        _ => ch,
    };
    Ok(Atom::Rune(u32::from(rune)))
}

fn control_escape(parser: &mut Parser<'_, '_, '_>) -> Result<char, Error> {
    // Each prefix is idempotent except for the literal question mark.
    let mut ch = parser.next()?.ok_or(Error::Invalid(
        "missing regular expression control character",
    ))?;
    while ch == '\\' {
        ch = parser.next()?.ok_or(Error::Invalid(
            "incomplete regular expression control escape",
        ))?;
        if ch != 'c' {
            let atom = match ch {
                'a' => '\u{7}',
                'e' => '\u{1b}',
                'n' => '\n',
                'r' => '\r',
                't' => '\t',
                _ => ch,
            };
            return Ok(char::from_u32(u32::from(atom) & 0x9f).expect("masked control character"));
        }
        ch = parser.next()?.ok_or(Error::Invalid(
            "missing regular expression control character",
        ))?;
    }
    Ok(if ch == '?' {
        '\u{7f}'
    } else {
        char::from_u32(u32::from(ch) & 0x9f).expect("masked control character")
    })
}

fn hexadecimal(parser: &mut Parser<'_, '_, '_>) -> Result<Atom, Error> {
    let before = parser.rest;
    if !parser.eat('{')? {
        return Ok(Atom::Rune(u32::from('x')));
    }
    let mut value = 0;
    let mut digits = 0;
    while let Some(digit) = parser.peek().and_then(|ch| ch.to_digit(16)) {
        // Joni's wide hexadecimal syntax accepts at most eight digits
        // in a nonnegative Java int.
        if digits == 8 {
            return Err(Error::Invalid(
                "regular expression hexadecimal escape exceeds eight digits",
            ));
        }
        parser.next()?;
        value = (value << 4) | digit;
        if value > i32::MAX as u32 {
            return Err(Error::Invalid(
                "regular expression hexadecimal escape exceeds a nonnegative 32-bit value",
            ));
        }
        digits += 1;
    }
    if digits != 0 && parser.eat('}')? {
        return Ok(Atom::Rune(value));
    }
    parser.rest = before;
    Ok(Atom::Rune(u32::from('x')))
}

fn octal(parser: &mut Parser<'_, '_, '_>, first: char, more: usize) -> Result<Atom, Error> {
    let mut number = first.to_digit(8).expect("octal regular expression digit");
    for _ in 0..more {
        let Some(digit) = parser.peek().and_then(|ch| ch.to_digit(8)) else {
            break;
        };
        parser.next()?;
        number = number * 8 + digit;
    }
    Ok(Atom::Rune(number))
}
