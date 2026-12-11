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

use std::{ops::Range, sync::Arc};

use arrow_array::{Array, ArrayRef, LargeStringArray, StringArray, StringViewArray};
use novarocks_scalar_types::{CompileCheckpoints, ValueKind};
use novarocks_value_arrays::{
    ByteLayout,
    access::{ByteRegion as Backing, ByteSource},
    build::{RowWriter, ValueBuilder, WriteFailure},
};

use crate::{
    AggregateStateAllocator, FunctionValueType, KernelFailure, RowDataError,
    kernel_control::{internal, invalid},
    selected_copy::{ByteViewOutputCharge, byte_view_write_failure},
};

use super::{
    BorrowedBytes, BorrowedText, Bytes, RowFailure, RowInputs, RowResult, RowWork, Text,
    runtime::{Arguments, Inputs, Located, Output, RowCall, next_argument, validate_input},
};

fn byte_layout(ty: &FunctionValueType, text: bool) -> Option<ByteLayout> {
    let valid_domain = match ty.value_type().kind() {
        ValueKind::String | ValueKind::BoundedCharacter(_) => text,
        ValueKind::Binary => !text,
        _ => false,
    };
    ByteLayout::from_data_type(ty.data_type())
        .filter(|layout| valid_domain && layout.is_utf8() == text)
}

fn bind_bytes<'batch, 'types>(
    args: &mut Arguments<'batch, 'types>,
    text: bool,
) -> Result<Located<'batch, ByteSource<'batch>>, KernelFailure> {
    let (arg, ty) = next_argument(args)?;
    let layout = byte_layout(ty, text)
        .ok_or_else(|| invalid("byte reader differs from its selected value type"))?;
    let reader =
        ByteSource::parse(arg.array(), layout, None).map_err(KernelFailure::from_domain)?;
    Ok(Located { arg, reader })
}

enum TextCarrier<'a> {
    Utf8(&'a StringArray),
    Large(&'a LargeStringArray),
    View(&'a StringViewArray),
}

impl<'a> TextCarrier<'a> {
    fn bind(array: &'a dyn Array) -> Result<Self, KernelFailure> {
        let any = array.as_any();
        if let Some(values) = any.downcast_ref::<StringArray>() {
            Ok(Self::Utf8(values))
        } else if let Some(values) = any.downcast_ref::<LargeStringArray>() {
            Ok(Self::Large(values))
        } else if let Some(values) = any.downcast_ref::<StringViewArray>() {
            Ok(Self::View(values))
        } else {
            Err(internal("text reader received a foreign selected carrier"))
        }
    }

    fn row(&self, row: usize) -> Option<&'a str> {
        match self {
            Self::Utf8(values) => values.is_valid(row).then(|| values.value(row)),
            Self::Large(values) => values.is_valid(row).then(|| values.value(row)),
            Self::View(values) => values.is_valid(row).then(|| values.value(row)),
        }
    }
}

pub struct TextReader<'a> {
    values: TextCarrier<'a>,
    source: ByteSource<'a>,
}

fn bind_text<'batch, 'types>(
    args: &mut Arguments<'batch, 'types>,
) -> Result<Located<'batch, TextReader<'batch>>, KernelFailure> {
    let bound = bind_bytes(args, true)?;
    let values = TextCarrier::bind(bound.arg.array().as_ref())?;
    Ok(Located {
        arg: bound.arg,
        reader: TextReader {
            values,
            source: bound.reader,
        },
    })
}

impl Inputs for Text {
    type Bound<'batch> = Located<'batch, TextReader<'batch>>;

    fn validate<'a>(
        types: &mut dyn Iterator<Item = &'a FunctionValueType>,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<(), KernelFailure> {
        validate_input(types, work, |ty| byte_layout(ty, true).is_some())
    }

    fn bind<'batch, 'types>(
        args: &mut Arguments<'batch, 'types>,
    ) -> Result<Self::Bound<'batch>, KernelFailure> {
        bind_text(args)
    }

    fn read<'batch, 'row, 'control: 'row>(
        bound: &Self::Bound<'batch>,
        ordinal: usize,
        row: usize,
        work: &'row RowWork<'control>,
    ) -> Result<<Self as RowInputs>::Values<'batch, 'row, 'control>, KernelFailure> {
        let row = bound.at(ordinal, row);
        Ok(bound.reader.values.row(row).map(|text| TextValue {
            text,
            source: bound.reader.source,
            row,
            work,
        }))
    }
}

impl Inputs for BorrowedText {
    type Bound<'batch> = Located<'batch, TextReader<'batch>>;

    fn validate<'a>(
        types: &mut dyn Iterator<Item = &'a FunctionValueType>,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<(), KernelFailure> {
        <Text as Inputs>::validate(types, work)
    }

    fn bind<'batch, 'types>(
        args: &mut Arguments<'batch, 'types>,
    ) -> Result<Self::Bound<'batch>, KernelFailure> {
        bind_text(args)
    }

    fn read<'batch, 'row, 'control: 'row>(
        bound: &Self::Bound<'batch>,
        ordinal: usize,
        row: usize,
        work: &'row RowWork<'control>,
    ) -> Result<<Self as RowInputs>::Values<'batch, 'row, 'control>, KernelFailure> {
        let text = bound.reader.values.row(bound.at(ordinal, row));
        work.charge(text.map_or(0, str::len))?;
        Ok(text)
    }
}

impl Inputs for Bytes {
    type Bound<'batch> = Located<'batch, ByteSource<'batch>>;

    fn validate<'a>(
        types: &mut dyn Iterator<Item = &'a FunctionValueType>,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<(), KernelFailure> {
        validate_input(types, work, |ty| byte_layout(ty, false).is_some())
    }

    fn bind<'batch, 'types>(
        args: &mut Arguments<'batch, 'types>,
    ) -> Result<Self::Bound<'batch>, KernelFailure> {
        bind_bytes(args, false)
    }

    fn read<'batch, 'row, 'control: 'row>(
        bound: &Self::Bound<'batch>,
        ordinal: usize,
        row: usize,
        work: &'row RowWork<'control>,
    ) -> Result<<Self as RowInputs>::Values<'batch, 'row, 'control>, KernelFailure> {
        let row = bound.at(ordinal, row);
        let value = bound
            .reader
            .value(row)
            .map_err(KernelFailure::from_domain)?;
        Ok(value.map(|bytes| ByteValue {
            bytes,
            source: bound.reader,
            row,
            work,
        }))
    }
}

impl Inputs for BorrowedBytes {
    type Bound<'batch> = Located<'batch, ByteSource<'batch>>;

    fn validate<'a>(
        types: &mut dyn Iterator<Item = &'a FunctionValueType>,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<(), KernelFailure> {
        <Bytes as Inputs>::validate(types, work)
    }

    fn bind<'batch, 'types>(
        args: &mut Arguments<'batch, 'types>,
    ) -> Result<Self::Bound<'batch>, KernelFailure> {
        bind_bytes(args, false)
    }

    fn read<'batch, 'row, 'control: 'row>(
        bound: &Self::Bound<'batch>,
        ordinal: usize,
        row: usize,
        work: &'row RowWork<'control>,
    ) -> Result<<Self as RowInputs>::Values<'batch, 'row, 'control>, KernelFailure> {
        let value = bound
            .reader
            .value(bound.at(ordinal, row))
            .map_err(KernelFailure::from_domain)?;
        work.charge(value.map_or(0, <[u8]>::len))?;
        Ok(value)
    }
}

pub struct TextValue<'batch, 'work, 'control> {
    text: &'batch str,
    source: ByteSource<'batch>,
    row: usize,
    work: &'work RowWork<'control>,
}

pub struct ByteValue<'batch, 'work, 'control> {
    bytes: &'batch [u8],
    source: ByteSource<'batch>,
    row: usize,
    work: &'work RowWork<'control>,
}

pub struct TextRegion<'batch> {
    slice: &'batch str,
    backing: Option<Backing<'batch>>,
}

pub struct ByteRegion<'batch> {
    slice: &'batch [u8],
    backing: Option<Backing<'batch>>,
}

fn region_backing(
    source: ByteSource<'_>,
    row: usize,
    range: Range<usize>,
) -> Result<Option<Backing<'_>>, KernelFailure> {
    Ok(source
        .backing_region(row)
        .map_err(KernelFailure::from_domain)?
        .map(|backing| Backing {
            buffer: backing.buffer,
            offset: backing.offset + range.start,
            len: range.len(),
        }))
}

impl<'batch, 'work, 'control> TextValue<'batch, 'work, 'control> {
    pub fn chars(&self) -> impl DoubleEndedIterator<Item = Result<char, KernelFailure>> {
        Metered::new(self.text.chars(), self.work)
    }

    pub fn region(&self, range: Range<usize>) -> Result<TextRegion<'batch>, KernelFailure> {
        self.work.charge(0)?;
        let slice = self
            .text
            .get(range.clone())
            .ok_or_else(|| invalid("borrowed text region must end on UTF-8 boundaries"))?;
        Ok(TextRegion {
            slice,
            backing: region_backing(self.source, self.row, range)?,
        })
    }

    pub fn with_opaque<R>(&self, f: impl FnOnce(&'batch str) -> R) -> Result<R, KernelFailure> {
        self.work.opaque(|| f(self.text))
    }
}

impl<'batch, 'work, 'control> ByteValue<'batch, 'work, 'control> {
    pub fn bytes(&self) -> impl DoubleEndedIterator<Item = Result<u8, KernelFailure>> {
        Metered::new(self.bytes.iter().copied(), self.work)
    }

    pub fn region(&self, range: Range<usize>) -> Result<ByteRegion<'batch>, KernelFailure> {
        self.work.charge(0)?;
        let slice = self
            .bytes
            .get(range.clone())
            .ok_or_else(|| invalid("borrowed byte region exceeds the selected input value"))?;
        Ok(ByteRegion {
            slice,
            backing: region_backing(self.source, self.row, range)?,
        })
    }

    pub fn with_opaque<R>(&self, f: impl FnOnce(&'batch [u8]) -> R) -> Result<R, KernelFailure> {
        self.work.opaque(|| f(self.bytes))
    }
}

struct Metered<'work, 'control, I> {
    iter: I,
    work: &'work RowWork<'control>,
    refused: bool,
}

impl<'work, 'control, I: Iterator> Metered<'work, 'control, I> {
    fn new(iter: I, work: &'work RowWork<'control>) -> Self {
        Self {
            iter,
            work,
            refused: false,
        }
    }

    fn advance(
        &mut self,
        read: impl FnOnce(&mut I) -> Option<I::Item>,
    ) -> Option<Result<I::Item, KernelFailure>> {
        if self.refused || self.iter.size_hint().1 == Some(0) {
            return None;
        }
        if let Err(error) = self.work.charge(1) {
            self.refused = true;
            return Some(Err(error));
        }
        read(&mut self.iter).map(Ok)
    }
}

impl<I: Iterator> Iterator for Metered<'_, '_, I> {
    type Item = Result<I::Item, KernelFailure>;

    fn next(&mut self) -> Option<Self::Item> {
        self.advance(Iterator::next)
    }
}

impl<I: DoubleEndedIterator> DoubleEndedIterator for Metered<'_, '_, I> {
    fn next_back(&mut self) -> Option<Self::Item> {
        self.advance(DoubleEndedIterator::next_back)
    }
}

pub struct TextWriter<'row, 'control>(ValueWriter<'row, 'control>);
pub struct ByteWriter<'row, 'control>(ValueWriter<'row, 'control>);

struct ValueWriter<'row, 'control> {
    row: RowWriter<'row>,
    charge: &'row ByteViewOutputCharge,
    work: &'row RowWork<'control>,
}

fn observe(work: &RowWork<'_>, units: usize) -> Result<(), KernelFailure> {
    if units == 0 {
        work.checkpoints.borrow_mut().flush()
    } else {
        work.charge(units)
    }
}

impl ValueWriter<'_, '_> {
    fn write(
        &mut self,
        f: impl FnOnce(
            &mut RowWriter<'_>,
            &mut dyn FnMut(std::alloc::Layout) -> Result<(), KernelFailure>,
            &mut dyn FnMut(usize) -> Result<(), KernelFailure>,
        ) -> Result<(), WriteFailure<KernelFailure>>,
    ) -> Result<(), KernelFailure> {
        self.work.charge(0)?;
        f(
            &mut self.row,
            &mut |layout| self.charge.grow(layout),
            &mut |n| observe(self.work, n),
        )
        .map_err(|error| {
            self.work
                .checkpoints
                .borrow_mut()
                .refuse(byte_view_write_failure(error))
        })
    }
}

impl TextWriter<'_, '_> {
    pub fn append(&mut self, value: &str) -> Result<(), KernelFailure> {
        self.0
            .write(|row, grow, work| row.write_str(value, grow, work))
    }

    pub fn append_char(&mut self, value: char) -> Result<(), KernelFailure> {
        self.append(value.encode_utf8(&mut [0; 4]))
    }

    pub fn borrow(&mut self, value: TextRegion<'_>) -> Result<(), KernelFailure> {
        match value.backing {
            Some(backing) => self.0.write(|row, grow, work| {
                row.write_string_region(
                    backing.buffer,
                    backing.offset..backing.offset + backing.len,
                    value.slice,
                    grow,
                    work,
                )
            }),
            None => self.append(value.slice),
        }
    }
}

impl ByteWriter<'_, '_> {
    pub fn append(&mut self, value: &[u8]) -> Result<(), KernelFailure> {
        self.0
            .write(|row, grow, work| row.write_bytes(value, grow, work))
    }

    pub fn append_byte(&mut self, value: u8) -> Result<(), KernelFailure> {
        self.append(&[value])
    }

    pub fn borrow(&mut self, value: ByteRegion<'_>) -> Result<(), KernelFailure> {
        match value.backing {
            Some(backing) => self.0.write(|row, grow, work| {
                row.write_binary_region(
                    backing.buffer,
                    backing.offset..backing.offset + backing.len,
                    grow,
                    work,
                )
            }),
            None => self.append(value.slice),
        }
    }
}

pub struct ByteBuffer {
    values: ValueBuilder,
    charge: ByteViewOutputCharge,
}

impl ByteBuffer {
    fn start(
        ty: &FunctionValueType,
        text: bool,
        host: Option<&Arc<dyn AggregateStateAllocator>>,
    ) -> Result<Self, KernelFailure> {
        let layout = byte_layout(ty, text)
            .ok_or_else(|| invalid("byte writer has a foreign result layout"))?;
        Ok(Self {
            values: ValueBuilder::new(layout),
            charge: ByteViewOutputCharge::new(host)?,
        })
    }

    fn null(&mut self, work: &RowWork<'_>) -> Result<(), KernelFailure> {
        self.values
            .append_null(&mut |layout| self.charge.grow(layout), &mut |n| {
                observe(work, n)
            })
            .map_err(byte_view_write_failure)
    }

    fn finish(self, work: &RowWork<'_>) -> Result<ArrayRef, KernelFailure> {
        work.charge(0)?;
        self.charge
            .finish(self.values, &mut work.checkpoints.borrow_mut())
    }
}

fn complete(
    writer: ValueWriter<'_, '_>,
    result: Result<RowResult<()>, RowFailure>,
    ordinal: usize,
) -> Result<(bool, Option<RowDataError>), KernelFailure> {
    writer.work.charge(0)?;
    match result {
        Ok(RowResult::Value(())) => {
            writer
                .row
                .commit(&mut |layout| writer.charge.grow(layout), &mut |n| {
                    observe(writer.work, n)
                })
                .map_err(byte_view_write_failure)?;
            Ok((false, None))
        }
        Ok(RowResult::Null) => {
            writer.row.abort();
            Ok((true, None))
        }
        Err(RowFailure::Data(cause)) => {
            writer.row.abort();
            Ok((true, Some(cause.with_selected_ordinal(ordinal))))
        }
        Err(RowFailure::Call(cause)) => Err(cause),
    }
}

macro_rules! byte_output {
    ($marker:ty, $writer:ident, $text:literal) => {
        impl Output for $marker {
            type Buffer = ByteBuffer;

            fn validate(ty: &FunctionValueType) -> Result<(), KernelFailure> {
                byte_layout(ty, $text)
                    .ok_or_else(|| invalid("byte writer differs from its exact selected result"))
                    .map(|_| ())
            }

            fn start(
                ty: &FunctionValueType,
                _: usize,
                host: Option<&Arc<dyn AggregateStateAllocator>>,
            ) -> Result<Self::Buffer, KernelFailure> {
                ByteBuffer::start(ty, $text, host)
            }

            fn null(output: &mut Self::Buffer, work: &RowWork<'_>) -> Result<(), KernelFailure> {
                output.null(work)
            }

            fn write_row<'control>(
                output: &mut Self::Buffer,
                ordinal: usize,
                work: &RowWork<'control>,
                run: impl RowCall<Self>,
            ) -> Result<Option<RowDataError>, KernelFailure> {
                let (null, error) = {
                    let mut writer = $writer(ValueWriter {
                        row: output.values.begin_row(),
                        charge: &output.charge,
                        work,
                    });
                    let result = run.invoke(work, &mut writer);
                    let $writer(transaction) = writer;
                    complete(transaction, result, ordinal)?
                };
                if null {
                    output.null(work)?;
                }
                Ok(error)
            }

            fn finish(output: Self::Buffer, work: &RowWork<'_>) -> Result<ArrayRef, KernelFailure> {
                output.finish(work)
            }
        }
    };
}

byte_output!(Text, TextWriter, true);
byte_output!(Bytes, ByteWriter, false);
