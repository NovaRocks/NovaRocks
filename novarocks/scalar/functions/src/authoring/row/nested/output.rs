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

//! A single append-only tree for the call. Columns own no declaration
//! references. Each writer borrows one destination and its matching binding.

use super::super::{
    ByteRegion, ByteWriter, Bytes, RowFailure, RowOutput, Text, TextRegion, TextWriter, Variant,
    VariantWriter,
    bytes::ByteBuffer,
    private,
    runtime::{Output, RowCall, fixed_result},
    values::scratch,
};
use super::{
    Array, Binding, Element, Fields, Map, Nested, NestedValue, Row, RowWork, fixed, input::child,
};
use crate::{
    FunctionArgumentType, FunctionValueType, KernelFailure, RowDataError, ScalarCallInput,
    aggregate_scalar::{checked_list_output_offset, checked_map_output_offset},
    kernel_control::{compile_failure, internal, invalid},
    selected_copy::ByteViewOutputCharge,
};
use arrow_array::{ArrayRef, FixedSizeListArray, LargeListArray, ListArray, MapArray, StructArray};
use arrow_buffer::{
    BooleanBuffer, MutableBuffer, NullBuffer, OffsetBuffer, ScalarBuffer, alloc::ALIGNMENT,
};
use arrow_schema::DataType;
use novarocks_scalar_types::CompileCheckpoints;
use novarocks_value_arrays::ByteLayout;
use std::any::TypeId;
use std::{alloc::Layout, marker::PhantomData, sync::Arc};

mod segments;
mod series;
pub use series::SeriesValue;
#[cfg(test)]
mod tests;

type ResultSlot = Result<(), RowFailure>;
const EXHAUSTED: KernelFailure = KernelFailure::ResourceExhausted;

#[derive(Clone, Copy)]
pub(super) struct Context<'a, 'c> {
    pub(super) work: &'a RowWork<'c>,
    pub(super) charge: &'a ByteViewOutputCharge,
}

impl Context<'_, '_> {
    pub(super) fn reserve(
        &self,
        buf: &mut MutableBuffer,
        additional: usize,
    ) -> Result<(), KernelFailure> {
        let end = buf.len().checked_add(additional).ok_or(EXHAUSTED)?;
        if end > buf.capacity() {
            // Match MutableBuffer::try_reserve, including reallocation while
            // the old backing is still live.
            let target = end
                .checked_next_multiple_of(64)
                .ok_or(EXHAUSTED)?
                .max(buf.capacity().saturating_mul(2));
            let layout = Layout::from_size_align(target, ALIGNMENT).map_err(|_| EXHAUSTED)?;
            self.work.checkpoints.borrow_mut().flush()?;
            self.charge.grow(layout)?;
            buf.try_reserve(additional).map_err(|_| EXHAUSTED)?;
            self.work.checkpoints.borrow_mut().flush()?;
        }
        Ok(())
    }

    pub(super) fn bit(
        &self,
        buf: &mut MutableBuffer,
        index: usize,
        set: bool,
    ) -> Result<(), KernelFailure> {
        if index.is_multiple_of(8) {
            self.reserve(buf, 1)?;
            buf.push(0_u8);
        }
        if set {
            buf[index / 8] |= 1 << (index % 8);
        }
        Ok(())
    }
}

fn truncate_bits(buf: &mut MutableBuffer, len: usize) {
    buf.truncate(len.div_ceil(8));
    if !len.is_multiple_of(8) {
        buf[len / 8] &= (1 << (len % 8)) - 1;
    }
}

#[derive(Clone, Copy, Default)]
struct Position {
    len: usize,
    nulls: usize,
    bytes: usize,
    sources: usize,
}

#[derive(Clone, Copy)]
enum Action {
    Begin,
    Rollback,
    Commit,
}

#[derive(Default)]
pub(super) struct Column {
    pub(super) children: Vec<Column>,
    pub(super) data: MutableBuffer,
    pub(super) bytes: Option<Box<ByteBuffer>>,
    pub(super) sources: Vec<(usize, super::copy::CopyRule)>,
    deferred: Option<Box<segments::Segments>>,
    field_marker: Option<TypeId>,
    validity: MutableBuffer,
    position: Position,
    mark: Position,
}

pub struct Tree {
    ty: FunctionValueType,
    root: Column,
    charge: ByteViewOutputCharge,
}

fn check_layout(
    binding: Binding<'_>,
    work: &mut CompileCheckpoints<'_>,
) -> Result<(), KernelFailure> {
    work.step().map_err(compile_failure)?;
    match binding.data_type() {
        DataType::Struct(_)
        | DataType::FixedSizeList(..)
        | DataType::Map(..)
        | DataType::List(_)
        | DataType::LargeList(_) => {
            for i in 0..binding.value_type().child_count() {
                check_layout(child(binding, i)?, work)?;
            }
        }
        ty if ByteLayout::from_data_type(ty).is_some() || fixed::supported(ty) => {}
        _ => return Err(invalid("unsupported nested result carrier")),
    }
    Ok(())
}

pub(super) fn check_span(
    ty: &DataType,
    current: usize,
    additional: usize,
) -> Result<(), KernelFailure> {
    match ty {
        DataType::List(_) => {
            checked_list_output_offset(i32::try_from(current).map_err(|_| EXHAUSTED)?, additional)?;
        }
        DataType::Map(..) => {
            checked_map_output_offset(i32::try_from(current).map_err(|_| EXHAUSTED)?, additional)?;
        }
        DataType::LargeList(_) => {
            crate::selected_copy::checked_large_list_output_offset(
                i64::try_from(current).map_err(|_| invalid("invalid LargeList prefix"))?,
                additional,
            )?;
        }
        DataType::FixedSizeList(..) => {}
        _ => return Err(invalid("expected a list or map result")),
    }
    Ok(())
}

impl Column {
    fn new(binding: Binding<'_>, ctx: Context<'_, '_>) -> Result<Self, KernelFailure> {
        ctx.work.charge(1)?;
        let count = binding.value_type().child_count();
        let mut out = Self::default();
        if count != 0 {
            out.children = scratch(count, ctx.charge, ctx.work)?;
            for i in 0..count {
                out.children.push(Self::new(child(binding, i)?, ctx)?);
            }
        }
        match binding.data_type() {
            DataType::List(_) | DataType::Map(..) => {
                ctx.reserve(&mut out.data, 4)?;
                out.data.push(0_i32);
            }
            DataType::LargeList(_) => {
                ctx.reserve(&mut out.data, 8)?;
                out.data.push(0_i64);
            }
            ty if let Some(layout) = ByteLayout::from_data_type(ty) => {
                ctx.charge.grow(Layout::new::<ByteBuffer>())?;
                out.bytes = Some(Box::new(ByteBuffer::nested(layout, ctx.work)?));
            }
            _ => {}
        }
        Ok(out)
    }

    pub(super) fn len(&self) -> usize {
        self.position.len
    }

    fn child_len(&self) -> usize {
        self.deferred.as_deref().map_or(0, |plan| plan.total) + self.children[0].len()
    }

    fn visit(
        &mut self,
        binding: Binding<'_>,
        action: Action,
        work: &RowWork<'_>,
    ) -> Result<(), KernelFailure> {
        work.charge(1)?;
        match action {
            Action::Begin => {
                self.mark = self.position;
                self.mark.bytes = self.data.len();
                self.mark.sources = self.sources.len();
                if let Some(plan) = &mut self.deferred {
                    plan.begin();
                }
                if let Some(bytes) = &mut self.bytes {
                    bytes.begin()?;
                }
            }
            Action::Commit => {
                if let Some(bytes) = &mut self.bytes {
                    bytes.commit()?;
                }
            }
            Action::Rollback => {
                self.position = self.mark;
                self.sources.truncate(self.mark.sources);
                if let Some(plan) = &mut self.deferred {
                    plan.rollback(work)?;
                }
                if let Some(bytes) = &mut self.bytes {
                    bytes.rollback(work)?;
                } else {
                    truncate_bits(&mut self.validity, self.mark.len);
                    if matches!(binding.data_type(), DataType::Boolean) {
                        truncate_bits(&mut self.data, self.mark.len);
                    } else {
                        self.data.truncate(self.mark.bytes);
                    }
                }
            }
        }
        for (i, node) in self.children.iter_mut().enumerate() {
            node.visit(child(binding, i)?, action, work)?;
        }
        Ok(())
    }

    pub(super) fn null(
        &mut self,
        binding: Binding<'_>,
        masked: bool,
        ctx: Context<'_, '_>,
    ) -> Result<(), KernelFailure> {
        if !masked && !binding.value_type().nullable() {
            return Err(invalid("required output slot cannot be NULL"));
        }
        match binding.data_type() {
            DataType::Struct(_) => {
                for (i, field) in self.children.iter_mut().enumerate() {
                    field.null(child(binding, i)?, true, ctx)?;
                }
            }
            DataType::FixedSizeList(_, width) => {
                let item = child(binding, 0)?;
                for _ in 0..*width {
                    self.children[0].null(item, true, ctx)?;
                }
            }
            DataType::List(_) | DataType::LargeList(_) | DataType::Map(..) => {}
            _ if let Some(bytes) = &mut self.bytes => bytes.null(ctx.work)?,
            ty => self.fixed_null(ty, ctx)?,
        }
        self.close(binding, false, ctx)
    }

    pub(super) fn close(
        &mut self,
        binding: Binding<'_>,
        valid: bool,
        ctx: Context<'_, '_>,
    ) -> Result<(), KernelFailure> {
        ctx.work.charge(1)?;
        let next = self.len().checked_add(1).ok_or(EXHAUSTED)?;
        if self.deferred.as_ref().is_some_and(|plan| plan.total != 0) && self.children[0].len() != 0
        {
            return Err(invalid(
                "array output mixes immediate and deferred elements",
            ));
        }
        match binding.data_type() {
            DataType::List(_) | DataType::Map(..) => {
                let count = self.child_len();
                if self.children.len() == 2 && count != self.children[1].len() {
                    return Err(invalid("map entry is incomplete"));
                }
                ctx.reserve(&mut self.data, 4)?;
                self.data.push(i32::try_from(count).map_err(|_| EXHAUSTED)?);
            }
            DataType::LargeList(_) => {
                ctx.reserve(&mut self.data, 8)?;
                self.data
                    .push(i64::try_from(self.child_len()).map_err(|_| EXHAUSTED)?);
            }
            DataType::FixedSizeList(_, width) => {
                if next.checked_mul(*width as usize) != Some(self.children[0].len()) {
                    return Err(invalid("fixed list has the wrong element count"));
                }
            }
            DataType::Struct(_) => {
                for field in &self.children {
                    ctx.work.charge(1)?;
                    if field.len() != next {
                        return Err(invalid("row field is incomplete"));
                    }
                }
            }
            _ => {}
        }
        if self.bytes.is_none() {
            ctx.bit(&mut self.validity, self.position.len, valid)?;
        }
        self.position.len = next;
        self.position.nulls += usize::from(!valid);
        Ok(())
    }
}

// Every child writer lives just for the callback that opened its slot.
// For a container the callback's success also closes the empty case.
pub struct NestedWriter<'row, 'control, T> {
    pub(super) column: &'row mut Column,
    pub(super) binding: Binding<'row>,
    pub(super) ctx: Context<'row, 'control>,
    complete: bool,
    count: usize,
    conversion: bool,
    marker: PhantomData<T>,
}

impl<'row, 'control, T: 'static> NestedWriter<'row, 'control, T> {
    fn new(column: &'row mut Column, binding: Binding<'row>, ctx: Context<'row, 'control>) -> Self {
        Self {
            column,
            binding,
            ctx,
            complete: false,
            count: 0,
            conversion: false,
            marker: PhantomData,
        }
    }

    fn guarded(&mut self, f: impl FnOnce(&mut Self) -> ResultSlot) -> ResultSlot {
        self.ctx.work.charge(0)?;
        let result = if self.complete {
            Err(invalid("nested output slot already written").into())
        } else {
            f(self)
        };
        match result {
            Err(RowFailure::Call(cause)) => {
                Err(self.ctx.work.checkpoints.borrow_mut().refuse(cause).into())
            }
            other => other,
        }
    }

    pub(super) fn whole(
        &mut self,
        write: impl FnOnce(&mut Column, Binding<'_>, Context<'_, '_>) -> ResultSlot,
    ) -> ResultSlot {
        self.guarded(|slot| {
            if slot.count != 0 {
                return Err(invalid("nested output slot already started").into());
            }
            write(slot.column, slot.binding, slot.ctx)?;
            slot.complete = true;
            Ok(())
        })
    }

    fn finish(self) -> Result<(), KernelFailure> {
        if self.complete {
            return Ok(());
        }
        if TypeId::of::<T>() == TypeId::of::<Nested>() {
            return Err(invalid("generic output requires an explicit value"));
        }
        match self.binding.data_type() {
            DataType::List(_)
            | DataType::LargeList(_)
            | DataType::FixedSizeList(..)
            | DataType::Map(..)
            | DataType::Struct(_) => self.column.close(self.binding, true, self.ctx),
            _ => Err(invalid("missing nested output value")),
        }
    }

    /// The exact destination declaration, including nested nullability.
    pub fn binding(&self) -> Binding<'row> {
        self.binding
    }

    /// Validate a complete unit against the committed prefix before sorting
    /// or allocating child storage. No offset is advanced by this operation.
    pub fn check_append(&mut self, additional: usize) -> ResultSlot {
        self.guarded(|slot| {
            if !matches!(
                slot.binding.data_type(),
                DataType::List(_) | DataType::LargeList(_) | DataType::Map(..)
            ) {
                return Err(invalid("expected variable list or map output").into());
            }
            check_span(
                slot.binding.data_type(),
                slot.column.child_len(),
                additional,
            )?;
            Ok(())
        })
    }

    pub fn copy_from(&mut self, source: NestedValue<'_, '_>) -> ResultSlot {
        self.whole(|column, binding, ctx| {
            column.copy_from(binding, source, ctx, super::copy::CopyRule::Exact)
        })
    }

    pub fn null(&mut self) -> ResultSlot {
        self.whole(|column, binding, ctx| Ok(column.null(binding, false, ctx)?))
    }
}

impl<T: Element> NestedWriter<'_, '_, Array<T>> {
    pub fn element(
        &mut self,
        write: impl FnOnce(&mut NestedWriter<'_, '_, T>) -> ResultSlot,
    ) -> ResultSlot {
        self.guarded(|slot| {
            if !slot.conversion {
                check_span(slot.binding.data_type(), slot.column.child_len(), 1)?;
            }
            if let DataType::FixedSizeList(_, width) = slot.binding.data_type()
                && slot.count >= *width as usize
            {
                return Err(invalid("too many fixed array elements").into());
            }
            let mut writer = NestedWriter::new(
                &mut slot.column.children[0],
                child(slot.binding, 0)?,
                slot.ctx,
            );
            write(&mut writer)?;
            writer.finish()?;
            slot.count += 1;
            Ok(())
        })
    }
}

impl<K: Element, V: Element> NestedWriter<'_, '_, Map<K, V>> {
    pub fn entry(
        &mut self,
        write: impl FnOnce(&mut NestedWriter<'_, '_, K>, &mut NestedWriter<'_, '_, V>) -> ResultSlot,
    ) -> ResultSlot {
        self.guarded(|slot| {
            check_span(slot.binding.data_type(), slot.column.children[0].len(), 1)?;
            let (keys, values) = slot.column.children.split_at_mut(1);
            let mut key = NestedWriter::new(&mut keys[0], child(slot.binding, 0)?, slot.ctx);
            let mut value = NestedWriter::new(&mut values[0], child(slot.binding, 1)?, slot.ctx);
            write(&mut key, &mut value)?;
            key.finish()?;
            value.finish()?;
            slot.count += 1;
            Ok(())
        })
    }
}

impl<F: Fields> NestedWriter<'_, '_, Row<F>> {
    pub fn field<T: Element>(
        &mut self,
        write: impl FnOnce(&mut NestedWriter<'_, '_, T>) -> ResultSlot,
    ) -> ResultSlot {
        self.guarded(|slot| {
            let binding = child(slot.binding, slot.count)?;
            if T::HOST && slot.ctx.work.host.is_none() {
                return Err(invalid("nested VARIANT construction requires a host").into());
            }
            let destination = &mut slot.column.children[slot.count];
            // The selected declaration cannot change during this call.
            // A generic field only exposes whole-slot copy and NULL.
            let marker = TypeId::of::<T>();
            if marker != TypeId::of::<Nested>() && destination.field_marker != Some(marker) {
                T::validate(binding, &mut || slot.ctx.work.charge(1))?;
                destination.field_marker = Some(marker);
            }
            let mut field = NestedWriter::new(destination, binding, slot.ctx);
            write(&mut field)?;
            field.finish()?;
            slot.count += 1;
            Ok(())
        })
    }
}

macro_rules! byte_slot {
    ($marker:ty,$name:ident,$writer:ident,$value:ty) => {
        impl NestedWriter<'_, '_, $marker> {
            pub fn $name(
                &mut self,
                write: impl FnOnce(&mut $writer<'_, '_>) -> ResultSlot,
            ) -> ResultSlot {
                self.whole(|column, binding, ctx| {
                    let bytes = column
                        .bytes
                        .as_mut()
                        .ok_or_else(|| invalid("expected a byte writer"))?;
                    bytes.$name(ctx.work, write)?;
                    Ok(column.close(binding, true, ctx)?)
                })
            }
            pub fn append(&mut self, value: &$value) -> ResultSlot {
                self.$name(|writer| Ok(writer.append(value)?))
            }
        }
    };
}
byte_slot!(Text, text, TextWriter, str);
byte_slot!(Bytes, bytes, ByteWriter, [u8]);
byte_slot!(Variant, variant, VariantWriter, [u8]);
impl NestedWriter<'_, '_, Text> {
    pub fn borrow(&mut self, value: TextRegion<'_>) -> ResultSlot {
        self.text(|writer| Ok(writer.borrow(value)?))
    }
}
impl NestedWriter<'_, '_, Bytes> {
    pub fn borrow(&mut self, value: ByteRegion<'_>) -> ResultSlot {
        self.bytes(|writer| Ok(writer.borrow(value)?))
    }
}

// Byte leaves settle their own builders. Only the structure and fixed
// buffers that actually reach Arrow are transferred from the tree charge.
pub(super) struct Publication<'a, 'c> {
    pub(super) ctx: Context<'a, 'c>,
    live: usize,
}

impl Publication<'_, '_> {
    fn keep(&mut self, bytes: usize) -> Result<(), KernelFailure> {
        self.live = self.live.checked_add(bytes).ok_or(EXHAUSTED)?;
        Ok(())
    }

    pub(super) fn buffer(&mut self, buf: &MutableBuffer) -> Result<(), KernelFailure> {
        self.keep(buf.capacity())?;
        let header = crate::arrow_result_custody::original_buffer_header_upper_bound()?;
        self.ctx
            .charge
            .grow(Layout::array::<u8>(header).map_err(|_| EXHAUSTED)?)?;
        self.keep(header)
    }

    pub(super) fn array<T: arrow_array::Array + 'static>(
        &mut self,
        build: impl FnOnce() -> Result<T, arrow_schema::ArrowError>,
    ) -> Result<ArrayRef, KernelFailure> {
        let layout =
            novarocks_scalar_types::owned_resources::layout::arc_layout(Layout::new::<T>())
                .map_err(|_| EXHAUSTED)?;
        self.ctx.charge.grow(layout)?;
        self.keep(layout.size())?;
        self.ctx.work.checkpoints.borrow_mut().flush()?;
        let array = Arc::new(
            build().map_err(|_| invalid("nested output does not match its Arrow declaration"))?,
        );
        self.ctx.work.checkpoints.borrow_mut().flush()?;
        Ok(array)
    }
}

impl Column {
    fn publish(
        mut self,
        binding: Binding<'_>,
        out: &mut Publication<'_, '_>,
    ) -> Result<ArrayRef, KernelFailure> {
        out.ctx.work.charge(1)?;
        if let Some(bytes) = self.bytes {
            return bytes.finish(out.ctx.work);
        }
        let len = self.len();
        let nulls = if self.position.nulls == 0 || matches!(binding.data_type(), DataType::Null) {
            None
        } else {
            out.buffer(&self.validity)?;
            out.ctx.work.charge(len.div_ceil(8))?;
            Some(
                out.ctx
                    .work
                    .opaque(|| NullBuffer::new(BooleanBuffer::new(self.validity.into(), 0, len)))?,
            )
        };
        let children = self.children.len();
        let mut columns = if matches!(binding.data_type(), DataType::Struct(_) | DataType::Map(..))
        {
            let columns = scratch::<ArrayRef>(children, out.ctx.charge, out.ctx.work)?;
            out.keep(
                columns
                    .capacity()
                    .checked_mul(size_of::<ArrayRef>())
                    .ok_or(EXHAUSTED)?,
            )?;
            columns
        } else {
            Vec::new()
        };
        let mut item = None;
        for (index, column) in self.children.drain(..).enumerate() {
            let ty = child(binding, index)?;
            let result = if index == 0
                && let Some(plan) = self.deferred.take()
                && plan.total != 0
            {
                plan.publish(column, ty, out)?
            } else {
                column.publish(ty, out)?
            };
            if matches!(binding.data_type(), DataType::Struct(_) | DataType::Map(..)) {
                columns.push(result);
            } else {
                item = Some(result);
            }
        }
        let missing = || internal("missing nested output column");
        match binding.data_type() {
            DataType::List(field) => {
                out.buffer(&self.data)?;
                out.ctx.work.charge(len)?;
                let values = item.ok_or_else(missing)?;
                out.array(|| {
                    ListArray::try_new(
                        field.clone(),
                        OffsetBuffer::new(ScalarBuffer::new(self.data.into(), 0, len + 1)),
                        values,
                        nulls,
                    )
                })
            }
            DataType::LargeList(field) => {
                out.buffer(&self.data)?;
                out.ctx.work.charge(len)?;
                let values = item.ok_or_else(missing)?;
                out.array(|| {
                    LargeListArray::try_new(
                        field.clone(),
                        OffsetBuffer::new(ScalarBuffer::new(self.data.into(), 0, len + 1)),
                        values,
                        nulls,
                    )
                })
            }
            DataType::FixedSizeList(field, width) => {
                let values = item.ok_or_else(missing)?;
                out.array(|| {
                    FixedSizeListArray::try_new_with_length(
                        field.clone(),
                        *width,
                        values,
                        nulls,
                        len,
                    )
                })
            }
            DataType::Struct(fields) => {
                out.array(|| StructArray::try_new_with_length(fields.clone(), columns, nulls, len))
            }
            DataType::Map(field, ordered) => {
                let DataType::Struct(fields) = field.data_type() else {
                    return Err(missing());
                };
                let entries = columns[0].len();
                out.buffer(&self.data)?;
                out.ctx.work.charge(len)?;
                out.array(|| {
                    let data =
                        StructArray::try_new_with_length(fields.clone(), columns, None, entries)?;
                    MapArray::try_new(
                        field.clone(),
                        OffsetBuffer::new(ScalarBuffer::new(self.data.into(), 0, len + 1)),
                        data,
                        nulls,
                        *ordered,
                    )
                })
            }
            ty => fixed::publish(self.data, ty, len, nulls, out),
        }
    }
}

impl Tree {
    fn start(ty: &FunctionValueType, work: &RowWork<'_>) -> Result<Tree, KernelFailure> {
        let charge = ByteViewOutputCharge::new(work.host)?;
        let ty = ty.clone_observed(|| work.charge(1))?;
        let root = Column::new(
            ty.typed_binding().borrowed(),
            Context {
                work,
                charge: &charge,
            },
        )?;
        Ok(Self { ty, root, charge })
    }

    fn finish(self, work: &RowWork<'_>) -> Result<ArrayRef, KernelFailure> {
        let Tree { ty, root, charge } = self;
        let mut publication = Publication {
            ctx: Context {
                work,
                charge: &charge,
            },
            live: 0,
        };
        let array = root.publish(ty.typed_binding().borrowed(), &mut publication)?;
        let live = publication.live;
        if live == 0 {
            return Ok(array);
        }
        charge.finish_array(array, live, &mut work.checkpoints.borrow_mut())
    }
}

macro_rules! root {
    ($marker:ty $(, $param:ident : $bound:ident)*) => {
        impl<$($param: $bound),*> private::Output for $marker {}
        impl<$($param: $bound),*> RowOutput for $marker {
            type Value = ();
            type Writer<'row, 'control: 'row> = NestedWriter<'row, 'control, Self>;
        }
        impl<$($param: $bound),*> Output for $marker {
            type Buffer = Tree;
            const REQUIRES_HOST: bool = <Self as Element>::HOST;

            fn validate_sources(
                _: &[FunctionArgumentType],
                ty: &FunctionValueType,
                work: &mut CompileCheckpoints<'_>,
            ) -> Result<(), KernelFailure> {
                let binding = ty.typed_binding().borrowed();
                <Self as Element>::validate(binding, &mut || work.step().map_err(compile_failure))?;
                check_layout(binding, work)
            }

            fn validate(_: &FunctionValueType) -> Result<(), KernelFailure> {
                // The observed pass above checks the entire tree.
                Ok(())
            }

            fn start(
                ty: &FunctionValueType,
                _: usize,
                _: Option<usize>,
                work: &RowWork<'_>,
            ) -> Result<Tree, KernelFailure> {
                Tree::start(ty, work)
            }

            fn null(output: &mut Tree, work: &RowWork<'_>) -> Result<(), KernelFailure> {
                let ctx = Context { work, charge: &output.charge };
                output.root.null(output.ty.typed_binding().borrowed(), true, ctx)
            }

            fn write_row<'control>(
                output: &mut Tree,
                ordinal: usize,
                work: &RowWork<'control>,
                run: impl RowCall<Self>,
            ) -> Result<Option<RowDataError>, KernelFailure> {
                let binding = output.ty.typed_binding().borrowed();
                output.root.visit(binding, Action::Begin, work)?;
                let ctx = Context { work, charge: &output.charge };
                let mut writer = NestedWriter::new(&mut output.root, binding, ctx);
                let measured = run.measured();
                let (value, error) = fixed_result(run.invoke(work, &mut writer), ordinal, work)?;
                if let Some(length) = measured && (value.is_none() || writer.count != length) {
                    return Err(invalid("array emission differs from its measured length"));
                }
                if value.is_some() {
                    writer.finish()?;
                    output.root.visit(binding, Action::Commit, work)?;
                } else {
                    output.root.visit(binding, Action::Rollback, work)?;
                    output.root.null(binding, true, ctx)?;
                }
                Ok(error)
            }

            fn finish(
                output: Tree,
                _: ScalarCallInput<'_, '_>,
                work: &RowWork<'_>,
            ) -> Result<ArrayRef, KernelFailure> {
                output.finish(work)
            }
        }
    }
}
root!(Nested);
root!(Array<T>, T: Element);
root!(Map<K, V>, K: Element, V: Element);
root!(Row<F>, F: Fields);

fn convert_list<T>(
    ty: &DataType,
    current: usize,
    length: usize,
    convert: impl FnOnce() -> Result<T, RowFailure>,
) -> Result<T, RowFailure> {
    if !matches!(ty, DataType::List(_) | DataType::LargeList(_)) {
        return Err(invalid("array conversion requires a variable list").into());
    }
    check_span(ty, 0, length)?;
    let result = convert()?;
    check_span(ty, current, length)?;
    Ok(result)
}

impl NestedWriter<'_, '_, Nested> {
    /// Project a borrowed value onto the selected output layout without
    /// changing its SQL type. Exact copies retain a separate source proof.
    pub fn copy_layout_from(&mut self, source: NestedValue<'_, '_>) -> ResultSlot {
        self.whole(|column, binding, ctx| {
            column.copy_from(binding, source, ctx, super::copy::CopyRule::Project)
        })
    }

    /// Open a generic slot through its actual declaration. The typed callback
    /// must complete exactly this slot, including an empty container.
    pub fn typed<T: Element>(
        &mut self,
        write: impl FnOnce(&mut NestedWriter<'_, '_, T>) -> ResultSlot,
    ) -> ResultSlot {
        self.whole(|column, binding, ctx| {
            T::validate(binding, &mut || ctx.work.charge(1))?;
            if T::HOST && ctx.work.host.is_none() {
                return Err(invalid("typed nested output requires a host").into());
            }
            let mut writer = NestedWriter::new(column, binding, ctx);
            write(&mut writer)?;
            Ok(writer.finish()?)
        })
    }

    /// A completed list contributes one unit to the enclosing offset. A
    /// failing child must win over a cumulative overflow on an abandoned row.
    pub fn convert_array(
        &mut self,
        length: usize,
        write: impl FnOnce(&mut NestedWriter<'_, '_, Array<Nested>>) -> ResultSlot,
    ) -> ResultSlot {
        self.whole(|column, binding, ctx| {
            let current = column.children.first().map_or(0, Column::len);
            convert_list(binding.data_type(), current, length, || {
                let mut writer = NestedWriter::new(column, binding, ctx);
                writer.conversion = true;
                write(&mut writer)?;
                if writer.count != length || writer.complete {
                    return Err(invalid("array conversion changed its item count").into());
                }
                Ok(())
            })?;
            Ok(column.close(binding, true, ctx)?)
        })
    }
}

/// A temporary child result is readable only for the consuming callback.
/// Temporary bindings are never cached by address in the destination.
pub struct TemporaryColumn<'row, 'control> {
    pub(super) node: super::Node<'row>,
    pub(super) work: &'row RowWork<'control>,
}

impl<'row, 'control> TemporaryColumn<'row, 'control> {
    pub fn get(&self, index: usize) -> Result<NestedValue<'_, 'control>, KernelFailure> {
        let mut value = self.node.column.at(&self.node.children, index, self.work)?;
        value.temporary = true;
        Ok(value)
    }
}

impl<'control> RowWork<'control> {
    /// Give one row an initialized position or index table. Its allocation
    /// and original charge stay together until the callback returns.
    pub fn with_scratch<T, O>(
        &self,
        count: usize,
        mut initialize: impl FnMut(usize) -> T,
        consume: impl FnOnce(&mut [T]) -> Result<O, RowFailure>,
    ) -> Result<O, RowFailure> {
        let charge = ByteViewOutputCharge::new(self.host)?;
        let mut values = scratch(count, &charge, self)?;
        for index in 0..count {
            self.charge(1)?;
            values.push(initialize(index));
        }
        let output = consume(&mut values)?;
        self.charge(count)?;
        Ok(output)
    }

    /// Build a single converted column in this row's original scope. No
    /// inner scalar invocation or second round of conversion is needed.
    pub fn with_temporary_column<T: Element, O>(
        &self,
        binding: Binding<'_>,
        count: usize,
        mut write: impl FnMut(usize, &mut NestedWriter<'_, '_, T>) -> ResultSlot,
        consume: impl FnOnce(&TemporaryColumn<'_, 'control>) -> Result<O, RowFailure>,
    ) -> Result<O, RowFailure> {
        T::validate(binding, &mut || self.charge(1))?;
        if T::HOST && self.host.is_none() {
            return Err(invalid("temporary nested output requires a host").into());
        }
        let charge = ByteViewOutputCharge::new(self.host)?;
        let ctx = Context {
            work: self,
            charge: &charge,
        };
        let mut column = Column::new(binding, ctx)?;
        for index in 0..count {
            column.visit(binding, Action::Begin, self)?;
            let mut writer = NestedWriter::new(&mut column, binding, ctx);
            write(index, &mut writer)?;
            writer.finish()?;
            column.visit(binding, Action::Commit, self)?;
        }
        let mut publication = Publication { ctx, live: 0 };
        let array = column.publish(binding, &mut publication)?;
        let live = publication.live;
        let array = charge.finish_array(array, live, &mut self.checkpoints.borrow_mut())?;
        let column = super::Column::bind(binding, &array, self)?;
        let mut reader_charge = None;
        let children = column.bind_children(&mut reader_charge, self)?;
        let node = super::Node { column, children };
        consume(&TemporaryColumn { node, work: self })
    }
}

impl super::ConversionNode {
    /// Keep one completed column per field until a ROW can be assembled.
    /// The family visits fields in declaration order and supplies only
    /// reachable records, so NULL parents need no fabricated field values.
    pub fn with_temporary_fields<'control, O>(
        &self,
        work: &RowWork<'control>,
        count: usize,
        mut prepare: impl FnMut(
            usize,
            &mut dyn FnMut(&TemporaryColumn<'_, 'control>) -> ResultSlot,
        ) -> ResultSlot,
        consume: impl FnOnce(&[TemporaryColumn<'_, 'control>]) -> Result<O, RowFailure>,
    ) -> Result<O, RowFailure> {
        if self.step() != super::ConversionStep::Row {
            return Err(invalid("temporary fields require a ROW conversion").into());
        }
        let width = self.target().value_type().child_count();
        let charge = ByteViewOutputCharge::new(work.host)?;
        let mut arrays = scratch(width, &charge, work)?;
        for index in 0..width {
            work.charge(1)?;
            let expected = self.child(index)?.target();
            prepare(index, &mut |field| {
                let column = &field.node.column;
                if arrays.len() != index
                    || column.array.len() != count
                    || !std::ptr::eq(field.work, work)
                    || !expected.exactly_equals_observed(column.binding, || work.charge(1))?
                {
                    return Err(invalid("unexpected temporary ROW field").into());
                }
                arrays.push(Arc::clone(column.array));
                Ok(())
            })?;
            if arrays.len() == index {
                return Err(invalid("missing temporary ROW field").into());
            }
        }
        let mut reader_charge = None;
        let mut fields = scratch(width, &charge, work)?;
        for (index, array) in arrays.iter().enumerate() {
            let column = super::Column::bind(self.child(index)?.target(), array, work)?;
            let children = column.bind_children(&mut reader_charge, work)?;
            fields.push(TemporaryColumn {
                node: super::Node { column, children },
                work,
            });
        }
        consume(&fields)
    }
}
