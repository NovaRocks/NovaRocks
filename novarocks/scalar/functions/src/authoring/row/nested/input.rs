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

//! Bind each child once, independently of the number of selected rows.
//! Column identity and all descendant positions expire with this invocation.

use std::{marker::PhantomData, ops::Range};

use arrow_array::{
    Array as ArrowArray, ArrayRef, BooleanArray, FixedSizeBinaryArray, FixedSizeListArray,
    LargeListArray, ListArray, MapArray, PrimitiveArray, StructArray,
};
use arrow_schema::DataType;
use novarocks_scalar_types::{CompileCheckpoints, ValueKind};
use novarocks_value_arrays::{ByteLayout, access::BoundByteSource, decode::PreparedTemporalArray};

use super::super::{
    Boolean, BorrowedBytes, BorrowedText, Bytes, Primitive, Temporal, Text, Variant,
    bytes::{self, Domain},
    fixed::{FixedValue, ScalarPrimitive},
    runtime::{self, Arguments, Inputs, next_argument},
    values::scratch,
};
use super::{
    Array, ArrayView, Binding, Map, MapView, Nested, NestedValue, Read, Row, RowInputs, RowView,
    RowWork,
};
use crate::{
    EvaluatedArgument, FunctionValueType, KernelFailure,
    kernel_control::{compile_failure, internal, invalid},
    kernel_input::logical_is_null,
    selected_copy::ByteViewOutputCharge,
};

type Step<'a> = dyn FnMut() -> Result<(), KernelFailure> + 'a;

pub(super) fn child(binding: Binding<'_>, index: usize) -> Result<Binding<'_>, KernelFailure> {
    binding
        .child_at(index)
        .ok_or_else(|| invalid("missing nested value declaration"))
}

pub(super) fn carrier<T: ArrowArray + 'static>(array: &ArrayRef) -> Result<&T, KernelFailure> {
    array
        .as_any()
        .downcast_ref()
        .ok_or_else(|| internal("unexpected nested value carrier"))
}

enum Reader<'a> {
    Offsets(&'a [i32]),
    Large(&'a [i64]),
    Fixed(usize),
    Bytes(BoundByteSource<'a>),
    Temporal(PreparedTemporalArray<'a>),
    Direct,
}

pub(super) struct Column<'a> {
    pub(super) binding: Binding<'a>,
    pub(super) array: &'a ArrayRef,
    reader: Reader<'a>,
}

pub(super) struct Node<'a> {
    pub(super) column: Column<'a>,
    pub(super) children: Vec<Node<'a>>,
}

// The root's sole child fits inline for ARRAYs of leaves. Only branching
// or deeper inputs need temporary storage charged to the original host.
enum Children<'a> {
    Single(Node<'a>),
    Many(Vec<Node<'a>>),
}

impl<'a> Children<'a> {
    fn as_slice(&self) -> &[Node<'a>] {
        match self {
            Self::Single(node) => std::slice::from_ref(node),
            Self::Many(nodes) => nodes,
        }
    }
}

pub struct Bound<'a> {
    arg: EvaluatedArgument<'a>,
    column: Column<'a>,
    children: Children<'a>,
    _charge: Option<ByteViewOutputCharge>,
}

fn child_count(binding: Binding<'_>) -> usize {
    match binding.value_type().kind() {
        ValueKind::List(_) | ValueKind::FixedSizeList { .. } => 1,
        ValueKind::Map { .. } => 2,
        ValueKind::Struct(fields) => fields.len(),
        _ => 0,
    }
}

impl<'a> Column<'a> {
    pub(super) fn bind(
        binding: Binding<'a>,
        array: &'a ArrayRef,
        work: &RowWork<'_>,
    ) -> Result<Self, KernelFailure> {
        work.charge(1)?;
        let reader = match binding.data_type() {
            DataType::List(_) => Reader::Offsets(carrier::<ListArray>(array)?.value_offsets()),
            DataType::LargeList(_) => {
                Reader::Large(carrier::<LargeListArray>(array)?.value_offsets())
            }
            DataType::Map(..) => Reader::Offsets(carrier::<MapArray>(array)?.value_offsets()),
            DataType::FixedSizeList(_, width) => {
                let list = carrier::<FixedSizeListArray>(array)?;
                if list.value_length() != *width {
                    return Err(invalid("fixed array width differs from its declaration"));
                }
                Reader::Fixed(
                    usize::try_from(*width).map_err(|_| invalid("negative fixed array width"))?,
                )
            }
            ty if let Some(layout) = ByteLayout::from_data_type(ty) => Reader::Bytes(
                BoundByteSource::bind(array, layout).map_err(KernelFailure::from_domain)?,
            ),
            _ if let Some(temporal) = runtime::temporal_type(binding) => Reader::Temporal(
                PreparedTemporalArray::bind(
                    temporal,
                    array.as_ref(),
                    binding.value_type().nullable(),
                )
                .map_err(|_| invalid("nested temporal value has a foreign carrier"))?,
            ),
            _ => Reader::Direct,
        };
        Ok(Self {
            binding,
            array,
            reader,
        })
    }

    pub(super) fn byte_source(&self) -> Result<BoundByteSource<'a>, KernelFailure> {
        match &self.reader {
            Reader::Bytes(source) => Ok(*source),
            _ => Err(invalid("expected a byte source")),
        }
    }

    fn bind_child(
        &self,
        index: usize,
        charge: &mut Option<ByteViewOutputCharge>,
        work: &RowWork<'_>,
    ) -> Result<Node<'a>, KernelFailure> {
        let binding = child(self.binding, index)?;
        let array = match self.binding.data_type() {
            DataType::List(_) => carrier::<ListArray>(self.array)?.values(),
            DataType::LargeList(_) => carrier::<LargeListArray>(self.array)?.values(),
            DataType::FixedSizeList(..) => carrier::<FixedSizeListArray>(self.array)?.values(),
            DataType::Map(..) => {
                let map = carrier::<MapArray>(self.array)?;
                if index == 0 { map.keys() } else { map.values() }
            }
            DataType::Struct(_) => carrier::<StructArray>(self.array)?
                .columns()
                .get(index)
                .ok_or_else(|| invalid("missing nested ROW column"))?,
            _ => return Err(invalid("nested declaration does not contain fields")),
        };
        let column = Column::bind(binding, array, work)?;
        let children = column.bind_children(charge, work)?;
        Ok(Node { column, children })
    }

    pub(super) fn bind_children(
        &self,
        charge: &mut Option<ByteViewOutputCharge>,
        work: &RowWork<'_>,
    ) -> Result<Vec<Node<'a>>, KernelFailure> {
        let count = child_count(self.binding);
        if count == 0 {
            return Ok(Vec::new());
        }
        let storage = match charge {
            Some(charge) => charge,
            None => charge.insert(ByteViewOutputCharge::new(work.host)?),
        };
        let mut children = scratch(count, storage, work)?;
        for index in 0..count {
            children.push(self.bind_child(index, charge, work)?);
        }
        Ok(children)
    }

    pub(super) fn at<'row, 'control>(
        &'row self,
        children: &'row [Node<'a>],
        position: usize,
        work: &'row RowWork<'control>,
    ) -> Result<NestedValue<'row, 'control>, KernelFailure> {
        // The logical NULL visitor also checks the address and counts the
        // visit, including UNKNOWN and encoded NULLs.
        let null = logical_is_null(
            self.array.as_ref(),
            position,
            1,
            &mut work.checkpoints.borrow_mut(),
        )?;
        if null && !self.binding.value_type().nullable() {
            return Err(invalid("required nested value is NULL"));
        }
        Ok(NestedValue {
            column: self,
            children,
            position,
            null,
            temporary: false,
            work,
        })
    }
}

fn offsets<T: Copy + TryInto<usize>>(
    offsets: &[T],
    row: usize,
) -> Result<Range<usize>, KernelFailure> {
    let at = |n| {
        offsets
            .get(n)
            .copied()
            .and_then(|offset: T| offset.try_into().ok())
            .ok_or_else(|| invalid("invalid nested offset"))
    };
    Ok(at(row)?..at(row + 1)?)
}

impl NestedValue<'_, '_> {
    pub(super) fn range(&self) -> Result<Range<usize>, KernelFailure> {
        if self.null {
            return Err(invalid("cannot address a NULL container"));
        }
        let range = match self.column.reader {
            Reader::Offsets(values) => offsets(values, self.position)?,
            Reader::Large(values) => offsets(values, self.position)?,
            Reader::Fixed(width) => {
                // Arrow slices the values column together with the parent.
                // Its current child origin is zero, even after multiple slices.
                let start = self
                    .position
                    .checked_mul(width)
                    .ok_or_else(|| invalid("fixed array start overflow"))?;
                start
                    ..start
                        .checked_add(width)
                        .ok_or_else(|| invalid("fixed array end overflow"))?
            }
            _ => return Err(invalid("nested value has no child range")),
        };
        if range.start > range.end
            || self
                .children
                .iter()
                .any(|child| range.end > child.column.array.len())
        {
            return Err(invalid("nested range exceeds its child column"));
        }
        Ok(range)
    }
}

fn bind<'batch>(
    args: &mut Arguments<'batch>,
    work: &RowWork<'_>,
) -> Result<Bound<'batch>, KernelFailure> {
    let (arg, ty) = next_argument(args)?;
    let column = Column::bind(ty.typed_binding().borrowed(), arg.array(), work)?;
    let mut charge = None;
    let children = if child_count(column.binding) == 1 {
        Children::Single(column.bind_child(0, &mut charge, work)?)
    } else {
        Children::Many(column.bind_children(&mut charge, work)?)
    };
    Ok(Bound {
        arg,
        column,
        children,
        _charge: charge,
    })
}

pub trait Element: RowInputs {
    const HOST: bool = false;
    fn validate(binding: Binding<'_>, step: &mut Step<'_>) -> Result<(), KernelFailure>;
    fn read<'row, 'control>(
        value: NestedValue<'row, 'control>,
    ) -> Result<Read<'row, 'control, Self>, KernelFailure>;
}

macro_rules! root {
    ($marker:ty $(, $param:ident : $bound:ident)*) => {
        impl<$($param: $bound),*> Inputs for $marker {
            type Bound<'batch> = Bound<'batch>;

            fn validate(
                types: &mut dyn Iterator<Item = &FunctionValueType>,
                work: &mut CompileCheckpoints<'_>,
            ) -> Result<runtime::InputStorage, KernelFailure> {
                let ty = types.next().ok_or_else(|| invalid("missing nested argument"))?;
                let binding = ty.typed_binding().borrowed();
                <Self as Element>::validate(binding, &mut || work.step().map_err(compile_failure))?;
                // Only the root and a single immediate child fit inline.
                Ok(if child_count(binding) > 1 || binding.child_at(0).is_some_and(|ty| child_count(ty) > 0) {
                    runtime::InputStorage::Scratch
                } else {
                    runtime::InputStorage::Inline
                })
            }

            fn bind<'batch>(
                args: &mut Arguments<'batch>,
                work: &RowWork<'_>,
            ) -> Result<Self::Bound<'batch>, KernelFailure> {
                bind(args, work)
            }

            fn read<'batch, 'row, 'control: 'row>(
                bound: &'row Self::Bound<'batch>,
                ordinal: usize,
                row: usize,
                work: &'row RowWork<'control>,
            ) -> Result<Self::Values<'batch, 'row, 'control>, KernelFailure> {
                let position = bound.arg.value_row(ordinal, row);
                let value = bound.column.at(bound.children.as_slice(), position, work)?;
                <Self as Element>::read(value)
            }
        }
    }
}
root!(Array<T>, T: Element);
root!(Map<K, V>, K: Element, V: Element);
root!(Row<F>, F: Fields);
root!(Nested);

impl Element for Nested {
    fn validate(binding: Binding<'_>, step: &mut Step<'_>) -> Result<(), KernelFailure> {
        step()?;
        for i in 0..binding.value_type().child_count() {
            <Self as Element>::validate(child(binding, i)?, step)?;
        }
        Ok(())
    }

    fn read<'row, 'control>(
        value: NestedValue<'row, 'control>,
    ) -> Result<Read<'row, 'control, Self>, KernelFailure> {
        Ok(value)
    }
}

impl<T: Element> Element for Array<T> {
    const HOST: bool = T::HOST;
    fn validate(binding: Binding<'_>, step: &mut Step<'_>) -> Result<(), KernelFailure> {
        step()?;
        if !matches!(
            binding.value_type().kind(),
            ValueKind::List(_) | ValueKind::FixedSizeList { .. }
        ) {
            return Err(invalid("expected an ARRAY argument"));
        }
        T::validate(child(binding, 0)?, step)
    }

    fn read<'row, 'control>(
        value: NestedValue<'row, 'control>,
    ) -> Result<Read<'row, 'control, Self>, KernelFailure> {
        if value.is_null() {
            return Ok(None);
        }
        Ok(Some(ArrayView {
            range: value.range()?,
            value,
            marker: PhantomData,
        }))
    }
}

impl<K: Element, V: Element> Element for Map<K, V> {
    const HOST: bool = K::HOST || V::HOST;
    fn validate(binding: Binding<'_>, step: &mut Step<'_>) -> Result<(), KernelFailure> {
        step()?;
        if !matches!(binding.value_type().kind(), ValueKind::Map { .. }) {
            return Err(invalid("expected a MAP argument"));
        }
        K::validate(child(binding, 0)?, step)?;
        V::validate(child(binding, 1)?, step)
    }

    fn read<'row, 'control>(
        value: NestedValue<'row, 'control>,
    ) -> Result<Read<'row, 'control, Self>, KernelFailure> {
        if value.is_null() {
            return Ok(None);
        }
        Ok(Some(MapView {
            range: value.range()?,
            value,
            marker: PhantomData,
        }))
    }
}

pub trait Fields: RowInputs {
    const FIELD_HOST: bool = false;
    const DYNAMIC: bool = false;
    fn validate_fields(
        binding: Binding<'_>,
        index: &mut usize,
        step: &mut Step<'_>,
    ) -> Result<(), KernelFailure>;
    fn read_fields<'row, 'control>(
        value: NestedValue<'row, 'control>,
        index: &mut usize,
    ) -> Result<Read<'row, 'control, Self>, KernelFailure>;
}

impl Fields for () {
    const DYNAMIC: bool = true;
    fn validate_fields(
        _: Binding<'_>,
        _: &mut usize,
        _: &mut Step<'_>,
    ) -> Result<(), KernelFailure> {
        Ok(())
    }

    fn read_fields<'row, 'control>(
        _: NestedValue<'row, 'control>,
        _: &mut usize,
    ) -> Result<(), KernelFailure> {
        Ok(())
    }
}

impl<T: Element> Fields for T {
    const FIELD_HOST: bool = T::HOST;
    fn validate_fields(
        binding: Binding<'_>,
        index: &mut usize,
        step: &mut Step<'_>,
    ) -> Result<(), KernelFailure> {
        T::validate(child(binding, *index)?, step)?;
        *index += 1;
        Ok(())
    }

    fn read_fields<'row, 'control>(
        value: NestedValue<'row, 'control>,
        index: &mut usize,
    ) -> Result<Read<'row, 'control, Self>, KernelFailure> {
        let field = value.child(*index, value.position)?;
        *index += 1;
        T::read(field)
    }
}

impl<L: Fields, R: Fields> Fields for (L, R) {
    const FIELD_HOST: bool = L::FIELD_HOST || R::FIELD_HOST;
    fn validate_fields(
        binding: Binding<'_>,
        index: &mut usize,
        step: &mut Step<'_>,
    ) -> Result<(), KernelFailure> {
        L::validate_fields(binding, index, step)?;
        R::validate_fields(binding, index, step)
    }

    fn read_fields<'row, 'control>(
        value: NestedValue<'row, 'control>,
        index: &mut usize,
    ) -> Result<Read<'row, 'control, Self>, KernelFailure> {
        Ok((L::read_fields(value, index)?, R::read_fields(value, index)?))
    }
}

impl<F: Fields> Element for Row<F> {
    const HOST: bool = F::FIELD_HOST;
    fn validate(binding: Binding<'_>, step: &mut Step<'_>) -> Result<(), KernelFailure> {
        step()?;
        if !matches!(binding.value_type().kind(), ValueKind::Struct(_)) {
            return Err(invalid("expected a ROW argument"));
        }
        if F::DYNAMIC {
            for i in 0..binding.value_type().child_count() {
                <Nested as Element>::validate(child(binding, i)?, step)?;
            }
            return Ok(());
        }
        let mut index = 0;
        F::validate_fields(binding, &mut index, step)?;
        if index != binding.value_type().child_count() {
            return Err(invalid("ROW reader does not consume every field"));
        }
        Ok(())
    }

    fn read<'row, 'control>(
        value: NestedValue<'row, 'control>,
    ) -> Result<Read<'row, 'control, Self>, KernelFailure> {
        Ok((!value.is_null()).then_some(RowView {
            value,
            marker: PhantomData,
        }))
    }
}

fn expect(accepted: bool, step: &mut Step<'_>) -> Result<(), KernelFailure> {
    step()?;
    if accepted {
        Ok(())
    } else {
        Err(invalid("nested reader differs from its bound value domain"))
    }
}

impl<T: ScalarPrimitive> Element for Primitive<T> {
    fn validate(binding: Binding<'_>, step: &mut Step<'_>) -> Result<(), KernelFailure> {
        expect(runtime::physical_primitive::<T>(binding), step)
    }

    fn read<'row, 'control>(
        value: NestedValue<'row, 'control>,
    ) -> Result<Read<'row, 'control, Self>, KernelFailure> {
        if value.is_null() {
            return Ok(None);
        }
        let reader = carrier::<PrimitiveArray<T>>(value.column.array)?;
        let native = reader.value(value.position);
        T::check(native, reader.data_type())?;
        Ok(Some(native))
    }
}

impl<T: FixedValue> Element for T {
    fn validate(binding: Binding<'_>, step: &mut Step<'_>) -> Result<(), KernelFailure> {
        expect(T::accepts(binding), step)
    }

    fn read<'row, 'control>(
        value: NestedValue<'row, 'control>,
    ) -> Result<Read<'row, 'control, Self>, KernelFailure> {
        if value.is_null() {
            return Ok(None);
        }
        let bytes = carrier::<FixedSizeBinaryArray>(value.column.array)?
            .value(value.position)
            .try_into()
            .map_err(|_| internal("fixed nested input lost its 16-byte width"))?;
        Ok(Some(<T as FixedValue>::read(bytes)))
    }
}

impl Element for Boolean {
    fn validate(binding: Binding<'_>, step: &mut Step<'_>) -> Result<(), KernelFailure> {
        expect(runtime::is_boolean(binding), step)
    }

    fn read<'row, 'control>(
        value: NestedValue<'row, 'control>,
    ) -> Result<Read<'row, 'control, Self>, KernelFailure> {
        if value.is_null() {
            return Ok(None);
        }
        Ok(Some(
            carrier::<BooleanArray>(value.column.array)?.value(value.position),
        ))
    }
}

impl Element for Temporal {
    fn validate(binding: Binding<'_>, step: &mut Step<'_>) -> Result<(), KernelFailure> {
        expect(runtime::temporal_type(binding).is_some(), step)
    }

    fn read<'row, 'control>(
        value: NestedValue<'row, 'control>,
    ) -> Result<Read<'row, 'control, Self>, KernelFailure> {
        let Reader::Temporal(reader) = &value.column.reader else {
            return Err(invalid("expected a nested temporal column"));
        };
        reader
            .value(value.position)
            .map_err(|_| invalid("invalid nested temporal value"))
    }
}

impl Element for Text {
    fn validate(binding: Binding<'_>, step: &mut Step<'_>) -> Result<(), KernelFailure> {
        expect(
            bytes::layout_for_binding(binding, Domain::Text).is_some(),
            step,
        )
    }

    fn read<'row, 'control>(
        value: NestedValue<'row, 'control>,
    ) -> Result<Read<'row, 'control, Self>, KernelFailure> {
        bytes::TextValue::get(value.column.byte_source()?, value.position, value.work)
    }
}

impl Element for BorrowedText {
    fn validate(binding: Binding<'_>, step: &mut Step<'_>) -> Result<(), KernelFailure> {
        <Text as Element>::validate(binding, step)
    }

    fn read<'row, 'control>(
        value: NestedValue<'row, 'control>,
    ) -> Result<Read<'row, 'control, Self>, KernelFailure> {
        <Text as Element>::read(value)?
            .map(|v| v.borrowed())
            .transpose()
    }
}

impl Element for Bytes {
    fn validate(binding: Binding<'_>, step: &mut Step<'_>) -> Result<(), KernelFailure> {
        expect(
            bytes::layout_for_binding(binding, Domain::Binary).is_some(),
            step,
        )
    }

    fn read<'row, 'control>(
        value: NestedValue<'row, 'control>,
    ) -> Result<Read<'row, 'control, Self>, KernelFailure> {
        let Reader::Bytes(source) = value.column.reader else {
            return Err(invalid("expected a nested byte column"));
        };
        bytes::ByteValue::get(source, value.position, value.work)
    }
}

macro_rules! borrowed_bytes {
    ($marker:ty, $domain:ident) => {
        impl Element for $marker {
            const HOST: bool = matches!(Domain::$domain, Domain::Variant);
            fn validate(binding: Binding<'_>, step: &mut Step<'_>) -> Result<(), KernelFailure> {
                expect(
                    bytes::layout_for_binding(binding, Domain::$domain).is_some(),
                    step,
                )
            }

            fn read<'row, 'control>(
                value: NestedValue<'row, 'control>,
            ) -> Result<Read<'row, 'control, Self>, KernelFailure> {
                <Bytes as Element>::read(value)?
                    .map(|v| v.borrowed())
                    .transpose()
            }
        }
    };
}
borrowed_bytes!(BorrowedBytes, Binary);
borrowed_bytes!(Variant, Variant);

/// Read the selected argument suffix in its bound order. Each column keeps
/// its own type, including for a heterogeneous list of arrays.
pub struct NestedArguments;
pub struct BoundArguments<'batch> {
    columns: Vec<Bound<'batch>>,
    _charge: ByteViewOutputCharge,
}
#[derive(Clone, Copy)]
pub struct ArgumentValues<'row, 'control> {
    bound: &'row BoundArguments<'row>,
    ordinal: usize,
    row: usize,
    work: &'row RowWork<'control>,
}

impl<'row, 'control> ArgumentValues<'row, 'control> {
    pub fn len(&self) -> usize {
        self.bound.columns.len()
    }
    pub fn is_empty(&self) -> bool {
        self.bound.columns.is_empty()
    }

    pub fn get(&self, index: usize) -> Result<NestedValue<'row, 'control>, KernelFailure> {
        let column = self
            .bound
            .columns
            .get(index)
            .ok_or_else(|| invalid("nested argument outside the bound suffix"))?;
        <Nested as Inputs>::read(column, self.ordinal, self.row, self.work)
    }
}

impl super::private::Inputs for NestedArguments {}
impl RowInputs for NestedArguments {
    type Values<'batch, 'row, 'control: 'row> = ArgumentValues<'row, 'control>;
}
impl Inputs for NestedArguments {
    type Bound<'batch> = BoundArguments<'batch>;
    const READER: crate::scalar_resources::RowInput = crate::scalar_resources::RowInput::Variadic;

    fn validate(
        types: &mut dyn Iterator<Item = &FunctionValueType>,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<runtime::InputStorage, KernelFailure> {
        for ty in types {
            <Nested as Element>::validate(ty.typed_binding().borrowed(), &mut || {
                work.step().map_err(compile_failure)
            })?;
        }
        Ok(runtime::InputStorage::Scratch)
    }

    fn bind<'batch>(
        args: &mut Arguments<'batch>,
        work: &RowWork<'_>,
    ) -> Result<Self::Bound<'batch>, KernelFailure> {
        let charge = ByteViewOutputCharge::new(work.host)?;
        let mut columns = scratch(args.values.len() - args.slot, &charge, work)?;
        while args.slot < args.values.len() {
            work.charge(1)?;
            columns.push(bind(args, work)?);
        }
        Ok(BoundArguments {
            columns,
            _charge: charge,
        })
    }

    fn read<'batch, 'row, 'control: 'row>(
        bound: &'row Self::Bound<'batch>,
        ordinal: usize,
        row: usize,
        work: &'row RowWork<'control>,
    ) -> Result<Self::Values<'batch, 'row, 'control>, KernelFailure> {
        Ok(ArgumentValues {
            bound,
            ordinal,
            row,
            work,
        })
    }
}
