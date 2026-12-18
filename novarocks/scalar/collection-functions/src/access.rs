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

use crate::Profile;
use novarocks_functions::{
    DataFailureReason, EngineFunctionCatalogBuilder, FunctionBindingRequest, FunctionCatalogError,
    FunctionIntrinsicRowError::{MayRaise, NoRowError},
    FunctionVisibility::{Hidden, Public},
    KernelFailure, RowDataError, ScalarCallContract,
    authoring::{
        FunctionNullBehavior, NestedOperation, PureCompileControl, ScalarOverload,
        ScalarResultType, Signature, TypePath, TypeSpec, TypeStep, ValueKind,
        row::{
            Array, BigInt, Integer, KeyComparison, Map, Nested, NestedValue, NestedWriter,
            RowFailure, RowFunction, RowInputs, RowResult, RowWork, Text, kernel_reason,
        },
    },
};

const KEY: TypePath = TypePath::new(0, &[TypeStep::Key]);
const ITEM: TypePath = TypePath::new(0, &[TypeStep::Element]);
const INVALID: DataFailureReason =
    DataFailureReason::Domain(kernel_reason::INVALID_FUNCTION_ARGUMENT);

pub(super) fn register(
    builder: &mut EngineFunctionCatalogBuilder,
) -> Result<(), FunctionCatalogError> {
    for (name, end) in [("array_first", End::First), ("array_last", End::Last)] {
        let profile = Profile::new(name)?;
        let item = TypeSpec::Any("E");
        let signature = Signature::new(vec![TypeSpec::List(Box::new(item.clone()))], item)
            .with_direct_array_input(0);
        let mut overload = profile.row(signature, NoRowError, end);
        overload.result_type = Some(|_, _, _| {
            Ok(ScalarResultType::Child {
                path: ITEM,
                nullable: true,
            })
        });
        profile.install(builder, Public, vec![overload])?;
    }

    let element = Profile::new("element_at")?;
    let mut overloads = vec![array_access(&element, ArrayAccess::Element)];
    overloads.extend(map_access(&element, MapAccess::Element));
    element.install(builder, Public, overloads)?;

    let array = Profile::new("__array_element_at")?;
    array.install(
        builder,
        Public,
        vec![
            array_access(&array, ArrayAccess::HelperInteger),
            array_access(&array, ArrayAccess::HelperBigInt),
        ],
    )?;
    let subscript = Profile::new("__array_subscript")?;
    subscript.install(
        builder,
        Hidden,
        vec![array_access(&subscript, ArrayAccess::Subscript)],
    )?;

    let map = Profile::new("__map_element_at")?;
    map.install(builder, Public, map_access(&map, MapAccess::Helper))?;
    let subscript = Profile::new("__map_subscript")?;
    subscript.install(
        builder,
        Hidden,
        map_access(&subscript, MapAccess::Subscript),
    )
}

#[derive(Clone, Copy)]
enum ArrayAccess {
    Element,
    Subscript,
    HelperInteger,
    HelperBigInt,
}

fn array_access(profile: &Profile, access: ArrayAccess) -> ScalarOverload {
    let (index, errors) = match access {
        ArrayAccess::HelperInteger => (TypeSpec::Int32, NoRowError),
        ArrayAccess::HelperBigInt => (TypeSpec::Int64, NoRowError),
        ArrayAccess::Element | ArrayAccess::Subscript => (TypeSpec::Int64, MayRaise),
    };
    let item = TypeSpec::Any("T");
    let signature = Signature::new(vec![TypeSpec::List(Box::new(item.clone())), index], item)
        .with_direct_array_input(0);
    let mut overload = profile.row(signature, errors, access);
    overload.result_type = Some(if matches!(access, ArrayAccess::Subscript) {
        |args, _, _| {
            let item = args[0]
                .value_type()
                .child_type_at(0)
                .ok_or(novarocks_functions::FunctionBindingError::NoMatchingOverload)?;
            Ok(ScalarResultType::Child {
                path: ITEM,
                nullable: args[0].nullable() || args[1].nullable() || item.nullable(),
            })
        }
    } else {
        |_, _, _| {
            Ok(ScalarResultType::Child {
                path: ITEM,
                nullable: true,
            })
        }
    });
    overload
}

impl ArrayAccess {
    fn position(
        &self,
        index: i64,
        len: usize,
        work: &RowWork<'_>,
    ) -> Result<Option<usize>, RowFailure> {
        match self {
            Self::HelperInteger | Self::HelperBigInt => {
                // The original helper's safe conversion to INTEGER maps overflow to NULL.
                if index <= 0 || index > i64::from(i32::MAX) {
                    return Ok(None);
                }
            }
            _ if index == 0 => {
                return Err(RowFailure::Data(RowDataError::with_static_reason(
                    0,
                    INVALID,
                    "SQL array indices start at 1",
                )));
            }
            Self::Subscript if index < 0 => {
                return Err(work.diagnostic(
                    INVALID,
                    format_args!("Array subscript is negative: {index}"),
                ));
            }
            Self::Subscript if index as u64 > len as u64 => return Err(work.diagnostic(
                INVALID,
                format_args!(
                    "Array subscript must be less than or equal to array length: {index} > {len}"
                ),
            )),
            Self::Element if index < 0 => {
                return Ok(usize::try_from(index.unsigned_abs())
                    .ok()
                    .and_then(|distance| len.checked_sub(distance)));
            }
            _ => {}
        }
        Ok(usize::try_from(index)
            .ok()
            .filter(|i| *i <= len)
            .map(|i| i - 1))
    }
}

// Only the public helper interprets a simple pair of quotes. No SQL or JSON
// escape decoding occurs, and the region still borrows the original storage.
fn write_helper_text(
    value: NestedValue<'_, '_>,
    out: &mut NestedWriter<'_, '_, Nested>,
) -> Result<(), RowFailure> {
    let Some(text) = value.read::<Text>()? else {
        return out.null();
    };
    let s = text.as_str()?;
    let range = if let Some(inner) = s.strip_prefix('"').and_then(|s| s.strip_suffix('"'))
        && !inner.contains(['"', '\\'])
    {
        1..s.len() - 1
    } else {
        0..s.len()
    };
    out.typed::<Text>(|slot| slot.borrow(text.region(range)?))
}

impl RowFunction for ArrayAccess {
    type Inputs = (Array<Nested>, Nested);
    type Output = Nested;
    type State = ();

    fn prepare(
        &self,
        _: &ScalarCallContract,
        _: FunctionBindingRequest<'_>,
        _: &dyn PureCompileControl,
    ) -> Result<(), KernelFailure> {
        Ok(())
    }

    fn evaluate<'batch, 'row, 'control: 'row>(
        &self,
        _: &(),
        (array, index): <Self::Inputs as RowInputs>::Values<'batch, 'row, 'control>,
        out: &mut NestedWriter<'row, 'control, Nested>,
        work: &'row RowWork<'control>,
    ) -> Result<RowResult<()>, RowFailure> {
        let index = match self {
            Self::HelperInteger => index.read::<Integer>()?.map(i64::from),
            _ => index.read::<BigInt>()?,
        };
        let (Some(array), Some(index)) = (array, index) else {
            return Ok(RowResult::Null);
        };
        let Some(i) = self.position(index, array.len(), work)? else {
            return Ok(RowResult::Null);
        };
        let value = array.get(i)?;
        if matches!(self, Self::HelperInteger | Self::HelperBigInt)
            && matches!(
                value.binding().value_type().kind(),
                ValueKind::String | ValueKind::BoundedCharacter(_)
            )
        {
            write_helper_text(value, out)?;
        } else {
            out.copy_layout_from(value)?;
        }
        Ok(RowResult::Value(()))
    }
}

#[derive(Clone, Copy)]
enum MapAccess {
    Element,
    Helper,
    Subscript,
}

fn map_access(profile: &Profile, access: MapAccess) -> Vec<ScalarOverload> {
    let value = TypeSpec::Any("V");
    let key = TypeSpec::Any("K");
    let empty = Signature::new(
        vec![
            TypeSpec::MapWithUninhabitedKey {
                map: "M",
                value: "V",
            },
            TypeSpec::AnyType,
        ],
        value.clone(),
    );
    let ordinary = Signature::new(
        vec![
            TypeSpec::Map(Box::new(key.clone()), Box::new(value.clone())),
            key,
        ],
        value,
    )
    .with_operation(KEY, NestedOperation::MapEqual);
    [empty, ordinary]
        .into_iter()
        .map(|signature| {
            let mut overload = profile.row(signature, MayRaise, access);
            if matches!(access, MapAccess::Helper) {
                overload.effects.null_behavior =
                    FunctionNullBehavior::StrictPositions(Box::new([0]));
            }
            overload.result_type = Some(|_, _, _| {
                Ok(ScalarResultType::Child {
                    path: TypePath::new(0, &[TypeStep::Value]),
                    nullable: true,
                })
            });
            overload
        })
        .collect()
}

impl RowFunction for MapAccess {
    type Inputs = (Map<Nested, Nested>, Nested);
    type Output = Nested;
    type State = ();

    fn prepare(
        &self,
        _: &ScalarCallContract,
        _: FunctionBindingRequest<'_>,
        _: &dyn PureCompileControl,
    ) -> Result<(), KernelFailure> {
        Ok(())
    }

    fn evaluate<'batch, 'row, 'control: 'row>(
        &self,
        _: &(),
        (map, probe): <Self::Inputs as RowInputs>::Values<'batch, 'row, 'control>,
        out: &mut NestedWriter<'row, 'control, Nested>,
        work: &'row RowWork<'control>,
    ) -> Result<RowResult<()>, RowFailure> {
        let Some(map) = map else {
            return Ok(RowResult::Null);
        };
        if probe.is_null() {
            return Ok(RowResult::Null);
        }
        if !map.is_empty() {
            let found = work.with_keys(|keys| {
                let candidates = keys.map(KEY, &map)?;
                let probe = keys.scalar(KEY, probe)?;
                let mut uncertain = false;
                for i in 0..map.len() {
                    match keys.compare(&candidates, i, &probe, 0)? {
                        KeyComparison::True => return Ok(Some(i)),
                        KeyComparison::False => {}
                        KeyComparison::Unknown | KeyComparison::Indeterminate => uncertain = true,
                    }
                }
                // A later definite match takes precedence over earlier unknowns.
                if uncertain {
                    return Err(RowFailure::Data(RowDataError::with_static_reason(
                        0,
                        DataFailureReason::Domain(kernel_reason::MAP_KEY_INDETERMINATE),
                        "Map key comparison is indeterminate",
                    )));
                }
                Ok(None)
            })?;
            if let Some(i) = found {
                out.copy_layout_from(map.get(i)?.1)?;
                return Ok(RowResult::Value(()));
            }
        }
        if matches!(self, Self::Subscript) {
            return Err(RowFailure::Data(RowDataError::with_static_reason(
                0,
                INVALID,
                "Key not present in map",
            )));
        }
        Ok(RowResult::Null)
    }
}

enum End {
    First,
    Last,
}

impl RowFunction for End {
    type Inputs = Array<Nested>;
    type Output = Nested;
    type State = ();

    fn prepare(
        &self,
        _: &ScalarCallContract,
        _: FunctionBindingRequest<'_>,
        _: &dyn PureCompileControl,
    ) -> Result<(), KernelFailure> {
        Ok(())
    }

    fn evaluate<'batch, 'row, 'control: 'row>(
        &self,
        _: &(),
        input: <Self::Inputs as RowInputs>::Values<'batch, 'row, 'control>,
        out: &mut NestedWriter<'row, 'control, Nested>,
        _: &'row RowWork<'control>,
    ) -> Result<RowResult<()>, RowFailure> {
        let Some(array) = input.filter(|a| !a.is_empty()) else {
            return Ok(RowResult::Null);
        };
        let index = match self {
            Self::First => 0,
            Self::Last => array.len() - 1,
        };
        out.copy_layout_from(array.get(index)?)?;
        Ok(RowResult::Value(()))
    }
}
