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

//! Borrowed checked geometry for the shared JSONObject computation.
//! These facts allocate no payload and grant no host authority. They describe
//! physical occurrences, including prefixes of unsupported scalar reads.

#[cfg(test)]
use crate::aggregate_scalar::AggScalarValue;
#[cfg(test)]
use crate::scalar_copy_geometry::arrow_default_debug_bytes_upper as type_debug;
use crate::scalar_copy_geometry::{
    ContainerExtent, CopyGeometry, GeometryFold, LeafExtent, observe_scalar_geometry,
};
use crate::{KernelEvaluationControl, KernelFailure};
use arrow_array::{ArrayRef, StringArray};
#[cfg(test)]
use arrow_array::{BinaryArray, StructArray};
use arrow_schema::DataType;
#[cfg(test)]
use arrow_schema::Field;
use std::alloc::Layout;

pub(crate) trait JsonObjectArguments {
    fn len(&self) -> usize;
    #[cfg(test)]
    fn is_empty(&self) -> bool {
        self.len() == 0
    }
    fn array(&self, argument: usize) -> &ArrayRef;
    fn value_row(&self, argument: usize, ordinal: usize, batch_row: usize) -> usize;
}
#[cfg(test)]
impl JsonObjectArguments for [ArrayRef] {
    fn len(&self) -> usize {
        <[ArrayRef]>::len(self)
    }
    fn array(&self, argument: usize) -> &ArrayRef {
        &self[argument]
    }
    fn value_row(&self, _: usize, _: usize, batch_row: usize) -> usize {
        batch_row
    }
}

fn add(a: usize, b: usize) -> Result<usize, KernelFailure> {
    a.checked_add(b).ok_or(KernelFailure::ResourceExhausted)
}
fn mul(a: usize, b: usize) -> Result<usize, KernelFailure> {
    a.checked_mul(b).ok_or(KernelFailure::ResourceExhausted)
}
fn quoted_debug(bytes: usize) -> Result<usize, KernelFailure> {
    add(mul(bytes, 10)?, 2)
}
fn sequence_syntax(count: usize) -> Result<usize, KernelFailure> {
    add(2, mul(count.saturating_sub(1), 2)?)
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum FormatGeometry {
    Null,
    Bool,
    Integer,
    Float,
    Date,
    Timestamp,
    Decimal128,
    Decimal256,
    Text {
        bytes: usize,
    },
    Binary {
        bytes: usize,
    },
    Complex {
        inner_debug: usize,
        scalar_debug: usize,
    },
}
impl FormatGeometry {
    fn option_debug(self) -> Result<usize, KernelFailure> {
        Ok(match self {
            Self::Null => 4,
            _ => add(6, self.scalar_debug()?)?,
        })
    }
    fn scalar_debug(self) -> Result<usize, KernelFailure> {
        let (label, payload) = match self {
            Self::Null => return Ok(4),
            Self::Bool => (4, 5),
            Self::Integer => (5, 20),
            Self::Float => (7, 24),
            Self::Date => (6, 11),
            Self::Timestamp => (9, 20),
            Self::Decimal128 => (10, 40),
            Self::Decimal256 => (10, 78),
            Self::Text { bytes } => (4, quoted_debug(bytes)?),
            Self::Binary { bytes } => (6, add(mul(bytes, 5)?, 2)?),
            Self::Complex { scalar_debug, .. } => return Ok(scalar_debug),
        };
        add(add(label, 2)?, payload)
    }
}
/// FailureOnly does not represent a successful NULL, value or empty fragment.
/// The real reader decides if this occurrence is reached at all.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum ScalarGeometry {
    Known {
        copy: CopyGeometry,
        format: FormatGeometry,
    },
    FailureOnly {
        copy: CopyGeometry,
        diagnostic_bytes: usize,
    },
}
impl ScalarGeometry {
    pub(crate) fn copy(self) -> CopyGeometry {
        match self {
            Self::Known { copy, .. } | Self::FailureOnly { copy, .. } => copy,
        }
    }
    pub(crate) fn diagnostic_bytes(self) -> usize {
        match self {
            Self::FailureOnly {
                diagnostic_bytes, ..
            } => diagnostic_bytes,
            _ => 0,
        }
    }
}

/// Preserve the original JSONObject summary on the shared scalar traversal.
pub(crate) fn scalar_geometry(
    array: &ArrayRef,
    row: usize,
    control: &dyn KernelEvaluationControl,
) -> Result<ScalarGeometry, KernelFailure> {
    observe_scalar_geometry::<ScalarGeometry>(array, row, control)
}
impl GeometryFold for ScalarGeometry {
    type Children = ChildrenGeometry;
    fn leaf(copy: CopyGeometry, extent: LeafExtent) -> Result<Self, KernelFailure> {
        let format = match extent {
            LeafExtent::Null => FormatGeometry::Null,
            LeafExtent::Bool => FormatGeometry::Bool,
            LeafExtent::Integer => FormatGeometry::Integer,
            LeafExtent::Float => FormatGeometry::Float,
            LeafExtent::Date => FormatGeometry::Date,
            LeafExtent::Timestamp => FormatGeometry::Timestamp,
            LeafExtent::Decimal128 => FormatGeometry::Decimal128,
            LeafExtent::Decimal256 => FormatGeometry::Decimal256,
            LeafExtent::Text { bytes } => FormatGeometry::Text { bytes },
            LeafExtent::Binary { bytes } => FormatGeometry::Binary { bytes },
        };
        Ok(Self::Known { copy, format })
    }
    fn failure(copy: CopyGeometry, diagnostic_bytes: usize) -> Self {
        Self::FailureOnly {
            copy,
            diagnostic_bytes,
        }
    }
    fn begin(
        _: ContainerExtent,
        count: usize,
        copy: CopyGeometry,
    ) -> Result<ChildrenGeometry, KernelFailure> {
        Ok(ChildrenGeometry {
            copy,
            inner_debug: sequence_syntax(count)?,
            diagnostic: 0,
            failed: false,
        })
    }
    fn pair(children: &mut ChildrenGeometry) -> Result<(), KernelFailure> {
        children.inner_debug = add(children.inner_debug, 4)?;
        Ok(())
    }
    fn child(children: &mut ChildrenGeometry, child: Self) -> Result<(), KernelFailure> {
        children.child(child)
    }
    fn end(kind: ContainerExtent, children: ChildrenGeometry) -> Result<Self, KernelFailure> {
        children.finish(match kind {
            ContainerExtent::List => 4,
            ContainerExtent::Struct => 6,
            ContainerExtent::Map => 3,
        })
    }
}

pub(crate) struct ChildrenGeometry {
    copy: CopyGeometry,
    inner_debug: usize,
    diagnostic: usize,
    failed: bool,
}
impl ChildrenGeometry {
    fn child(&mut self, child: ScalarGeometry) -> Result<(), KernelFailure> {
        self.copy = self.copy.plus(child.copy())?;
        match child {
            ScalarGeometry::Known { format, .. } => {
                self.inner_debug = add(self.inner_debug, format.option_debug()?)?
            }
            ScalarGeometry::FailureOnly {
                diagnostic_bytes, ..
            } => {
                self.failed = true;
                self.diagnostic = self.diagnostic.max(diagnostic_bytes);
            }
        }
        Ok(())
    }
    fn finish(self, label: usize) -> Result<ScalarGeometry, KernelFailure> {
        if self.failed {
            Ok(ScalarGeometry::FailureOnly {
                copy: self.copy,
                diagnostic_bytes: self.diagnostic,
            })
        } else {
            Ok(ScalarGeometry::Known {
                copy: self.copy,
                format: FormatGeometry::Complex {
                    inner_debug: self.inner_debug,
                    scalar_debug: add(add(label, 2)?, self.inner_debug)?,
                },
            })
        }
    }
}
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) struct AllocationGeometry {
    pub(crate) requests: usize,
    pub(crate) requested_bytes: usize,
    pub(crate) peak_bytes: usize,
}
impl AllocationGeometry {
    pub(crate) fn exact(bytes: usize) -> Self {
        Self {
            requests: usize::from(bytes != 0),
            requested_bytes: bytes,
            peak_bytes: bytes,
        }
    }
    pub(crate) fn plus(self, other: Self) -> Result<Self, KernelFailure> {
        Ok(Self {
            requests: add(self.requests, other.requests)?,
            requested_bytes: add(self.requested_bytes, other.requested_bytes)?,
            peak_bytes: add(self.peak_bytes, other.peak_bytes)?,
        })
    }
    /// Estimate the default library buffer and one replacement when its
    /// logical payload exceeds the initial request.
    fn buffer(demand: usize, initial: usize) -> Result<Self, KernelFailure> {
        Layout::array::<u8>(demand).map_err(|_| KernelFailure::ResourceExhausted)?;
        let initial_request = Self::exact(initial);
        if demand > initial {
            initial_request.plus(Self::exact(demand))
        } else {
            Ok(initial_request)
        }
    }
}
fn quote_bytes(bytes: usize) -> Result<usize, KernelFailure> {
    add(mul(bytes, 6)?, 2)
}
fn quote_allocation(bytes: usize) -> Result<AllocationGeometry, KernelFailure> {
    AllocationGeometry::buffer(quote_bytes(bytes)?, 128)
}
/// Estimate the original serde parse and canonicalization from input bytes
/// and inline values. Library allocations remain in the invoking scope.
fn parser_geometry(bytes: usize) -> Result<(usize, AllocationGeometry), KernelFailure> {
    let nodes = add(bytes, 1)?;
    let parses = add(bytes / "$serde_json::private::RawValue".len(), 1)?;
    let parsed_nodes = mul(nodes, parses)?;
    let copied = mul(bytes, parses)?;
    let mut result = AllocationGeometry {
        requests: parsed_nodes,
        requested_bytes: copied,
        peak_bytes: copied,
    };
    // A parsed object member contains a name and value. An array item
    // contains only the value, so use the larger inline record per node.
    let members = mul(parsed_nodes, size_of::<(String, serde_json::Value)>())?;
    result = result.plus(AllocationGeometry {
        requests: parsed_nodes,
        requested_bytes: members,
        peak_bytes: members,
    })?;
    // Parser scratch may coexist with the owned text of parsed values.
    result = result.plus(AllocationGeometry {
        requests: parses,
        requested_bytes: copied,
        peak_bytes: copied,
    })?;
    let canonical = add(mul(bytes, 6)?, mul(nodes, 32)?)?;
    result = result.plus(AllocationGeometry {
        requests: nodes,
        requested_bytes: mul(nodes, 24)?,
        peak_bytes: 24,
    })?;
    result = result.plus(AllocationGeometry::buffer(canonical, 0)?)?;
    let keys = mul(nodes, size_of::<&String>())?;
    result = result.plus(AllocationGeometry {
        requests: nodes,
        requested_bytes: keys,
        peak_bytes: keys,
    })?;
    // Key/value quoting uses serde's initial serializer buffer and can
    // escape a source byte as a six-byte Unicode sequence.
    let escaped = add(mul(nodes, 128)?, quote_bytes(bytes)?)?;
    result = result.plus(AllocationGeometry {
        requests: nodes,
        requested_bytes: escaped,
        peak_bytes: escaped,
    })?;
    result = result.plus(AllocationGeometry {
        requests: parses,
        requested_bytes: mul(parses, size_of::<serde_json::Error>())?,
        peak_bytes: size_of::<serde_json::Error>(),
    })?;
    // No outer invalid-input String: parse_value Err is dropped before fallback.
    Ok((canonical, result))
}
#[derive(Clone, Copy, Debug)]
struct FragmentGeometry {
    bytes: Option<usize>,
    allocation: AllocationGeometry,
}
fn fragment_geometry(format: FormatGeometry, key: bool) -> Result<FragmentGeometry, KernelFailure> {
    use FormatGeometry::*;
    let (bytes, allocation) = match format {
        Null => {
            return Ok(FragmentGeometry {
                bytes: if key { None } else { Some(4) },
                allocation: AllocationGeometry::default(),
            });
        }
        Bool => (5, AllocationGeometry::exact(5)),
        Integer | Timestamp if key => (20, AllocationGeometry::exact(20)),
        Integer => (20, AllocationGeometry::exact(20)),
        Timestamp => (
            22,
            AllocationGeometry::exact(20).plus(quote_allocation(20)?)?,
        ),
        Float => (327, AllocationGeometry::exact(327)),
        Date if key => (13, AllocationGeometry::exact(13)),
        Date => (
            quote_bytes(13)?,
            AllocationGeometry::exact(13).plus(quote_allocation(13)?)?,
        ),
        Decimal128 => (40, AllocationGeometry::exact(40)),
        Decimal256 => (78, AllocationGeometry::exact(78)),
        Text { bytes } if key => (bytes, AllocationGeometry::exact(bytes)),
        Text { bytes } => {
            let (canonical, parse) = parser_geometry(bytes)?;
            (canonical, parse.plus(quote_allocation(bytes)?)?)
        }
        Binary { bytes } => {
            let hex_bytes = mul(bytes, 2)?;
            let copy = AllocationGeometry::exact(hex_bytes);
            if key {
                (hex_bytes, copy)
            } else {
                (add(hex_bytes, 2)?, copy.plus(quote_allocation(hex_bytes)?)?)
            }
        }
        Complex { .. } if key => {
            return Ok(FragmentGeometry {
                bytes: None,
                allocation: AllocationGeometry::default(),
            });
        }
        Complex { inner_debug, .. } => (
            quote_bytes(inner_debug)?,
            AllocationGeometry::exact(inner_debug).plus(quote_allocation(inner_debug)?)?,
        ),
    };
    Ok(if key {
        FragmentGeometry {
            bytes: Some(quote_bytes(bytes)?),
            allocation: allocation.plus(quote_allocation(bytes)?)?,
        }
    } else {
        FragmentGeometry {
            bytes: Some(bytes),
            allocation,
        }
    })
}

#[derive(Default, Debug)]
pub(crate) struct JsonObjectBatchResources {
    text_bytes: usize,
    row_peak: usize,
    row_requests: usize,
    row_requested_bytes: usize,
    diagnostic_bytes: usize,
}
impl JsonObjectBatchResources {
    /// Fold one borrowed row. Unknown fragments remain absent; their copy
    /// prefixes and complete diagnostics still contribute to admission.
    pub(crate) fn add_row<A: JsonObjectArguments + ?Sized>(
        &mut self,
        arguments: &A,
        ordinal: usize,
        batch_row: usize,
        control: &dyn KernelEvaluationControl,
    ) -> Result<(), KernelFailure> {
        let mut prefix = 2;
        let mut allocations = AllocationGeometry::default();
        for index in 0..arguments.len() {
            let scalar = scalar_geometry(
                arguments.array(index),
                arguments.value_row(index, ordinal, batch_row),
                control,
            )?;
            let copy = scalar.copy();
            allocations = allocations.plus(AllocationGeometry {
                requests: copy.requests,
                requested_bytes: copy.bytes,
                peak_bytes: copy.bytes,
            })?;
            self.diagnostic_bytes = self.diagnostic_bytes.max(scalar.diagnostic_bytes());
            if index % 2 == 0 {
                prefix = add(prefix, 3)?;
                if index + 1 == arguments.len() {
                    prefix = add(prefix, 4)?;
                }
            }
            if let ScalarGeometry::Known { format, .. } = scalar {
                let fragment = fragment_geometry(format, index % 2 == 0)?;
                allocations = allocations.plus(fragment.allocation)?;
                if let Some(bytes) = fragment.bytes {
                    prefix = add(prefix, bytes)?;
                }
            }
        }
        allocations = allocations.plus(AllocationGeometry::buffer(prefix, 1)?)?;
        self.text_bytes = add(self.text_bytes, prefix)?;
        self.row_peak = self.row_peak.max(allocations.peak_bytes);
        self.row_requests = add(self.row_requests, allocations.requests)?;
        self.row_requested_bytes = add(self.row_requested_bytes, allocations.requested_bytes)?;
        Ok(())
    }
    #[cfg(test)]
    pub(crate) fn diagnostic_grant(&self) -> Result<usize, KernelFailure> {
        Ok(self.diagnostic_geometry()?.peak_bytes)
    }
    /// Count at most one complete diagnostic in UTF-8 bytes.
    pub(crate) fn diagnostic_geometry(&self) -> Result<AllocationGeometry, KernelFailure> {
        let bytes = self.diagnostic_bytes.max(178);
        Layout::array::<u8>(bytes).map_err(|_| KernelFailure::ResourceExhausted)?;
        Ok(AllocationGeometry::exact(bytes))
    }
    /// Body and original Data destination only. Entry validation, the direct
    /// slot and actual host callbacks must be composed by their own authors.
    pub(crate) fn body_and_data_geometry(
        &self,
        selected_rows: usize,
    ) -> Result<AllocationGeometry, KernelFailure> {
        let validation = Layout::array::<arrow_data::BufferSpec>(2)
            .map_err(|_| KernelFailure::ResourceExhausted)?
            .size();
        self.body_geometry(selected_rows)?
            .plus(self.diagnostic_geometry()?)?
            // force_validate may be enabled by a dependent crate. The three
            // original Utf8 builds each allocate this public layout once.
            .plus(AllocationGeometry {
                requests: 3,
                requested_bytes: mul(validation, 3)?,
                peak_bytes: validation,
            })
    }
    #[cfg(test)]
    pub(crate) fn body_grant(&self, selected_rows: usize) -> Result<usize, KernelFailure> {
        Ok(self.body_geometry(selected_rows)?.peak_bytes)
    }
    /// Cumulative original requests are distinct from the simultaneous stock
    /// admitted by the opaque host. Typed headers keep their own exact author.
    fn body_geometry(&self, selected_rows: usize) -> Result<AllocationGeometry, KernelFailure> {
        // StringBuilder::new starts with 1024 rows, one leading offset
        // and 1024 value bytes. Use logical demand once those are exceeded.
        let offsets = AllocationGeometry::buffer(
            mul(add(selected_rows, 1)?, size_of::<i32>())?,
            1025 * size_of::<i32>(),
        )?;
        let values = AllocationGeometry::buffer(self.text_bytes, 1024)?;
        let validity =
            AllocationGeometry::buffer(mul(selected_rows.div_ceil(8).div_ceil(64), 64)?, 128)?;
        let builder = offsets.plus(values)?.plus(validity)?;
        let payload = builder.peak_bytes;
        let buffer = size_of::<arrow_buffer::Buffer>();
        let array_body = size_of::<StringArray>();
        let original = add(
            mul(
                crate::arrow_result_custody::original_buffer_header_upper_bound()?,
                3,
            )?,
            array_body,
        )?;
        let finish_bytes = add(original, add(mul(buffer, 2)?, size_of::<i32>())?)?;
        let custody_bytes = add(
            add(
                mul(buffer, 6)?,
                crate::arrow_result_custody::opaque_result_group_bytes(),
            )?,
            add(
                mul(crate::arrow_result_custody::custom_buffer_metadata()?, 3)?,
                array_body,
            )?,
        )?;
        let finish = add(add(payload, self.row_peak)?, finish_bytes)?;
        let custody = add(add(payload, original)?, custody_bytes)?;
        let retained = add(
            add(payload, size_of::<StringArray>())?,
            crate::arrow_result_custody::custody_typed_node_metadata_upper_bound(
                &DataType::Utf8,
                2,
                true,
                0,
            )?,
        )?;
        let cause_bytes = mul(crate::MAX_ROW_ERROR_MESSAGE_BYTES, 2)?;
        Ok(AllocationGeometry {
            requests: add(add(self.row_requests, builder.requests)?, 19)?,
            requested_bytes: add(
                add(self.row_requested_bytes, builder.requested_bytes)?,
                add(add(finish_bytes, custody_bytes)?, cause_bytes)?,
            )?,
            peak_bytes: add(finish.max(custody).max(retained), cause_bytes)?,
        })
    }
}

#[cfg(test)]
mod tests;
