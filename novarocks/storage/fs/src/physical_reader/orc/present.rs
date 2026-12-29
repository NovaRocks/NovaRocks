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

//! The SDK's derive_present_vec can drop a decoding error as if every
//! position were valid. Check packet availability on a second cursor over
//! the same bytes, leaving interpretation of the bit values to the SDK.

use std::io::Read;

use arrow::array::{Array, ArrayRef, AsArray};
use arrow::datatypes::DataType;
use orc_rust::{compression::Decompressor, proto::stream::Kind, stripe::Stripe};

use super::corrupt;
use crate::{FileError, FileErrorKind, FileResult};

pub(super) struct Present {
    // Depth-first physical order including nodes with no PRESENT stream.
    nodes: Vec<Option<Packets>>,
}

impl Present {
    pub(super) fn new(stripe: &Stripe) -> Self {
        let mut stack: Vec<_> = stripe.columns().iter().rev().cloned().collect();
        let mut nodes = Vec::new();
        while let Some(column) = stack.pop() {
            let source = stripe.stream_map().get_opt(&column, Kind::Present);
            nodes.push(source.map(|source| Packets {
                source,
                remaining: 0,
            }));
            stack.extend(column.children().into_iter().rev());
        }
        Self { nodes }
    }

    pub(super) fn check(&mut self, arrays: &[ArrayRef]) -> FileResult<()> {
        let mut nodes = self.nodes.iter_mut();
        for array in arrays {
            check_node(&mut nodes, array, array.len())?;
        }
        Ok(())
    }
}

fn check_node(
    nodes: &mut std::slice::IterMut<'_, Option<Packets>>,
    array: &ArrayRef,
    positions: usize,
) -> FileResult<()> {
    if let Some(bits) = nodes.next().ok_or_else(|| corrupt("missing ORC column"))? {
        bits.consume(positions)?;
    }
    match array.data_type() {
        DataType::Struct(_) => {
            // The SDK has already propagated every ancestor null to this
            // struct. Only reachable, valid structs consume child bits.
            let valid = array.len() - array.null_count();
            for child in array.as_struct().columns() {
                check_node(nodes, child, valid)?;
            }
        }
        DataType::List(_) => {
            let values = array.as_list::<i32>().values();
            check_node(nodes, values, values.len())?;
        }
        DataType::Map(_, _) => {
            let map = array.as_map();
            check_node(nodes, map.keys(), map.entries().len())?;
            check_node(nodes, map.values(), map.entries().len())?;
        }
        _ => {}
    }
    Ok(())
}

struct Packets {
    source: Decompressor,
    remaining: usize,
}

impl Packets {
    fn consume(&mut self, mut bits: usize) -> FileResult<()> {
        while bits > self.remaining {
            bits -= self.remaining;
            self.remaining = self.packet_bits().map_err(|error| {
                FileError::with_source(
                    FileErrorKind::Corrupt,
                    "truncated ORC PRESENT stream",
                    error,
                )
            })?;
        }
        self.remaining -= bits;
        Ok(())
    }

    fn packet_bits(&mut self) -> std::io::Result<usize> {
        // ORC byte RLE stores either a repetition count minus three and
        // one byte, or a negative literal byte count (at most 128).
        let mut header = [0];
        self.source.read_exact(&mut header)?;
        let count = usize::from(header[0]);
        if count < 128 {
            self.source.read_exact(&mut [0])?;
            Ok((count + 3) * 8)
        } else {
            let bytes = 256 - count;
            self.source.read_exact(&mut [0; 128][..bytes])?;
            Ok(bytes * 8)
        }
    }
}

#[cfg(test)]
mod tests;
