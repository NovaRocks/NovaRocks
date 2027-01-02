// SPDX-License-Identifier: Apache-2.0

//! Every leaf includes placeholders for absent repeated ancestors. Only
//! positions at or above the innermost entry definition are real elements.
use super::*;
use arrow_array::{Array, ArrayRef, ListArray, MapArray, StructArray, new_null_array};
use arrow_buffer::{NullBuffer, OffsetBuffer};
use novarocks_fs::{ParquetLeafBatch, ParquetLeafColumn};
use temporal::Zone;

struct Input<'a> {
    leaves: &'a [usize],
    batch: &'a ParquetLeafBatch,
    zone: Zone,
}

impl Input<'_> {
    fn column(&self, index: usize) -> Result<&ParquetLeafColumn, Error> {
        let slot = self.leaves.binary_search(&index).map_err(|_| invalid())?;
        self.batch.columns.get(slot).ok_or_else(malformed)
    }
}

#[derive(Clone, Copy)]
struct Positions {
    count: usize,
    repetition: i16,
    minimum: i16,
}

struct Collection {
    nulls: Option<NullBuffer>,
    offsets: OffsetBuffer<i32>,
    elements: Positions,
}

impl Positions {
    fn levels(self, column: &ParquetLeafColumn) -> impl Iterator<Item = (i16, i16)> {
        let count = if column.definitions.is_empty() {
            self.count
        } else {
            column.definitions.len()
        };
        (0..count)
            .map(|i| {
                let def = if column.definitions.is_empty() {
                    0
                } else {
                    column.definitions[i]
                };
                let rep = if column.repetitions.is_empty() {
                    0
                } else {
                    column.repetitions[i]
                };
                (def, rep)
            })
            .filter(move |&(def, _)| def >= self.minimum)
    }

    fn validity(
        self,
        column: &ParquetLeafColumn,
        definition: i16,
    ) -> Result<Option<NullBuffer>, Error> {
        let valid = self
            .levels(column)
            .filter(|&(_, rep)| rep <= self.repetition)
            .map(|(def, _)| def >= definition)
            .collect::<Vec<bool>>();
        if valid.len() != self.count {
            return Err(malformed());
        }
        Ok(nulls(valid))
    }

    fn collection(
        self,
        column: &ParquetLeafColumn,
        definition: i16,
        entry: i16,
    ) -> Result<Collection, Error> {
        let mut offsets = Vec::with_capacity(self.count + 1);
        let mut valid = Vec::with_capacity(self.count);
        let mut items = 0i32;
        let repetition = self.repetition + 1;
        for (def, rep) in self.levels(column) {
            if rep <= self.repetition {
                valid.push(def >= definition);
                offsets.push(items);
            }
            if rep <= repetition && def >= entry {
                items = items.checked_add(1).ok_or_else(malformed)?;
            }
        }
        if valid.len() != self.count || offsets.first().is_some_and(|offset| *offset != 0) {
            return Err(malformed());
        }
        offsets.push(items);
        Ok(Collection {
            nulls: nulls(valid),
            offsets: OffsetBuffer::new(offsets.into()),
            elements: Self {
                count: items as usize,
                minimum: entry,
                repetition,
            },
        })
    }
}

fn nulls(valid: Vec<bool>) -> Option<NullBuffer> {
    valid.contains(&false).then(|| NullBuffer::from(valid))
}

impl Node {
    pub(in crate::read) fn array(
        &self,
        batch: &ParquetLeafBatch,
        leaves: &[usize],
        zone: Zone,
    ) -> Result<ArrayRef, Error> {
        self.read(
            &Input {
                batch,
                leaves,
                zone,
            },
            Positions {
                count: batch.rows,
                repetition: 0,
                minimum: 0,
            },
        )
    }

    fn read(&self, input: &Input<'_>, positions: Positions) -> Result<ArrayRef, Error> {
        let first = || input.column(self.first().ok_or_else(invalid)?);
        Ok(match self {
            Self::Missing(ty) => new_null_array(ty, positions.count),
            Self::Leaf(i, leaf) => leaf.array(
                input.column(*i)?,
                positions.count,
                positions.minimum,
                input.zone,
            )?,
            Self::Row {
                definition,
                fields,
                children,
            } => {
                let nulls = positions.validity(first()?, *definition)?;
                let arrays = children
                    .iter()
                    .map(|child| child.read(input, positions))
                    .collect::<Result<_, _>>()?;
                Arc::new(
                    StructArray::try_new(fields.clone(), arrays, nulls).map_err(|_| malformed())?,
                )
            }
            Self::List {
                definition,
                entry,
                field,
                item,
            } => {
                let c = positions.collection(first()?, *definition, *entry)?;
                let items = item.read(input, c.elements)?;
                Arc::new(
                    ListArray::try_new(field.clone(), c.offsets, items, c.nulls)
                        .map_err(|_| malformed())?,
                )
            }
            Self::Map {
                definition,
                entry,
                field,
                key,
                value,
            } => {
                let c = positions.collection(first()?, *definition, *entry)?;
                let keys = key.read(input, c.elements)?;
                if keys.null_count() != 0 {
                    return Err(bad_metadata("Null Hive map key after conversion"));
                }
                let values = value.read(input, c.elements)?;
                let DataType::Struct(fields) = field.data_type() else {
                    return Err(invalid());
                };
                let entries = StructArray::try_new(fields.clone(), vec![keys, values], None)
                    .map_err(|_| malformed())?;
                Arc::new(
                    MapArray::try_new(field.clone(), c.offsets, entries, c.nulls, false)
                        .map_err(|_| malformed())?,
                )
            }
        })
    }
}
