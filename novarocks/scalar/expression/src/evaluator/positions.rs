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

//! An ordered set of original rows or parent-relative positions.
use super::{KernelFailure, Selection, Work, invalid};

#[derive(Debug, Eq, PartialEq)]
pub(super) enum Positions {
    All(usize),
    Sparse(Vec<usize>),
}

impl Default for Positions {
    fn default() -> Self {
        Self::All(0)
    }
}

impl Positions {
    pub(super) fn len(&self) -> usize {
        match self {
            Self::All(n) => *n,
            Self::Sparse(rows) => rows.len(),
        }
    }
    pub(super) fn is_empty(&self) -> bool {
        self.len() == 0
    }
    pub(super) fn get(&self, position: usize) -> Option<usize> {
        match self {
            Self::All(n) => (position < *n).then_some(position),
            Self::Sparse(rows) => rows.get(position).copied(),
        }
    }
    pub(super) fn at(&self, position: usize) -> usize {
        self.get(position).expect("position belongs to its parent")
    }
    pub(super) fn iter(&self) -> impl ExactSizeIterator<Item = usize> + '_ {
        (0..self.len()).map(|index| self.at(index))
    }
    pub(super) fn binary_search(&self, row: &usize) -> Result<usize, usize> {
        match self {
            Self::All(n) => {
                if *row < *n {
                    Ok(*row)
                } else {
                    Err(*n)
                }
            }
            Self::Sparse(rows) => rows.binary_search(row),
        }
    }
    pub(super) fn from_selection(
        selection: Selection<'_>,
        mut step: impl FnMut() -> Result<(), KernelFailure>,
    ) -> Result<Self, KernelFailure> {
        if selection.is_all() {
            return Ok(Self::All(selection.len()));
        }
        let mut rows = super::mapped::buffer(selection.len())?;
        for row in selection.iter() {
            rows.push(row);
            step()?;
        }
        Ok(Self::Sparse(rows))
    }
    pub(super) fn selection(
        &self,
        batch_rows: usize,
        step: impl FnMut() -> Result<(), KernelFailure>,
    ) -> Result<Selection<'_>, KernelFailure> {
        match self {
            Self::All(n) if *n == batch_rows => Ok(Selection::all(batch_rows)),
            Self::All(_) => Err(invalid("position extent differs from its parent")),
            Self::Sparse(rows) => Selection::try_sparse_observed(batch_rows, rows, step),
        }
    }
    pub(super) fn copy(
        &self,
        mut step: impl FnMut() -> Result<(), KernelFailure>,
    ) -> Result<Self, KernelFailure> {
        match self {
            Self::All(n) => Ok(Self::All(*n)),
            Self::Sparse(rows) => {
                let mut out = super::mapped::buffer(rows.len())?;
                for &row in rows {
                    out.push(row);
                    step()?;
                }
                Ok(Self::Sparse(out))
            }
        }
    }
    /// Compose child positions through their immediate parent, never the root.
    pub(super) fn select(
        &self,
        child: &Self,
        work: &mut Work<'_, '_, impl Sized>,
    ) -> Result<Self, KernelFailure> {
        if matches!(child, Self::All(n) if *n == self.len()) {
            return self.copy(|| work.step());
        }
        let mut out = super::mapped::buffer(child.len())?;
        for position in child.iter() {
            out.push(self.at(position));
            work.step()?;
        }
        Ok(Self::Sparse(out))
    }

    pub(super) fn clear(&mut self) {
        *self = Self::default();
    }
    // While scanning a mask the extent is the prefix seen so far. Before
    // publishing it, resolve a trailing exclusion against the full parent.
    pub(super) fn keep(
        &mut self,
        ordinal: usize,
        work: &mut Work<'_, '_, impl Sized>,
    ) -> Result<(), KernelFailure> {
        if let Self::All(n) = self {
            if *n == ordinal {
                *n += 1;
                return Ok(());
            }
            self.finish_subset(ordinal, work)?;
        }
        if let Self::Sparse(rows) = self {
            rows.try_reserve(1)
                .map_err(|_| KernelFailure::ResourceExhausted)?;
            rows.push(ordinal);
        }
        Ok(())
    }
    pub(super) fn finish_subset(
        &mut self,
        extent: usize,
        work: &mut Work<'_, '_, impl Sized>,
    ) -> Result<(), KernelFailure> {
        if let Self::All(n) = *self
            && n != extent
        {
            let mut rows = super::mapped::buffer(n)?;
            for row in 0..n {
                rows.push(row);
                work.step()?;
            }
            *self = Self::Sparse(rows);
        }
        Ok(())
    }
}
