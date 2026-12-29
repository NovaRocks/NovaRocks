// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

//! Borrowed logical row domains. Visits preserve occurrences; sets do not.
use crate::{
    ValueError, ValueFailure, ValueViolation,
    control::{Allocation, Growth, Work, allocate_direct, allocate_observed},
};
use arrow_array::{Array, Int32Array};
use arrow_buffer::NullBuffer;
use std::{alloc::Layout, ops::Range};

fn bounds() -> ValueError {
    ValueError::Invariant(ValueViolation::Bounds)
}

/// A lazy composition of parent validity and child coordinates. Building or
/// visiting this domain allocates neither a row object nor a tree bitmap.
#[derive(Clone, Copy)]
pub enum ReachableRows<'a> {
    /// Membership-only domain, borrowed without materializing an index vector.
    Selection(&'a SelectionSet),
    All {
        len: usize,
    },
    Range {
        len: usize,
        start: usize,
        end: usize,
    },
    Indices {
        len: usize,
        rows: &'a [usize],
    },
    Mask {
        parent: &'a ReachableRows<'a>,
        validity: &'a NullBuffer,
    },
    List32 {
        parent: &'a ReachableRows<'a>,
        offsets: &'a [i32],
        validity: Option<&'a NullBuffer>,
        child_len: usize,
    },
    List64 {
        parent: &'a ReachableRows<'a>,
        offsets: &'a [i64],
        validity: Option<&'a NullBuffer>,
        child_len: usize,
    },
    FixedSizeList {
        parent: &'a ReachableRows<'a>,
        width: usize,
        child_start: usize,
        validity: Option<&'a NullBuffer>,
        child_len: usize,
    },
    Dictionary {
        parent: &'a ReachableRows<'a>,
        keys: &'a Int32Array,
        values_len: usize,
    },
}
impl<'a> ReachableRows<'a> {
    pub const fn all(len: usize) -> Self {
        Self::All { len }
    }
    pub fn range(len: usize, rows: Range<usize>) -> Result<Self, ValueError> {
        if rows.start > rows.end || rows.end > len {
            return Err(bounds());
        }
        Ok(Self::Range {
            len,
            start: rows.start,
            end: rows.end,
        })
    }
    pub const fn indices(len: usize, rows: &'a [usize]) -> Self {
        Self::Indices { len, rows }
    }
    pub const fn len(&self) -> usize {
        match self {
            Self::Selection(set) => set.len(),
            Self::All { len } | Self::Range { len, .. } | Self::Indices { len, .. } => *len,
            Self::Mask { parent, .. } => parent.len(),
            Self::List32 { child_len, .. }
            | Self::List64 { child_len, .. }
            | Self::FixedSizeList { child_len, .. } => *child_len,
            Self::Dictionary { values_len, .. } => *values_len,
        }
    }
    pub const fn is_empty(&self) -> bool {
        self.len() == 0
    }
    pub fn masked(&'a self, validity: &'a NullBuffer) -> Self {
        Self::Mask {
            parent: self,
            validity,
        }
    }

    /// Logical row occurrences, in parent order, including repeated references.
    /// A NULL dictionary key is skipped before its physical integer is read.
    pub fn for_each<E>(
        &self,
        visit: &mut impl FnMut(usize) -> Result<(), E>,
    ) -> Result<(), ValueFailure<E>> {
        self.visit(0, &mut |row| visit(row).map_err(ValueFailure::Caller))
    }
    fn visit<E>(
        &self,
        depth: usize,
        visit: &mut dyn FnMut(usize) -> Result<(), ValueFailure<E>>,
    ) -> Result<(), ValueFailure<E>> {
        // Binding navigation composes at most one parent-validity mask and
        // one structural mapping per accepted type level. Count those author
        // wrappers without charging a type twice; this is a composition bound,
        // not an additional value-size or admitted type-depth limit.
        let composition_bound = novarocks_scalar_types::MAX_VALUE_TYPE_DEPTH
            .saturating_mul(2)
            .saturating_add(1);
        if depth > composition_bound {
            return Err(ValueError::Invariant(ValueViolation::Depth).into());
        }
        match self {
            Self::Selection(set) => {
                for row in set.iter() {
                    visit(row)?;
                }
            }
            Self::All { len } => {
                for row in 0..*len {
                    visit(row)?;
                }
            }
            Self::Range { len, start, end } => {
                if start > end || end > len {
                    return Err(bounds().into());
                }
                for row in *start..*end {
                    visit(row)?;
                }
            }
            Self::Indices { len, rows } => {
                for &row in *rows {
                    if row >= *len {
                        return Err(bounds().into());
                    }
                    visit(row)?;
                }
            }
            Self::Mask { parent, validity } => {
                if validity.len() != parent.len() {
                    return Err(bounds().into());
                }
                parent.visit(depth + 1, &mut |row| {
                    if validity.is_valid(row) {
                        visit(row)
                    } else {
                        Ok(())
                    }
                })?;
            }
            Self::List32 {
                parent,
                offsets,
                validity,
                child_len,
            } => {
                self.list(
                    parent,
                    offsets.len(),
                    *validity,
                    *child_len,
                    depth,
                    |i| usize::try_from(offsets[i]).map_err(|_| bounds()),
                    visit,
                )?;
            }
            Self::List64 {
                parent,
                offsets,
                validity,
                child_len,
            } => {
                self.list(
                    parent,
                    offsets.len(),
                    *validity,
                    *child_len,
                    depth,
                    |i| usize::try_from(offsets[i]).map_err(|_| bounds()),
                    visit,
                )?;
            }
            Self::FixedSizeList {
                parent,
                width,
                child_start,
                validity,
                child_len,
            } => {
                if validity.is_some_and(|v| v.len() != parent.len()) {
                    return Err(bounds().into());
                }
                parent.visit(depth + 1, &mut |row| {
                    if validity.is_some_and(|v| v.is_null(row)) {
                        return Ok(());
                    }
                    let start = row
                        .checked_mul(*width)
                        .and_then(|v| v.checked_add(*child_start))
                        .ok_or_else(|| ValueFailure::Value(bounds()))?;
                    let end = start
                        .checked_add(*width)
                        .ok_or_else(|| ValueFailure::Value(bounds()))?;
                    if end > *child_len {
                        return Err(ValueFailure::Value(bounds()));
                    }
                    for child in start..end {
                        visit(child)?;
                    }
                    Ok(())
                })?;
            }
            Self::Dictionary {
                parent,
                keys,
                values_len,
            } => {
                if parent.len() != keys.len() {
                    return Err(bounds().into());
                }
                parent.visit(depth + 1, &mut |row| {
                    if keys.is_null(row) {
                        return Ok(());
                    }
                    let key = usize::try_from(keys.value(row))
                        .map_err(|_| ValueFailure::Value(bounds()))?;
                    if key >= *values_len {
                        return Err(ValueFailure::Value(bounds()));
                    }
                    visit(key)
                })?;
            }
        }
        Ok(())
    }
    fn list<E>(
        &self,
        parent: &ReachableRows<'_>,
        offsets_len: usize,
        validity: Option<&NullBuffer>,
        child_len: usize,
        depth: usize,
        offset: impl Fn(usize) -> Result<usize, ValueError>,
        visit: &mut dyn FnMut(usize) -> Result<(), ValueFailure<E>>,
    ) -> Result<(), ValueFailure<E>> {
        if parent.len().checked_add(1) != Some(offsets_len)
            || validity.is_some_and(|v| v.len() != parent.len())
        {
            return Err(bounds().into());
        }
        parent.visit(depth + 1, &mut |row| {
            if validity.is_some_and(|v| v.is_null(row)) {
                return Ok(());
            }
            let start = offset(row).map_err(ValueFailure::Value)?;
            let end = offset(row + 1).map_err(ValueFailure::Value)?;
            if start > end || end > child_len {
                return Err(ValueFailure::Value(bounds()));
            }
            for child in start..end {
                visit(child)?;
            }
            Ok(())
        })
    }
    pub fn materialize<E>(
        &self,
        growth: &mut Growth<'_, E>,
    ) -> Result<SelectionSet, ValueFailure<E>> {
        self.materialize_observed(growth, &mut |_| Ok(()))
    }
    pub fn materialize_observed<E>(
        &self,
        growth: &mut Growth<'_, E>,
        work: &mut Work<'_, E>,
    ) -> Result<SelectionSet, ValueFailure<E>> {
        // The whole domain is decided once for the batch and needs no bitmap.
        let whole = match self {
            Self::All { .. } => true,
            Self::Selection(set) => set.is_whole(),
            _ => false,
        };
        if whole {
            work(0).map_err(ValueFailure::Caller)?;
            return Ok(SelectionSet::whole(self.len()));
        }
        let mut set = SelectionSet::try_new_with_control_observed(self.len(), growth, work)?;
        self.visit(0, &mut |row| {
            work(1).map_err(ValueFailure::Caller)?;
            set.insert(row).map_err(ValueFailure::Value)
        })?;
        Ok(set)
    }
}
/// A membership set in an explicitly sized coordinate domain. It does not
/// encode order or repeated occurrences, and NULL is independent of membership.
///
/// The complete domain is held by its length alone. Equality compares members,
/// so a bitmap that lists every row equals the complete domain.
#[derive(Clone, Debug)]
pub struct SelectionSet {
    len: usize,
    members: Members,
}
#[derive(Clone, Debug)]
enum Members {
    All,
    Words(Vec<u64>),
}
impl PartialEq for SelectionSet {
    fn eq(&self, other: &Self) -> bool {
        self.len == other.len
            && match (&self.members, &other.members) {
                (Members::All, Members::All) => true,
                (Members::Words(a), Members::Words(b)) => a == b,
                _ => (0..self.word_count()).all(|index| self.word(index) == other.word(index)),
            }
    }
}
impl Eq for SelectionSet {}
impl SelectionSet {
    /// Every row of the domain, without a bitmap or an allocation.
    pub const fn whole(len: usize) -> Self {
        Self {
            len,
            members: Members::All,
        }
    }
    /// Whether this set is held as the complete domain. Callers choose their
    /// row loop with this once per batch. A bitmap that happens to list every
    /// row reports false and keeps taking the explicit path.
    pub const fn is_whole(&self) -> bool {
        matches!(self.members, Members::All)
    }
    fn word_count(&self) -> usize {
        self.len.div_ceil(64)
    }
    fn word(&self, index: usize) -> u64 {
        match &self.members {
            Members::Words(words) => words[index],
            Members::All => {
                let rows = self.len - index * 64;
                if rows >= 64 {
                    u64::MAX
                } else {
                    (1 << rows) - 1
                }
            }
        }
    }
    pub fn try_new(len: usize) -> Result<Self, ValueError> {
        Self::try_new_observed(len, &mut |_| Ok::<_, std::convert::Infallible>(()))
            .map_err(ValueFailure::into_error)
    }
    pub fn try_new_observed<E>(
        len: usize,
        growth: &mut Growth<'_, E>,
    ) -> Result<Self, ValueFailure<E>> {
        Self::try_new_with_control_observed(len, growth, &mut |_| Ok(()))
    }
    pub fn try_new_with_control_observed<E>(
        len: usize,
        growth: &mut Growth<'_, E>,
        work: &mut Work<'_, E>,
    ) -> Result<Self, ValueFailure<E>> {
        Self::build(len, growth, &mut allocate_direct, work)
    }

    pub fn try_new_with_allocation<E>(
        len: usize,
        allocation: &mut Allocation<'_, E>,
        work: &mut Work<'_, E>,
    ) -> Result<Self, ValueFailure<E>> {
        Self::build(len, &mut |_| Ok(()), allocation, work)
    }

    fn build<E>(
        len: usize,
        growth: &mut Growth<'_, E>,
        allocation: &mut Allocation<'_, E>,
        work: &mut Work<'_, E>,
    ) -> Result<Self, ValueFailure<E>> {
        let count = len.div_ceil(64);
        let layout = Layout::array::<u64>(count)
            .map_err(|_| ValueError::Invariant(ValueViolation::Bounds))?;
        let mut words = Vec::new();
        if count != 0 {
            growth(layout).map_err(ValueFailure::Caller)?;
            allocate_observed(layout, allocation, || {
                words
                    .try_reserve_exact(count)
                    .map_err(|source| ValueError::Allocation {
                        requested: layout.size(),
                        source,
                    })
            })?;
        }
        while words.len() < count {
            let chunk = (count - words.len()).min(8192);
            work(chunk * std::mem::size_of::<u64>()).map_err(ValueFailure::Caller)?;
            words.resize(words.len() + chunk, 0);
        }
        Ok(Self {
            len,
            members: Members::Words(words),
        })
    }
    pub const fn len(&self) -> usize {
        self.len
    }
    pub fn is_empty(&self) -> bool {
        match &self.members {
            Members::All => self.len == 0,
            Members::Words(words) => words.iter().all(|v| *v == 0),
        }
    }
    pub fn contains(&self, row: usize) -> bool {
        row < self.len
            && match &self.members {
                Members::All => true,
                Members::Words(words) => words[row / 64] & (1 << (row % 64)) != 0,
            }
    }
    pub fn insert(&mut self, row: usize) -> Result<(), ValueError> {
        if row >= self.len {
            return Err(bounds());
        }
        if let Members::Words(words) = &mut self.members {
            words[row / 64] |= 1 << (row % 64);
        }
        Ok(())
    }
    pub fn count(&self) -> usize {
        match &self.members {
            Members::All => self.len,
            Members::Words(words) => words.iter().map(|v| v.count_ones() as usize).sum(),
        }
    }
    pub fn iter(&self) -> impl Iterator<Item = usize> + '_ {
        (0..self.word_count()).flat_map(|word_index| {
            let mut pending = self.word(word_index);
            std::iter::from_fn(move || {
                if pending == 0 {
                    return None;
                }
                let bit = pending.trailing_zeros() as usize;
                pending &= pending - 1;
                Some(word_index * 64 + bit)
            })
        })
    }
    /// Visit members in ascending order. The complete domain runs its own
    /// range loop. A bitmap reports its bounded metadata blocks to `observe`.
    pub(crate) fn visit_observed<C: ?Sized, E>(
        &self,
        context: &mut C,
        mut observe: impl FnMut(&mut C, usize) -> Result<(), E>,
        mut visit: impl FnMut(&mut C, usize) -> Result<(), ValueFailure<E>>,
    ) -> Result<(), ValueFailure<E>> {
        if self.is_whole() {
            for row in 0..self.len {
                visit(context, row)?;
            }
            return Ok(());
        }
        let mut cursor = self.cursor();
        while let Some(row) = cursor.next_observed(&mut |units| observe(context, units))? {
            visit(context, row)?;
        }
        Ok(())
    }
    /// Bounded metadata traversal, including empty bitmap blocks. The callback
    /// is generic so hot consumers can aggregate it into their own work budget.
    pub(crate) fn cursor(&self) -> SelectionCursor<'_> {
        SelectionCursor {
            set: self,
            words: self.word_count(),
            next_word: 0,
            pending: 0,
            current_word: 0,
        }
    }
    pub fn descriptor_bytes(&self) -> usize {
        match &self.members {
            Members::All => 0,
            Members::Words(words) => words.capacity() * std::mem::size_of::<u64>(),
        }
    }
    pub fn union_with(&mut self, other: &Self) -> Result<(), ValueError> {
        if self.len != other.len {
            return Err(bounds());
        }
        match (&mut self.members, &other.members) {
            (Members::All, _) => {}
            (members, Members::All) => *members = Members::All,
            (Members::Words(words), Members::Words(other)) => {
                for (a, b) in words.iter_mut().zip(other) {
                    *a |= *b;
                }
            }
        }
        Ok(())
    }
    pub fn try_clone_observed<E>(
        &self,
        growth: &mut Growth<'_, E>,
    ) -> Result<Self, ValueFailure<E>> {
        self.try_clone_with_control_observed(growth, &mut |_| Ok(()))
    }
    pub fn try_clone_with_control_observed<E>(
        &self,
        growth: &mut Growth<'_, E>,
        work: &mut Work<'_, E>,
    ) -> Result<Self, ValueFailure<E>> {
        let Members::Words(source) = &self.members else {
            work(0).map_err(ValueFailure::Caller)?;
            return Ok(Self::whole(self.len));
        };
        let count = source.len();
        let layout = Layout::array::<u64>(count)
            .map_err(|_| ValueError::Invariant(ValueViolation::Bounds))?;
        if count != 0 {
            growth(layout).map_err(ValueFailure::Caller)?;
        }
        let mut words = Vec::new();
        words
            .try_reserve_exact(count)
            .map_err(|source| ValueError::Allocation {
                requested: layout.size(),
                source,
            })?;
        for chunk in source.chunks(8192) {
            work(std::mem::size_of_val(chunk)).map_err(ValueFailure::Caller)?;
            words.extend_from_slice(chunk);
        }
        Ok(Self {
            len: self.len,
            members: Members::Words(words),
        })
    }
    pub fn is_subset(&self, other: &Self) -> bool {
        self.len == other.len
            && (other.is_whole()
                || (0..self.word_count()).all(|index| self.word(index) & !other.word(index) == 0))
    }
    pub fn difference_observed<E>(
        &self,
        other: &Self,
        growth: &mut Growth<'_, E>,
    ) -> Result<Self, ValueFailure<E>> {
        if self.len != other.len {
            return Err(bounds().into());
        }
        let mut out = Self::try_new_observed(self.len, growth)?;
        out.combine(self, other, |a, b| a & !b);
        Ok(out)
    }
    pub fn difference(&self, other: &Self) -> Result<Self, ValueError> {
        self.binary(other, |a, b| a & !b)
    }
    pub fn intersection(&self, other: &Self) -> Result<Self, ValueError> {
        self.binary(other, |a, b| a & b)
    }
    fn binary(&self, other: &Self, op: impl Fn(u64, u64) -> u64) -> Result<Self, ValueError> {
        if self.len != other.len {
            return Err(bounds());
        }
        let mut out = Self::try_new(self.len)?;
        out.combine(self, other, op);
        Ok(out)
    }
    fn combine(&mut self, left: &Self, right: &Self, op: impl Fn(u64, u64) -> u64) {
        if let Members::Words(words) = &mut self.members {
            for (index, word) in words.iter_mut().enumerate() {
                *word = op(left.word(index), right.word(index));
            }
        }
    }
    pub fn intervals(&self) -> Vec<Range<usize>> {
        let mut out: Vec<Range<usize>> = Vec::new();
        for row in self.iter() {
            if let Some(last) = out.last_mut()
                && last.end == row
            {
                last.end = row + 1;
                continue;
            }
            out.push(row..row + 1);
        }
        out
    }
}

/// A cursor over set members that also observes the work of skipping zero
/// bitmap words. Logical-row order and original coordinates are unchanged.
pub(crate) struct SelectionCursor<'a> {
    set: &'a SelectionSet,
    words: usize,
    next_word: usize,
    pending: u64,
    current_word: usize,
}
impl SelectionCursor<'_> {
    pub(crate) fn next_observed<E, W>(
        &mut self,
        work: &mut W,
    ) -> Result<Option<usize>, ValueFailure<E>>
    where
        W: FnMut(usize) -> Result<(), E>,
    {
        loop {
            if self.pending != 0 {
                let bit = self.pending.trailing_zeros() as usize;
                self.pending &= self.pending - 1;
                return Ok(Some(self.current_word * 64 + bit));
            }
            if self.next_word == self.words {
                return Ok(None);
            }
            // Check before each bounded metadata block, even if no logical
            // rows in the block are selected. Never hide an unbounded scan
            // behind a single Iterator::next().
            if self.next_word.is_multiple_of(1024) {
                let words = (self.words - self.next_word).min(1024);
                work(words * std::mem::size_of::<u64>()).map_err(ValueFailure::Caller)?;
            }
            self.current_word = self.next_word;
            self.pending = self.set.word(self.next_word);
            self.next_word += 1;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn borrowed_nested_rows_preserve_occurrences_and_parent_nulls() {
        let parent = ReachableRows::all(3);
        let validity = NullBuffer::from(vec![true, false, true]);
        let list = ReachableRows::List32 {
            parent: &parent,
            offsets: &[1, 3, 5, 7],
            validity: Some(&validity),
            child_len: 8,
        };
        let mut occurrences = vec![];
        list.for_each(&mut |r| {
            occurrences.push(r);
            Ok::<_, std::convert::Infallible>(())
        })
        .unwrap();
        assert_eq!(occurrences, vec![1, 2, 5, 6]);
        let keys = Int32Array::from(vec![
            Some(1),
            Some(0),
            None,
            Some(1),
            Some(0),
            Some(2),
            Some(2),
            Some(0),
        ]);
        let dict = ReachableRows::Dictionary {
            parent: &list,
            keys: &keys,
            values_len: 3,
        };
        occurrences.clear();
        dict.for_each(&mut |r| {
            occurrences.push(r);
            Ok::<_, std::convert::Infallible>(())
        })
        .unwrap();
        assert_eq!(occurrences, vec![0, 2, 2]);
        let set = dict
            .materialize(&mut |_| Ok::<_, std::convert::Infallible>(()))
            .unwrap();
        assert_eq!(set.iter().collect::<Vec<_>>(), vec![0, 2]);
        assert_eq!(set.intervals(), vec![0..1, 2..3]);
    }
    #[test]
    fn fixed_size_and_validity_slice_use_their_actual_coordinates() {
        let parent = ReachableRows::all(2);
        let validity = NullBuffer::from(vec![false, true, false, true]).slice(1, 2);
        let fixed = ReachableRows::FixedSizeList {
            parent: &parent,
            width: 2,
            child_start: 3,
            validity: Some(&validity),
            child_len: 7,
        };
        let set = fixed
            .materialize(&mut |_| Ok::<_, std::convert::Infallible>(()))
            .unwrap();
        assert_eq!(set.iter().collect::<Vec<_>>(), vec![3, 4]);
        let all = ReachableRows::indices(7, &[4, 3, 4]);
        let mut rows = vec![];
        all.for_each(&mut |r| {
            rows.push(r);
            Ok::<_, std::convert::Infallible>(())
        })
        .unwrap();
        assert_eq!(rows, vec![4, 3, 4]);
    }
    #[test]
    fn coverage_intersection_and_difference_keep_the_original_domain() {
        let mut a = SelectionSet::try_new(3).unwrap();
        a.insert(0).unwrap();
        let mut b = SelectionSet::try_new(3).unwrap();
        b.insert(1).unwrap();
        assert!(a.intersection(&b).unwrap().is_empty());
        assert_eq!(b.difference(&a).unwrap(), b);
        a.union_with(&b).unwrap();
        assert_eq!(a.iter().collect::<Vec<_>>(), vec![0, 1]);
    }
    #[test]
    fn accepted_type_depth_is_not_double_charged_for_masks_and_navigation() {
        fn descend(remaining: usize, parent: &ReachableRows<'_>) {
            if remaining == 0 {
                let mut seen = Vec::new();
                parent
                    .for_each(&mut |row| {
                        seen.push(row);
                        Ok::<_, std::convert::Infallible>(())
                    })
                    .unwrap();
                assert_eq!(seen, vec![0]);
                return;
            }
            let validity = NullBuffer::from(vec![true]);
            let masked = ReachableRows::Mask {
                parent,
                validity: &validity,
            };
            let offsets = [0, 1];
            let list = ReachableRows::List32 {
                parent: &masked,
                offsets: &offsets,
                validity: None,
                child_len: 1,
            };
            descend(remaining - 1, &list);
        }
        descend(
            novarocks_scalar_types::MAX_VALUE_TYPE_DEPTH,
            &ReachableRows::all(1),
        );
    }
    #[test]
    fn borrowed_selection_visits_members_without_changing_coordinate_domain() {
        let mut selected = SelectionSet::try_new(130).unwrap();
        selected.insert(0).unwrap();
        selected.insert(64).unwrap();
        selected.insert(129).unwrap();
        let rows = ReachableRows::Selection(&selected);
        assert_eq!(rows.len(), 130);
        let mut seen = Vec::new();
        rows.for_each(&mut |row| {
            seen.push(row);
            Ok::<_, std::convert::Infallible>(())
        })
        .unwrap();
        assert_eq!(seen, vec![0, 64, 129]);
    }
    #[test]
    fn whole_domain_matches_the_bitmap_that_lists_every_row() {
        for len in [0, 1, 63, 64, 65, 130] {
            let whole = SelectionSet::whole(len);
            let mut listed = SelectionSet::try_new(len).unwrap();
            for row in 0..len {
                listed.insert(row).unwrap();
            }
            assert!(whole.is_whole() && !listed.is_whole());
            assert_eq!(whole, listed);
            assert_eq!(listed, whole);
            assert_eq!(whole.len(), listed.len());
            assert_eq!(whole.count(), listed.count());
            assert_eq!(whole.is_empty(), listed.is_empty());
            assert_eq!(whole.intervals(), listed.intervals());
            assert!(whole.iter().eq(listed.iter()));
            for row in 0..len + 2 {
                assert_eq!(whole.contains(row), listed.contains(row));
            }
            assert!(whole.is_subset(&listed) && listed.is_subset(&whole));
            assert!(!whole.is_subset(&SelectionSet::whole(len + 1)));
            assert!(whole.difference(&listed).unwrap().is_empty());
            assert_eq!(whole.intersection(&listed).unwrap(), listed);
            assert_eq!(whole.descriptor_bytes(), 0);
            let visit = |set: &SelectionSet| {
                let mut rows = Vec::new();
                set.visit_observed(
                    &mut rows,
                    |_, _| Ok::<_, std::convert::Infallible>(()),
                    |rows, row| {
                        rows.push(row);
                        Ok(())
                    },
                )
                .unwrap();
                rows
            };
            assert_eq!(visit(&whole), visit(&listed));
        }
    }
    #[test]
    fn whole_domain_combines_with_sparse_members_and_keeps_its_bounds() {
        let mut sparse = SelectionSet::try_new(70).unwrap();
        sparse.insert(3).unwrap();
        sparse.insert(69).unwrap();
        let mut whole = SelectionSet::whole(70);
        assert_ne!(whole, sparse);
        assert!(sparse.is_subset(&whole) && !whole.is_subset(&sparse));
        assert_eq!(whole.intersection(&sparse).unwrap(), sparse);
        assert!(sparse.difference(&whole).unwrap().is_empty());
        let rest = whole.difference(&sparse).unwrap();
        assert_eq!(rest.count(), 68);
        assert!(!rest.contains(3) && !rest.contains(69));
        whole.insert(69).unwrap();
        assert!(whole.insert(70).is_err());
        whole.union_with(&sparse).unwrap();
        assert_eq!(whole, SelectionSet::whole(70));
        sparse.union_with(&whole).unwrap();
        assert_eq!(sparse, whole);
        assert!(sparse.union_with(&SelectionSet::whole(71)).is_err());
    }
    #[test]
    fn whole_domain_materializes_without_growth_and_partial_domains_keep_a_bitmap() {
        let requested = std::cell::Cell::new(0);
        let mut growth = |layout: Layout| {
            requested.set(requested.get() + layout.size());
            Ok::<_, std::convert::Infallible>(())
        };
        let whole = ReachableRows::all(130).materialize(&mut growth).unwrap();
        assert!(whole.is_whole());
        let again = ReachableRows::Selection(&whole)
            .materialize(&mut growth)
            .unwrap();
        assert!(again.is_whole());
        assert!(whole.try_clone_observed(&mut growth).unwrap().is_whole());
        assert_eq!(requested.get(), 0);
        let partial = ReachableRows::range(130, 0..129)
            .unwrap()
            .materialize(&mut growth)
            .unwrap();
        assert!(!partial.is_whole() && !partial.contains(129));
        assert_eq!(requested.get(), 24);
        let stopped = ReachableRows::all(130)
            .materialize_observed(&mut |_| Ok(()), &mut |_| Err("stop"))
            .unwrap_err();
        assert!(matches!(stopped, ValueFailure::Caller("stop")));
    }
}
