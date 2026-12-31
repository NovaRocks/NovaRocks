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

//! Finds the preferred match of one row pattern.
//!
//! The pattern becomes a program over rows. Every thread is one way to read
//! the rows labelled so far, and the threads stand in order of preference.
//! `expand` follows the steps that take no row and leaves each thread at a
//! label. The caller then tests those labels against the next row and hands
//! the answers to `accept`.
//!
//! Two threads at one step count as having the same future when they agree on
//! their counters and on what later conditions read from the match so far. The
//! less preferred one is dropped. This also ends loops that take no row. What
//! is compared follows Trino, see `Compared`.

use std::collections::VecDeque;
use std::hash::BuildHasher;
use std::ops::Range;

use hashbrown::HashTable;
use hashbrown::hash_map::DefaultHashBuilder;
use novarocks_functions::{EvaluationCheckpoints, KernelFailure};
use novarocks_scalar_types::{
    RowPattern, RowPatternLabel, RowPatternNavigation, RowPatternSource, RowPatternTerm,
};

/// Targets are relative to their own instruction, so finished code can move.
#[derive(Clone, Debug)]
enum Instruction {
    Label {
        label: RowPatternLabel,
        excluded: bool,
    },
    PartitionStart,
    PartitionEnd,
    Jump(isize),
    /// Continues at every target, preferring the earlier ones.
    Choose(Box<[isize]>),
    /// Starts the first repetition.
    Count(usize),
    /// Follows a repetition. `body` starts another one.
    Repeat {
        counter: usize,
        at_least: usize,
        at_most: Option<usize>,
        greedy: bool,
        body: isize,
    },
    /// Continues at every item that `used` does not hold yet, or after the
    /// permutation once it holds all of them.
    Permute {
        used: Range<usize>,
        items: Box<[isize]>,
        done: isize,
    },
    Match,
}

const WORD: usize = usize::BITS as usize;

pub(super) struct Program {
    instructions: Vec<Instruction>,
    /// Counters of one thread. The tracked facts follow them in its state.
    counters: usize,
    tracked: Vec<Tracked>,
    compared: Vec<Compared>,
    /// By instruction, the comparisons that a later condition calls for.
    relevant: Vec<Box<[usize]>>,
    /// Whether a step without a row depends on the end of the partition.
    needs_end: bool,
}

type Labels = Box<[RowPatternLabel]>;

/// One fact that every thread keeps about its own match. No label stands for
/// all of them. The fact is absent until a row supplies it.
#[derive(Clone, Debug, Eq, PartialEq)]
enum Tracked {
    /// The first row with one of these labels.
    First(Labels),
    /// The latest one.
    Last(Labels),
    /// All of them. Two threads hold the same `Selected` if and only if they
    /// selected the same rows, and gave them the same names if `named`.
    Rows { labels: Labels, named: bool },
    /// The row that this many others of a selection precede.
    Nth { rows: usize, skipped: usize },
}

/// Where a thread finds a row.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum Place {
    /// Passes over this many rows from the first one on.
    FromFirst(usize),
    /// Passes over this many rows from the latest one back.
    FromLast(usize),
    /// A tracked row.
    Tracked(usize),
    /// Passes over this many rows of a tracked selection from its latest back.
    Selected(usize, usize),
}

/// What two threads must agree on. Reads that count from the latest row can
/// move with later rows, so every row they can still reach is compared.
///
/// Trino compares the names a read reaches now, and takes two absent ones for
/// equal. A name that `PREV` reaches only after another row is therefore not
/// compared, although it can differ. The results depend on it, so this does
/// the same.
#[derive(Clone, Debug, Eq, PartialEq)]
enum Compared {
    /// A tracked fact as it is.
    Fact(usize),
    /// Rows from this place on.
    Rows(Place),
    /// The names at `shift` rows from this place and those after it.
    Names {
        place: Place,
        latest: bool,
        shift: isize,
    },
}

/// What the conditions read from the match so far.
pub(super) struct Dependencies {
    tracked: Vec<Tracked>,
    compared: Vec<Compared>,
    /// By label, ordinals of the comparisons for its condition.
    conditions: Vec<Vec<usize>>,
}

fn ordinal<T: PartialEq>(values: &mut Vec<T>, wanted: T) -> usize {
    let known = values.iter().position(|known| *known == wanted);
    known.unwrap_or_else(|| {
        values.push(wanted);
        values.len() - 1
    })
}

impl Dependencies {
    pub(super) fn new(labels: usize) -> Self {
        Self {
            tracked: Vec::new(),
            compared: Vec::new(),
            conditions: vec![Vec::new(); labels],
        }
    }

    fn compare(&mut self, condition: RowPatternLabel, wanted: Compared) {
        let compared = ordinal(&mut self.compared, wanted);
        ordinal(&mut self.conditions[condition.index()], compared);
    }

    fn place(&mut self, navigation: &RowPatternNavigation) -> Place {
        let labels = &navigation.labels;
        let skipped = navigation.skipped as usize;
        match (labels.is_empty(), navigation.from_first) {
            (true, true) => return Place::FromFirst(skipped),
            (true, false) => return Place::FromLast(skipped),
            _ => {}
        }
        if skipped == 0 {
            let labels = labels.clone();
            let wanted = match navigation.from_first {
                true => Tracked::First(labels),
                false => Tracked::Last(labels),
            };
            return Place::Tracked(ordinal(&mut self.tracked, wanted));
        }
        let rows = self.rows(labels, false);
        match navigation.from_first {
            true => Place::Tracked(ordinal(&mut self.tracked, Tracked::Nth { rows, skipped })),
            false => Place::Selected(rows, skipped),
        }
    }

    fn rows(&mut self, labels: &[RowPatternLabel], named: bool) -> usize {
        let labels = labels.into();
        ordinal(&mut self.tracked, Tracked::Rows { labels, named })
    }

    /// Declares one read of a condition, and tells where its row is. The row
    /// being tested already has the label of the condition.
    pub(super) fn read<Input>(
        &mut self,
        condition: RowPatternLabel,
        source: &RowPatternSource<Input>,
        navigation: &RowPatternNavigation,
    ) -> Place {
        let latest = !navigation.from_first;
        let tested = latest
            && navigation.skipped == 0
            && (navigation.labels.is_empty() || navigation.labels.contains(&condition));
        let current = Place::FromLast(0);
        match source {
            RowPatternSource::MatchNumber => current,
            RowPatternSource::Input(_) if tested => current,
            RowPatternSource::Input(_) => {
                let place = self.place(navigation);
                match place {
                    // Every thread has as many rows.
                    Place::FromFirst(_) | Place::FromLast(_) => {}
                    Place::Tracked(fact) => self.compare(condition, Compared::Fact(fact)),
                    Place::Selected(..) => self.compare(condition, Compared::Rows(place)),
                }
                place
            }
            RowPatternSource::Classifier => {
                let place = self.place(navigation);
                let wanted = Compared::Names {
                    place,
                    latest,
                    shift: navigation.shift as isize,
                };
                self.compare(condition, wanted);
                if tested { current } else { place }
            }
        }
    }

    /// Declares that a condition reads all rows with these labels, and tells
    /// which fact holds them. `named` rows also show their names.
    pub(super) fn select(
        &mut self,
        condition: RowPatternLabel,
        labels: &[RowPatternLabel],
        named: bool,
    ) -> usize {
        let rows = self.rows(labels, named);
        self.compare(condition, Compared::Fact(rows));
        rows
    }
}

struct Compiler {
    counters: usize,
}

impl Compiler {
    fn counters(&mut self, count: usize) -> Range<usize> {
        let start = self.counters;
        self.counters += count;
        start..self.counters
    }

    /// `[Choose] item Jump item Jump ... item`
    fn alternation(items: Vec<Vec<Instruction>>) -> Vec<Instruction> {
        let last = items.len() - 1;
        let mut code = Vec::new();
        let mut targets = Vec::with_capacity(items.len());
        let mut jumps = Vec::with_capacity(last);
        for (index, item) in items.into_iter().enumerate() {
            targets.push(code.len() as isize + 1);
            code.extend(item);
            if index < last {
                jumps.push(code.len());
                code.push(Instruction::Jump(0));
            }
        }
        for jump in jumps {
            code[jump] = Instruction::Jump((code.len() - jump) as isize);
        }
        code.insert(0, Instruction::Choose(targets.into()));
        code
    }

    /// `[Permute] item Jump item Jump ...` where each jump goes back.
    fn permutation(&mut self, items: Vec<Vec<Instruction>>) -> Vec<Instruction> {
        let used = self.counters(items.len().div_ceil(WORD));
        let mut code = vec![Instruction::Match];
        let mut targets = Vec::with_capacity(items.len());
        for item in items {
            targets.push(code.len() as isize);
            code.extend(item);
            code.push(Instruction::Jump(-(code.len() as isize)));
        }
        code[0] = Instruction::Permute {
            used,
            items: targets.into(),
            done: code.len() as isize,
        };
        code
    }

    fn quantified(
        &mut self,
        item: Vec<Instruction>,
        quantifier: novarocks_scalar_types::RowPatternQuantifier,
    ) -> Vec<Instruction> {
        let greedy = quantifier.greedy;
        let at_least = quantifier.at_least as usize;
        let at_most = quantifier.at_most.map(|most| most as usize);
        let mut code = Vec::with_capacity(item.len() + 3);
        let choose = |body: isize, exit: isize| {
            Instruction::Choose(Box::from(if greedy { [body, exit] } else { [exit, body] }))
        };
        let length = item.len() as isize;
        if at_most == Some(1) {
            if at_least == 0 {
                code.push(choose(1, length + 1));
            }
            code.extend(item);
        } else if at_most.is_none() && at_least <= 1 {
            if at_least == 0 {
                code.push(choose(1, length + 2));
            }
            code.extend(item);
            code.push(choose(-length, 1));
        } else {
            let counter = self.counters(1).start;
            if at_least == 0 {
                code.push(choose(1, length + 3));
            }
            code.push(Instruction::Count(counter));
            code.extend(item);
            code.push(Instruction::Repeat {
                counter,
                at_least,
                at_most,
                greedy,
                body: -length,
            });
        }
        code
    }
}

impl Program {
    pub(super) fn compile(pattern: &RowPattern, dependencies: Dependencies) -> Self {
        let mut compiler = Compiler { counters: 0 };
        let mut operands = Vec::<Vec<Instruction>>::new();
        for term in pattern.terms() {
            let start = operands.len() - term.operands() as usize;
            let mut items = operands.split_off(start);
            operands.push(match term {
                RowPatternTerm::Label(label) => vec![Instruction::Label {
                    label: *label,
                    excluded: false,
                }],
                RowPatternTerm::Empty => Vec::new(),
                RowPatternTerm::PartitionStart => vec![Instruction::PartitionStart],
                RowPatternTerm::PartitionEnd => vec![Instruction::PartitionEnd],
                RowPatternTerm::Concatenation(_) => items.into_iter().flatten().collect(),
                RowPatternTerm::Alternation(_) => Compiler::alternation(items),
                RowPatternTerm::Permutation(_) => compiler.permutation(items),
                RowPatternTerm::Quantified(quantifier) => {
                    compiler.quantified(items.pop().unwrap_or_default(), *quantifier)
                }
                RowPatternTerm::Excluded => {
                    let mut item = items.pop().unwrap_or_default();
                    for instruction in &mut item {
                        if let Instruction::Label { excluded, .. } = instruction {
                            *excluded = true;
                        }
                    }
                    item
                }
            });
        }
        let mut instructions = operands.pop().unwrap_or_default();
        instructions.push(Instruction::Match);
        let needs_end = instructions
            .iter()
            .any(|instruction| matches!(instruction, Instruction::PartitionEnd));
        Self {
            relevant: relevant(&instructions, &dependencies),
            instructions,
            counters: compiler.counters,
            tracked: dependencies.tracked,
            compared: dependencies.compared,
            needs_end,
        }
    }

    pub(super) fn needs_end(&self) -> bool {
        self.needs_end
    }

    fn width(&self) -> usize {
        self.counters + self.tracked.len()
    }
}

/// The comparisons that a condition can still need from each instruction on.
fn relevant(instructions: &[Instruction], dependencies: &Dependencies) -> Vec<Box<[usize]>> {
    let reads = dependencies.compared.len();
    let mut known = vec![vec![false; reads]; instructions.len()];
    if reads == 0 {
        return vec![Box::default(); instructions.len()];
    }
    let mut changed = true;
    while changed {
        changed = false;
        for index in (0..instructions.len()).rev() {
            let next = |offset: isize| index.wrapping_add_signed(offset);
            let successors: Vec<usize> = match &instructions[index] {
                Instruction::Jump(target) => vec![next(*target)],
                Instruction::Choose(targets) => targets.iter().map(|it| next(*it)).collect(),
                Instruction::Repeat { body, .. } => vec![next(*body), index + 1],
                Instruction::Permute { items, done, .. } => {
                    items.iter().chain([done]).map(|it| next(*it)).collect()
                }
                Instruction::Match => Vec::new(),
                Instruction::Label { .. }
                | Instruction::PartitionStart
                | Instruction::PartitionEnd
                | Instruction::Count(_) => vec![index + 1],
            };
            let mut reach = std::mem::take(&mut known[index]);
            let before = reach.iter().filter(|it| **it).count();
            for successor in successors.into_iter().filter(|it| *it != index) {
                for (read, later) in reach.iter_mut().zip(&known[successor]) {
                    *read |= later;
                }
            }
            if let Instruction::Label { label, .. } = &instructions[index] {
                for read in &dependencies.conditions[label.index()] {
                    reach[*read] = true;
                }
            }
            changed |= reach.iter().filter(|it| **it).count() != before;
            known[index] = reach;
        }
    }
    known
        .into_iter()
        .map(|reach| (0..reads).filter(|read| reach[*read]).collect())
        .collect()
}

/// Consecutive rows with one label that are all returned or all excluded. The
/// run ends where the next one starts.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) struct Run {
    pub start: usize,
    pub label: RowPatternLabel,
    pub excluded: bool,
}

/// The labels of the rows of one match, from its first row on.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub(super) struct Match {
    pub runs: Vec<Run>,
    pub length: usize,
}

impl Match {
    pub(super) fn first(&self, labels: &[RowPatternLabel]) -> Option<usize> {
        let mut runs = self.runs.iter();
        runs.find(|run| labels.contains(&run.label))
            .map(|run| run.start)
    }

    pub(super) fn last(&self, labels: &[RowPatternLabel]) -> Option<usize> {
        let mut end = self.length;
        for run in self.runs.iter().rev() {
            if labels.contains(&run.label) {
                return Some(end - 1);
            }
            end = run.start;
        }
        None
    }

    pub(super) fn label(&self, row: usize) -> Option<RowPatternLabel> {
        let run = self.runs.partition_point(|run| run.start <= row);
        (row < self.length).then(|| self.runs[run - 1].label)
    }
}

/// The rows of one match that have some labels, in their order.
pub(super) struct Ranking {
    /// Selected rows before each selected run, and the first row of the run.
    /// Unused when every row is selected.
    runs: Option<Vec<(usize, usize)>>,
    count: usize,
}

impl Ranking {
    pub(super) fn new(matched: &Match, labels: &[RowPatternLabel]) -> Self {
        if labels.is_empty() {
            return Self {
                runs: None,
                count: matched.length,
            };
        }
        let ends = matched.runs.iter().skip(1).map(|run| run.start);
        let ends = ends.chain([matched.length]);
        let mut runs = Vec::new();
        let mut count = 0;
        for (run, end) in matched.runs.iter().zip(ends) {
            if labels.contains(&run.label) {
                runs.push((count, run.start));
                count += end - run.start;
            }
        }
        Self {
            runs: Some(runs),
            count,
        }
    }

    pub(super) fn count(&self) -> usize {
        self.count
    }

    /// The number of selected rows up to this one.
    pub(super) fn count_to(&self, row: usize) -> usize {
        let Some(runs) = &self.runs else {
            return self.count.min(row + 1);
        };
        let next = runs.partition_point(|(_, start)| *start <= row);
        let after = runs.get(next).map_or(self.count, |(before, _)| *before);
        let Some((before, start)) = next.checked_sub(1).map(|run| runs[run]) else {
            return 0;
        };
        after.min(before + row + 1 - start)
    }

    /// The row that this many selected rows precede.
    pub(super) fn row(&self, before: usize) -> Option<usize> {
        if before >= self.count {
            return None;
        }
        let Some(runs) = &self.runs else {
            return Some(before);
        };
        let run = runs.partition_point(|(count, _)| *count <= before) - 1;
        let (count, start) = runs[run];
        Some(start + before - count)
    }
}

/// No run, or an absent fact.
pub(super) const ABSENT: usize = usize::MAX;
/// Ends a list of compared values.
const END: usize = usize::MAX - 1;

/// The latest row of a selection, linked to the ones before it.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) struct Selected {
    pub before: usize,
    pub row: usize,
    /// Rows of the selection up to this one.
    pub count: usize,
    /// Only told apart for a `named` selection.
    pub label: RowPatternLabel,
    named: bool,
}

/// Selections that grow row by row.
#[derive(Default)]
struct Selections {
    selected: Vec<Selected>,
    /// The first one that ends at the next row.
    latest: usize,
}

impl Selections {
    fn count(&self, selection: usize) -> usize {
        self.selected.get(selection).map_or(0, |it| it.count)
    }

    /// Threads that extend one selection by one row share the result.
    fn push(&mut self, before: usize, row: usize, label: RowPatternLabel, named: bool) -> usize {
        let count = self.count(before) + 1;
        let wanted = Selected {
            before,
            row,
            count,
            label,
            named,
        };
        let latest = &self.selected[self.latest..];
        let known = latest.iter().position(|it| match named {
            true => *it == wanted,
            false => !it.named && it.before == before,
        });
        match known {
            Some(known) => self.latest + known,
            None => {
                self.selected.push(wanted);
                self.selected.len() - 1
            }
        }
    }

    /// The rows of a selection from its latest one back.
    fn rows(&self, selection: usize) -> impl Iterator<Item = usize> + '_ {
        let latest = self.selected.get(selection);
        std::iter::successors(latest, |it| self.selected.get(it.before)).map(|it| it.row)
    }
}

/// Threads in order of preference. Their states lie next to each other.
#[derive(Default)]
struct Threads {
    /// The next instruction and the latest run.
    heads: Vec<(usize, usize)>,
    states: Vec<usize>,
}

impl Threads {
    fn clear(&mut self) {
        self.heads.clear();
        self.states.clear();
    }

    fn push(&mut self, head: (usize, usize), state: &[usize]) {
        self.heads.push(head);
        self.states.extend_from_slice(state);
    }

    fn state(&self, thread: usize, width: usize) -> &[usize] {
        &self.states[thread * width..][..width]
    }
}

/// Every thread state that was seen since the last row.
#[derive(Default)]
struct Seen {
    table: HashTable<(usize, usize)>,
    keys: Vec<usize>,
    hasher: DefaultHashBuilder,
}

impl Seen {
    fn clear(&mut self) {
        self.table.clear();
        self.keys.clear();
    }

    /// Adds the key written after `start`. A known key is taken back.
    fn admit(&mut self, start: usize) -> bool {
        let hash = |keys: &[usize]| self.hasher.hash_one(keys);
        let key = &self.keys[start..];
        let known = self
            .table
            .find(hash(key), |(start, end)| self.keys[*start..*end] == *key);
        if known.is_some() {
            self.keys.truncate(start);
            return false;
        }
        let end = self.keys.len();
        self.table
            .insert_unique(hash(key), (start, end), |(start, end)| {
                hash(&self.keys[*start..*end])
            });
        true
    }
}

/// One attempt to match, starting at one row.
#[derive(Default)]
pub(super) struct Matcher {
    /// Threads that took the latest row.
    advanced: Threads,
    /// Threads that wait at a label, with the next row already tracked.
    waiting: Threads,
    stack: Threads,
    seen: Seen,
    /// Runs of every thread, linked to the run before them.
    runs: Vec<(usize, Run)>,
    selections: Selections,
    /// The preferred match so far, as its latest run and its length.
    found: Option<(usize, usize)>,
    length: usize,
    expanded: bool,
}

impl Matcher {
    pub(super) fn start(&mut self, program: &Program) {
        self.advanced.clear();
        self.advanced.heads.push((0, ABSENT));
        self.advanced.states.resize(program.counters, 0);
        self.advanced.states.resize(program.width(), ABSENT);
        self.waiting.clear();
        self.runs.clear();
        self.selections.selected.clear();
        self.selections.latest = 0;
        self.found = None;
        self.length = 0;
        self.expanded = false;
    }

    /// Rows that have a label.
    pub(super) fn length(&self) -> usize {
        self.length
    }

    /// Whether every thread stands at a label or is gone.
    pub(super) fn is_expanded(&self) -> bool {
        self.expanded
    }

    /// Whether no thread can take another row.
    pub(super) fn is_done(&self) -> bool {
        self.expanded && self.waiting.heads.is_empty()
    }

    /// Follows every step that takes no row. `at_end` tells that the partition
    /// has no further row.
    pub(super) fn expand(
        &mut self,
        program: &Program,
        at_start: bool,
        at_end: bool,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<(), KernelFailure> {
        let width = program.width();
        self.expanded = true;
        self.waiting.clear();
        self.seen.clear();
        let mut state = Vec::with_capacity(width);
        for thread in 0..self.advanced.heads.len() {
            self.stack.clear();
            let start = self.advanced.state(thread, width);
            self.stack.push(self.advanced.heads[thread], start);
            while let Some((index, run)) = self.stack.heads.pop() {
                work.step()?;
                let bottom = self.stack.heads.len() * width;
                state.clear();
                state.extend(self.stack.states.drain(bottom..));
                let mut keys = std::mem::take(&mut self.seen.keys);
                let key = keys.len();
                keys.push(index);
                let (counters, facts) = state.split_at(program.counters);
                keys.extend(counters);
                for compared in &program.relevant[index] {
                    self.compare(&program.compared[*compared], run, facts, &mut keys);
                }
                self.seen.keys = keys;
                if !self.seen.admit(key) {
                    continue;
                }
                let next = |offset: isize| index.wrapping_add_signed(offset);
                match &program.instructions[index] {
                    Instruction::Match => {
                        // Every later thread is less preferred.
                        self.found = Some((run, self.length));
                        return Ok(());
                    }
                    Instruction::Label { label, .. } => {
                        let facts = &mut state[program.counters..];
                        self.track(&program.tracked, *label, facts);
                        self.waiting.push((index, run), &state);
                    }
                    Instruction::PartitionStart if at_start && self.length == 0 => {
                        self.stack.push((index + 1, run), &state);
                    }
                    Instruction::PartitionEnd if at_end => {
                        self.stack.push((index + 1, run), &state);
                    }
                    Instruction::PartitionStart | Instruction::PartitionEnd => {}
                    Instruction::Jump(target) => self.stack.push((next(*target), run), &state),
                    Instruction::Choose(targets) => {
                        for target in targets.iter().rev() {
                            self.stack.push((next(*target), run), &state);
                        }
                    }
                    Instruction::Count(counter) => {
                        state[*counter] = 1;
                        self.stack.push((index + 1, run), &state);
                    }
                    Instruction::Repeat {
                        counter,
                        at_least,
                        at_most,
                        greedy,
                        body,
                    } => {
                        let count = state[*counter];
                        let again = (*at_most != Some(count)).then_some(next(*body));
                        let leave = (count >= *at_least).then_some(index + 1);
                        // Without an upper bound, further rounds are alike.
                        let round = match at_most {
                            None if count >= *at_least => count,
                            _ => count + 1,
                        };
                        let mut order = [(again, round), (leave, 0)];
                        if *greedy {
                            order.reverse();
                        }
                        for (target, count) in order {
                            if let Some(target) = target {
                                state[*counter] = count;
                                self.stack.push((target, run), &state);
                            }
                        }
                    }
                    Instruction::Permute { used, items, done } => {
                        let bit = |item: usize| (used.start + item / WORD, 1 << (item % WORD));
                        let before = self.stack.heads.len();
                        for (item, target) in items.iter().enumerate().rev() {
                            let (word, bit) = bit(item);
                            if state[word] & bit == 0 {
                                state[word] |= bit;
                                self.stack.push((next(*target), run), &state);
                                state[word] &= !bit;
                            }
                        }
                        if self.stack.heads.len() == before {
                            state[used.clone()].fill(0);
                            self.stack.push((next(*done), run), &state);
                        }
                    }
                }
            }
        }
        Ok(())
    }

    /// The label that each waiting thread gives to the next row.
    pub(super) fn labels<'a>(
        &'a self,
        program: &'a Program,
    ) -> impl Iterator<Item = RowPatternLabel> + 'a {
        self.waiting
            .heads
            .iter()
            .map(|(index, _)| match program.instructions[*index] {
                Instruction::Label { label, .. } => label,
                _ => unreachable!("a waiting thread stands at a label"),
            })
    }

    /// Adds the next row to the facts of one thread.
    fn track(&mut self, tracked: &[Tracked], label: RowPatternLabel, facts: &mut [usize]) {
        let row = self.length;
        let takes = |labels: &Labels| labels.is_empty() || labels.contains(&label);
        for (fact, tracked) in tracked.iter().enumerate() {
            facts[fact] = match tracked {
                Tracked::First(labels) if facts[fact] == ABSENT && takes(labels) => row,
                Tracked::Last(labels) if takes(labels) => row,
                Tracked::Rows { labels, named } if takes(labels) => {
                    self.selections.push(facts[fact], row, label, *named)
                }
                // The selection was updated before.
                Tracked::Nth { rows, skipped }
                    if facts[fact] == ABSENT
                        && self.selections.count(facts[*rows]) == skipped + 1 =>
                {
                    row
                }
                _ => continue,
            };
        }
    }

    /// Rows at a place and, if it counts from the latest row, those after it.
    /// They come from the latest one back.
    fn visit(&self, place: Place, facts: &[usize], rows: usize, mut visit: impl FnMut(usize)) {
        match place {
            Place::FromFirst(skipped) => (skipped..rows).take(1).for_each(visit),
            Place::FromLast(skipped) => {
                let first = rows.saturating_sub(skipped.saturating_add(1));
                (first..rows).rev().for_each(visit);
            }
            Place::Tracked(fact) if facts[fact] == ABSENT => {}
            Place::Tracked(fact) => visit(facts[fact]),
            Place::Selected(fact, skipped) => {
                let selected = self.selections.rows(facts[fact]);
                selected.take(skipped.saturating_add(1)).for_each(visit);
            }
        }
    }

    /// The label of a matched row. `run` is the latest run of the thread.
    fn label_at(&self, mut run: usize, row: usize) -> Option<RowPatternLabel> {
        if row >= self.length {
            return None;
        }
        while let Some((before, current)) = self.runs.get(run) {
            if current.start <= row {
                return Some(current.label);
            }
            run = *before;
        }
        None
    }

    /// Adds what one comparison sees of a thread before the next row.
    fn compare(&self, compared: &Compared, run: usize, facts: &[usize], keys: &mut Vec<usize>) {
        match compared {
            Compared::Fact(fact) => keys.push(facts[*fact]),
            Compared::Rows(place) => {
                self.visit(*place, facts, self.length, |row| keys.push(row));
                keys.push(END);
            }
            Compared::Names {
                place,
                latest,
                shift,
            } => {
                let name = |row: Option<usize>| {
                    let label = row.and_then(|row| self.label_at(run, row));
                    label.map_or(ABSENT, RowPatternLabel::index)
                };
                let start = keys.len();
                let mut last = None;
                self.visit(*place, facts, self.length, |row| {
                    last.get_or_insert(row);
                    keys.push(name(row.checked_add_signed(*shift)));
                });
                end_list(keys, start);
                // Rows between the latest one and the one before it that the
                // read reaches.
                if *latest && *shift < -1 {
                    let start = keys.len();
                    let rows = last.into_iter().flat_map(|last| (0..last).rev());
                    let rows = rows.take(shift.unsigned_abs() - 1);
                    keys.extend(rows.map(|row| name(Some(row))));
                    end_list(keys, start);
                }
            }
        }
    }

    /// The facts of a waiting thread and its label. Its next row already
    /// counts.
    fn tested(&self, program: &Program, thread: usize) -> (&[usize], RowPatternLabel) {
        let state = self.waiting.state(thread, program.width());
        let (index, _) = self.waiting.heads[thread];
        let Instruction::Label { label, .. } = program.instructions[index] else {
            unreachable!("a waiting thread stands at a label");
        };
        (&state[program.counters..], label)
    }

    /// The matched row that a waiting thread has at a place.
    pub(super) fn row(&self, program: &Program, thread: usize, place: Place) -> Option<usize> {
        let (facts, _) = self.tested(program, thread);
        let rows = self.length + 1;
        match place {
            Place::FromFirst(skipped) => (skipped < rows).then_some(skipped),
            Place::FromLast(skipped) => rows.checked_sub(skipped + 1),
            Place::Tracked(fact) => (facts[fact] != ABSENT).then_some(facts[fact]),
            Place::Selected(fact, skipped) => self.selections.rows(facts[fact]).nth(skipped),
        }
    }

    /// The label that a waiting thread gives to a row.
    pub(super) fn label(
        &self,
        program: &Program,
        thread: usize,
        row: usize,
    ) -> Option<RowPatternLabel> {
        if row == self.length {
            return Some(self.tested(program, thread).1);
        }
        self.label_at(self.waiting.heads[thread].1, row)
    }

    /// The selection that a waiting thread holds, or `ABSENT`.
    pub(super) fn selection(&self, program: &Program, thread: usize, fact: usize) -> usize {
        self.tested(program, thread).0[fact]
    }

    /// The selections of every thread that took the latest row.
    pub(super) fn held<'a>(
        &'a self,
        program: &'a Program,
        fact: usize,
    ) -> impl Iterator<Item = usize> + 'a {
        let states = self.advanced.states.chunks(program.width());
        states.map(move |state| state[program.counters + fact])
    }

    /// The latest row of a selection. `None` for an empty one.
    pub(super) fn selected(&self, selection: usize) -> Option<&Selected> {
        self.selections.selected.get(selection)
    }

    /// Keeps the waiting threads that accept the next row.
    pub(super) fn accept(&mut self, program: &Program, accepted: &[bool]) {
        let width = program.width();
        self.advanced.clear();
        for (thread, _) in accepted.iter().enumerate().filter(|(_, it)| **it) {
            let (index, mut run) = self.waiting.heads[thread];
            let Instruction::Label { label, excluded } = program.instructions[index] else {
                unreachable!("a waiting thread stands at a label");
            };
            let next = Run {
                start: self.length,
                label,
                excluded,
            };
            // A run needs no end, so threads can share it while it grows.
            let grows = |run: &Run| (run.label, run.excluded) == (label, excluded);
            if !self.runs.get(run).is_some_and(|(_, run)| grows(run)) {
                self.runs.push((run, next));
                run = self.runs.len() - 1;
            }
            let state = self.waiting.state(thread, width);
            self.advanced.push((index + 1, run), state);
        }
        self.waiting.clear();
        self.length += 1;
        self.selections.latest = self.selections.selected.len();
        self.expanded = false;
    }

    /// The preferred match, once no thread can still improve on it.
    pub(super) fn take_match(&mut self) -> Option<Match> {
        let (mut run, length) = self.found.take()?;
        let mut runs = VecDeque::new();
        while let Some((before, current)) = self.runs.get(run) {
            runs.push_front(*current);
            run = *before;
        }
        Some(Match {
            runs: runs.into(),
            length,
        })
    }
}

/// Drops the absent values at the end of a list, so that lists that differ only
/// in their number are equal.
fn end_list(keys: &mut Vec<usize>, start: usize) {
    let absent = keys[start..].iter().rev().take_while(|it| **it == ABSENT);
    keys.truncate(keys.len() - absent.count());
    keys.push(END);
}

#[cfg(test)]
mod tests;
