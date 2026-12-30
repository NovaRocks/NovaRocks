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

//! The matcher against a plain backtracking search that tries every path in
//! order of preference.

use std::time::Duration;

use novarocks_functions::KernelEvaluationControl;
use novarocks_scalar_types::RowPatternQuantifier;

use super::*;

struct Control;

impl KernelEvaluationControl for Control {
    fn checkpoint(&self, _: u32) -> Result<(), KernelFailure> {
        Ok(())
    }

    fn wait(&self, _: Duration) -> Result<(), KernelFailure> {
        panic!("matching never waits")
    }
}

#[derive(Clone, Debug)]
enum Node {
    Label(u32),
    Empty,
    Start,
    End,
    Sequence(Vec<Node>),
    Either(Vec<Node>),
    AnyOrder(Vec<Node>),
    Excluded(Box<Node>),
    Repeat(Box<Node>, RowPatternQuantifier),
}

impl Node {
    fn append(&self, terms: &mut Vec<RowPatternTerm>) {
        let mut all = |nodes: &[Node]| {
            nodes.iter().for_each(|node| node.append(terms));
            nodes.len() as u32
        };
        let term = match self {
            Self::Label(label) => RowPatternTerm::Label(RowPatternLabel::new(*label)),
            Self::Empty => RowPatternTerm::Empty,
            Self::Start => RowPatternTerm::PartitionStart,
            Self::End => RowPatternTerm::PartitionEnd,
            Self::Sequence(nodes) => RowPatternTerm::Concatenation(all(nodes)),
            Self::Either(nodes) => RowPatternTerm::Alternation(all(nodes)),
            Self::AnyOrder(nodes) => RowPatternTerm::Permutation(all(nodes)),
            Self::Excluded(node) => {
                node.append(terms);
                RowPatternTerm::Excluded
            }
            Self::Repeat(node, quantifier) => {
                node.append(terms);
                RowPatternTerm::Quantified(*quantifier)
            }
        };
        terms.push(term);
    }

    /// Whether it can match without a row.
    fn is_optional(&self) -> bool {
        match self {
            Self::Label(_) => false,
            Self::Empty | Self::Start | Self::End => true,
            Self::Sequence(nodes) | Self::AnyOrder(nodes) => nodes.iter().all(Self::is_optional),
            Self::Either(nodes) => nodes.iter().any(Self::is_optional),
            Self::Excluded(node) => node.is_optional(),
            Self::Repeat(node, quantifier) => quantifier.at_least == 0 || node.is_optional(),
        }
    }

    fn pattern(&self) -> RowPattern {
        let mut terms = Vec::new();
        self.append(&mut terms);
        RowPattern::try_new(terms.into()).unwrap()
    }
}

/// What label 2 also needs of its match.
#[derive(Clone, Debug)]
enum Link {
    /// Nothing.
    Free,
    /// Bit 3 at this row.
    Row(RowPatternNavigation),
    /// An odd number of rows with these labels.
    Odd(Box<[RowPatternLabel]>),
}

fn labels(ordinals: &[u32]) -> Box<[RowPatternLabel]> {
    ordinals
        .iter()
        .map(|it| RowPatternLabel::new(*it))
        .collect()
}

impl Link {
    fn latest(ordinals: &[u32]) -> Self {
        Self::Row(RowPatternNavigation::latest(labels(ordinals)))
    }

    /// The answer for a match so far, from the labels of its rows.
    fn holds(&self, allowed: &[u8], taken: &[u32]) -> bool {
        let selected = |wanted: &[RowPatternLabel]| {
            let wanted = wanted.iter().map(|it| it.get()).collect::<Vec<_>>();
            let taken = taken.iter().enumerate();
            let rows = taken.filter(|(_, it)| wanted.is_empty() || wanted.contains(it));
            rows.map(|(row, _)| row).collect::<Vec<_>>()
        };
        match self {
            Self::Free => true,
            Self::Row(navigation) => {
                let mut rows = selected(&navigation.labels);
                if !navigation.from_first {
                    rows.reverse();
                }
                let row = rows.get(navigation.skipped as usize);
                row.is_some_and(|row| allowed[*row] & 8 != 0)
            }
            Self::Odd(labels) => selected(labels).len() % 2 == 1,
        }
    }
}

/// The rows of one partition from the start of an attempt on.
struct Rows {
    at_start: bool,
    /// By row, one bit for each label that can take it.
    allowed: Vec<u8>,
    link: Link,
}

impl Rows {
    fn accepts(&self, labels: &[u32]) -> bool {
        let label = *labels.last().unwrap();
        let row = self.allowed[labels.len() - 1];
        row & (1 << label) != 0 && (label != 2 || self.link.holds(&self.allowed, labels))
    }
}

type Found<'a> = &'a mut dyn FnMut(&mut Vec<u32>) -> bool;

/// Calls `then` after each path through `node`, the preferred ones first,
/// until it returns true.
fn search(node: &Node, rows: &Rows, labels: &mut Vec<u32>, then: Found<'_>) -> bool {
    match node {
        Node::Label(label) => {
            if labels.len() == rows.allowed.len() {
                return false;
            }
            labels.push(*label);
            let found = rows.accepts(labels) && then(labels);
            if !found {
                labels.pop();
            }
            found
        }
        Node::Empty => then(labels),
        Node::Start => rows.at_start && labels.is_empty() && then(labels),
        Node::End => labels.len() == rows.allowed.len() && then(labels),
        Node::Sequence(nodes) => sequence(&nodes.iter().collect::<Vec<_>>(), rows, labels, then),
        Node::Either(nodes) => nodes.iter().any(|node| search(node, rows, labels, then)),
        Node::AnyOrder(nodes) => any_order(&mut nodes.iter().collect(), rows, labels, then),
        Node::Excluded(node) => search(node, rows, labels, then),
        Node::Repeat(node, quantifier) => repeat(node, *quantifier, 0, rows, labels, then),
    }
}

fn sequence(nodes: &[&Node], rows: &Rows, labels: &mut Vec<u32>, then: Found<'_>) -> bool {
    match nodes {
        [] => then(labels),
        [node, rest @ ..] => search(node, rows, labels, &mut |labels| {
            sequence(rest, rows, labels, then)
        }),
    }
}

fn any_order(nodes: &mut Vec<&Node>, rows: &Rows, labels: &mut Vec<u32>, then: Found<'_>) -> bool {
    if nodes.is_empty() {
        return then(labels);
    }
    for index in 0..nodes.len() {
        let node = nodes.remove(index);
        let found = search(node, rows, labels, &mut |labels| {
            any_order(&mut nodes.clone(), rows, labels, then)
        });
        nodes.insert(index, node);
        if found {
            return true;
        }
    }
    false
}

fn repeat(
    node: &Node,
    quantifier: RowPatternQuantifier,
    count: u32,
    rows: &Rows,
    labels: &mut Vec<u32>,
    then: Found<'_>,
) -> bool {
    let again = |labels: &mut Vec<u32>, then: Found<'_>| {
        search(node, rows, labels, &mut |labels| {
            repeat(node, quantifier, count + 1, rows, labels, then)
        })
    };
    if count < quantifier.at_least {
        again(labels, then)
    } else if quantifier.at_most == Some(count) {
        then(labels)
    } else {
        let greedy = quantifier.greedy;
        (greedy && again(labels, then)) || then(labels) || (!greedy && again(labels, then))
    }
}

fn expected(node: &Node, rows: &Rows) -> Option<Vec<u32>> {
    let mut labels = Vec::new();
    search(node, rows, &mut labels, &mut |_| true).then_some(labels)
}

/// Where a thread finds what the link reads.
#[derive(Clone, Copy)]
enum Linked {
    Free,
    Row(Place),
    Odd(usize),
}

fn compile(node: &Node, link: &Link) -> (Program, Linked) {
    let mut dependencies = Dependencies::new(3);
    let condition = RowPatternLabel::new(2);
    let linked = match link {
        Link::Free => Linked::Free,
        Link::Row(navigation) => {
            let source = RowPatternSource::Input(());
            Linked::Row(dependencies.read(condition, &source, navigation))
        }
        Link::Odd(labels) => Linked::Odd(dependencies.select(condition, labels, false)),
    };
    (Program::compile(&node.pattern(), dependencies), linked)
}

/// The labels of the match, and the most threads that waited at once.
fn run(node: &Node, rows: &Rows) -> (Option<Vec<u32>>, usize) {
    let (program, linked) = compile(node, &rows.link);
    let program = &program;
    let mut work = EvaluationCheckpoints::new(&Control);
    let mut matcher = Matcher::default();
    let mut widest = 0;
    matcher.start(program);
    loop {
        let row = matcher.length();
        let ended = row == rows.allowed.len();
        matcher
            .expand(program, rows.at_start, ended, &mut work)
            .unwrap();
        widest = widest.max(matcher.waiting.heads.len());
        if matcher.is_done() || ended {
            break;
        }
        let labels = matcher.labels(program).collect::<Vec<_>>();
        let accepted = labels.iter().enumerate().map(|(thread, label)| {
            let linked = || match linked {
                Linked::Free => true,
                Linked::Row(place) => {
                    let row = matcher.row(program, thread, place);
                    row.is_some_and(|row| rows.allowed[row] & 8 != 0)
                }
                Linked::Odd(fact) => {
                    let selected = matcher.selected(matcher.selection(program, thread, fact));
                    selected.map_or(0, |it| it.count) % 2 == 1
                }
            };
            let allowed = rows.allowed[row] & (1 << label.get()) != 0;
            allowed && (label.get() != 2 || linked())
        });
        let accepted = accepted.collect::<Vec<_>>();
        matcher.accept(program, &accepted);
    }
    let found = matcher.take_match().map(|found| {
        let ends = found.runs.iter().skip(1).map(|run| run.start);
        let ends = ends.chain([found.length]);
        let runs = found.runs.iter().zip(ends);
        runs.flat_map(|(run, end)| vec![run.label.get(); end - run.start])
            .collect()
    });
    (found, widest)
}

struct Random(u64);

impl Random {
    fn below(&mut self, limit: u64) -> u64 {
        self.0 = self.0.wrapping_mul(6364136223846793005).wrapping_add(1);
        (self.0 >> 33) % limit
    }

    fn node(&mut self, depth: u64) -> Node {
        let kind = self.below(if depth == 0 { 12 } else { 24 });
        let nodes = |random: &mut Self| {
            let count = 2 + random.below(2);
            (0..count).map(|_| random.node(depth - 1)).collect()
        };
        match kind {
            0 => Node::Empty,
            1 => Node::Start,
            2 => Node::End,
            3..12 => Node::Label(self.below(3) as u32),
            12..15 => Node::Sequence(nodes(self)),
            15..18 => Node::Either(nodes(self)),
            18 => Node::AnyOrder(nodes(self)),
            19 => Node::Excluded(Box::new(self.node(depth - 1))),
            _ => {
                let node = self.node(depth - 1);
                let at_least = self.below(3) as u32;
                // The search would never leave an endless loop without a row.
                let at_most = match self.below(2) {
                    0 if !node.is_optional() => None,
                    _ => Some((at_least + self.below(3) as u32).max(1)),
                };
                let greedy = self.below(2) == 0;
                let quantifier = RowPatternQuantifier {
                    at_least,
                    at_most,
                    greedy,
                };
                Node::Repeat(Box::new(node), quantifier)
            }
        }
    }
}

impl Random {
    fn link(&mut self) -> Link {
        let wanted: [&[u32]; 5] = [&[], &[0], &[0, 1], &[1, 2], &[2]];
        let wanted = labels(wanted[self.below(5) as usize]);
        match self.below(4) {
            0 => Link::Free,
            1 => Link::Odd(wanted),
            _ => Link::Row(RowPatternNavigation {
                from_first: self.below(2) == 0,
                skipped: self.below(3) as u32,
                ..RowPatternNavigation::latest(wanted)
            }),
        }
    }
}

#[test]
fn the_match_is_the_first_one_in_order_of_preference() {
    let mut random = Random(37);
    let mut matches = 0;
    for _ in 0..8000 {
        let node = random.node(2);
        let link = random.link();
        for _ in 0..4 {
            let count = 1 + random.below(5);
            let rows = Rows {
                at_start: random.below(2) == 0,
                // Most labels accept most rows.
                allowed: (0..count)
                    .map(|_| (random.below(16) | random.below(16)) as u8)
                    .collect(),
                link: link.clone(),
            };
            let expected = expected(&node, &rows);
            matches += usize::from(expected.as_ref().is_some_and(|it| !it.is_empty()));
            let (found, _) = run(&node, &rows);
            assert_eq!(
                found, expected,
                "{node:?} at start {} over {:?}, {link:?}",
                rows.at_start, rows.allowed
            );
        }
    }
    assert!(matches > 4000, "{matches}");
}

fn repeat_of(node: Node, at_least: u32, at_most: Option<u32>) -> Node {
    let greedy = true;
    let quantifier = RowPatternQuantifier {
        at_least,
        at_most,
        greedy,
    };
    Node::Repeat(Box::new(node), quantifier)
}

/// A loop does not start another round from where it already was. This decides
/// the preference when a round can take no row, as observed in Trino 484.
#[test]
fn a_round_without_a_row_ends_its_loop() {
    let label = Node::Label;
    let quantified = |node, at_least, at_most, greedy| {
        let quantifier = RowPatternQuantifier {
            at_least,
            at_most,
            greedy,
        };
        Node::Repeat(Box::new(node), quantifier)
    };
    let optional = |greedy| quantified(label(0), 0, Some(1), greedy);
    let rows = Rows {
        at_start: true,
        allowed: vec![3; 3],
        link: Link::Free,
    };
    for (body, expected) in [
        (quantified(optional(true), 0, None, true), vec![0, 0, 1]),
        (quantified(optional(false), 0, None, true), vec![1]),
        (quantified(optional(false), 2, Some(3), true), vec![1]),
        (quantified(Node::Empty, 0, None, true), vec![1]),
        (quantified(Node::Empty, 3, None, false), vec![1]),
    ] {
        let node = Node::Sequence(vec![body.clone(), label(1)]);
        assert_eq!(run(&node, &rows).0, Some(expected), "{body:?}");
    }
}

/// Without merging, each of these doubles its threads with every row.
#[test]
fn threads_with_one_future_are_merged() {
    let label = Node::Label;
    let nested = repeat_of(repeat_of(label(0), 1, None), 1, None);
    let either = repeat_of(Node::Either(vec![label(0), label(1), label(0)]), 1, None);
    let six = (0..6).map(|index| label(index % 2)).collect();
    for (node, limit) in [
        (Node::Sequence(vec![nested, label(2)]), 2),
        (Node::Sequence(vec![either, label(2)]), 4),
        // At most every set of the six items, with each next item.
        (Node::Sequence(vec![Node::AnyOrder(six), label(2)]), 60),
        // A bound costs nothing until rows reach it.
        (
            Node::Sequence(vec![repeat_of(label(0), 0, Some(u32::MAX)), label(2)]),
            2,
        ),
    ] {
        let rows = Rows {
            at_start: true,
            allowed: vec![3; 40],
            link: Link::Free,
        };
        let (found, widest) = run(&node, &rows);
        assert_eq!(found, None);
        assert!(widest <= limit, "{node:?}: {widest}");
    }
}

/// Threads that differ in a row a later condition reads stay apart.
#[test]
fn threads_with_different_rows_to_read_are_kept() {
    let label = Node::Label;
    let either = |left, right| Node::Either(vec![label(left), label(right)]);
    // Only the second choice puts label 1 on the first row.
    let node = Node::Sequence(vec![either(2, 1), either(0, 2), label(2)]);
    let rows = Rows {
        at_start: true,
        allowed: vec![0b1010, 0b0101, 0b0100],
        link: Link::latest(&[0, 1]),
    };
    assert_eq!(run(&node, &rows).0, Some(vec![1, 2, 2]));
    assert_eq!(expected(&node, &rows), Some(vec![1, 2, 2]));
}

/// Only the rows of the excluded part are, although all of them share a label.
#[test]
fn a_run_ends_where_the_exclusion_does() {
    let label = Node::Label;
    let excluded = |node| Node::Excluded(Box::new(node));
    let node = Node::Sequence(vec![
        label(0),
        excluded(Node::Sequence(vec![
            repeat_of(label(0), 2, Some(2)),
            label(1),
        ])),
        repeat_of(label(1), 1, None),
    ]);
    let rows = Rows {
        at_start: true,
        allowed: vec![1, 1, 1, 2, 2, 2],
        link: Link::Free,
    };
    let (program, _) = compile(&node, &rows.link);
    let mut work = EvaluationCheckpoints::new(&Control);
    let mut matcher = Matcher::default();
    matcher.start(&program);
    for row in &rows.allowed {
        matcher.expand(&program, true, false, &mut work).unwrap();
        let labels = matcher.labels(&program);
        let accepted = labels.map(|label| row & (1 << label.get()) != 0);
        let accepted = accepted.collect::<Vec<_>>();
        matcher.accept(&program, &accepted);
    }
    matcher.expand(&program, true, true, &mut work).unwrap();
    let runs = matcher.take_match().unwrap().runs;
    let runs = runs
        .iter()
        .map(|it| (it.start, it.label.get(), it.excluded));
    assert_eq!(
        runs.collect::<Vec<_>>(),
        [(0, 0, false), (1, 0, true), (3, 1, true), (4, 1, false)]
    );
}

/// Threads that agree on the position still differ in the name it has.
#[test]
fn threads_with_different_labels_to_read_are_kept() {
    let label = Node::Label;
    // Only the second choice gives the first row label 1.
    let node = Node::Sequence(vec![Node::Either(vec![label(0), label(1)]), label(2)]);
    let mut dependencies = Dependencies::new(3);
    let place = dependencies.read(
        RowPatternLabel::new(2),
        &RowPatternSource::<()>::Classifier,
        &RowPatternNavigation::latest(labels(&[0, 1])),
    );
    let program = Program::compile(&node.pattern(), dependencies);
    let mut work = EvaluationCheckpoints::new(&Control);
    let mut matcher = Matcher::default();
    matcher.start(&program);
    matcher.expand(&program, true, false, &mut work).unwrap();
    matcher.accept(&program, &[true, true]);
    matcher.expand(&program, true, false, &mut work).unwrap();
    let names = (0..matcher.labels(&program).count()).map(|thread| {
        let row = matcher.row(&program, thread, place).unwrap();
        matcher.label(&program, thread, row).unwrap().get()
    });
    assert_eq!(names.collect::<Vec<_>>(), [0, 1]);
}
