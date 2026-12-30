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

//! What a RowPattern node declares beside its aggregate calls.

use super::*;
use novarocks_expression_types::RootOrdinal;
use novarocks_scalar_types::{
    RowPattern, RowPatternExtent, RowPatternFold, RowPatternLabel, RowPatternNavigation,
    RowPatternOutput, RowPatternQuantifier, RowPatternRead, RowPatternSkip, RowPatternSource,
    RowPatternTerm,
};

type Read = RowPatternRead<p::ValueId, p::ValueId>;

fn sum(counts: impl IntoIterator<Item = Result<usize, Error>>) -> Result<usize, Error> {
    counts
        .into_iter()
        .try_fold(0, |total, count| add(total, count?))
}

fn physical_reads(spec: &p::RowPatternSpec) -> [&[Read]; 3] {
    [&spec.rows, &spec.reads, &spec.measures]
}

fn wire_reads(v: &wire::RowPatternNode) -> [&Vec<wire::RowPatternRead>; 3] {
    [&v.rows, &v.reads, &v.measures]
}

/// The bytes that the node's own collections retain, without its calls.
pub(crate) fn backing(spec: &p::RowPatternSpec) -> Result<usize, Error> {
    let reads = || physical_reads(spec).into_iter().flatten();
    sum([
        bytes::<p::ValueId>(spec.partition_by.len()),
        bytes::<p::OrderingKey>(spec.order_by.len()),
        bytes::<Box<str>>(spec.labels.len()),
        bytes::<RowPatternTerm>(spec.pattern.terms().len()),
        bytes::<RowPatternLabel>(spec.skip.labels().len()),
        bytes::<Read>(reads().count()),
        bytes::<(RowPatternLabel, RootOrdinal)>(spec.definitions.len()),
        bytes::<RowPatternFold>(spec.folds.len()),
    ]
    .into_iter()
    .chain(spec.labels.iter().map(|label| Ok(label.len())))
    .chain(reads().map(|read| bytes::<RowPatternLabel>(read.navigation.labels.len())))
    .chain(
        spec.folds
            .iter()
            .map(|fold| bytes::<RowPatternLabel>(fold.labels.len())),
    ))
}

/// Add the items and value references. Returns the source backing.
pub(super) fn count_encode(spec: &p::RowPatternSpec, model: &mut Model) -> Result<usize, Error> {
    let reads = || physical_reads(spec).into_iter().flatten();
    count(
        model,
        [
            spec.partition_by.len(),
            spec.order_by.len(),
            reads().count(),
        ],
        [
            spec.labels.len(),
            spec.pattern.terms().len(),
            spec.skip.labels().len(),
            spec.definitions.len(),
            spec.folds.len(),
        ]
        .into_iter()
        .chain(reads().map(|read| read.navigation.labels.len()))
        .chain(spec.folds.iter().map(|fold| fold.labels.len())),
    )?;
    backing(spec)
}

pub(super) fn count_decode(v: &wire::RowPatternNode, model: &mut Model) -> Result<usize, Error> {
    let reads = || wire_reads(v).into_iter().flatten();
    let skip = v.skip.as_ref().map(|skip| &skip.labels);
    count(
        model,
        [
            v.partition_by_value_ids.len(),
            v.order_by.len(),
            reads().count(),
        ],
        [
            v.labels.len(),
            v.pattern.len(),
            skip.map_or(0, Vec::len),
            v.definitions.len(),
            v.folds.len(),
        ]
        .into_iter()
        .chain(reads().map(|read| read.labels.len()))
        .chain(v.folds.iter().map(|fold| fold.labels.len())),
    )?;
    sum([
        bytes::<u32>(v.partition_by_value_ids.capacity()),
        bytes::<wire::OrderingKey>(v.order_by.capacity()),
        bytes::<String>(v.labels.capacity()),
        bytes::<wire::RowPatternTerm>(v.pattern.capacity()),
        bytes::<u32>(skip.map_or(0, Vec::capacity)),
        bytes::<wire::RowPatternDefinition>(v.definitions.capacity()),
        bytes::<wire::RowPatternFold>(v.folds.capacity()),
    ]
    .into_iter()
    .chain(wire_reads(v).map(|reads| bytes::<wire::RowPatternRead>(reads.capacity())))
    .chain(v.labels.iter().map(|label| Ok(label.capacity())))
    .chain(reads().map(|read| bytes::<u32>(read.labels.capacity())))
    .chain(
        v.folds
            .iter()
            .map(|fold| bytes::<u32>(fold.labels.capacity())),
    ))
}

/// Keys name one value, and a read names its source and its output.
fn count(
    model: &mut Model,
    [partitions, orders, reads]: [usize; 3],
    others: impl IntoIterator<Item = usize>,
) -> Result<(), Error> {
    let keys = add(partitions, orders)?;
    model.refs = add(model.refs, add(keys, mul(reads, 2)?)?)?;
    let items = [model.items, keys, reads];
    model.items = sum(items.into_iter().chain(others).map(Ok))?;
    Ok(())
}

pub(super) fn request_encode(spec: &p::RowPatternSpec, model: &mut Model) -> Result<(), Error> {
    model.request::<u32>(spec.partition_by.len(), 1)?;
    model.request::<wire::OrderingKey>(spec.order_by.len(), 1)?;
    model.request::<String>(spec.labels.len(), 1)?;
    for label in &spec.labels {
        model.request::<u8>(label.len(), 1)?;
    }
    model.request::<wire::RowPatternTerm>(spec.pattern.terms().len(), 1)?;
    model.request::<u32>(spec.skip.labels().len(), 1)?;
    for reads in physical_reads(spec) {
        model.request::<wire::RowPatternRead>(reads.len(), 1)?;
        for read in reads {
            model.request::<u32>(read.navigation.labels.len(), 1)?;
        }
    }
    model.request::<wire::RowPatternDefinition>(spec.definitions.len(), 1)?;
    model.request::<wire::RowPatternFold>(spec.folds.len(), 1)?;
    for fold in &spec.folds {
        model.request::<u32>(fold.labels.len(), 1)?;
    }
    Ok(())
}

pub(super) fn request_decode(v: &wire::RowPatternNode, model: &mut Model) -> Result<(), Error> {
    model.request::<p::ValueId>(v.partition_by_value_ids.len(), 2)?;
    model.request::<p::OrderingKey>(v.order_by.len(), 2)?;
    model.request::<Box<str>>(v.labels.len(), 2)?;
    for label in &v.labels {
        model.request::<u8>(label.len(), 1)?;
    }
    model.request::<RowPatternTerm>(v.pattern.len(), 2)?;
    model.request::<RowPatternLabel>(v.skip.as_ref().map_or(0, |skip| skip.labels.len()), 2)?;
    for reads in wire_reads(v) {
        model.request::<Read>(reads.len(), 2)?;
        for read in reads {
            model.request::<RowPatternLabel>(read.labels.len(), 2)?;
        }
    }
    model.request::<(RowPatternLabel, RootOrdinal)>(v.definitions.len(), 2)?;
    model.request::<RowPatternFold>(v.folds.len(), 2)?;
    for fold in &v.folds {
        model.request::<RowPatternLabel>(fold.labels.len(), 2)?;
    }
    Ok(())
}

pub(super) fn encode_references(
    spec: &p::RowPatternSpec,
    values: &EncodedValues<'_, '_, '_>,
    e: &EncodedExpressions<'_, '_, '_>,
    w: &mut CompileCheckpoints<'_>,
) -> Result<(), Error> {
    for id in &spec.partition_by {
        reference(id.get(), values, w)?;
    }
    for key in &spec.order_by {
        reference(key.value.get(), values, w)?;
    }
    for read in physical_reads(spec).into_iter().flatten() {
        for id in read.source.input().into_iter().chain([read.output]) {
            reference(id.get(), values, w)?;
        }
    }
    for (_, root) in &spec.definitions {
        encoded_expr(root.get(), e, w)?;
    }
    Ok(())
}

pub(super) fn decode_references(
    v: &wire::RowPatternNode,
    e: &DecodedExpressions<'_, '_, '_>,
    w: &mut CompileCheckpoints<'_>,
) -> Result<(), Error> {
    use wire::row_pattern_read::Source;
    for id in &v.partition_by_value_ids {
        reference(*id, e.values(), w)?;
    }
    for key in &v.order_by {
        reference(required(key.value_id, w)?, e.values(), w)?;
    }
    for read in wire_reads(v).into_iter().flatten() {
        if let Some(Source::SourceValueId(id)) = read.source {
            reference(id, e.values(), w)?;
        }
        reference(required(read.output_value_id, w)?, e.values(), w)?;
    }
    for definition in &v.definitions {
        decoded_expr(required(definition.root_ordinal, w)?, e, w)?;
    }
    Ok(())
}

fn copy<S, T>(
    values: &[S],
    work: &mut CompileCheckpoints<'_>,
    mut project: impl FnMut(&S, &mut CompileCheckpoints<'_>) -> Result<T, Error>,
) -> Result<Vec<T>, Error> {
    let mut output = reserve(values.len(), work)?;
    for value in values {
        output.push(project(value, work)?);
        work.step()?;
    }
    Ok(output)
}

pub(super) fn emit_wire(
    spec: &p::RowPatternSpec,
    calls: Vec<wire::AggregateCall>,
    work: &mut CompileCheckpoints<'_>,
) -> Result<wire::RowPatternNode, Error> {
    let reads = |reads: &[Read], work: &mut CompileCheckpoints<'_>| {
        copy(reads, work, |read, work| {
            use wire::row_pattern_read::Source;
            Ok(wire::RowPatternRead {
                source: Some(match read.source {
                    RowPatternSource::Input(id) => Source::SourceValueId(id.get()),
                    RowPatternSource::Classifier => {
                        Source::MatchValue(wire::RowPatternMatchValue::Classifier.into())
                    }
                    RowPatternSource::MatchNumber => {
                        Source::MatchValue(wire::RowPatternMatchValue::MatchNumber.into())
                    }
                }),
                labels: copy(&read.navigation.labels, work, |label, _| Ok(label.get()))?,
                output_value_id: Some(read.output.get()),
                from_first: read.navigation.from_first,
                skipped: read.navigation.skipped,
                whole_match: read.navigation.whole_match,
                shift: read.navigation.shift,
            })
        })
    };
    Ok(wire::RowPatternNode {
        partition_by_value_ids: copy(&spec.partition_by, work, |id, _| Ok(id.get()))?,
        order_by: copy(&spec.order_by, work, |key, _| {
            Ok(wire::OrderingKey {
                value_id: Some(key.value.get()),
                direction: properties::encode_direction(key.direction),
                null_ordering: properties::encode_nulls(key.null_ordering),
            })
        })?,
        labels: copy(&spec.labels, work, |label, _| Ok(label.to_string()))?,
        pattern: copy(spec.pattern.terms(), work, |term, _| {
            use wire::row_pattern_term::Kind;
            Ok(wire::RowPatternTerm {
                kind: Some(match term {
                    RowPatternTerm::Label(label) => Kind::Label(label.get()),
                    RowPatternTerm::Empty => Kind::Mark(wire::RowPatternMark::Empty.into()),
                    RowPatternTerm::PartitionStart => {
                        Kind::Mark(wire::RowPatternMark::PartitionStart.into())
                    }
                    RowPatternTerm::PartitionEnd => {
                        Kind::Mark(wire::RowPatternMark::PartitionEnd.into())
                    }
                    RowPatternTerm::Concatenation(count) => Kind::Concatenation(*count),
                    RowPatternTerm::Alternation(count) => Kind::Alternation(*count),
                    RowPatternTerm::Permutation(count) => Kind::Permutation(*count),
                    RowPatternTerm::Quantified(quantifier) => {
                        Kind::Quantified(wire::RowPatternQuantifier {
                            at_least: quantifier.at_least,
                            at_most: quantifier.at_most,
                            greedy: quantifier.greedy,
                        })
                    }
                    RowPatternTerm::Excluded => Kind::Excluded(wire::RowPatternExclusion {}),
                }),
            })
        })?,
        skip: Some(wire::RowPatternSkip {
            kind: match &spec.skip {
                RowPatternSkip::PastLastRow => wire::RowPatternSkipKind::PastLastRow,
                RowPatternSkip::ToNextRow => wire::RowPatternSkipKind::ToNextRow,
                RowPatternSkip::ToFirst(_) => wire::RowPatternSkipKind::ToFirst,
                RowPatternSkip::ToLast(_) => wire::RowPatternSkipKind::ToLast,
            }
            .into(),
            labels: copy(spec.skip.labels(), work, |label, _| Ok(label.get()))?,
        }),
        output: match spec.output {
            RowPatternOutput::OneRow => wire::RowPatternOutput::OneRow,
            RowPatternOutput::AllRows => wire::RowPatternOutput::AllRows,
            RowPatternOutput::AllRowsShowEmpty => wire::RowPatternOutput::AllRowsShowEmpty,
            RowPatternOutput::AllRowsWithUnmatched => wire::RowPatternOutput::AllRowsWithUnmatched,
        }
        .into(),
        reads: reads(&spec.reads, work)?,
        definitions: copy(&spec.definitions, work, |(label, root), _| {
            Ok(wire::RowPatternDefinition {
                label: label.get(),
                root_ordinal: Some(root.get()),
            })
        })?,
        measures: reads(&spec.measures, work)?,
        rows: reads(&spec.rows, work)?,
        calls,
        folds: copy(&spec.folds, work, |fold, work| {
            Ok(wire::RowPatternFold {
                labels: copy(&fold.labels, work, |label, _| Ok(label.get()))?,
                extent: match fold.extent {
                    RowPatternExtent::Attempt => wire::RowPatternExtent::Attempt,
                    RowPatternExtent::Running => wire::RowPatternExtent::Running,
                    RowPatternExtent::Whole => wire::RowPatternExtent::Whole,
                }
                .into(),
            })
        })?,
    })
}

pub(super) fn emit_physical(
    v: &wire::RowPatternNode,
    calls: Box<[p::AggregateCall]>,
    work: &mut CompileCheckpoints<'_>,
) -> Result<p::RowPatternSpec, Error> {
    let reads = |reads: &[wire::RowPatternRead], work: &mut CompileCheckpoints<'_>| {
        let reads = copy(reads, work, |read, work| {
            let labels = copy(&read.labels, work, |label, _| {
                Ok(RowPatternLabel::new(*label))
            })?;
            use wire::row_pattern_read::Source;
            let source = match read.source {
                Some(Source::SourceValueId(id)) => RowPatternSource::Input(p::ValueId::new(id)),
                Some(Source::MatchValue(value)) => {
                    match wire::RowPatternMatchValue::try_from(value) {
                        Ok(wire::RowPatternMatchValue::Classifier) => RowPatternSource::Classifier,
                        Ok(wire::RowPatternMatchValue::MatchNumber) => {
                            RowPatternSource::MatchNumber
                        }
                        Ok(wire::RowPatternMatchValue::Unspecified) | Err(_) => {
                            return Err(invalid("row pattern match value is unknown"));
                        }
                    }
                }
                None => return Err(invalid("row pattern read has no source")),
            };
            Ok(RowPatternRead {
                source,
                navigation: RowPatternNavigation {
                    labels: boxed(labels, work)?,
                    from_first: read.from_first,
                    skipped: read.skipped,
                    whole_match: read.whole_match,
                    shift: read.shift,
                },
                output: p::ValueId::new(required(read.output_value_id, work)?),
            })
        })?;
        boxed(reads, work)
    };
    let partition_by = copy(&v.partition_by_value_ids, work, |id, _| {
        Ok(p::ValueId::new(*id))
    })?;
    let order_by = copy(&v.order_by, work, |key, work| {
        Ok(p::OrderingKey {
            value: p::ValueId::new(required(key.value_id, work)?),
            direction: properties::decode_direction(key.direction)?,
            null_ordering: properties::decode_nulls(key.null_ordering)?,
        })
    })?;
    let labels = copy(&v.labels, work, |label, _| Ok(Box::from(label.as_str())))?;
    let pattern = copy(&v.pattern, work, |term, _| {
        use wire::row_pattern_term::Kind;
        Ok(match term.kind {
            Some(Kind::Label(label)) => RowPatternTerm::Label(RowPatternLabel::new(label)),
            Some(Kind::Mark(mark)) => match wire::RowPatternMark::try_from(mark) {
                Ok(wire::RowPatternMark::Empty) => RowPatternTerm::Empty,
                Ok(wire::RowPatternMark::PartitionStart) => RowPatternTerm::PartitionStart,
                Ok(wire::RowPatternMark::PartitionEnd) => RowPatternTerm::PartitionEnd,
                Ok(wire::RowPatternMark::Unspecified) | Err(_) => {
                    return Err(invalid("row pattern mark is unknown"));
                }
            },
            Some(Kind::Concatenation(count)) => RowPatternTerm::Concatenation(count),
            Some(Kind::Alternation(count)) => RowPatternTerm::Alternation(count),
            Some(Kind::Permutation(count)) => RowPatternTerm::Permutation(count),
            Some(Kind::Quantified(quantifier)) => {
                RowPatternTerm::Quantified(RowPatternQuantifier {
                    at_least: quantifier.at_least,
                    at_most: quantifier.at_most,
                    greedy: quantifier.greedy,
                })
            }
            Some(Kind::Excluded(wire::RowPatternExclusion {})) => RowPatternTerm::Excluded,
            None => return Err(invalid("row pattern term is absent")),
        })
    })?;
    let definitions = copy(&v.definitions, work, |definition, work| {
        Ok((
            RowPatternLabel::new(definition.label),
            RootOrdinal::new(required(definition.root_ordinal, work)?),
        ))
    })?;
    let skip = v
        .skip
        .as_ref()
        .ok_or_else(|| invalid("row pattern skip is absent"))?;
    let targets = copy(&skip.labels, work, |label, _| {
        Ok(RowPatternLabel::new(*label))
    })?;
    let skip = match wire::RowPatternSkipKind::try_from(skip.kind) {
        Ok(wire::RowPatternSkipKind::PastLastRow) if targets.is_empty() => {
            RowPatternSkip::PastLastRow
        }
        Ok(wire::RowPatternSkipKind::ToNextRow) if targets.is_empty() => RowPatternSkip::ToNextRow,
        Ok(wire::RowPatternSkipKind::ToFirst) => RowPatternSkip::ToFirst(boxed(targets, work)?),
        Ok(wire::RowPatternSkipKind::ToLast) => RowPatternSkip::ToLast(boxed(targets, work)?),
        Ok(_) | Err(_) => return Err(invalid("row pattern skip is unknown")),
    };
    let output = match wire::RowPatternOutput::try_from(v.output) {
        Ok(wire::RowPatternOutput::OneRow) => RowPatternOutput::OneRow,
        Ok(wire::RowPatternOutput::AllRows) => RowPatternOutput::AllRows,
        Ok(wire::RowPatternOutput::AllRowsShowEmpty) => RowPatternOutput::AllRowsShowEmpty,
        Ok(wire::RowPatternOutput::AllRowsWithUnmatched) => RowPatternOutput::AllRowsWithUnmatched,
        Ok(wire::RowPatternOutput::Unspecified) | Err(_) => {
            return Err(invalid("row pattern output is unknown"));
        }
    };
    let folds = copy(&v.folds, work, |fold, work| {
        let labels = copy(&fold.labels, work, |label, _| {
            Ok(RowPatternLabel::new(*label))
        })?;
        Ok(RowPatternFold {
            labels: boxed(labels, work)?,
            extent: match wire::RowPatternExtent::try_from(fold.extent) {
                Ok(wire::RowPatternExtent::Attempt) => RowPatternExtent::Attempt,
                Ok(wire::RowPatternExtent::Running) => RowPatternExtent::Running,
                Ok(wire::RowPatternExtent::Whole) => RowPatternExtent::Whole,
                Ok(wire::RowPatternExtent::Unspecified) | Err(_) => {
                    return Err(invalid("row pattern aggregate rows are unknown"));
                }
            },
        })
    })?;
    Ok(p::RowPatternSpec {
        partition_by: boxed(partition_by, work)?,
        order_by: boxed(order_by, work)?,
        labels: boxed(labels, work)?,
        pattern: RowPattern::try_new(boxed(pattern, work)?)
            .ok_or_else(|| invalid("row pattern steps do not form one pattern"))?,
        skip,
        output,
        reads: reads(&v.reads, work)?,
        definitions: boxed(definitions, work)?,
        measures: reads(&v.measures, work)?,
        rows: reads(&v.rows, work)?,
        calls,
        folds: boxed(folds, work)?,
    })
}
