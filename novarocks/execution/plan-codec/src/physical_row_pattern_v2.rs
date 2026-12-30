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

//! RowPattern payload within the original node projection and admission.

use super::{Error, Model, add, boxed, bytes, invalid, p, properties, required, reserve, wire};
use novarocks_scalar_types::{
    CompileCheckpoints, RowPattern, RowPatternLabel, RowPatternNavigation, RowPatternOutput,
    RowPatternQuantifier, RowPatternRead, RowPatternSkip, RowPatternSource, RowPatternTerm,
};

type Read = RowPatternRead<p::ValueId, p::ValueId>;

fn sum(counts: impl IntoIterator<Item = Result<usize, Error>>) -> Result<usize, Error> {
    counts
        .into_iter()
        .try_fold(0, |total, count| add(total, count?))
}

pub(super) fn physical_shape(spec: &p::RowPatternSpec) -> Result<(usize, usize), Error> {
    let reads = || spec.reads.iter().chain(&spec.measures);
    let items = sum([
        spec.partition_by.len(),
        spec.order_by.len(),
        spec.labels.len(),
        spec.pattern.terms().len(),
        spec.skip.labels().len(),
        reads().count(),
        spec.definitions.len(),
    ]
    .into_iter()
    .map(Ok)
    .chain(reads().map(|read| Ok(read.navigation.labels.len()))))?;
    let backing = sum([
        bytes::<p::ValueId>(spec.partition_by.len()),
        bytes::<p::OrderingKey>(spec.order_by.len()),
        bytes::<Box<str>>(spec.labels.len()),
        bytes::<RowPatternTerm>(spec.pattern.terms().len()),
        bytes::<RowPatternLabel>(spec.skip.labels().len()),
        bytes::<Read>(reads().count()),
        bytes::<(RowPatternLabel, novarocks_expression_types::RootOrdinal)>(spec.definitions.len()),
    ]
    .into_iter()
    .chain(spec.labels.iter().map(|label| Ok(label.len())))
    .chain(reads().map(|read| bytes::<RowPatternLabel>(read.navigation.labels.len()))))?;
    Ok((items, backing))
}

pub(super) fn wire_shape(v: &wire::RowPatternNode) -> Result<(usize, usize), Error> {
    let reads = || v.reads.iter().chain(&v.measures);
    let skip = v.skip.as_ref().map(|skip| &skip.labels);
    let items = sum([
        v.partition_by_value_ids.len(),
        v.order_by.len(),
        v.labels.len(),
        v.pattern.len(),
        skip.map_or(0, Vec::len),
        reads().count(),
        v.definitions.len(),
    ]
    .into_iter()
    .map(Ok)
    .chain(reads().map(|read| Ok(read.labels.len()))))?;
    let backing = sum([
        bytes::<u32>(v.partition_by_value_ids.capacity()),
        bytes::<wire::OrderingKey>(v.order_by.capacity()),
        bytes::<String>(v.labels.capacity()),
        bytes::<wire::RowPatternTerm>(v.pattern.capacity()),
        bytes::<u32>(skip.map_or(0, Vec::capacity)),
        bytes::<wire::RowPatternRead>(v.reads.capacity()),
        bytes::<wire::RowPatternRead>(v.measures.capacity()),
        bytes::<wire::RowPatternDefinition>(v.definitions.capacity()),
    ]
    .into_iter()
    .chain(v.labels.iter().map(|label| Ok(label.capacity())))
    .chain(reads().map(|read| bytes::<u32>(read.labels.capacity()))))?;
    Ok((items, backing))
}

/// Returns the expression references of the conditions.
pub(super) fn model_encode(spec: &p::RowPatternSpec, model: &mut Model) -> Result<usize, Error> {
    let reads = add(spec.reads.len(), spec.measures.len())?;
    model.refs = sum([
        Ok(model.refs),
        Ok(spec.partition_by.len()),
        Ok(spec.order_by.len()),
        add(reads, reads),
    ])?;
    model.request::<u32>(spec.partition_by.len(), 1)?;
    model.request::<wire::OrderingKey>(spec.order_by.len(), 1)?;
    model.request::<String>(spec.labels.len(), 1)?;
    for label in &spec.labels {
        model.request::<u8>(label.len(), 1)?;
    }
    model.request::<wire::RowPatternTerm>(spec.pattern.terms().len(), 1)?;
    model.request::<u32>(spec.skip.labels().len(), 1)?;
    for reads in [&spec.reads, &spec.measures] {
        model.request::<wire::RowPatternRead>(reads.len(), 1)?;
        for read in reads {
            model.request::<u32>(read.navigation.labels.len(), 1)?;
        }
    }
    model.request::<wire::RowPatternDefinition>(spec.definitions.len(), 1)?;
    Ok(spec.definitions.len())
}

pub(super) fn model_decode(v: &wire::RowPatternNode, model: &mut Model) -> Result<usize, Error> {
    let reads = add(v.reads.len(), v.measures.len())?;
    model.refs = sum([
        Ok(model.refs),
        Ok(v.partition_by_value_ids.len()),
        Ok(v.order_by.len()),
        add(reads, reads),
    ])?;
    model.request::<p::ValueId>(v.partition_by_value_ids.len(), 2)?;
    model.request::<p::OrderingKey>(v.order_by.len(), 2)?;
    model.request::<Box<str>>(v.labels.len(), 2)?;
    for label in &v.labels {
        model.request::<u8>(label.len(), 1)?;
    }
    model.request::<RowPatternTerm>(v.pattern.len(), 2)?;
    model.request::<RowPatternLabel>(v.skip.as_ref().map_or(0, |skip| skip.labels.len()), 2)?;
    for reads in [&v.reads, &v.measures] {
        model.request::<Read>(reads.len(), 2)?;
        for read in reads {
            model.request::<RowPatternLabel>(read.labels.len(), 2)?;
        }
    }
    model.request::<(RowPatternLabel, novarocks_expression_types::RootOrdinal)>(
        v.definitions.len(),
        2,
    )?;
    Ok(v.definitions.len())
}

pub(super) fn physical_references(
    spec: &p::RowPatternSpec,
) -> impl Iterator<Item = p::ValueId> + '_ {
    spec.partition_by
        .iter()
        .copied()
        .chain(spec.order_by.iter().map(|key| key.value))
        .chain(
            spec.reads
                .iter()
                .chain(&spec.measures)
                .flat_map(|read| read.source.input().into_iter().chain([read.output])),
        )
}

pub(super) fn wire_references(v: &wire::RowPatternNode) -> impl Iterator<Item = Option<u32>> + '_ {
    v.partition_by_value_ids
        .iter()
        .map(|id| Some(*id))
        .chain(v.order_by.iter().map(|key| key.value_id))
        .chain(v.reads.iter().chain(&v.measures).flat_map(|read| {
            let source = match read.source {
                Some(wire::row_pattern_read::Source::SourceValueId(id)) => Some(Some(id)),
                Some(wire::row_pattern_read::Source::MatchValue(_)) => None,
                None => Some(None),
            };
            source.into_iter().chain([read.output_value_id])
        }))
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
    })
}

pub(super) fn emit_physical(
    v: &wire::RowPatternNode,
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
            novarocks_expression_types::RootOrdinal::new(required(definition.root_ordinal, work)?),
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
    })
}
