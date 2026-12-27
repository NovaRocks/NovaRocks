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

//! Publication ranges, retained prefixes and errors shared by Root and Exchange.

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct PublishedStreamRange {
    pub data_sequence: Option<u64>,
    pub end_sequence: Option<u64>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RetainedStreamSnapshot {
    pub produced_through: u64,
    pub offered_through: u64,
    pub consumed_through: u64,
    pub data_positions: usize,
    pub payload_bytes: usize,
    pub end_sequence: Option<u64>,
    pub sealed: bool,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum StreamError {
    MetadataArithmetic,
    MetadataBacking(novarocks_failure_types::SharedFailureCause),
    PublicationChanged,
    SequenceOverflow,
    ProducerEnded,
    Sealed,
    WantedZero,
    OfferGap,
    AcknowledgementBeyondOffered,
}

impl std::fmt::Display for StreamError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::MetadataArithmetic => "ordered stream metadata arithmetic overflowed",
            Self::MetadataBacking(cause) => return cause.fmt(f),
            Self::PublicationChanged => "ordered stream append no longer matches the prepared tail",
            Self::SequenceOverflow => "ordered stream sequence would overflow",
            Self::ProducerEnded => "ordered stream producer already published End",
            Self::Sealed => "ordered stream reads and publication are sealed",
            Self::WantedZero => "ordered stream wanted sequence must be positive",
            Self::OfferGap => "ordered stream offer would cross an unoffered gap",
            Self::AcknowledgementBeyondOffered => {
                "ordered stream acknowledgement exceeds the offered prefix"
            }
        })
    }
}
impl std::error::Error for StreamError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::MetadataBacking(cause) => Some(cause),
            _ => None,
        }
    }
}
impl novarocks_failure_types::FailureProjection for StreamError {
    fn failure_fact(&self) -> novarocks_failure_types::FailureFact {
        use novarocks_failure_types::*;
        let (class, code) = match self {
            Self::MetadataBacking(cause) => return cause.failure_fact(),
            Self::MetadataArithmetic => (FailureClass::Resource, 201),
            Self::PublicationChanged => (FailureClass::Invariant, 211),
            Self::SequenceOverflow => (FailureClass::Representation, 204),
            Self::ProducerEnded => (FailureClass::Control, 205),
            Self::Sealed => (FailureClass::Control, 206),
            Self::WantedZero => (FailureClass::Data, 207),
            Self::OfferGap => (FailureClass::Data, 208),
            Self::AcknowledgementBeyondOffered => (FailureClass::Data, 209),
        };
        let fact = FailureFact::new(
            class,
            FailureReason::new(domain::RESULT, std::num::NonZeroU16::new(code).unwrap()),
        );
        if matches!(self, Self::SequenceOverflow) {
            fact.with_representation(RepresentationFacts {
                boundary: RepresentationBoundary::MinimumUnit,
                layout: RepresentationLayout {
                    domain: domain::RESULT,
                    code: std::num::NonZeroU16::new(1002).unwrap(),
                },
                required: None,
                extent_limit: Some(u64::MAX),
                representable_prefix: None,
            })
        } else {
            fact
        }
    }
}
