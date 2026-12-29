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

//! TABLESAMPLE SYSTEM keeps or drops each split as a whole.

use novarocks_connector_api::connector::read_stack::ConnectorSplitBatch;

type Draw = Box<dyn FnMut() -> f64 + Send>;

/// The samples of one scan, applied to its splits as they are enumerated.
///
/// The scheduler sees only the splits that were kept, so sending one again
/// repeats no choice.
// Design: ADR-0440 (docs/adr/ADR-0440-sample-data-splits-before-assignment.md)
pub struct SplitSampling {
    ratios: Box<[f64]>,
    draw: Draw,
}

impl Default for SplitSampling {
    fn default() -> Self {
        Self::random(Box::default())
    }
}

impl SplitSampling {
    pub fn random(ratios: Box<[f64]>) -> Self {
        Self::new(ratios, rand::random)
    }

    /// `draw` returns values from 0, inclusive, to 1, exclusive.
    pub fn new(ratios: Box<[f64]>, draw: impl FnMut() -> f64 + Send + 'static) -> Self {
        Self {
            ratios,
            draw: Box::new(draw),
        }
    }

    /// Keeps the splits that every sample chooses, from the inside out. A
    /// batch that loses all of its splits does not end the enumeration.
    pub fn choose<S>(&mut self, batch: ConnectorSplitBatch<S>) -> ConnectorSplitBatch<S> {
        if self.ratios.is_empty() {
            return batch;
        }
        let last = batch.no_more_splits();
        let mut splits = batch.into_splits();
        splits.retain(|_| self.ratios.iter().all(|ratio| (self.draw)() < *ratio));
        ConnectorSplitBatch::new(splits, last)
    }
}
