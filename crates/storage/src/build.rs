// Copyright The Prometheus Authors
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Regroups the commit log by series.

use crate::log::{Segment, Table};

/// Number of samples per registry slot, for the series that have any.
pub(crate) struct SeriesCounts {
    /// Samples of each slot.
    by_slot: Vec<usize>,
    /// Slots that have samples.
    slots: Vec<u32>,
}

/// Samples in columns, grouped by series and in commit order within each series.
pub(crate) struct GroupedSamples {
    /// Number of samples of each series.
    pub(crate) lengths: Vec<usize>,
    pub(crate) timestamps: Vec<i64>,
    pub(crate) values: Vec<f64>,
}

impl SeriesCounts {
    pub(crate) fn new(table: &Table, num_slots: usize) -> Self {
        let mut by_slot = vec![0; num_slots];
        for &slot in table.segments().flat_map(Segment::series) {
            by_slot[slot as usize] += 1;
        }
        let with_samples = by_slot.iter().zip(0..).filter(|&(&count, _)| count > 0);
        let slots = with_samples.map(|(_, slot)| slot).collect();
        Self { by_slot, slots }
    }

    pub(crate) fn slots(&self) -> &[u32] {
        &self.slots
    }

    /// Copies each sample of `table` directly to its final position.
    ///
    /// `order` has the position in [`slots`](Self::slots) of every series, in output order.
    pub(crate) fn group(self, table: &Table, order: &[usize]) -> GroupedSamples {
        // Turn the count of each slot into the position of its next sample.
        let mut next = self.by_slot;
        let mut lengths = Vec::with_capacity(order.len());
        let mut total = 0;
        for &i in order {
            let next = &mut next[self.slots[i] as usize];
            lengths.push(*next);
            total += std::mem::replace(next, total);
        }

        let mut timestamps = vec![0; total];
        let mut values = vec![0.0; total];
        for segment in table.segments() {
            let samples = segment.timestamps().iter().zip(segment.values());
            for (&slot, (&timestamp, &value)) in segment.series().iter().zip(samples) {
                let next = &mut next[slot as usize];
                timestamps[*next] = timestamp;
                values[*next] = value;
                *next += 1;
            }
        }
        GroupedSamples {
            lengths,
            timestamps,
            values,
        }
    }
}
