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

//! Hard memory budgets.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

/// Counts bytes up to a limit, and optionally counts them in a shared parent budget as well.
///
/// Memory has to be reserved before allocating and released after freeing it. Whatever is left when
/// the budget is dropped goes back to the parent.
#[derive(Debug)]
pub(crate) struct Budget {
    max: usize,
    used: AtomicUsize,
    parent: Option<Arc<Budget>>,
}

/// Which limit a reservation would have exceeded.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Exceeded {
    Own,
    Parent,
}

impl Budget {
    pub(crate) fn new(max: usize, parent: Option<Arc<Budget>>) -> Self {
        Self {
            max,
            used: AtomicUsize::new(0),
            parent,
        }
    }

    /// Returns the reserved bytes, never more than the limit.
    pub(crate) fn used(&self) -> usize {
        self.used.load(Ordering::Relaxed)
    }

    pub(crate) fn reserve(&self, bytes: usize) -> Result<(), Exceeded> {
        // Adding first and undoing it on failure would let callers push each other over the limit.
        let add = |used: usize| used.checked_add(bytes).filter(|&used| used <= self.max);
        self.used
            .try_update(Ordering::Acquire, Ordering::Relaxed, add)
            .map_err(|_| Exceeded::Own)?;
        if let Some(parent) = &self.parent
            && parent.reserve(bytes).is_err()
        {
            self.used.fetch_sub(bytes, Ordering::Release);
            return Err(Exceeded::Parent);
        }
        Ok(())
    }

    pub(crate) fn release(&self, bytes: usize) {
        if let Some(parent) = &self.parent {
            parent.release(bytes);
        }
        self.used.fetch_sub(bytes, Ordering::Release);
    }
}

impl Drop for Budget {
    fn drop(&mut self) {
        if let Some(parent) = &self.parent {
            parent.release(*self.used.get_mut());
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn enforces_both_limits_and_returns_everything() {
        let parent = Arc::new(Budget::new(10, None));
        let a = Budget::new(8, Some(Arc::clone(&parent)));
        let b = Budget::new(8, Some(Arc::clone(&parent)));
        assert_eq!(a.reserve(9), Err(Exceeded::Own));
        assert_eq!(a.reserve(usize::MAX), Err(Exceeded::Own));
        a.reserve(8).unwrap();
        assert_eq!(b.reserve(3), Err(Exceeded::Parent));
        assert_eq!((a.used(), b.used(), parent.used()), (8, 0, 8));
        a.release(5);
        b.reserve(7).unwrap();
        assert_eq!(parent.used(), 10);
        drop(a);
        assert_eq!(parent.used(), 7);
        drop(b);
        assert_eq!(parent.used(), 0);
    }
}
