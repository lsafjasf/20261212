use std::io;
use std::ops::Range;

#[derive(Default)]
pub(crate) struct DirtyState {
    banks: Vec<Vec<Range<usize>>>,
    pages: usize,
    max_pages_seen: usize,
    next_bank: usize,
}

impl DirtyState {
    pub(crate) fn new(bank_count: usize) -> Self {
        Self {
            banks: (0..bank_count).map(|_| Vec::new()).collect(),
            pages: 0,
            max_pages_seen: 0,
            next_bank: 0,
        }
    }

    pub(crate) fn dirty_pages(&self) -> usize {
        self.pages
    }

    pub(crate) fn max_pages_seen(&self) -> usize {
        self.max_pages_seen
    }

    pub(crate) fn uncovered_pages(&self, bank: usize, start: usize, end: usize) -> usize {
        if start >= end {
            return 0;
        }
        let mut covered = 0usize;
        for range in &self.banks[bank] {
            if range.end <= start {
                continue;
            }
            if range.start >= end {
                break;
            }
            covered += range.end.min(end) - range.start.max(start);
        }
        (end - start).saturating_sub(covered)
    }

    pub(crate) fn insert(&mut self, bank: usize, start: usize, end: usize) {
        if start >= end {
            return;
        }

        let ranges = &mut self.banks[bank];
        let old = std::mem::take(ranges);
        let mut merged = Vec::with_capacity(old.len() + 1);
        let mut start = start;
        let mut end = end;
        for range in old {
            if range.end < start || range.start > end {
                merged.push(range);
            } else {
                start = start.min(range.start);
                end = end.max(range.end);
            }
        }
        merged.push(start..end);
        merged.sort_unstable_by_key(|range| range.start);
        *ranges = merged;

        self.pages = self
            .banks
            .iter()
            .flat_map(|ranges| ranges.iter())
            .map(|range| range.end - range.start)
            .sum();
        self.max_pages_seen = self.max_pages_seen.max(self.pages);
    }

    /// Flushes at most `budget` pages and removes each range only after a
    /// successful synchronous `msync`.
    pub(crate) fn clean_batch<F>(&mut self, budget: usize, mut sync: F) -> io::Result<usize>
    where
        F: FnMut(usize, usize, usize) -> io::Result<()>,
    {
        let mut left = budget;
        let mut cleaned = 0;

        for step in 0..self.banks.len() {
            let bank = (self.next_bank + step) % self.banks.len();
            let ranges = &mut self.banks[bank];
            while left > 0 && !ranges.is_empty() {
                let start = ranges[0].start;
                let end = ranges[0].end;
                let count = left.min(end - start);
                sync(bank, start, count)?;

                if count == end - start {
                    ranges.remove(0);
                } else {
                    ranges[0].start += count;
                }
                self.pages -= count;
                left -= count;
                cleaned += count;
            }
            if left == 0 {
                self.next_bank = (bank + 1) % self.banks.len();
                break;
            }
        }
        if left > 0 {
            self.next_bank = 0;
        }
        Ok(cleaned)
    }
}

#[cfg(test)]
mod tests {
    use super::DirtyState;

    #[test]
    fn ranges_merge_and_clean_in_page_order() {
        let mut state = DirtyState::new(2);
        state.insert(0, 4, 8);
        state.insert(0, 2, 5);
        assert_eq!(state.dirty_pages(), 6);
        assert_eq!(state.uncovered_pages(0, 0, 10), 4);

        let mut synced = Vec::new();
        let cleaned = state
            .clean_batch(3, |bank, start, count| {
                synced.push((bank, start, count));
                Ok(())
            })
            .unwrap();
        assert_eq!(cleaned, 3);
        assert_eq!(synced, vec![(0, 2, 3)]);
        assert_eq!(state.dirty_pages(), 3);
    }
}
