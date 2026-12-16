//! A small counting bloom filter used as the crawler's in-memory seen-set
//! pre-check. SQLite remains the authoritative seen-set, so restarts never
//! refetch known hashes; bloom false positives only skip a small share of
//! sampled hashes until the filter is rebuilt/cleared by a restart.

/// Counting bloom filter over 20-byte BitTorrent info hashes.
#[derive(Debug, Clone)]
pub struct CountingBloomFilter {
    counters: Vec<u8>,
    hashes: u8,
    inserted: usize,
    saturated: usize,
}

impl CountingBloomFilter {
    /// Size for `expected_items` at approximately `false_positive_rate`.
    pub fn new(expected_items: usize, false_positive_rate: f64) -> Self {
        let n = expected_items.max(1) as f64;
        let p = false_positive_rate.clamp(1e-9, 0.5);
        let bits = (-(n * p.ln()) / (2.0_f64.ln().powi(2))).ceil().clamp(64.0, 1.0e8) as usize;
        let hashes = (((bits as f64 / n) * 2.0_f64.ln()).round() as u8).clamp(1, 12);
        Self { counters: vec![0; bits], hashes, inserted: 0, saturated: 0 }
    }

    pub fn bit_len(&self) -> usize {
        self.counters.len()
    }

    pub fn hash_count(&self) -> u8 {
        self.hashes
    }

    pub fn inserted(&self) -> usize {
        self.inserted
    }

    fn indexes(&self, item: &[u8; 20]) -> impl Iterator<Item = usize> + '_ {
        let mut state = 0xcbf2_9ce4_8422_2325_u64;
        for byte in item {
            state ^= u64::from(*byte);
            state = state.wrapping_mul(0x100_0000_01b3);
        }
        let h1 = splitmix64(state);
        let h2 = splitmix64(h1 ^ 0x9e37_79b9_7f4a_7c15) | 1;
        let len = self.counters.len();
        (0..self.hashes).map(move |i| (h1.wrapping_add(u64::from(i).wrapping_mul(h2)) % len as u64) as usize)
    }

    pub fn contains(&self, item: &[u8; 20]) -> bool {
        self.indexes(item).all(|index| self.counters[index] > 0)
    }

    /// Records an item. Returns `true` when it was absent before and counters
    /// were incremented, `false` when it was already present (or a false
    /// positive). Saturated counters are tracked so callers/tests can see them.
    pub fn insert(&mut self, item: &[u8; 20]) -> bool {
        if self.contains(item) {
            return false;
        }
        let indexes: Vec<usize> = self.indexes(item).collect();
        for index in indexes {
            let counter = &mut self.counters[index];
            if *counter == u8::MAX {
                self.saturated += 1;
            } else {
                *counter += 1;
            }
        }
        self.inserted += 1;
        true
    }

    pub fn saturated(&self) -> usize {
        self.saturated
    }
}

fn splitmix64(mut x: u64) -> u64 {
    x = x.wrapping_add(0x9e37_79b9_7f4a_7c15);
    x = (x ^ (x >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    x ^ (x >> 31)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn inserts_and_rejects_duplicates_without_false_negatives() {
        let mut bloom = CountingBloomFilter::new(1_000, 0.01);
        let hashes: Vec<[u8; 20]> = (0..500u32)
            .map(|i| {
                let mut hash = [0u8; 20];
                hash[..4].copy_from_slice(&i.to_le_bytes());
                hash[19] = 0x5a;
                hash
            })
            .collect();
        for hash in &hashes {
            assert!(!bloom.contains(hash), "fresh item must be absent");
            assert!(bloom.insert(hash), "first insert returns true");
            assert!(bloom.contains(hash), "no false negatives");
            assert!(!bloom.insert(hash), "duplicate returns false");
        }
        assert_eq!(bloom.inserted(), 500);
        assert!(bloom.bit_len() >= 64 && bloom.hash_count() >= 1);
        assert_eq!(bloom.saturated(), 0);
    }

    #[test]
    fn bounds_parameters_for_extreme_inputs() {
        let tiny = CountingBloomFilter::new(0, 0.0);
        assert!(tiny.bit_len() >= 64);
        assert!(tiny.hash_count() <= 12);
        let huge = CountingBloomFilter::new(usize::MAX, 99.0);
        assert!(huge.bit_len() <= 100_000_000);
    }
}
