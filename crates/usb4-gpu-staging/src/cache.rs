//! Bounded lazy-unpinning LRU registration cache for GPU/UMA memory regions.

use std::{
    collections::{HashMap, VecDeque},
    hash::Hash,
};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct CacheStats {
    pub hits: u64,
    pub misses: u64,
    pub evictions: u64,
}

/// Bounded LRU cache retaining pinned/registered buffers across repeated collective steps.
/// Entries stay pinned until displaced by capacity pressure, explicitly invalidated, or dropped.
pub struct RegistrationCache<K, V> {
    capacity: usize,
    entries: HashMap<K, V>,
    lru: VecDeque<K>,
    stats: CacheStats,
}

impl<K: Eq + Hash + Clone, V> RegistrationCache<K, V> {
    pub fn new(capacity: usize) -> Self {
        Self {
            capacity,
            entries: HashMap::with_capacity(capacity),
            lru: VecDeque::with_capacity(capacity),
            stats: CacheStats::default(),
        }
    }

    pub fn capacity(&self) -> usize {
        self.capacity
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    pub fn stats(&self) -> CacheStats {
        self.stats
    }

    fn touch(&mut self, key: &K) {
        if let Some(pos) = self.lru.iter().position(|k| k == key) {
            self.lru.remove(pos);
        }
        self.lru.push_back(key.clone());
    }

    pub fn get(&mut self, key: &K) -> Option<&V> {
        if self.entries.contains_key(key) {
            self.stats.hits += 1;
            self.touch(key);
            self.entries.get(key)
        } else {
            None
        }
    }

    pub fn get_or_insert_with<E>(
        &mut self,
        key: K,
        create: impl FnOnce() -> Result<V, E>,
    ) -> Result<&V, E> {
        if self.entries.contains_key(&key) {
            self.stats.hits += 1;
            self.touch(&key);
            return Ok(self.entries.get(&key).expect("key present"));
        }
        self.stats.misses += 1;
        let value = create()?;
        if self.capacity > 0 {
            if self.entries.len() >= self.capacity
                && let Some(oldest) = self.lru.pop_front()
                && self.entries.remove(&oldest).is_some()
            {
                self.stats.evictions += 1;
            }
            self.lru.push_back(key.clone());
            self.entries.insert(key.clone(), value);
            Ok(self.entries.get(&key).expect("inserted"))
        } else {
            // Zero-capacity cache cannot retain entries; return after creation is unsupported.
            unreachable!("capacity checked by caller or use capacity >= 1")
        }
    }

    pub fn invalidate(&mut self, key: &K) -> Option<V> {
        if let Some(pos) = self.lru.iter().position(|k| k == key) {
            self.lru.remove(pos);
        }
        self.entries.remove(key)
    }

    pub fn clear(&mut self) {
        self.lru.clear();
        self.entries.clear();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };

    struct TrackedPin(Arc<AtomicUsize>);
    impl Drop for TrackedPin {
        fn drop(&mut self) {
            self.0.fetch_sub(1, Ordering::Relaxed);
        }
    }

    #[test]
    fn lru_eviction_hits_misses_invalidation_and_drop_cleanup() {
        let live = Arc::new(AtomicUsize::new(0));
        let mut cache = RegistrationCache::new(2);

        let pin = |live: &Arc<AtomicUsize>| {
            live.fetch_add(1, Ordering::Relaxed);
            Ok::<_, ()>(TrackedPin(live.clone()))
        };

        cache
            .get_or_insert_with((1usize, 4096usize), || pin(&live))
            .unwrap();
        cache.get_or_insert_with((2, 4096), || pin(&live)).unwrap();
        assert_eq!(live.load(Ordering::Relaxed), 2);
        assert_eq!(cache.len(), 2);

        // Touch key 1 so key 2 becomes LRU.
        assert!(cache.get(&(1, 4096)).is_some());
        cache.get_or_insert_with((3, 4096), || pin(&live)).unwrap();
        assert_eq!(live.load(Ordering::Relaxed), 2);
        assert!(cache.get(&(2, 4096)).is_none());
        assert!(cache.get(&(1, 4096)).is_some());
        assert!(cache.get(&(3, 4096)).is_some());

        let stats = cache.stats();
        assert_eq!(stats.hits, 3);
        assert_eq!(stats.misses, 3);
        assert_eq!(stats.evictions, 1);

        assert!(cache.invalidate(&(1, 4096)).is_some());
        assert_eq!(live.load(Ordering::Relaxed), 1);
        drop(cache);
        assert_eq!(live.load(Ordering::Relaxed), 0);
    }
}
