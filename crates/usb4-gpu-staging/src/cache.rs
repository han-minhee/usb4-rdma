//! Bounded lazy-unpinning O(1) LRU registration cache for GPU/UMA memory regions.

use std::{collections::HashMap, hash::Hash};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct CacheStats {
    pub hits: u64,
    pub misses: u64,
    pub evictions: u64,
}

struct LruNode<K, V> {
    key: K,
    value: V,
    prev: Option<usize>,
    next: Option<usize>,
}

/// Bounded O(1) LRU cache retaining pinned/registered buffers across repeated collective steps.
/// Entries stay pinned until displaced by capacity pressure, explicitly invalidated, or dropped.
/// Capacity is clamped to at least 1.
pub struct RegistrationCache<K, V> {
    capacity: usize,
    index: HashMap<K, usize>,
    nodes: Vec<Option<LruNode<K, V>>>,
    free: Vec<usize>,
    head: Option<usize>,
    tail: Option<usize>,
    stats: CacheStats,
}

impl<K: Eq + Hash + Clone, V> RegistrationCache<K, V> {
    pub fn new(capacity: usize) -> Self {
        let capacity = capacity.max(1);
        Self {
            capacity,
            index: HashMap::with_capacity(capacity),
            nodes: Vec::with_capacity(capacity),
            free: Vec::with_capacity(capacity),
            head: None,
            tail: None,
            stats: CacheStats::default(),
        }
    }

    pub fn capacity(&self) -> usize {
        self.capacity
    }

    pub fn len(&self) -> usize {
        self.index.len()
    }

    pub fn is_empty(&self) -> bool {
        self.index.is_empty()
    }

    pub fn stats(&self) -> CacheStats {
        self.stats
    }

    fn detach(&mut self, idx: usize) {
        let (prev, next) = {
            let node = self.nodes[idx].as_mut().expect("live LRU node");
            (node.prev.take(), node.next.take())
        };
        match prev {
            Some(p) => {
                self.nodes[p].as_mut().expect("live prev node").next = next;
            }
            None => self.head = next,
        }
        match next {
            Some(n) => {
                self.nodes[n].as_mut().expect("live next node").prev = prev;
            }
            None => self.tail = prev,
        }
    }

    fn push_back(&mut self, idx: usize) {
        let old_tail = self.tail;
        {
            let node = self.nodes[idx].as_mut().expect("live LRU node");
            node.prev = old_tail;
            node.next = None;
        }
        match old_tail {
            Some(t) => {
                self.nodes[t].as_mut().expect("live tail node").next = Some(idx);
            }
            None => self.head = Some(idx),
        }
        self.tail = Some(idx);
    }

    fn move_to_back(&mut self, idx: usize) {
        if self.tail == Some(idx) {
            return;
        }
        self.detach(idx);
        self.push_back(idx);
    }

    fn remove_slot(&mut self, idx: usize) -> LruNode<K, V> {
        self.detach(idx);
        let node = self.nodes[idx].take().expect("live LRU node");
        self.free.push(idx);
        node
    }

    fn alloc_slot(&mut self, key: K, value: V) -> usize {
        let node = LruNode {
            key,
            value,
            prev: None,
            next: None,
        };
        let idx = if let Some(slot) = self.free.pop() {
            self.nodes[slot] = Some(node);
            slot
        } else {
            let slot = self.nodes.len();
            self.nodes.push(Some(node));
            slot
        };
        self.push_back(idx);
        idx
    }

    fn evict_lru(&mut self) -> Option<(K, V)> {
        let oldest = self.head?;
        let node = self.remove_slot(oldest);
        self.index.remove(&node.key);
        self.stats.evictions += 1;
        Some((node.key, node.value))
    }

    pub fn get(&mut self, key: &K) -> Option<&V> {
        let idx = *self.index.get(key)?;
        self.stats.hits += 1;
        self.move_to_back(idx);
        self.nodes[idx].as_ref().map(|n| &n.value)
    }

    pub fn get_or_insert_with<E>(
        &mut self,
        key: K,
        create: impl FnOnce() -> Result<V, E>,
    ) -> Result<&V, E> {
        if let Some(&idx) = self.index.get(&key) {
            self.stats.hits += 1;
            self.move_to_back(idx);
            return Ok(&self.nodes[idx].as_ref().expect("key present").value);
        }
        self.stats.misses += 1;
        if self.index.len() >= self.capacity {
            let _ = self.evict_lru();
        }
        let value = create()?;
        let idx = self.alloc_slot(key.clone(), value);
        self.index.insert(key, idx);
        Ok(&self.nodes[idx].as_ref().expect("inserted").value)
    }

    /// Insert or replace an entry, returning any replaced value or LRU-evicted `(key, value)`.
    pub fn put(&mut self, key: K, value: V) -> Option<(K, V)> {
        if let Some(&idx) = self.index.get(&key) {
            let previous = std::mem::replace(
                &mut self.nodes[idx].as_mut().expect("live LRU node").value,
                value,
            );
            self.move_to_back(idx);
            return Some((key, previous));
        }
        let evicted = if self.index.len() >= self.capacity {
            self.evict_lru()
        } else {
            None
        };
        let idx = self.alloc_slot(key.clone(), value);
        self.index.insert(key, idx);
        evicted
    }

    pub fn invalidate(&mut self, key: &K) -> Option<V> {
        let idx = self.index.remove(key)?;
        Some(self.remove_slot(idx).value)
    }

    pub fn take_all(&mut self) -> Vec<(K, V)> {
        self.index.clear();
        self.free.clear();
        self.head = None;
        self.tail = None;
        self.nodes
            .drain(..)
            .flatten()
            .map(|n| (n.key, n.value))
            .collect()
    }

    pub fn clear(&mut self) {
        self.index.clear();
        self.nodes.clear();
        self.free.clear();
        self.head = None;
        self.tail = None;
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

    #[test]
    fn zero_capacity_clamps_to_one_and_put_evicts_cleanly() {
        let mut cache = RegistrationCache::new(0);
        assert_eq!(cache.capacity(), 1);
        assert!(cache.put(1u64, 10u64).is_none());
        assert_eq!(cache.put(1u64, 11u64), Some((1u64, 10u64)));
        assert_eq!(cache.stats().evictions, 0);
        assert_eq!(cache.put(2u64, 20u64), Some((1u64, 11u64)));
        assert_eq!(cache.stats().evictions, 1);
        assert_eq!(cache.take_all(), vec![(2u64, 20u64)]);
        assert!(cache.is_empty());
    }

    #[test]
    fn get_or_insert_with_evicts_before_create_at_capacity() {
        let live = Arc::new(AtomicUsize::new(0));
        let mut cache = RegistrationCache::new(1);
        cache
            .get_or_insert_with(1u64, || {
                live.fetch_add(1, Ordering::Relaxed);
                Ok::<_, ()>(TrackedPin(live.clone()))
            })
            .unwrap();
        cache
            .get_or_insert_with(2u64, || {
                assert_eq!(live.load(Ordering::Relaxed), 0);
                live.fetch_add(1, Ordering::Relaxed);
                Ok::<_, ()>(TrackedPin(live.clone()))
            })
            .unwrap();
        assert_eq!(live.load(Ordering::Relaxed), 1);
        assert_eq!(cache.stats().evictions, 1);
    }
}
