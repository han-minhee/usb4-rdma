use crate::{Error, Result};

pub struct Pool<T> {
    slots: Vec<Slot<T>>,
    free: Vec<usize>,
    occupied: usize,
    exhausted_slots: usize,
}

struct Slot<T> {
    generation: u32,
    value: Option<T>,
}

impl<T> Pool<T> {
    pub fn new(capacity: usize) -> Self {
        assert!(capacity > 0 && capacity < u32::MAX as usize);
        Self {
            slots: (0..capacity)
                .map(|_| Slot {
                    generation: 0,
                    value: None,
                })
                .collect(),
            free: (0..capacity).rev().collect(),
            occupied: 0,
            exhausted_slots: 0,
        }
    }

    pub fn insert(&mut self, value: T) -> Result<u64> {
        while let Some(i) = self.free.pop() {
            let s = &mut self.slots[i];
            if s.value.is_none() && s.generation < u32::MAX {
                s.generation += 1;
                s.value = Some(value);
                self.occupied += 1;
                return Ok(((s.generation as u64) << 32) | (i as u64 + 1));
            }
        }
        Err(Error::Exhausted)
    }

    fn slot(&self, id: u64) -> Result<&Slot<T>> {
        let i = (id as u32).checked_sub(1).ok_or(Error::Stale)? as usize;
        let s = self.slots.get(i).ok_or(Error::Stale)?;
        if s.generation != (id >> 32) as u32 || s.value.is_none() {
            return Err(Error::Stale);
        }
        Ok(s)
    }

    fn slot_mut(&mut self, id: u64) -> Result<(usize, &mut Slot<T>)> {
        let i = (id as u32).checked_sub(1).ok_or(Error::Stale)? as usize;
        let s = self.slots.get_mut(i).ok_or(Error::Stale)?;
        if s.generation != (id >> 32) as u32 || s.value.is_none() {
            return Err(Error::Stale);
        }
        Ok((i, s))
    }

    pub fn get(&self, id: u64) -> Result<&T> {
        Ok(self.slot(id)?.value.as_ref().expect("occupied"))
    }

    pub fn get_mut(&mut self, id: u64) -> Result<&mut T> {
        Ok(self.slot_mut(id)?.1.value.as_mut().expect("occupied"))
    }

    pub fn remove(&mut self, id: u64) -> Result<T> {
        let (i, s) = self.slot_mut(id)?;
        let value = s.value.take().expect("occupied");
        let exhausted = s.generation == u32::MAX;
        self.occupied -= 1;
        if exhausted {
            self.exhausted_slots += 1;
        } else {
            self.free.push(i);
        }
        Ok(value)
    }

    /// Snapshot active generation handles into caller-owned bounded storage.
    pub fn active_ids(&self, out: &mut [u64]) -> usize {
        assert!(out.len() >= self.slots.len());
        let mut n = 0;
        for (i, slot) in self.slots.iter().enumerate() {
            if slot.value.is_some() {
                out[n] = ((slot.generation as u64) << 32) | (i as u64 + 1);
                n += 1;
            }
        }
        n
    }

    pub fn capacity(&self) -> usize {
        self.slots.len()
    }

    pub fn contains(&self, id: u64) -> bool {
        self.slot(id).is_ok()
    }

    pub fn available(&self) -> usize {
        self.slots.len() - self.occupied - self.exhausted_slots
    }

    pub fn is_empty(&self) -> bool {
        self.occupied == 0
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stale_and_full() {
        let mut p = Pool::new(1);
        let a = p.insert(7).unwrap();
        assert!(p.insert(8).is_err());
        assert_eq!(p.remove(a).unwrap(), 7);
        let b = p.insert(9).unwrap();
        assert_ne!(a, b);
        assert!(p.get(a).is_err());
    }

    #[test]
    fn free_list_reuses_and_tracks_available() {
        let mut p = Pool::new(3);
        let a = p.insert(1).unwrap();
        let b = p.insert(2).unwrap();
        let c = p.insert(3).unwrap();
        assert_eq!(p.available(), 0);
        assert!(p.insert(4).is_err());
        assert_eq!(p.remove(b).unwrap(), 2);
        assert_eq!(p.available(), 1);
        let d = p.insert(4).unwrap();
        assert_ne!(b, d);
        assert_eq!(p.available(), 0);
        assert_eq!(p.remove(a).unwrap(), 1);
        assert_eq!(p.remove(c).unwrap(), 3);
        assert_eq!(p.remove(d).unwrap(), 4);
        assert!(p.is_empty());
        assert_eq!(p.available(), 3);
    }
}
