use alloc::collections::VecDeque;
use alloc::vec;
use alloc::vec::Vec;

use crate::protocol::Status;

pub const SLAB_PAGE_BYTES: usize = 1024 * 1024;
pub const SLAB_ALIGN: usize = 8;
pub const SLAB_FACTOR: f64 = 1.25;
pub const MIN_CHUNK_BYTES: usize = 96;
pub const MAX_ITEM_BYTES: usize = 1024 * 1024;
const ITEM_OVERHEAD_BYTES: usize = 64;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GetResult {
    pub status: Status,
    pub flags: u32,
    pub value: Vec<u8>,
}

#[derive(Debug, Clone)]
struct Item {
    key: Vec<u8>,
    value: Vec<u8>,
    flags: u32,
    hash: u32,
    class_id: usize,
}

#[derive(Debug, Clone)]
struct SlabClass {
    chunk_size: usize,
    lru: VecDeque<usize>,
    live_items: usize,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct StoreStats {
    pub gets: u64,
    pub sets: u64,
    pub deletes: u64,
    pub hits: u64,
    pub misses: u64,
    pub evictions: u64,
}

#[derive(Debug, Clone)]
pub struct MemcacheStore {
    classes: Vec<SlabClass>,
    buckets: Vec<Vec<usize>>,
    items: Vec<Option<Item>>,
    free_ids: Vec<usize>,
    used_bytes: usize,
    max_bytes: usize,
    next_cas: u64,
    stats: StoreStats,
}

impl MemcacheStore {
    pub fn new(max_bytes: usize, bucket_count: usize) -> Self {
        let buckets = vec![Vec::new(); bucket_count.max(1)];
        Self {
            classes: build_slab_classes(),
            buckets,
            items: Vec::new(),
            free_ids: Vec::new(),
            used_bytes: 0,
            max_bytes,
            next_cas: 1,
            stats: StoreStats::default(),
        }
    }

    pub fn used_bytes(&self) -> usize {
        self.used_bytes
    }

    pub fn max_bytes(&self) -> usize {
        self.max_bytes
    }

    pub fn stats(&self) -> StoreStats {
        self.stats
    }

    pub fn class_for_item(&self, key_len: usize, value_len: usize) -> Option<usize> {
        let required = key_len
            .checked_add(value_len)?
            .checked_add(ITEM_OVERHEAD_BYTES)?;
        self.classes
            .iter()
            .position(|class| required <= class.chunk_size)
    }

    pub fn slab_class_sizes(&self) -> Vec<usize> {
        self.classes.iter().map(|c| c.chunk_size).collect()
    }

    pub fn get(&mut self, key: &[u8], hash: u32) -> GetResult {
        self.stats.gets += 1;
        let bucket = self.bucket_index(hash);
        let found = self.find_in_bucket(bucket, key, hash);
        let Some(id) = found else {
            self.stats.misses += 1;
            return GetResult {
                status: Status::KeyNotFound,
                flags: 0,
                value: Vec::new(),
            };
        };

        let (class_id, flags, value) = {
            let item = self.items[id].as_ref().expect("bucket points to live item");
            (item.class_id, item.flags, item.value.clone())
        };
        self.touch_lru(class_id, id);
        self.stats.hits += 1;
        GetResult {
            status: Status::NoError,
            flags,
            value,
        }
    }

    pub fn set(
        &mut self,
        key: &[u8],
        value: &[u8],
        flags: u32,
        expiration: u32,
        hash: u32,
    ) -> Status {
        self.stats.sets += 1;
        if expiration != 0 {
            return Status::InvalidArguments;
        }
        let Some(class_id) = self.class_for_item(key.len(), value.len()) else {
            return Status::ValueTooLarge;
        };
        let chunk_size = self.classes[class_id].chunk_size;
        if chunk_size > self.max_bytes {
            return Status::OutOfMemory;
        }

        let bucket = self.bucket_index(hash);
        if self.find_in_bucket(bucket, key, hash).is_some() {
            self.delete_existing(bucket, key, hash);
        }

        while self.used_bytes.saturating_add(chunk_size) > self.max_bytes {
            if !self.evict_from_class(class_id) {
                return Status::OutOfMemory;
            }
        }

        let id = self.alloc_item_id();
        self.next_cas = self.next_cas.wrapping_add(1).max(1);
        self.items[id] = Some(Item {
            key: key.to_vec(),
            value: value.to_vec(),
            flags,
            hash,
            class_id,
        });
        self.buckets[bucket].push(id);
        self.classes[class_id].lru.push_front(id);
        self.classes[class_id].live_items += 1;
        self.used_bytes += chunk_size;
        Status::NoError
    }

    pub fn delete(&mut self, key: &[u8], hash: u32) -> Status {
        self.stats.deletes += 1;
        let bucket = self.bucket_index(hash);
        if self.delete_existing(bucket, key, hash) {
            Status::NoError
        } else {
            Status::KeyNotFound
        }
    }

    fn bucket_index(&self, hash: u32) -> usize {
        hash as usize % self.buckets.len()
    }

    fn find_in_bucket(&self, bucket: usize, key: &[u8], hash: u32) -> Option<usize> {
        self.buckets[bucket].iter().copied().find(|&id| {
            self.items[id]
                .as_ref()
                .map(|item| item.hash == hash && item.key == key)
                .unwrap_or(false)
        })
    }

    fn delete_existing(&mut self, bucket: usize, key: &[u8], hash: u32) -> bool {
        let Some(pos) = self.buckets[bucket].iter().position(|&id| {
            self.items[id]
                .as_ref()
                .map(|item| item.hash == hash && item.key == key)
                .unwrap_or(false)
        }) else {
            return false;
        };
        let id = self.buckets[bucket].swap_remove(pos);
        self.remove_item(id);
        true
    }

    fn remove_item(&mut self, id: usize) {
        let Some(item) = self.items[id].take() else {
            return;
        };
        let class_id = item.class_id;
        self.remove_from_lru(class_id, id);
        self.classes[class_id].live_items = self.classes[class_id].live_items.saturating_sub(1);
        self.used_bytes = self
            .used_bytes
            .saturating_sub(self.classes[class_id].chunk_size);
        self.free_ids.push(id);
    }

    fn alloc_item_id(&mut self) -> usize {
        if let Some(id) = self.free_ids.pop() {
            id
        } else {
            let id = self.items.len();
            self.items.push(None);
            id
        }
    }

    fn touch_lru(&mut self, class_id: usize, id: usize) {
        self.remove_from_lru(class_id, id);
        self.classes[class_id].lru.push_front(id);
    }

    fn remove_from_lru(&mut self, class_id: usize, id: usize) {
        if let Some(pos) = self.classes[class_id]
            .lru
            .iter()
            .position(|&candidate| candidate == id)
        {
            self.classes[class_id].lru.remove(pos);
        }
    }

    fn evict_from_class(&mut self, class_id: usize) -> bool {
        while let Some(id) = self.classes[class_id].lru.pop_back() {
            let Some(item) = self.items[id].as_ref() else {
                continue;
            };
            let bucket = self.bucket_index(item.hash);
            if let Some(pos) = self.buckets[bucket]
                .iter()
                .position(|&candidate| candidate == id)
            {
                self.buckets[bucket].swap_remove(pos);
            }
            self.remove_item(id);
            self.stats.evictions += 1;
            return true;
        }
        false
    }
}

pub fn murmur3_32(data: &[u8], seed: u32) -> u32 {
    let c1: u32 = 0xcc9e2d51;
    let c2: u32 = 0x1b873593;
    let mut h1 = seed;

    let mut chunks = data.chunks_exact(4);
    for chunk in &mut chunks {
        let mut k1 = u32::from_le_bytes([chunk[0], chunk[1], chunk[2], chunk[3]]);
        k1 = k1.wrapping_mul(c1);
        k1 = k1.rotate_left(15);
        k1 = k1.wrapping_mul(c2);

        h1 ^= k1;
        h1 = h1.rotate_left(13);
        h1 = h1.wrapping_mul(5).wrapping_add(0xe6546b64);
    }

    let tail = chunks.remainder();
    let mut k1 = 0u32;
    match tail.len() {
        3 => {
            k1 ^= (tail[2] as u32) << 16;
            k1 ^= (tail[1] as u32) << 8;
            k1 ^= tail[0] as u32;
        }
        2 => {
            k1 ^= (tail[1] as u32) << 8;
            k1 ^= tail[0] as u32;
        }
        1 => {
            k1 ^= tail[0] as u32;
        }
        _ => {}
    }
    if !tail.is_empty() {
        k1 = k1.wrapping_mul(c1);
        k1 = k1.rotate_left(15);
        k1 = k1.wrapping_mul(c2);
        h1 ^= k1;
    }

    h1 ^= data.len() as u32;
    fmix32(h1)
}

fn fmix32(mut h: u32) -> u32 {
    h ^= h >> 16;
    h = h.wrapping_mul(0x85ebca6b);
    h ^= h >> 13;
    h = h.wrapping_mul(0xc2b2ae35);
    h ^= h >> 16;
    h
}

fn build_slab_classes() -> Vec<SlabClass> {
    let mut classes = Vec::new();
    let mut size = MIN_CHUNK_BYTES;
    while size <= MAX_ITEM_BYTES {
        classes.push(SlabClass {
            chunk_size: align_up(size, SLAB_ALIGN),
            lru: VecDeque::new(),
            live_items: 0,
        });
        let next = size.saturating_mul(5).saturating_add(3) / 4;
        let next = align_up(next.max(size + SLAB_ALIGN), SLAB_ALIGN);
        size = next;
    }
    if classes
        .last()
        .map(|class| class.chunk_size < MAX_ITEM_BYTES)
        .unwrap_or(true)
    {
        classes.push(SlabClass {
            chunk_size: MAX_ITEM_BYTES,
            lru: VecDeque::new(),
            live_items: 0,
        });
    }
    classes
}

fn align_up(value: usize, align: usize) -> usize {
    (value + align - 1) & !(align - 1)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn murmur3_known_vector() {
        assert_eq!(murmur3_32(b"", 0), 0);
        assert_eq!(murmur3_32(b"hello", 0), 613153351);
    }

    #[test]
    fn slab_classes_are_monotonic() {
        let store = MemcacheStore::new(1024 * 1024, 16);
        let sizes = store.slab_class_sizes();
        assert!(sizes[0] >= MIN_CHUNK_BYTES);
        for pair in sizes.windows(2) {
            assert!(pair[1] > pair[0]);
            assert_eq!(pair[1] % SLAB_ALIGN, 0);
        }
    }

    #[test]
    fn set_get_replace_delete() {
        let mut store = MemcacheStore::new(1024 * 1024, 64);
        let h = murmur3_32(b"k", 0);
        assert_eq!(store.set(b"k", b"v", 7, 0, h), Status::NoError);
        let got = store.get(b"k", h);
        assert_eq!(got.status, Status::NoError);
        assert_eq!(got.flags, 7);
        assert_eq!(got.value, b"v");
        assert_eq!(store.set(b"k", b"vv", 8, 0, h), Status::NoError);
        assert_eq!(store.get(b"k", h).value, b"vv");
        assert_eq!(store.delete(b"k", h), Status::NoError);
        assert_eq!(store.get(b"k", h).status, Status::KeyNotFound);
    }

    #[test]
    fn rejects_nonzero_expiration() {
        let mut store = MemcacheStore::new(1024 * 1024, 64);
        assert_eq!(
            store.set(b"k", b"v", 0, 1, murmur3_32(b"k", 0)),
            Status::InvalidArguments
        );
    }

    #[test]
    fn evicts_lru_item() {
        let mut store = MemcacheStore::new(128, 16);
        let h1 = murmur3_32(b"k1", 0);
        let h2 = murmur3_32(b"k2", 0);
        assert_eq!(store.set(b"k1", b"v1", 0, 0, h1), Status::NoError);
        assert_eq!(store.set(b"k2", b"v2", 0, 0, h2), Status::NoError);
        assert_eq!(store.get(b"k1", h1).status, Status::KeyNotFound);
        assert_eq!(store.get(b"k2", h2).status, Status::NoError);
        assert_eq!(store.stats().evictions, 1);
    }
}
