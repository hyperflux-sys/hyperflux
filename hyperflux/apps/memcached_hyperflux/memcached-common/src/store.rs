use alloc::collections::VecDeque;
use alloc::vec;
use alloc::vec::Vec;

use crate::protocol::Status;

pub const HASHPOWER_DEFAULT: usize = 16;
pub const ITEM_LOCK_POWER_DEFAULT: usize = 12;
pub const SLAB_PAGE_BYTES: usize = 1024 * 1024;
pub const SLAB_ALIGN: usize = 8;
pub const SLAB_FACTOR_NUMERATOR: usize = 5;
pub const SLAB_FACTOR_DENOMINATOR: usize = 4;
pub const UPSTREAM_CHUNK_BYTES: usize = 48;
pub const ITEM_HEADER_BYTES: usize = 48;
pub const CAS_BYTES: usize = 8;
pub const CLIENT_FLAGS_BYTES: usize = 4;
pub const MIN_CHUNK_BYTES: usize = ITEM_HEADER_BYTES + UPSTREAM_CHUNK_BYTES;
pub const SLAB_CHUNK_SIZE_MAX: usize = SLAB_PAGE_BYTES / 2;
pub const ITEM_SIZE_MAX: usize = SLAB_PAGE_BYTES;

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
    chunk_ids: Vec<usize>,
    requested_bytes: usize,
}

#[derive(Debug, Clone)]
struct SlabClass {
    chunk_size: usize,
    chunks_per_page: usize,
    pages: usize,
    free_chunks: Vec<usize>,
    lru: VecDeque<usize>,
    live_items: usize,
    live_chunks: usize,
    requested_bytes: usize,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SlabClassStats {
    pub chunk_size: usize,
    pub chunks_per_page: usize,
    pub pages: usize,
    pub free_chunks: usize,
    pub live_items: usize,
    pub live_chunks: usize,
    pub requested_bytes: usize,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct StoreStats {
    pub gets: u64,
    pub sets: u64,
    pub deletes: u64,
    pub hits: u64,
    pub misses: u64,
    pub evictions: u64,
    pub curr_items: u64,
    pub total_items: u64,
}

#[derive(Debug, Clone)]
pub struct MemcacheStore {
    classes: Vec<SlabClass>,
    buckets: Vec<Vec<usize>>,
    items: Vec<Option<Item>>,
    free_item_ids: Vec<usize>,
    next_chunk_id: usize,
    allocated_bytes: usize,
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
            free_item_ids: Vec::new(),
            next_chunk_id: 1,
            allocated_bytes: 0,
            max_bytes,
            next_cas: 1,
            stats: StoreStats::default(),
        }
    }

    pub fn with_hashpower(max_bytes: usize, hashpower: usize) -> Self {
        let bucket_count = 1usize
            .checked_shl(hashpower.min(usize::BITS as usize - 1) as u32)
            .unwrap_or(1);
        Self::new(max_bytes, bucket_count)
    }

    pub fn used_bytes(&self) -> usize {
        self.classes
            .iter()
            .map(|class| class.live_chunks.saturating_mul(class.chunk_size))
            .sum()
    }

    pub fn allocated_bytes(&self) -> usize {
        self.allocated_bytes
    }

    pub fn max_bytes(&self) -> usize {
        self.max_bytes
    }

    pub fn bucket_count(&self) -> usize {
        self.buckets.len()
    }

    pub fn stats(&self) -> StoreStats {
        self.stats
    }

    pub fn class_stats(&self, class_id: usize) -> Option<SlabClassStats> {
        self.classes.get(class_id).map(|class| SlabClassStats {
            chunk_size: class.chunk_size,
            chunks_per_page: class.chunks_per_page,
            pages: class.pages,
            free_chunks: class.free_chunks.len(),
            live_items: class.live_items,
            live_chunks: class.live_chunks,
            requested_bytes: class.requested_bytes,
        })
    }

    pub fn class_for_item(&self, key_len: usize, value_len: usize) -> Option<usize> {
        self.class_for_total(item_total_bytes(key_len, value_len, 0)?)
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
        self.set_with_victim_lock(key, value, flags, expiration, hash, |_| true)
    }

    pub fn set_with_victim_lock<F>(
        &mut self,
        key: &[u8],
        value: &[u8],
        flags: u32,
        expiration: u32,
        hash: u32,
        mut try_lock_victim: F,
    ) -> Status
    where
        F: FnMut(u32) -> bool,
    {
        self.stats.sets += 1;
        if expiration != 0 {
            return Status::InvalidArguments;
        }
        let Some(total) = item_total_bytes(key.len(), value.len(), flags) else {
            return Status::ValueTooLarge;
        };
        if total > ITEM_SIZE_MAX {
            return Status::ValueTooLarge;
        }
        let Some(class_id) = self.class_for_total(total) else {
            return Status::ValueTooLarge;
        };
        let chunks_needed = chunks_for_total(total, self.classes[class_id].chunk_size);
        if self.classes[class_id].chunk_size > self.max_bytes && self.max_bytes < SLAB_PAGE_BYTES {
            return Status::OutOfMemory;
        }

        let bucket = self.bucket_index(hash);
        if let Some(existing) = self.find_in_bucket(bucket, key, hash) {
            self.unlink_bucket_id(bucket, existing);
            self.remove_item(existing, true);
        }

        let Some(chunk_ids) = self.allocate_chunks(class_id, chunks_needed, &mut try_lock_victim)
        else {
            return Status::OutOfMemory;
        };

        let id = self.alloc_item_id();
        self.next_cas = self.next_cas.wrapping_add(1).max(1);
        self.items[id] = Some(Item {
            key: key.to_vec(),
            value: value.to_vec(),
            flags,
            hash,
            class_id,
            chunk_ids,
            requested_bytes: total,
        });
        self.buckets[bucket].push(id);
        self.classes[class_id].lru.push_front(id);
        self.classes[class_id].live_items += 1;
        self.classes[class_id].live_chunks += chunks_needed;
        self.classes[class_id].requested_bytes += total;
        self.stats.curr_items += 1;
        self.stats.total_items += 1;
        Status::NoError
    }

    pub fn delete(&mut self, key: &[u8], hash: u32) -> Status {
        self.stats.deletes += 1;
        let bucket = self.bucket_index(hash);
        let Some(id) = self.find_in_bucket(bucket, key, hash) else {
            return Status::KeyNotFound;
        };
        self.unlink_bucket_id(bucket, id);
        self.remove_item(id, true);
        Status::NoError
    }

    fn class_for_total(&self, total: usize) -> Option<usize> {
        if total == 0 || total > ITEM_SIZE_MAX {
            return None;
        }
        self.classes
            .iter()
            .position(|class| total <= class.chunk_size)
            .or_else(|| self.classes.len().checked_sub(1))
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

    fn unlink_bucket_id(&mut self, bucket: usize, id: usize) -> bool {
        if let Some(pos) = self.buckets[bucket]
            .iter()
            .position(|&candidate| candidate == id)
        {
            self.buckets[bucket].swap_remove(pos);
            true
        } else {
            false
        }
    }

    fn remove_item(&mut self, id: usize, remove_lru: bool) {
        let Some(item) = self.items[id].take() else {
            return;
        };
        let class_id = item.class_id;
        if remove_lru {
            self.remove_from_lru(class_id, id);
        }
        let chunks = item.chunk_ids.len();
        let class = &mut self.classes[class_id];
        class.live_items = class.live_items.saturating_sub(1);
        class.live_chunks = class.live_chunks.saturating_sub(chunks);
        class.requested_bytes = class.requested_bytes.saturating_sub(item.requested_bytes);
        for chunk_id in item.chunk_ids {
            class.free_chunks.push(chunk_id);
        }
        self.stats.curr_items = self.stats.curr_items.saturating_sub(1);
        self.free_item_ids.push(id);
    }

    fn alloc_item_id(&mut self) -> usize {
        if let Some(id) = self.free_item_ids.pop() {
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

    fn allocate_chunks<F>(
        &mut self,
        class_id: usize,
        count: usize,
        try_lock_victim: &mut F,
    ) -> Option<Vec<usize>>
    where
        F: FnMut(u32) -> bool,
    {
        let mut out = Vec::with_capacity(count);
        while out.len() < count {
            if let Some(chunk_id) = self.pop_free_chunk(class_id) {
                out.push(chunk_id);
                continue;
            }
            if self.allocate_slab_page(class_id) {
                continue;
            }
            if self.evict_from_class_with(class_id, try_lock_victim) {
                continue;
            }
            for chunk_id in out.drain(..) {
                self.classes[class_id].free_chunks.push(chunk_id);
            }
            return None;
        }
        Some(out)
    }

    fn pop_free_chunk(&mut self, class_id: usize) -> Option<usize> {
        self.classes[class_id].free_chunks.pop()
    }

    fn allocate_slab_page(&mut self, class_id: usize) -> bool {
        if self.allocated_bytes.saturating_add(SLAB_PAGE_BYTES) > self.max_bytes {
            return false;
        }
        let chunks_per_page = self.classes[class_id].chunks_per_page;
        for _ in 0..chunks_per_page {
            let chunk_id = self.next_chunk_id;
            self.next_chunk_id = self.next_chunk_id.saturating_add(1);
            self.classes[class_id].free_chunks.push(chunk_id);
        }
        self.classes[class_id].pages += 1;
        self.allocated_bytes += SLAB_PAGE_BYTES;
        true
    }

    fn evict_from_class_with<F>(&mut self, class_id: usize, try_lock_victim: &mut F) -> bool
    where
        F: FnMut(u32) -> bool,
    {
        let mut skipped = Vec::new();
        let mut evicted = None;

        while let Some(id) = self.classes[class_id].lru.pop_back() {
            let Some(item) = self.items[id].as_ref() else {
                continue;
            };
            if !try_lock_victim(item.hash) {
                skipped.push(id);
                continue;
            }
            evicted = Some((id, item.hash));
            break;
        }

        for id in skipped.into_iter().rev() {
            self.classes[class_id].lru.push_back(id);
        }

        let Some((id, hash)) = evicted else {
            return false;
        };
        let bucket = self.bucket_index(hash);
        self.unlink_bucket_id(bucket, id);
        self.remove_item(id, false);
        self.stats.evictions += 1;
        true
    }
}

pub fn item_total_bytes(key_len: usize, value_len: usize, flags: u32) -> Option<usize> {
    ITEM_HEADER_BYTES
        .checked_add(CAS_BYTES)?
        .checked_add(key_len)?
        .checked_add(1)?
        .checked_add(if flags == 0 { 0 } else { CLIENT_FLAGS_BYTES })?
        .checked_add(value_len)
}

pub fn chunks_for_total(total: usize, chunk_size: usize) -> usize {
    total.div_ceil(chunk_size).max(1)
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
    loop {
        let aligned = align_up(size, SLAB_ALIGN);
        if aligned >= SLAB_CHUNK_SIZE_MAX {
            break;
        }
        classes.push(new_slab_class(aligned));
        if aligned >= SLAB_CHUNK_SIZE_MAX * SLAB_FACTOR_DENOMINATOR / SLAB_FACTOR_NUMERATOR {
            break;
        }
        size = aligned.saturating_mul(SLAB_FACTOR_NUMERATOR) / SLAB_FACTOR_DENOMINATOR;
    }
    if classes
        .last()
        .map(|class| class.chunk_size != SLAB_CHUNK_SIZE_MAX)
        .unwrap_or(true)
    {
        classes.push(new_slab_class(SLAB_CHUNK_SIZE_MAX));
    }
    classes
}

fn new_slab_class(chunk_size: usize) -> SlabClass {
    SlabClass {
        chunk_size,
        chunks_per_page: (SLAB_PAGE_BYTES / chunk_size).max(1),
        pages: 0,
        free_chunks: Vec::new(),
        lru: VecDeque::new(),
        live_items: 0,
        live_chunks: 0,
        requested_bytes: 0,
    }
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
    fn slab_classes_match_upstream_shape() {
        let store = MemcacheStore::new(64 * 1024 * 1024, 16);
        let sizes = store.slab_class_sizes();
        assert_eq!(&sizes[..6], &[96, 120, 152, 192, 240, 304]);
        assert_eq!(*sizes.last().unwrap(), SLAB_CHUNK_SIZE_MAX);
        for pair in sizes.windows(2) {
            assert!(pair[1] > pair[0]);
            assert_eq!(pair[1] % SLAB_ALIGN, 0);
        }
    }

    #[test]
    fn set_get_replace_delete() {
        let mut store = MemcacheStore::new(2 * SLAB_PAGE_BYTES, 64);
        let h = murmur3_32(b"k", 0);
        assert_eq!(store.set(b"k", b"v", 7, 0, h), Status::NoError);
        let got = store.get(b"k", h);
        assert_eq!(got.status, Status::NoError);
        assert_eq!(got.flags, 7);
        assert_eq!(got.value, b"v");
        let used_after_first = store.used_bytes();
        assert_eq!(store.set(b"k", b"vv", 8, 0, h), Status::NoError);
        assert_eq!(store.get(b"k", h).value, b"vv");
        assert_eq!(store.stats().curr_items, 1);
        assert_eq!(store.used_bytes(), used_after_first);
        assert_eq!(store.delete(b"k", h), Status::NoError);
        assert_eq!(store.get(b"k", h).status, Status::KeyNotFound);
        assert_eq!(store.stats().curr_items, 0);
    }

    #[test]
    fn rejects_nonzero_expiration() {
        let mut store = MemcacheStore::new(SLAB_PAGE_BYTES, 64);
        assert_eq!(
            store.set(b"k", b"v", 0, 1, murmur3_32(b"k", 0)),
            Status::InvalidArguments
        );
    }

    #[test]
    fn allocates_pages_and_reuses_freed_chunks() {
        let mut store = MemcacheStore::new(SLAB_PAGE_BYTES, 64);
        let h = murmur3_32(b"k", 0);
        assert_eq!(store.set(b"k", b"v", 0, 0, h), Status::NoError);
        let class_id = store.class_for_item(1, 1).unwrap();
        let before_delete = store.class_stats(class_id).unwrap();
        assert_eq!(before_delete.pages, 1);
        assert_eq!(before_delete.live_items, 1);
        assert_eq!(store.delete(b"k", h), Status::NoError);
        let after_delete = store.class_stats(class_id).unwrap();
        assert_eq!(after_delete.pages, 1);
        assert_eq!(after_delete.live_items, 0);
        assert_eq!(after_delete.free_chunks, before_delete.free_chunks + 1);
    }

    #[test]
    fn evicts_lru_item_from_class_when_page_limit_reached() {
        let mut store = MemcacheStore::new(SLAB_PAGE_BYTES, 64);
        let class_id = store.class_for_item(8, 1).unwrap();
        let chunks = store.class_stats(class_id).unwrap().chunks_per_page;
        for i in 0..chunks {
            let key = (i as u64).to_le_bytes();
            assert_eq!(
                store.set(&key, b"v", 0, 0, murmur3_32(&key, 0)),
                Status::NoError
            );
        }
        let first = 0u64.to_le_bytes();
        assert_eq!(
            store.get(&first, murmur3_32(&first, 0)).status,
            Status::NoError
        );
        let extra = b"zz";
        assert_eq!(
            store.set(extra, b"v", 0, 0, murmur3_32(extra, 0)),
            Status::NoError
        );
        assert_eq!(store.stats().evictions, 1);
        assert_eq!(store.stats().curr_items, chunks as u64);
        assert_eq!(
            store.get(&first, murmur3_32(&first, 0)).status,
            Status::NoError
        );
    }

    #[test]
    fn eviction_skips_locked_victims() {
        let mut store = MemcacheStore::new(SLAB_PAGE_BYTES, 64);
        let class_id = store.class_for_item(8, 1).unwrap();
        let chunks = store.class_stats(class_id).unwrap().chunks_per_page;
        let locked_key = 0u64.to_le_bytes();
        for i in 0..chunks {
            let key = if i == 0 {
                locked_key
            } else {
                (i as u64).to_le_bytes()
            };
            assert_eq!(
                store.set(&key, b"v", 0, 0, murmur3_32(&key, 0)),
                Status::NoError
            );
        }
        let locked_hash = murmur3_32(&locked_key, 0);
        let extra = b"ee";
        let status = store.set_with_victim_lock(extra, b"v", 0, 0, murmur3_32(extra, 0), |hash| {
            hash != locked_hash
        });
        assert_eq!(status, Status::NoError);
        assert_eq!(store.get(&locked_key, locked_hash).status, Status::NoError);
        assert_eq!(store.stats().evictions, 1);
    }

    #[test]
    fn accounts_large_items_as_multiple_chunks() {
        let mut store = MemcacheStore::new(4 * SLAB_PAGE_BYTES, 64);
        let value = vec![7u8; SLAB_CHUNK_SIZE_MAX + 1024];
        let hash = murmur3_32(b"large", 0);
        assert_eq!(store.set(b"large", &value, 0, 0, hash), Status::NoError);
        let class_id = store.class_for_item(b"large".len(), value.len()).unwrap();
        assert_eq!(store.class_stats(class_id).unwrap().live_chunks, 2);
        assert_eq!(store.get(b"large", hash).value.len(), value.len());
    }

    #[test]
    fn rejects_items_over_one_mib() {
        let mut store = MemcacheStore::new(4 * SLAB_PAGE_BYTES, 64);
        let value = vec![1u8; ITEM_SIZE_MAX + 1];
        assert_eq!(
            store.set(b"too-big", &value, 0, 0, murmur3_32(b"too-big", 0)),
            Status::ValueTooLarge
        );
    }
}
