use alloc::sync::Arc;
use alloc::vec::Vec;
use core::sync::atomic::{AtomicU64, Ordering};

use memcached_common::protocol::Status;

use crate::{Platform, StoreMutex};

// Item and slab sizes follow upstream memcached.
const SLAB_PAGE_BYTES: usize = 1024 * 1024;
const SLAB_ALIGN: usize = 8;
const SLAB_FACTOR_NUMERATOR: usize = 5;
const SLAB_FACTOR_DENOMINATOR: usize = 4;
const UPSTREAM_CHUNK_BYTES: usize = 48;
const ITEM_HEADER_BYTES: usize = 48;
const CAS_BYTES: usize = 8;
const CLIENT_FLAGS_BYTES: usize = 4;
const MIN_CHUNK_BYTES: usize = ITEM_HEADER_BYTES + UPSTREAM_CHUNK_BYTES;
const SLAB_CHUNK_SIZE_MAX: usize = SLAB_PAGE_BYTES / 2;
pub(crate) const ITEM_SIZE_MAX: usize = SLAB_PAGE_BYTES;

pub enum StoreGet {
    Hit { flags: u32, value: Arc<[u8]> },
    Miss,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct ItemRef {
    stripe: usize,
    slot: usize,
    generation: u32,
}

#[derive(Debug, Clone)]
struct ItemRecord {
    key: Vec<u8>,
    value: Arc<[u8]>,
    flags: u32,
    hash: u32,
    class_id: usize,
    chunk_ids: Vec<usize>,
    lru_node: usize,
    requested_bytes: usize,
    fetched: bool,
    active: bool,
}

#[derive(Debug, Clone)]
struct ItemSlot {
    generation: u32,
    item: Option<ItemRecord>,
}

#[derive(Debug)]
struct HashStripe {
    stripe_id: usize,
    local_bucket_shift: usize,
    local_bucket_mask: usize,
    buckets: Vec<Vec<ItemRef>>,
    slots: Vec<ItemSlot>,
    free_slots: Vec<usize>,
}

#[derive(Debug)]
struct LruClass {
    head: Option<usize>,
    tail: Option<usize>,
    nodes: Vec<LruNode>,
    free_nodes: Vec<usize>,
    live_items: usize,
    live_chunks: usize,
    requested_bytes: usize,
}

#[derive(Debug, Clone, Copy)]
struct LruNode {
    item_ref: ItemRef,
    prev: Option<usize>,
    next: Option<usize>,
    live: bool,
}

#[derive(Debug, Clone)]
struct SlabClassAlloc {
    chunk_size: usize,
    chunks_per_page: usize,
    pages: usize,
    free_chunks: Vec<usize>,
}

#[derive(Debug)]
struct SlabAllocator {
    classes: Vec<SlabClassAlloc>,
    allocated_bytes: usize,
    max_bytes: usize,
    next_chunk_id: usize,
}

#[derive(Debug, Default)]
struct StoreCounters {
    gets: AtomicU64,
    sets: AtomicU64,
    deletes: AtomicU64,
    hits: AtomicU64,
    misses: AtomicU64,
    evictions: AtomicU64,
    curr_items: AtomicU64,
    total_items: AtomicU64,
}

/// The item store. A thread takes locks in this order: the stripe of its own key,
/// one LRU list, then the slab allocator. Eviction needs a stripe while it holds
/// an LRU list, so it only tries that lock and skips the item if it is taken.
pub struct Store<P: Platform> {
    stripes: Vec<P::Mutex<HashStripe>>,
    lrus: Vec<P::Mutex<LruClass>>,
    slabs: P::Mutex<SlabAllocator>,
    item_lock_mask: usize,
    stats: StoreCounters,
}

impl<P: Platform> Store<P> {
    pub fn new(max_bytes: usize, hashpower: usize, item_lock_power: usize) -> Self {
        let effective_hashpower = hashpower.max(1);
        let effective_item_lock_power = item_lock_power.min(effective_hashpower);
        let stripe_count = hashsize(effective_item_lock_power);
        let local_bucket_shift = effective_item_lock_power;
        let local_bucket_count = hashsize(effective_hashpower - effective_item_lock_power);

        let mut stripes = Vec::with_capacity(stripe_count);
        for stripe_id in 0..stripe_count {
            stripes.push(P::Mutex::new(HashStripe::new(
                stripe_id,
                local_bucket_shift,
                local_bucket_count,
            )));
        }

        let slabs = SlabAllocator::new(max_bytes);
        let mut lrus = Vec::with_capacity(slabs.class_count());
        for _ in 0..slabs.class_count() {
            lrus.push(P::Mutex::new(LruClass::new()));
        }

        Self {
            stripes,
            lrus,
            slabs: P::Mutex::new(slabs),
            item_lock_mask: stripe_count - 1,
            stats: StoreCounters::default(),
        }
    }

    pub fn get(&self, key: &[u8]) -> StoreGet {
        let hash = murmur3_32(key, 0);
        self.stats.gets.fetch_add(1, Ordering::Relaxed);
        let stripe_idx = self.stripe_index(hash);
        let mut stripe = self.stripes[stripe_idx].lock();
        match stripe.get(key, hash) {
            Some((flags, value)) => {
                self.stats.hits.fetch_add(1, Ordering::Relaxed);
                StoreGet::Hit { flags, value }
            }
            None => {
                self.stats.misses.fetch_add(1, Ordering::Relaxed);
                StoreGet::Miss
            }
        }
    }

    pub fn set(&self, key: &[u8], value: &[u8], flags: u32, expiration: u32) -> Status {
        let hash = murmur3_32(key, 0);
        self.stats.sets.fetch_add(1, Ordering::Relaxed);
        if expiration != 0 {
            return Status::InvalidArguments;
        }
        let Some(total) = item_total_bytes(key.len(), value.len(), flags) else {
            return Status::ValueTooLarge;
        };
        if total > ITEM_SIZE_MAX {
            return Status::ValueTooLarge;
        }

        let (class_id, chunk_size) = {
            let slabs = self.slabs.lock();
            let Some(class_id) = slabs.class_for_total(total) else {
                return Status::ValueTooLarge;
            };
            (class_id, slabs.chunk_size(class_id))
        };

        let chunks_needed = chunks_for_total(total, chunk_size);
        let stripe_idx = self.stripe_index(hash);
        let mut stripe = self.stripes[stripe_idx].lock();

        let Some(chunk_ids) = self.allocate_chunks_with_eviction(class_id, chunks_needed) else {
            return Status::OutOfMemory;
        };

        if let Some((old_ref, old_item)) = stripe.remove_key(key, hash) {
            self.unlink_lru(old_item.class_id, old_ref, &old_item);
            self.free_chunks(old_item.class_id, old_item.chunk_ids);
            self.stats.curr_items.fetch_sub(1, Ordering::Relaxed);
        }

        let item = ItemRecord {
            key: key.to_vec(),
            value: Arc::from(value),
            flags,
            hash,
            class_id,
            chunk_ids,
            lru_node: usize::MAX,
            requested_bytes: total,
            fetched: false,
            active: false,
        };
        let item_ref = stripe.insert(item);
        let lru_node = self.link_lru(class_id, item_ref, chunks_needed, total);
        stripe.set_lru_node(item_ref, lru_node);
        self.stats.curr_items.fetch_add(1, Ordering::Relaxed);
        self.stats.total_items.fetch_add(1, Ordering::Relaxed);
        Status::NoError
    }

    pub fn delete(&self, key: &[u8]) -> Status {
        let hash = murmur3_32(key, 0);
        self.stats.deletes.fetch_add(1, Ordering::Relaxed);
        let stripe_idx = self.stripe_index(hash);
        let mut stripe = self.stripes[stripe_idx].lock();
        let Some((item_ref, item)) = stripe.remove_key(key, hash) else {
            return Status::KeyNotFound;
        };
        self.unlink_lru(item.class_id, item_ref, &item);
        self.free_chunks(item.class_id, item.chunk_ids);
        self.stats.curr_items.fetch_sub(1, Ordering::Relaxed);
        Status::NoError
    }

    fn stripe_index(&self, hash: u32) -> usize {
        hash as usize & self.item_lock_mask
    }

    fn allocate_chunks_with_eviction(&self, class_id: usize, count: usize) -> Option<Vec<usize>> {
        loop {
            {
                let mut slabs = self.slabs.lock();
                if let Some(chunks) = slabs.try_allocate_chunks(class_id, count) {
                    return Some(chunks);
                }
            }

            if !self.evict_from_class(class_id) {
                return None;
            }
        }
    }

    fn evict_from_class(&self, class_id: usize) -> bool {
        let mut lru = self.lrus[class_id].lock();
        let attempts = lru.live_items.saturating_mul(2).max(1);

        for _ in 0..attempts {
            let Some((lru_node, item_ref)) = lru.tail_ref() else {
                return false;
            };
            let Some(mut stripe) = self.stripes[item_ref.stripe].try_lock() else {
                lru.move_to_head(lru_node);
                continue;
            };
            let Some(item) = stripe.item_mut(item_ref) else {
                lru.remove_stale_node(lru_node);
                continue;
            };
            if item.class_id != class_id {
                lru.remove_stale_node(lru_node);
                continue;
            }
            if item.active {
                item.active = false;
                lru.move_to_head(lru_node);
                continue;
            }

            let Some(evicted) = stripe.remove_ref(item_ref) else {
                lru.remove_stale_node(lru_node);
                continue;
            };
            lru.remove_node(lru_node, &evicted);
            drop(stripe);
            drop(lru);
            self.free_chunks(evicted.class_id, evicted.chunk_ids);
            self.stats.evictions.fetch_add(1, Ordering::Relaxed);
            self.stats.curr_items.fetch_sub(1, Ordering::Relaxed);
            return true;
        }

        false
    }

    fn link_lru(
        &self,
        class_id: usize,
        item_ref: ItemRef,
        chunks: usize,
        requested_bytes: usize,
    ) -> usize {
        let mut lru = self.lrus[class_id].lock();
        lru.insert_head(item_ref, chunks, requested_bytes)
    }

    fn unlink_lru(&self, class_id: usize, _item_ref: ItemRef, item: &ItemRecord) {
        let mut lru = self.lrus[class_id].lock();
        lru.remove_node(item.lru_node, item);
    }

    fn free_chunks(&self, class_id: usize, chunk_ids: Vec<usize>) {
        let mut slabs = self.slabs.lock();
        slabs.free_chunks(class_id, chunk_ids);
    }
}

impl HashStripe {
    fn new(stripe_id: usize, local_bucket_shift: usize, local_bucket_count: usize) -> Self {
        let mut buckets = Vec::with_capacity(local_bucket_count.max(1));
        for _ in 0..local_bucket_count.max(1) {
            buckets.push(Vec::new());
        }
        Self {
            stripe_id,
            local_bucket_shift,
            local_bucket_mask: local_bucket_count.max(1) - 1,
            buckets,
            slots: Vec::new(),
            free_slots: Vec::new(),
        }
    }

    fn get(&mut self, key: &[u8], hash: u32) -> Option<(u32, Arc<[u8]>)> {
        let item_ref = self.find_ref(key, hash)?;
        let item = self.item_mut(item_ref)?;
        if !item.fetched {
            item.fetched = true;
        } else {
            item.active = true;
        }
        Some((item.flags, item.value.clone()))
    }

    fn set_lru_node(&mut self, item_ref: ItemRef, lru_node: usize) {
        if let Some(item) = self.item_mut(item_ref) {
            item.lru_node = lru_node;
        }
    }

    fn insert(&mut self, item: ItemRecord) -> ItemRef {
        let hash = item.hash;
        let slot = if let Some(slot) = self.free_slots.pop() {
            let next_generation = self.slots[slot].generation.wrapping_add(1).max(1);
            self.slots[slot].generation = next_generation;
            self.slots[slot].item = Some(item);
            slot
        } else {
            let slot = self.slots.len();
            self.slots.push(ItemSlot {
                generation: 1,
                item: Some(item),
            });
            slot
        };
        let item_ref = ItemRef {
            stripe: self.stripe_id,
            slot,
            generation: self.slots[slot].generation,
        };
        let bucket = self.local_bucket_index(hash);
        self.buckets[bucket].push(item_ref);
        item_ref
    }

    fn remove_key(&mut self, key: &[u8], hash: u32) -> Option<(ItemRef, ItemRecord)> {
        let bucket = self.local_bucket_index(hash);
        let pos = self.buckets[bucket].iter().position(|&item_ref| {
            self.item(item_ref)
                .map(|item| item.hash == hash && item.key == key)
                .unwrap_or(false)
        })?;
        let item_ref = self.buckets[bucket].swap_remove(pos);
        let item = self.take_item(item_ref)?;
        Some((item_ref, item))
    }

    fn remove_ref(&mut self, item_ref: ItemRef) -> Option<ItemRecord> {
        let hash = self.item(item_ref)?.hash;
        let bucket = self.local_bucket_index(hash);
        if let Some(pos) = self.buckets[bucket]
            .iter()
            .position(|&candidate| candidate == item_ref)
        {
            self.buckets[bucket].swap_remove(pos);
        }
        self.take_item(item_ref)
    }

    fn find_ref(&self, key: &[u8], hash: u32) -> Option<ItemRef> {
        let bucket = self.local_bucket_index(hash);
        self.buckets[bucket].iter().copied().find(|&item_ref| {
            self.item(item_ref)
                .map(|item| item.hash == hash && item.key == key)
                .unwrap_or(false)
        })
    }

    fn item(&self, item_ref: ItemRef) -> Option<&ItemRecord> {
        let slot = self.slots.get(item_ref.slot)?;
        if slot.generation != item_ref.generation {
            return None;
        }
        slot.item.as_ref()
    }

    fn item_mut(&mut self, item_ref: ItemRef) -> Option<&mut ItemRecord> {
        let slot = self.slots.get_mut(item_ref.slot)?;
        if slot.generation != item_ref.generation {
            return None;
        }
        slot.item.as_mut()
    }

    fn take_item(&mut self, item_ref: ItemRef) -> Option<ItemRecord> {
        let slot = self.slots.get_mut(item_ref.slot)?;
        if slot.generation != item_ref.generation {
            return None;
        }
        let item = slot.item.take()?;
        self.free_slots.push(item_ref.slot);
        Some(item)
    }

    fn local_bucket_index(&self, hash: u32) -> usize {
        (hash as usize >> self.local_bucket_shift) & self.local_bucket_mask
    }
}

impl LruClass {
    fn new() -> Self {
        Self {
            head: None,
            tail: None,
            nodes: Vec::new(),
            free_nodes: Vec::new(),
            live_items: 0,
            live_chunks: 0,
            requested_bytes: 0,
        }
    }

    fn insert_head(&mut self, item_ref: ItemRef, chunks: usize, requested_bytes: usize) -> usize {
        let node_id = if let Some(node_id) = self.free_nodes.pop() {
            self.nodes[node_id] = LruNode {
                item_ref,
                prev: None,
                next: self.head,
                live: true,
            };
            node_id
        } else {
            let node_id = self.nodes.len();
            self.nodes.push(LruNode {
                item_ref,
                prev: None,
                next: self.head,
                live: true,
            });
            node_id
        };

        if let Some(old_head) = self.head {
            self.nodes[old_head].prev = Some(node_id);
        }
        self.head = Some(node_id);
        if self.tail.is_none() {
            self.tail = Some(node_id);
        }
        self.live_items += 1;
        self.live_chunks += chunks;
        self.requested_bytes += requested_bytes;
        node_id
    }

    fn tail_ref(&self) -> Option<(usize, ItemRef)> {
        let node_id = self.tail?;
        let node = self.nodes.get(node_id)?;
        if node.live {
            Some((node_id, node.item_ref))
        } else {
            None
        }
    }

    fn move_to_head(&mut self, node_id: usize) {
        if self.head == Some(node_id) || !self.node_live(node_id) {
            return;
        }
        let prev = self.nodes[node_id].prev;
        let next = self.nodes[node_id].next;
        self.unlink_live_node(node_id, prev, next);

        self.nodes[node_id].prev = None;
        self.nodes[node_id].next = self.head;
        if let Some(old_head) = self.head {
            self.nodes[old_head].prev = Some(node_id);
        }
        self.head = Some(node_id);
        if self.tail.is_none() {
            self.tail = Some(node_id);
        }
    }

    fn remove_node(&mut self, node_id: usize, item: &ItemRecord) {
        if !self.node_live(node_id) {
            return;
        }
        let prev = self.nodes[node_id].prev;
        let next = self.nodes[node_id].next;
        self.unlink_live_node(node_id, prev, next);
        self.nodes[node_id].live = false;
        self.nodes[node_id].prev = None;
        self.nodes[node_id].next = None;
        self.free_nodes.push(node_id);
        self.live_items = self.live_items.saturating_sub(1);
        self.live_chunks = self.live_chunks.saturating_sub(item.chunk_ids.len());
        self.requested_bytes = self.requested_bytes.saturating_sub(item.requested_bytes);
    }

    fn remove_stale_node(&mut self, node_id: usize) {
        if !self.node_live(node_id) {
            return;
        }
        let prev = self.nodes[node_id].prev;
        let next = self.nodes[node_id].next;
        self.unlink_live_node(node_id, prev, next);
        self.nodes[node_id].live = false;
        self.nodes[node_id].prev = None;
        self.nodes[node_id].next = None;
        self.free_nodes.push(node_id);
        self.live_items = self.live_items.saturating_sub(1);
    }

    fn unlink_live_node(&mut self, node_id: usize, prev: Option<usize>, next: Option<usize>) {
        if let Some(prev_id) = prev {
            self.nodes[prev_id].next = next;
        } else {
            self.head = next;
        }
        if let Some(next_id) = next {
            self.nodes[next_id].prev = prev;
        } else {
            self.tail = prev;
        }
        self.nodes[node_id].prev = None;
        self.nodes[node_id].next = None;
    }

    fn node_live(&self, node_id: usize) -> bool {
        self.nodes
            .get(node_id)
            .map(|node| node.live)
            .unwrap_or(false)
    }
}

impl SlabAllocator {
    fn new(max_bytes: usize) -> Self {
        Self {
            classes: build_slab_classes(),
            allocated_bytes: 0,
            max_bytes,
            next_chunk_id: 1,
        }
    }

    fn class_count(&self) -> usize {
        self.classes.len()
    }

    fn chunk_size(&self, class_id: usize) -> usize {
        self.classes[class_id].chunk_size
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

    fn try_allocate_chunks(&mut self, class_id: usize, count: usize) -> Option<Vec<usize>> {
        if self.classes[class_id].chunk_size > self.max_bytes && self.max_bytes < SLAB_PAGE_BYTES {
            return None;
        }

        let mut out = Vec::with_capacity(count);
        while out.len() < count {
            if let Some(chunk_id) = self.classes[class_id].free_chunks.pop() {
                out.push(chunk_id);
                continue;
            }

            if self.allocate_slab_page(class_id) {
                continue;
            }

            for chunk_id in out.drain(..) {
                self.classes[class_id].free_chunks.push(chunk_id);
            }
            return None;
        }
        Some(out)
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

    fn free_chunks(&mut self, class_id: usize, chunk_ids: Vec<usize>) {
        for chunk_id in chunk_ids {
            self.classes[class_id].free_chunks.push(chunk_id);
        }
    }
}

fn build_slab_classes() -> Vec<SlabClassAlloc> {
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

fn new_slab_class(chunk_size: usize) -> SlabClassAlloc {
    SlabClassAlloc {
        chunk_size,
        chunks_per_page: (SLAB_PAGE_BYTES / chunk_size).max(1),
        pages: 0,
        free_chunks: Vec::new(),
    }
}

fn align_up(value: usize, align: usize) -> usize {
    (value + align - 1) & !(align - 1)
}

fn hashsize(power: usize) -> usize {
    1usize
        .checked_shl(power.min(usize::BITS as usize - 1) as u32)
        .unwrap_or(1)
        .max(1)
}

fn item_total_bytes(key_len: usize, value_len: usize, flags: u32) -> Option<usize> {
    ITEM_HEADER_BYTES
        .checked_add(CAS_BYTES)?
        .checked_add(key_len)?
        .checked_add(1)?
        .checked_add(if flags == 0 { 0 } else { CLIENT_FLAGS_BYTES })?
        .checked_add(value_len)
}

fn chunks_for_total(total: usize, chunk_size: usize) -> usize {
    total.div_ceil(chunk_size).max(1)
}

fn murmur3_32(data: &[u8], seed: u32) -> u32 {
    let c1: u32 = 0xcc9e2d51;
    let c2: u32 = 0x1b873593;
    let mut h1 = seed;

    let (chunks, tail) = data.as_chunks::<4>();
    for chunk in chunks {
        let mut k1 = u32::from_le_bytes(*chunk);
        k1 = k1.wrapping_mul(c1);
        k1 = k1.rotate_left(15);
        k1 = k1.wrapping_mul(c2);

        h1 ^= k1;
        h1 = h1.rotate_left(13);
        h1 = h1.wrapping_mul(5).wrapping_add(0xe6546b64);
    }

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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::testing::TestPlatform;

    const HASHPOWER: usize = 8;
    const ITEM_LOCK_POWER: usize = 4;

    fn store(pages: usize) -> Store<TestPlatform> {
        Store::new(pages * SLAB_PAGE_BYTES, HASHPOWER, ITEM_LOCK_POWER)
    }

    impl Store<TestPlatform> {
        fn value(&self, key: &[u8]) -> Option<Vec<u8>> {
            match self.get(key) {
                StoreGet::Hit { value, .. } => Some(value.to_vec()),
                StoreGet::Miss => None,
            }
        }

        fn stripe_of(&self, key: &[u8]) -> usize {
            self.stripe_index(murmur3_32(key, 0))
        }

        fn curr_items(&self) -> u64 {
            self.stats.curr_items.load(Ordering::Relaxed)
        }

        fn evictions(&self) -> u64 {
            self.stats.evictions.load(Ordering::Relaxed)
        }

        /// The class of an item, and how many chunks one page of it holds.
        fn class_of(&self, key_len: usize, value_len: usize) -> (usize, usize) {
            let slabs = self.slabs.lock();
            let total = item_total_bytes(key_len, value_len, 0).unwrap();
            let class_id = slabs.class_for_total(total).unwrap();
            (class_id, slabs.classes[class_id].chunks_per_page)
        }
    }

    /// Fills the only page of a store with items of one class. Returns their count.
    fn fill_page(store: &Store<TestPlatform>) -> usize {
        let (_, chunks) = store.class_of(8, 1);
        for i in 0..chunks as u64 {
            assert_eq!(store.set(&i.to_le_bytes(), b"v", 0, 0), Status::NoError);
        }
        assert_eq!(store.evictions(), 0);
        chunks
    }

    #[test]
    fn murmur3_known_vector() {
        assert_eq!(murmur3_32(b"", 0), 0);
        assert_eq!(murmur3_32(b"hello", 0), 613153351);
    }

    #[test]
    fn slab_classes_match_upstream_shape() {
        let sizes: Vec<usize> = build_slab_classes().iter().map(|c| c.chunk_size).collect();
        assert_eq!(&sizes[..6], &[96, 120, 152, 192, 240, 304]);
        assert_eq!(*sizes.last().unwrap(), SLAB_CHUNK_SIZE_MAX);
        for pair in sizes.windows(2) {
            assert!(pair[1] > pair[0]);
            assert_eq!(pair[1] % SLAB_ALIGN, 0);
        }
    }

    #[test]
    fn set_get_replace_delete() {
        let store = store(2);
        assert_eq!(store.set(b"k", b"v", 7, 0), Status::NoError);
        match store.get(b"k") {
            StoreGet::Hit { flags, value } => {
                assert_eq!(flags, 7);
                assert_eq!(&value[..], b"v");
            }
            StoreGet::Miss => panic!("expected a hit"),
        }
        assert_eq!(store.set(b"k", b"vv", 8, 0), Status::NoError);
        assert_eq!(store.value(b"k").unwrap(), b"vv");
        assert_eq!(store.curr_items(), 1);
        assert_eq!(store.delete(b"k"), Status::NoError);
        assert_eq!(store.value(b"k"), None);
        assert_eq!(store.delete(b"k"), Status::KeyNotFound);
        assert_eq!(store.curr_items(), 0);
    }

    #[test]
    fn rejects_nonzero_expiration() {
        assert_eq!(store(1).set(b"k", b"v", 0, 1), Status::InvalidArguments);
    }

    #[test]
    fn allocates_pages_and_reuses_freed_chunks() {
        let store = store(1);
        let (class_id, chunks) = store.class_of(1, 1);
        assert_eq!(store.set(b"k", b"v", 0, 0), Status::NoError);
        {
            let slabs = store.slabs.lock();
            assert_eq!(slabs.classes[class_id].pages, 1);
            assert_eq!(slabs.classes[class_id].free_chunks.len(), chunks - 1);
        }
        assert_eq!(store.delete(b"k"), Status::NoError);
        let slabs = store.slabs.lock();
        assert_eq!(slabs.classes[class_id].pages, 1);
        assert_eq!(slabs.classes[class_id].free_chunks.len(), chunks);
    }

    #[test]
    fn evicts_the_oldest_item_that_is_not_active() {
        let store = store(1);
        let chunks = fill_page(&store);
        let first = 0u64.to_le_bytes();
        // The second hit makes an item active. An item with one hit is evicted.
        assert!(store.value(&first).is_some());
        assert!(store.value(&first).is_some());
        assert_eq!(store.set(b"extra", b"v", 0, 0), Status::NoError);
        assert_eq!(store.evictions(), 1);
        assert_eq!(store.curr_items(), chunks as u64);
        assert!(store.value(&first).is_some());
        assert!(store.value(b"extra").is_some());
    }

    #[test]
    fn eviction_skips_locked_items() {
        let store = store(1);
        fill_page(&store);
        let first = 0u64.to_le_bytes();
        let locked = store.stripe_of(&first);
        let extra = (0..=u8::MAX)
            .map(|i| [b'x', i])
            .find(|key| store.stripe_of(key) != locked)
            .unwrap();

        let guard = store.stripes[locked].lock();
        assert_eq!(store.set(&extra, b"v", 0, 0), Status::NoError);
        drop(guard);

        assert_eq!(store.evictions(), 1);
        assert!(store.value(&first).is_some());
    }

    #[test]
    fn accounts_large_items_as_multiple_chunks() {
        let store = store(4);
        let value = vec![7u8; SLAB_CHUNK_SIZE_MAX + 1024];
        assert_eq!(store.set(b"large", &value, 0, 0), Status::NoError);
        let (class_id, _) = store.class_of(b"large".len(), value.len());
        assert_eq!(store.lrus[class_id].lock().live_chunks, 2);
        assert_eq!(store.value(b"large").unwrap(), value);
    }

    #[test]
    fn rejects_items_over_one_mib() {
        let value = vec![1u8; ITEM_SIZE_MAX + 1];
        assert_eq!(store(4).set(b"big", &value, 0, 0), Status::ValueTooLarge);
    }

    #[test]
    fn threads_share_a_store_that_evicts() {
        const THREADS: u64 = 8;
        const KEYS: u64 = 4000;
        const VALUE_BYTES: usize = 1000;
        let store = store(1);
        let (class_id, chunks) = store.class_of(8, VALUE_BYTES);

        std::thread::scope(|scope| {
            for thread in 0..THREADS {
                let store = &store;
                scope.spawn(move || {
                    for i in 0..20_000u64 {
                        let id = (i * 7 + thread * 501) % KEYS;
                        let key = id.to_le_bytes();
                        let value = [id as u8; VALUE_BYTES];
                        match i % 4 {
                            0 | 1 => assert_eq!(store.set(&key, &value, 0, 0), Status::NoError),
                            2 => {
                                if let Some(found) = store.value(&key) {
                                    assert_eq!(found, value);
                                }
                            }
                            _ => {
                                store.delete(&key);
                            }
                        }
                    }
                });
            }
        });

        let live = store.lrus[class_id].lock().live_items;
        assert_eq!(store.curr_items(), live as u64);
        let free = store.slabs.lock().classes[class_id].free_chunks.len();
        assert_eq!(live + free, chunks);
    }
}
