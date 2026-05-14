use alloc::sync::Arc;
use alloc::vec::Vec;
use core::sync::atomic::{AtomicU64, Ordering};

use hyperflux_fluxos::sync::Mutex;
use memcached_common::protocol::Status;
use memcached_common::store::{
    ITEM_SIZE_MAX, MIN_CHUNK_BYTES, SLAB_ALIGN, SLAB_CHUNK_SIZE_MAX, SLAB_FACTOR_DENOMINATOR,
    SLAB_FACTOR_NUMERATOR, SLAB_PAGE_BYTES, chunks_for_total, item_total_bytes,
};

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

pub struct ConcurrentStore {
    stripes: Vec<Mutex<HashStripe>>,
    lrus: Vec<Mutex<LruClass>>,
    slabs: Mutex<SlabAllocator>,
    item_lock_mask: usize,
    stats: StoreCounters,
}

impl ConcurrentStore {
    pub fn new(max_bytes: usize, hashpower: usize, item_lock_power: usize) -> Self {
        let effective_hashpower = hashpower.max(1);
        let effective_item_lock_power = item_lock_power.min(effective_hashpower);
        let stripe_count = hashsize(effective_item_lock_power);
        let local_bucket_shift = effective_item_lock_power;
        let local_bucket_count = hashsize(effective_hashpower - effective_item_lock_power);

        let mut stripes = Vec::with_capacity(stripe_count);
        for stripe_id in 0..stripe_count {
            stripes.push(Mutex::new(HashStripe::new(
                stripe_id,
                local_bucket_shift,
                local_bucket_count,
            )));
        }

        let slabs = SlabAllocator::new(max_bytes);
        let mut lrus = Vec::with_capacity(slabs.class_count());
        for _ in 0..slabs.class_count() {
            lrus.push(Mutex::new(LruClass::new()));
        }

        Self {
            stripes,
            lrus,
            slabs: Mutex::new(slabs),
            item_lock_mask: stripe_count - 1,
            stats: StoreCounters::default(),
        }
    }

    pub fn get(&self, key: &[u8], hash: u32) -> StoreGet {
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

    pub fn set(&self, key: &[u8], value: &[u8], flags: u32, expiration: u32, hash: u32) -> Status {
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

    pub fn delete(&self, key: &[u8], hash: u32) -> Status {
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
