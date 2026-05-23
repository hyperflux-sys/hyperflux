use core::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

static FLUXOS_BOOT_CONFIG_BASE: AtomicU64 = AtomicU64::new(0);
static FLUXOS_BOOT_CONFIG_LEN: AtomicUsize = AtomicUsize::new(0);

pub(crate) fn init_boot_config(base: u64, len: usize) {
    FLUXOS_BOOT_CONFIG_BASE.store(base, Ordering::Release);
    FLUXOS_BOOT_CONFIG_LEN.store(len, Ordering::Release);
}

pub mod runtime {
    use core::sync::atomic::Ordering;
    use core::time::Duration;

    use super::{FLUXOS_BOOT_CONFIG_BASE, FLUXOS_BOOT_CONFIG_LEN};
    use crate::sync::CancellationToken;
    use hyperflux_common::{
        BOOT_CONFIG_MAGIC, BOOT_CONFIG_VERSION, BootConfigArgEntry, BootConfigEnvEntry,
        BootConfigHeader,
    };

    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub struct CapacitySnapshot {
        pub configured_vcpus: usize,
        pub active_vcpus: usize,
        pub quiesced_vcpus: usize,
        pub generation: u64,
    }

    #[derive(Clone, Copy)]
    pub struct Args<'a> {
        config: &'a [u8],
        header: Option<BootConfigHeader>,
        index: u32,
    }

    #[derive(Clone, Copy)]
    pub struct Env<'a> {
        config: &'a [u8],
        header: Option<BootConfigHeader>,
        index: u32,
        include_internal: bool,
    }

    fn boot_config_slice() -> &'static [u8] {
        let base = FLUXOS_BOOT_CONFIG_BASE.load(Ordering::Acquire);
        let len = FLUXOS_BOOT_CONFIG_LEN.load(Ordering::Acquire);
        if base == 0 || len == 0 {
            &[]
        } else {
            unsafe { core::slice::from_raw_parts(base as *const u8, len) }
        }
    }

    fn boot_config_header(config: &[u8]) -> Option<BootConfigHeader> {
        if config.len() < BootConfigHeader::BYTE_LEN {
            return None;
        }
        let header =
            BootConfigHeader::from_bytes(config[0..BootConfigHeader::BYTE_LEN].try_into().unwrap());
        (header.magic == BOOT_CONFIG_MAGIC && header.version == BOOT_CONFIG_VERSION)
            .then_some(header)
    }

    fn arg_entry(
        config: &[u8],
        header: BootConfigHeader,
        index: u32,
    ) -> Option<BootConfigArgEntry> {
        if index >= header.argc {
            return None;
        }
        let start = header.argv_offset as usize + index as usize * BootConfigArgEntry::BYTE_LEN;
        let end = start + BootConfigArgEntry::BYTE_LEN;
        config
            .get(start..end)
            .map(|bytes| BootConfigArgEntry::from_bytes(bytes.try_into().unwrap()))
    }

    fn env_entry(
        config: &[u8],
        header: BootConfigHeader,
        index: u32,
    ) -> Option<BootConfigEnvEntry> {
        if index >= header.envc {
            return None;
        }
        let start = header.env_offset as usize + index as usize * BootConfigEnvEntry::BYTE_LEN;
        let end = start + BootConfigEnvEntry::BYTE_LEN;
        config
            .get(start..end)
            .map(|bytes| BootConfigEnvEntry::from_bytes(bytes.try_into().unwrap()))
    }

    fn slice_utf8(config: &[u8], offset: u32, len: u32) -> Option<&str> {
        let start = offset as usize;
        let end = start + len as usize;
        let bytes = config.get(start..end)?;
        core::str::from_utf8(bytes).ok()
    }

    fn is_internal_env_key(key: &str) -> bool {
        key.starts_with("HYPERFLUX_")
    }

    fn count_mask_bits(mask: u64, configured_vcpus: usize) -> usize {
        let visible_mask = if configured_vcpus >= u64::BITS as usize {
            u64::MAX
        } else {
            (1u64 << configured_vcpus) - 1
        };
        (mask & visible_mask).count_ones() as usize
    }

    pub fn configured_vcpus() -> usize {
        crate::thread::available_parallelism()
    }

    pub fn max_vcpus() -> usize {
        hyperflux_common::MAX_SUPPORTED_VCPUS
    }

    pub fn capacity() -> CapacitySnapshot {
        let configured_vcpus = configured_vcpus();
        let snapshot = crate::thread::read_runtime_capacity_snapshot();
        CapacitySnapshot {
            configured_vcpus,
            active_vcpus: count_mask_bits(snapshot.active_mask, configured_vcpus),
            quiesced_vcpus: count_mask_bits(snapshot.quiesced_mask, configured_vcpus),
            generation: snapshot.generation,
        }
    }

    pub fn wait_for_capacity_change(
        observed_generation: u64,
        timeout: Option<Duration>,
    ) -> CapacitySnapshot {
        let configured_vcpus = configured_vcpus();
        let snapshot =
            crate::thread::wait_for_runtime_capacity_change(observed_generation, timeout);
        CapacitySnapshot {
            configured_vcpus,
            active_vcpus: count_mask_bits(snapshot.active_mask, configured_vcpus),
            quiesced_vcpus: count_mask_bits(snapshot.quiesced_mask, configured_vcpus),
            generation: snapshot.generation,
        }
    }

    pub fn args() -> Args<'static> {
        let config = boot_config_slice();
        Args {
            config,
            header: boot_config_header(config),
            index: 0,
        }
    }

    pub fn env() -> Env<'static> {
        let config = boot_config_slice();
        Env {
            config,
            header: boot_config_header(config),
            index: 0,
            include_internal: false,
        }
    }

    pub fn env_var(key: &str) -> Option<&'static str> {
        env().find_map(|(candidate, value)| (candidate == key).then_some(value))
    }

    pub(crate) fn internal_env_var(key: &str) -> Option<&'static str> {
        let config = boot_config_slice();
        Env {
            config,
            header: boot_config_header(config),
            index: 0,
            include_internal: true,
        }
        .find_map(|(candidate, value)| (candidate == key).then_some(value))
    }

    pub fn config_blob() -> &'static [u8] {
        let config = boot_config_slice();
        let Some(header) = boot_config_header(config) else {
            return &[];
        };
        let start = header.blob_offset as usize;
        let end = start + header.blob_len as usize;
        config.get(start..end).unwrap_or(&[])
    }

    pub fn shutdown_token() -> CancellationToken {
        crate::sync::shutdown_token()
    }

    pub fn signal_shutdown() {
        let _ = shutdown_token().cancel();
    }

    impl<'a> Iterator for Args<'a> {
        type Item = &'a str;

        fn next(&mut self) -> Option<Self::Item> {
            let header = self.header?;
            let entry = arg_entry(self.config, header, self.index)?;
            self.index += 1;
            slice_utf8(self.config, entry.offset, entry.len)
        }
    }

    impl<'a> Iterator for Env<'a> {
        type Item = (&'a str, &'a str);

        fn next(&mut self) -> Option<Self::Item> {
            loop {
                let header = self.header?;
                let entry = env_entry(self.config, header, self.index)?;
                self.index += 1;
                let key = slice_utf8(self.config, entry.key_offset, entry.key_len)?;
                let value = slice_utf8(self.config, entry.value_offset, entry.value_len)?;
                if self.include_internal || !is_internal_env_key(key) {
                    return Some((key, value));
                }
            }
        }
    }
}

pub mod advisory {
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub enum TaskClass {
        Default,
        LatencySensitive,
        Background,
    }

    impl From<TaskClass> for crate::thread::TaskClass {
        fn from(value: TaskClass) -> Self {
            match value {
                TaskClass::Default => crate::thread::TaskClass::Default,
                TaskClass::LatencySensitive => crate::thread::TaskClass::LatencySensitive,
                TaskClass::Background => crate::thread::TaskClass::Background,
            }
        }
    }

    impl From<crate::thread::TaskClass> for TaskClass {
        fn from(value: crate::thread::TaskClass) -> Self {
            match value {
                crate::thread::TaskClass::LatencySensitive => TaskClass::LatencySensitive,
                crate::thread::TaskClass::Background => TaskClass::Background,
                crate::thread::TaskClass::Default => TaskClass::Default,
            }
        }
    }

    pub fn task_class() -> TaskClass {
        crate::sched::current_task_class().into()
    }

    pub fn set_task_class(class: TaskClass) {
        crate::sched::set_current_task_class(class.into());
    }

    pub fn parallelism_hint() -> usize {
        crate::sched::current_parallelism_hint()
    }

    pub fn set_parallelism_hint(hint: usize) {
        crate::sched::set_current_parallelism_hint(hint);
    }

    pub struct BurstGuard {
        previous_class: TaskClass,
        previous_hint: usize,
    }

    impl Drop for BurstGuard {
        fn drop(&mut self) {
            set_task_class(self.previous_class);
            set_parallelism_hint(self.previous_hint);
        }
    }

    pub fn burst_scope() -> BurstGuard {
        let previous_class = task_class();
        let previous_hint = parallelism_hint();
        set_task_class(TaskClass::LatencySensitive);
        set_parallelism_hint(previous_hint.max(1));
        BurstGuard {
            previous_class,
            previous_hint,
        }
    }
}

pub mod experimental {
    pub use crate::metrics::{MetricsWriter, cpuid_has_rdtscp, read_tsc_serialized, record_probe};
    pub use crate::sched::{TestProbeEvent, configure_test_probe_port, emit_test_probe_event};

    pub fn current_vcpu_id() -> usize {
        crate::sched::get_vcpu_id()
    }

    pub mod net {
        pub fn take_rx_ready_tsc(stream: &crate::net::TcpStream) -> Option<u64> {
            stream.take_rx_ready_tsc()
        }
    }

    pub mod heap {
        pub use crate::global_heap::{FluxHeapAllocator, HEAP_ALLOCATOR};
        pub use crate::page_pool::PAGE_ALLOCATOR;
        pub use crate::slab::slab_alloc;
    }

    pub mod runtime {
        pub use crate::percpu::{get_percpu, preempt_disable, preempt_enable};
        pub use crate::sched::init_scheduler;
        pub use crate::stack_pool::STACK_ALLOCATOR;

        #[derive(Clone, Copy, Debug, PartialEq, Eq)]
        pub struct SpawnTcacheState {
            pub thread_has_loaded: bool,
            pub thread_has_previous: bool,
            pub thread_rounds: usize,
            pub stack_has_loaded: bool,
            pub stack_has_previous: bool,
            pub stack_rounds: usize,
            pub join_has_loaded: bool,
            pub join_has_previous: bool,
            pub join_rounds: usize,
        }

        pub fn spawn_tcache_state() -> SpawnTcacheState {
            let percpu = crate::percpu::get_percpu();
            SpawnTcacheState {
                thread_has_loaded: percpu.thread_tcache_local.has_loaded(),
                thread_has_previous: percpu.thread_tcache_local.has_previous(),
                thread_rounds: percpu.thread_tcache_local.rounds(),
                stack_has_loaded: percpu.stack_tcache_local.has_loaded(),
                stack_has_previous: percpu.stack_tcache_local.has_previous(),
                stack_rounds: percpu.stack_tcache_local.rounds(),
                join_has_loaded: percpu.join_state_tcache_local.has_loaded(),
                join_has_previous: percpu.join_state_tcache_local.has_previous(),
                join_rounds: percpu.join_state_tcache_local.rounds(),
            }
        }
    }
}
