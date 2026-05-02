//! Integration tests for the warm pool pre-warm mechanism.
//!
//! These tests exercise the full lifecycle of warm VM shells:
//! pre-warming, acquire, boot, shutdown, release, and reuse.
//!
//! # Running
//!
//! ```sh
//! cargo test -p fluxion --test warm_pool_integration -- --test-threads=1
//! cargo test -p fluxion --no-default-features --test warm_pool_integration -- --test-threads=1
//! ```

use std::path::PathBuf;
use std::sync::Once;

use fluxion::managed_vm::ManagedVm;
use fluxion::warm_pool::{WarmPool, WarmPoolConfig};
use hyperflux_common::{
    METRICS_MAGIC, METRICS_VERSION, MetricsBlockHeader, VcpuControlBlock, control_block_addr,
    metrics_block_addr,
    net::{
        NET_COMMAND_RING_OFFSET, NET_COMPLETION_RING_OFFSET, NET_RX_QUEUE_OFFSET,
        NET_TX_QUEUE_OFFSET, NetMode, NetQueueHeader, NetRegionHeader,
    },
};
use hyperflux_vmm::orchestrator::{VmPriorityClass, VmSchedulingConfig};
use hyperflux_vmm::vm::VmConfig;
use hyperflux_vmm::{HostTscKHz, HostTscSource};

const MB: u64 = 1024 * 1024;
const HOST_TSC_KHZ: u64 = 3_200_000;
const TEST_MEMORY: u64 = 32 * MB;

fn test_tsc() -> HostTscKHz {
    HostTscKHz::new(HOST_TSC_KHZ).unwrap()
}

static SIGUSR1_INIT: Once = Once::new();

fn install_sigusr1_handler() {
    SIGUSR1_INIT.call_once(|| {
        hyperflux_vmm::kflux::install_sigusr1_handler().expect("install SIGUSR1 handler");
    });
}

/// Returns the path to a guest app binary, if built.
/// Follows the same pattern as `daemon_e2e.rs`.
fn guest_app_path(name: &str) -> Option<PathBuf> {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .unwrap()
        .join(format!(
            "hyperflux-guest-apps/target/x86_64-unknown-none/release/examples/{}",
            name
        ));
    path.exists().then_some(path)
}

/// Create a WarmPool with a single pre-warmed shell at the given memory size.
fn pool_with_one_shell(warm_size: u64) -> WarmPool {
    install_sigusr1_handler();
    WarmPool::new(
        WarmPoolConfig {
            pre_warm_specs: vec![(1, warm_size)],
            max_vcpus_per_shell: 1,
            max_shells: 4,
        },
        test_tsc(),
    )
}

/// Create a VmConfig suitable for booting from a warm shell.
fn test_vm_config() -> VmConfig {
    VmConfig {
        num_vcpus: 1,
        memory_size: TEST_MEMORY,
        host_tsc: HostTscSource::Fixed(test_tsc()),
        ..VmConfig::default()
    }
}

/// Boot a ManagedVm from a warm shell, run the guest, wait for shutdown,
/// and return the shell for reuse.
///
/// Panics if any step fails.
#[allow(dead_code)]
fn boot_and_return_shell(
    pool: &mut WarmPool,
    vm_id: usize,
    elf_path: &std::path::Path,
) -> fluxion::warm_pool::WarmVmShell {
    let shell = pool
        .acquire(TEST_MEMORY, 1)
        .expect("pool should have a shell");
    let config = test_vm_config();
    let mut mvm = ManagedVm::from_warm_shell(
        vm_id,
        shell,
        config.clone(),
        VmPriorityClass::BestEffort,
        VmSchedulingConfig::default(),
    )
    .expect("from_warm_shell should succeed");

    mvm.boot(elf_path, None)
        .expect("boot from warm shell should succeed");
    mvm.wait_shutdown();

    let (shell, served_size) = mvm
        .take_warm_shell()
        .expect("take_warm_shell should return shell");
    pool.release(shell, served_size);

    pool.acquire(TEST_MEMORY, 1)
        .expect("shell should be back in pool after release")
}

/// Read the CPU affinity mask for a given thread (tid=0 means current thread).
fn get_thread_affinity(tid: i32) -> std::collections::HashSet<usize> {
    let mut cpuset: libc::cpu_set_t = unsafe { std::mem::zeroed() };
    let ret = unsafe {
        libc::sched_getaffinity(tid, std::mem::size_of::<libc::cpu_set_t>(), &mut cpuset)
    };
    assert_eq!(ret, 0, "sched_getaffinity failed for tid {tid}");
    let mut set = std::collections::HashSet::new();
    for cpu in 0..libc::CPU_SETSIZE as usize {
        if unsafe { libc::CPU_ISSET(cpu, &cpuset) } {
            set.insert(cpu);
        }
    }
    set
}

// ── Pre-warm creates shells with parked persistent threads ──

#[test]
fn test_prewarm_creates_shell_with_parked_threads() {
    let mut pool = pool_with_one_shell(TEST_MEMORY);

    // Pool should contain exactly 1 pre-warmed shell.
    assert_eq!(pool.len(), 1, "pool should have 1 shell after pre-warm");

    // Acquire the shell and inspect its state.
    let shell = pool
        .acquire(TEST_MEMORY, 1)
        .expect("acquire should succeed");
    assert_eq!(pool.len(), 0, "pool should be empty after acquire");

    // Watermark should match the pre-warm size.
    assert_eq!(
        shell.warm_watermark, TEST_MEMORY,
        "watermark should equal the pre-warmed memory size"
    );

    // Persistent threads should exist and all be parked.
    assert_eq!(
        shell.persistent_threads.len(),
        1,
        "shell should have 1 persistent thread"
    );
    for (i, thread) in shell.persistent_threads.iter().enumerate() {
        assert!(
            thread.is_parked(),
            "persistent thread {i} should be parked after pre-warm"
        );
    }

    // max_vcpus should match config.
    assert_eq!(shell.max_vcpus, 1, "max_vcpus should be 1");
}

// ── Full lifecycle — acquire, boot, shutdown, return to pool ──

#[test]
fn test_full_lifecycle_acquire_boot_destroy_release() {
    let elf_path = match guest_app_path("simple_halt") {
        Some(p) => p,
        None => {
            eprintln!("SKIP: simple_halt guest binary not built");
            return;
        }
    };

    let mut pool = pool_with_one_shell(TEST_MEMORY);
    assert_eq!(pool.len(), 1);

    // === Cycle 1: Acquire → boot → shutdown → return ===
    let shell = pool
        .acquire(TEST_MEMORY, 1)
        .expect("acquire should succeed");
    assert_eq!(pool.len(), 0, "pool empty after acquire");

    let config = test_vm_config();
    let mut mvm = ManagedVm::from_warm_shell(
        0, // vm_id
        shell,
        config,
        VmPriorityClass::BestEffort,
        VmSchedulingConfig::default(),
    )
    .expect("from_warm_shell should succeed");

    // Boot the VM with the simple_halt guest (enters FluxOS, halts immediately).
    mvm.boot(&elf_path, None).expect("warm boot should succeed");

    // Wait for guest to halt.
    mvm.wait_shutdown();

    // Extract the shell back for pool return.
    let (shell, served_size) = mvm
        .take_warm_shell()
        .expect("take_warm_shell should return shell after warm-origin VM");
    assert_eq!(served_size, TEST_MEMORY, "served_size should match config");

    // Persistent threads should be parked after shutdown.
    for (i, thread) in shell.persistent_threads.iter().enumerate() {
        assert!(
            thread.is_parked(),
            "thread {i} should be parked after wait_shutdown"
        );
    }

    // Return to pool.
    pool.release(shell, served_size);
    assert_eq!(pool.len(), 1, "pool should have 1 shell after release");
}

// ── Multi-cycle lifecycle — persistent threads survive reuse ──

#[test]
fn test_multi_cycle_persistent_threads_survive() {
    let elf_path = match guest_app_path("simple_halt") {
        Some(p) => p,
        None => {
            eprintln!("SKIP: simple_halt guest binary not built");
            return;
        }
    };

    let mut pool = pool_with_one_shell(TEST_MEMORY);
    let num_cycles = 3;

    for cycle in 0..num_cycles {
        let shell = pool
            .acquire(TEST_MEMORY, 1)
            .unwrap_or_else(|| panic!("acquire should succeed on cycle {cycle}"));

        // Verify threads are alive and parked before boot.
        for (i, thread) in shell.persistent_threads.iter().enumerate() {
            assert!(
                thread.is_parked(),
                "cycle {cycle}: thread {i} should be parked before boot"
            );
        }

        let config = test_vm_config();
        let mut mvm = ManagedVm::from_warm_shell(
            cycle,
            shell,
            config,
            VmPriorityClass::BestEffort,
            VmSchedulingConfig::default(),
        )
        .unwrap_or_else(|e| panic!("cycle {cycle}: from_warm_shell failed: {e}"));

        mvm.boot(&elf_path, None)
            .unwrap_or_else(|e| panic!("cycle {cycle}: boot failed: {e}"));
        mvm.wait_shutdown();

        let (shell, served_size) = mvm
            .take_warm_shell()
            .unwrap_or_else(|| panic!("cycle {cycle}: take_warm_shell returned None"));

        // Threads should be parked after shutdown.
        for (i, thread) in shell.persistent_threads.iter().enumerate() {
            assert!(
                thread.is_parked(),
                "cycle {cycle}: thread {i} not parked after shutdown"
            );
        }

        // Threads should still have live handles.
        for (i, thread) in shell.persistent_threads.iter().enumerate() {
            assert!(
                thread.handle.is_some(),
                "cycle {cycle}: thread {i} handle is None — thread died"
            );
        }

        pool.release(shell, served_size);
        assert_eq!(
            pool.len(),
            1,
            "cycle {cycle}: pool should have 1 shell after release"
        );
    }
}

// ── Memory isolation — guest memory zeroed between reuses ──

#[test]
fn test_memory_zeroed_after_release() {
    let mut pool = pool_with_one_shell(TEST_MEMORY);

    // Acquire shell and write a recognizable pattern into guest memory.
    let mut shell = pool
        .acquire(TEST_MEMORY, 1)
        .expect("acquire should succeed");

    // Write a non-zero pattern into the heap region, safely above the
    // rebuilt page tables / boot metadata that reset() intentionally rewrites.
    let pattern_offset: u64 =
        hyperflux_common::layout::heap_pool_start(TEST_MEMORY) as u64 + 0x2000;
    let pattern: [u8; 8] = [0xDE, 0xAD, 0xBE, 0xEF, 0xCA, 0xFE, 0xBA, 0xBE];
    shell
        .vm
        .memory_mut()
        .write_at(pattern_offset, &pattern)
        .expect("write_at should succeed");

    // Verify the pattern was written.
    let mem_slice = shell.vm.memory().as_slice();
    let written = &mem_slice[pattern_offset as usize..pattern_offset as usize + 8];
    assert_eq!(
        written, &pattern,
        "pattern should be written to guest memory"
    );

    // Dirty the guest-visible control plane block for vCPU 0.
    let control_block_offset = control_block_addr(0) as usize;
    let control_block =
        unsafe { &mut *(mem_slice.as_ptr().add(control_block_offset) as *mut VcpuControlBlock) };
    control_block.command = 0xFF;
    control_block.status = 0xFE;
    control_block.runqueue_depth = 0xDEADBEEF;
    control_block.queue_delay_ns = 0xCAFEBABECAFED00D;
    control_block.yield_count = 0x1111_2222_3333_4444;
    control_block.steal_count = 0x5555_6666_7777_8888;
    control_block.extension_bytes = [0xAA; 28];

    // Dirty the metrics header for vCPU 0.
    let metrics_offset = metrics_block_addr(0) as usize;
    let metrics_header =
        unsafe { &mut *(mem_slice.as_ptr().add(metrics_offset) as *mut MetricsBlockHeader) };
    metrics_header.magic = 0xDEAD_BEEF_DEAD_BEEF;
    metrics_header.version = 0xFFFF_FFFF;
    metrics_header.probe_count = 123;
    metrics_header.flags = 0xFFFF_FFFF;
    metrics_header.reserved = [0xCC; 24];

    // Dirty the net region header and queue headers in the shared net region.
    let net_control_offset = hyperflux_common::layout::net_region_base(TEST_MEMORY) as usize;
    let net_header =
        unsafe { &mut *(mem_slice.as_ptr().add(net_control_offset) as *mut NetRegionHeader) };
    let mut dirty_header = NetRegionHeader::new_with_mode(NetMode::Packet);
    dirty_header.abi_version = 0xFFFF_FFFF;
    dirty_header.mode = 0xEE;
    dirty_header.queue_shards = 0xAAAA;
    dirty_header.flags = 0x5555;
    dirty_header.device_config_offset = 0x0102_0304;
    dirty_header.device_status_offset = 0x0506_0708;
    dirty_header.command_ring_offset = 0x1112_1314;
    dirty_header.completion_ring_offset = 0x2122_2324;
    dirty_header.tx_queue_offset = 0x3132_3334;
    dirty_header.rx_queue_offset = 0x4142_4344;
    dirty_header.conn_table_offset = 0x5152_5354;
    dirty_header.packet_arena_offset = 0x6162_6364;
    dirty_header.packet_buf_size = 0x7172_7374;
    dirty_header.packet_slot_count = 0x8182_8384;
    dirty_header.tx_packet_slots = 0x9192_9394;
    dirty_header.rx_packet_slots = 0xA1A2_A3A4;
    dirty_header.wake_interest_offset = 0xB1B2_B3B4;
    *net_header = dirty_header;
    for offset in [
        NET_COMMAND_RING_OFFSET,
        NET_COMPLETION_RING_OFFSET,
        NET_TX_QUEUE_OFFSET,
        NET_RX_QUEUE_OFFSET,
    ] {
        let queue = unsafe {
            &mut *(mem_slice.as_ptr().add(net_control_offset + offset as usize)
                as *mut NetQueueHeader)
        };
        *queue = NetQueueHeader {
            head: 11,
            tail: 7,
            size: 64,
            flags: 0xDEAD_BEEF,
            _reserved: [0xAA; 48],
        };
    }

    // Release the shell — this calls MADV_DONTNEED (zeroes pages) then re-warms.
    pool.release(shell, TEST_MEMORY);

    // Re-acquire and verify the pattern is gone (memory zeroed by MADV_DONTNEED).
    let shell = pool
        .acquire(TEST_MEMORY, 1)
        .expect("re-acquire should succeed");
    let mem_slice = shell.vm.memory().as_slice();
    let after_release = &mem_slice[pattern_offset as usize..pattern_offset as usize + 8];
    assert_eq!(
        after_release, &[0u8; 8],
        "guest memory at offset {:#x} should be zeroed after release — \
         MADV_DONTNEED must clear tenant data",
        pattern_offset
    );

    // Control plane state must be rebuilt, not retain tenant-written metadata.
    let control_block =
        unsafe { &*(mem_slice.as_ptr().add(control_block_offset) as *const VcpuControlBlock) };
    assert_eq!(
        control_block.command,
        hyperflux_common::ControlCommand::None as u8
    );
    assert_eq!(
        control_block.status,
        hyperflux_common::ControlStatus::Idle as u8
    );
    assert_eq!(control_block.vcpu_id, 0);
    assert_eq!(control_block.runqueue_depth, 0);
    assert_eq!(control_block.queue_delay_ns, 0);
    assert_eq!(control_block.yield_count, 0);
    assert_eq!(control_block.steal_count, 0);
    assert_eq!(
        control_block.abi_version,
        hyperflux_common::CONTROL_PLANE_ABI_VERSION
    );
    // `VcpuControlBlock::new()` now seeds the `oldest_ready_tsc`
    // sentinel `u64::MAX` into `extension_bytes[20..28]` to prevent the
    // host from reading queue-delay=boot-uptime on a fresh vCPU. The rest
    // of the 28-byte extension remains zero after reinit.
    let mut expected_ext = [0u8; 28];
    expected_ext[hyperflux_common::OLDEST_READY_TSC_EXT_OFFSET
        ..hyperflux_common::OLDEST_READY_TSC_EXT_OFFSET + 8]
        .copy_from_slice(&u64::MAX.to_le_bytes());
    assert_eq!(control_block.extension_bytes, expected_ext);

    // Metrics header must be reinitialized for the next tenant.
    let metrics_header =
        unsafe { &*(mem_slice.as_ptr().add(metrics_offset) as *const MetricsBlockHeader) };
    assert_eq!(metrics_header.magic, METRICS_MAGIC);
    assert_eq!(metrics_header.version, METRICS_VERSION);
    assert_eq!(metrics_header.vcpu_id, 0);
    assert_eq!(metrics_header.probe_count, 0);
    assert_eq!(metrics_header.flags, 0);
    assert_eq!(metrics_header.reserved, [0u8; 24]);

    // Net region must not retain prior-tenant transport state.
    let net_header =
        unsafe { &*(mem_slice.as_ptr().add(net_control_offset) as *const NetRegionHeader) };
    assert_eq!(net_header.abi_version, 0);
    assert_eq!(net_header.queue_shards, 0);
    assert_eq!(net_header.command_ring_offset, 0);
    assert_eq!(net_header.completion_ring_offset, 0);
    assert_eq!(net_header.tx_queue_offset, 0);
    assert_eq!(net_header.rx_queue_offset, 0);
    for offset in [
        NET_COMMAND_RING_OFFSET,
        NET_COMPLETION_RING_OFFSET,
        NET_TX_QUEUE_OFFSET,
        NET_RX_QUEUE_OFFSET,
    ] {
        let queue = unsafe {
            &*(mem_slice.as_ptr().add(net_control_offset + offset as usize)
                as *const NetQueueHeader)
        };
        assert_eq!(queue.head, 0);
        assert_eq!(queue.tail, 0);
        assert_eq!(queue.size, 0);
        assert_eq!(queue.flags, 0);
        assert_eq!(queue._reserved, [0u8; 48]);
    }
}

// ── Watermark monotonically increases on release ──

#[test]
fn test_watermark_increases_on_release() {
    let mut pool = pool_with_one_shell(TEST_MEMORY); // 32MB watermark

    // Acquire — watermark should be 32MB.
    let shell = pool.acquire(TEST_MEMORY, 1).expect("acquire");
    assert_eq!(shell.warm_watermark, TEST_MEMORY);

    // Release with a LARGER served_size — watermark should increase.
    pool.release(shell, 64 * MB);
    let shell = pool
        .acquire(TEST_MEMORY, 1)
        .expect("acquire after 64MB release");
    assert_eq!(
        shell.warm_watermark,
        64 * MB,
        "watermark should increase to 64MB after serving 64MB"
    );

    // Release with a SMALLER served_size — watermark should NOT decrease.
    pool.release(shell, 32 * MB);
    let shell = pool
        .acquire(TEST_MEMORY, 1)
        .expect("acquire after 32MB release");
    assert_eq!(
        shell.warm_watermark,
        64 * MB,
        "watermark should stay at 64MB (monotonic — never decreases)"
    );
}

// ── Pinning verification — vCPU thread affinity after warm boot ──

#[test]
fn test_warm_boot_pinning_verification() {
    install_sigusr1_handler();

    let available_cores = get_thread_affinity(0);
    if available_cores.len() < 2 {
        eprintln!(
            "Skipping: need at least 2 cores, have {}",
            available_cores.len()
        );
        return;
    }
    let current_core = unsafe { libc::sched_getcpu() } as usize;
    let target_core = available_cores
        .iter()
        .copied()
        .find(|&c| c != current_core)
        .unwrap();

    let elf_path = match guest_app_path("simple_halt") {
        Some(p) => p,
        None => {
            eprintln!("Skipping: simple_halt binary not found");
            return;
        }
    };

    let mut pool = pool_with_one_shell(TEST_MEMORY);
    let shell = pool.acquire(TEST_MEMORY, 1).expect("acquire shell");
    let mut mvm = ManagedVm::from_warm_shell(
        0,
        shell,
        test_vm_config(),
        VmPriorityClass::BestEffort,
        VmSchedulingConfig::default(),
    )
    .expect("from_warm_shell");

    let boot_pins = vec![(0usize, target_core)];
    mvm.boot_with_pinned_cores(&elf_path, None, &boot_pins)
        .expect("boot_with_pinned_cores");

    let tid = mvm.vcpu_tids[0];
    assert_ne!(tid, 0, "vCPU TID should be set after boot");
    let affinity = get_thread_affinity(tid);
    assert_eq!(
        affinity,
        std::collections::HashSet::from([target_core]),
        "vCPU thread should be pinned to target_core={}, got {:?}",
        target_core,
        affinity
    );

    mvm.wait_shutdown();
    let (shell, served_size) = mvm.take_warm_shell().expect("take warm shell");
    pool.release(shell, served_size);
}

#[test]
fn test_multi_cycle_warm_boot_pinning_survives_reuse() {
    let elf_path = match guest_app_path("simple_halt") {
        Some(p) => p,
        None => {
            eprintln!("Skipping: simple_halt binary not found");
            return;
        }
    };

    let available_cores = get_thread_affinity(0);
    let current_core = unsafe { libc::sched_getcpu() } as usize;
    let mut non_current_cores = available_cores
        .into_iter()
        .filter(|&core| core != current_core);
    let core_a = match non_current_cores.next() {
        Some(core) => core,
        None => {
            eprintln!("Skipping: need at least 2 non-current cores");
            return;
        }
    };
    let core_b = match non_current_cores.next() {
        Some(core) => core,
        None => {
            eprintln!("Skipping: need at least 2 non-current cores");
            return;
        }
    };

    let mut pool = pool_with_one_shell(TEST_MEMORY);

    for (cycle, target_core) in [core_a, core_b, core_a].into_iter().enumerate() {
        let shell = pool.acquire(TEST_MEMORY, 1).expect("acquire shell");
        let mut mvm = ManagedVm::from_warm_shell(
            cycle,
            shell,
            test_vm_config(),
            VmPriorityClass::BestEffort,
            VmSchedulingConfig::default(),
        )
        .expect("from_warm_shell");

        mvm.boot_with_pinned_cores(&elf_path, None, &[(0, target_core)])
            .expect("boot_with_pinned_cores");

        let tid = mvm.vcpu_tids[0];
        assert_ne!(tid, 0, "vCPU TID should be set after boot");
        let affinity = get_thread_affinity(tid);
        assert_eq!(
            affinity,
            std::collections::HashSet::from([target_core]),
            "cycle {cycle}: vCPU thread should stay pinned to core {target_core}, got {:?}",
            affinity
        );

        mvm.wait_shutdown();
        let (shell, served_size) = mvm
            .take_warm_shell()
            .expect("take_warm_shell should return shell");
        pool.release(shell, served_size);
    }
}

#[test]
fn test_warm_boot_multi_vcpu_pinning() {
    let elf_path = match guest_app_path("simple_halt") {
        Some(p) => p,
        None => {
            eprintln!("Skipping: simple_halt binary not found");
            return;
        }
    };

    let available_cores = get_thread_affinity(0);
    let current_core = unsafe { libc::sched_getcpu() } as usize;
    let mut non_current_cores = available_cores
        .into_iter()
        .filter(|&core| core != current_core);
    let core_x = match non_current_cores.next() {
        Some(core) => core,
        None => {
            eprintln!("Skipping: need at least 2 non-current cores");
            return;
        }
    };
    let core_y = match non_current_cores.next() {
        Some(core) => core,
        None => {
            eprintln!("Skipping: need at least 2 non-current cores");
            return;
        }
    };

    let mut pool = WarmPool::new(
        WarmPoolConfig {
            pre_warm_specs: vec![(1, TEST_MEMORY)],
            max_vcpus_per_shell: 2,
            max_shells: 4,
        },
        test_tsc(),
    );

    let shell = pool.acquire(TEST_MEMORY, 1).expect("acquire shell");
    let mut mvm = ManagedVm::from_warm_shell(
        0,
        shell,
        VmConfig {
            num_vcpus: 2,
            memory_size: TEST_MEMORY,
            host_tsc: HostTscSource::Fixed(test_tsc()),
            ..VmConfig::default()
        },
        VmPriorityClass::BestEffort,
        VmSchedulingConfig::default(),
    )
    .expect("from_warm_shell");

    mvm.boot_with_pinned_cores(&elf_path, None, &[(0, core_x), (1, core_y)])
        .expect("boot_with_pinned_cores");

    let tid0 = mvm.vcpu_tids[0];
    let tid1 = mvm.vcpu_tids[1];
    assert_ne!(tid0, 0, "first vCPU TID should be set after boot");
    assert_ne!(tid1, 0, "second vCPU TID should be set after boot");

    let affinity0 = get_thread_affinity(tid0);
    let affinity1 = get_thread_affinity(tid1);
    assert_eq!(
        affinity0,
        std::collections::HashSet::from([core_x]),
        "first vCPU should be pinned to core_x={}, got {:?}",
        core_x,
        affinity0
    );
    assert_eq!(
        affinity1,
        std::collections::HashSet::from([core_y]),
        "second vCPU should be pinned to core_y={}, got {:?}",
        core_y,
        affinity1
    );

    mvm.wait_shutdown();
    let (shell, served_size) = mvm
        .take_warm_shell()
        .expect("take_warm_shell should return shell");
    pool.release(shell, served_size);
}
