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

#[path = "../../hyperflux-vmm/tests/common/guests.rs"]
mod guests;

use std::sync::Once;
use std::sync::atomic::Ordering;
#[cfg(feature = "testing")]
use std::sync::mpsc;
use std::thread;
use std::time::{Duration, Instant};

use fluxion::managed_vm::ManagedVm;
use fluxion::warm_pool::{WarmPool, WarmPoolConfig};
use hyperflux_common::{
    METRICS_MAGIC, METRICS_VERSION, MetricsBlockHeader, VcpuControlBlock, control_block_addr,
    metrics_block_addr,
    net::{NetMode, NetPacketLane, NetQueueHeader, NetRegionHeader},
};
use hyperflux_vmm::orchestrator::{VmPriorityClass, VmSchedulingConfig};
use hyperflux_vmm::vm::VmConfig;
use hyperflux_vmm::{HostTscKHz, HostTscSource};

use guests::guest_app_path;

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
    let mut mvm = ManagedVm::from_warm_shell_named(
        vm_id,
        format!("warm-{vm_id}"),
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
    pool.wait_for_recycling();

    pool.acquire(TEST_MEMORY, 1)
        .expect("shell should be back in pool after release")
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
    let elf_path = guest_app_path("simple_halt");

    let mut pool = pool_with_one_shell(TEST_MEMORY);
    assert_eq!(pool.len(), 1);

    // === Cycle 1: Acquire → boot → shutdown → return ===
    let shell = pool
        .acquire(TEST_MEMORY, 1)
        .expect("acquire should succeed");
    assert_eq!(pool.len(), 0, "pool empty after acquire");

    let config = test_vm_config();
    let mut mvm = ManagedVm::from_warm_shell_named(
        0, // vm_id
        "warm-cycle-0".to_string(),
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
    pool.wait_for_recycling();
    assert_eq!(pool.len(), 1, "pool should have 1 shell after release");
}

#[cfg(feature = "testing")]
#[test]
fn test_warm_shutdown_retries_a_missed_kvm_exit_nudge() {
    let elf_path = guest_app_path("adversarial_donor_compute");

    let mut pool = pool_with_one_shell(TEST_MEMORY);
    let shell = pool
        .acquire(TEST_MEMORY, 1)
        .expect("pool should have a shell");
    let mut mvm = ManagedVm::from_warm_shell_named(
        0,
        "warm-missed-shutdown-nudge".to_string(),
        shell,
        test_vm_config(),
        VmPriorityClass::BestEffort,
        VmSchedulingConfig::default(),
    )
    .expect("from_warm_shell should succeed");
    mvm.boot(&elf_path, None).expect("warm boot should succeed");

    let core_id = hyperflux_vmm::VCpu::get_current_affinity()
        .expect("read test affinity")
        .into_iter()
        .next()
        .expect("test must have one allowed CPU");
    assert!(
        mvm.test_wake_dormant_persistent_vcpu(0, core_id),
        "persistent vCPU should wake"
    );

    let ready_deadline = Instant::now() + Duration::from_secs(2);
    loop {
        let serial = String::from_utf8_lossy(&mvm.serial_output.lock().unwrap()).into_owned();
        if serial.contains("adversarial_donor_compute: batch 3") {
            break;
        }
        assert!(
            Instant::now() < ready_deadline,
            "compute-bound guest did not become active; serial={serial:?}"
        );
        thread::yield_now();
    }
    thread::sleep(Duration::from_millis(25));

    mvm.test_suppress_shutdown_nudges(1);
    let tid = mvm.vcpu_tids[0];
    let (rescue_cancel_tx, rescue_cancel_rx) = mpsc::channel();
    let rescue = thread::spawn(move || {
        if rescue_cancel_rx
            .recv_timeout(Duration::from_millis(250))
            .is_err()
        {
            unsafe {
                libc::syscall(libc::SYS_tgkill, libc::getpid(), tid, libc::SIGUSR1);
            }
        }
    });

    let shutdown_started = Instant::now();
    mvm.wait_shutdown();
    let shutdown_elapsed = shutdown_started.elapsed();
    let _ = rescue_cancel_tx.send(());
    rescue.join().expect("join rescue nudge");

    assert!(
        shutdown_elapsed < Duration::from_millis(100),
        "warm shutdown relied on the 250 ms rescue nudge instead of retrying: {shutdown_elapsed:?}"
    );
}

// ── Multi-cycle lifecycle — persistent threads survive reuse ──

#[test]
fn test_multi_cycle_persistent_threads_survive() {
    let elf_path = guest_app_path("simple_halt");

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
        let mut mvm = ManagedVm::from_warm_shell_named(
            cycle,
            format!("warm-cycle-{cycle}"),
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
        pool.wait_for_recycling();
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
    control_block.oldest_ready_tsc = 0x5555_6666_7777_8888;
    control_block.reserved = [0xAA; 24];
    let stats = unsafe {
        &*(mem_slice
            .as_ptr()
            .add(hyperflux_common::vcpu_stats_addr(0) as usize)
            as *const hyperflux_common::VcpuStats)
    };
    stats.steal_count.store(7, Ordering::Relaxed);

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
    let net_control_offset = test_vm_config().net_region_layout().base as usize;
    let net_header =
        unsafe { &mut *(mem_slice.as_ptr().add(net_control_offset) as *mut NetRegionHeader) };
    let mut dirty_header = NetRegionHeader::new_with_mode(NetMode::Packet);
    dirty_header.abi_version = 0xFFFF_FFFF;
    dirty_header.mode = 0xEE;
    dirty_header.flags = 0x5555;
    dirty_header.device_config_offset = 0x0102_0304;
    dirty_header.device_status_offset = 0x0506_0708;
    dirty_header.packet_arena_offset = 0x6162_6364;
    dirty_header.packet_buf_size = 0x7172_7374;
    dirty_header.packet_slot_count = 0x8182_8384;
    dirty_header.tx_packet_slots = 0x9192_9394;
    dirty_header.rx_packet_slots = 0xA1A2_A3A4;
    dirty_header.wake_interest_offset = 0xB1B2_B3B4;
    *net_header = dirty_header;
    unsafe {
        &*(mem_slice
            .as_ptr()
            .add(hyperflux_common::RUNTIME_YIELD_BASE as usize)
            as *const hyperflux_common::RuntimeYieldBlock)
    }
    .publish_sleep_deadline(0, 1);
    let lane = NetPacketLane::new(0);
    let lane_queue_offsets = [
        lane.tx_queue_offset,
        lane.rx_queue_offset,
        lane.rx_release_queue_offset,
    ];
    for offset in lane_queue_offsets {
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
    pool.wait_for_recycling();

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
    assert_eq!(
        control_block.abi_version,
        hyperflux_common::CONTROL_PLANE_ABI_VERSION
    );
    // No thread waits. Zero would mean one that waits since the guest started.
    assert_eq!(control_block.oldest_ready_tsc, u64::MAX);
    assert_eq!(control_block.reserved, [0; 24]);
    let stats = unsafe {
        &*(mem_slice
            .as_ptr()
            .add(hyperflux_common::vcpu_stats_addr(0) as usize)
            as *const hyperflux_common::VcpuStats)
    };
    assert_eq!(stats.steal_count.load(Ordering::Relaxed), 0);

    // A deadline from the previous tenant would wake the next one's vCPUs.
    let lanes = unsafe {
        &*(mem_slice
            .as_ptr()
            .add(hyperflux_common::RUNTIME_YIELD_BASE as usize)
            as *const hyperflux_common::RuntimeYieldBlock)
    };
    assert_eq!(
        lanes.lane_snapshot(0).unwrap().sleep_deadline_tsc,
        hyperflux_common::SLEEP_DEADLINE_NONE
    );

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
    assert_eq!(net_header.mode, 0);
    assert_eq!(net_header.packet_arena_offset, 0);
    assert_eq!(net_header.packet_buf_size, 0);
    assert_eq!(net_header.packet_slot_count, 0);
    for offset in lane_queue_offsets {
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
    pool.wait_for_recycling();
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
    pool.wait_for_recycling();
    let shell = pool
        .acquire(TEST_MEMORY, 1)
        .expect("acquire after 32MB release");
    assert_eq!(
        shell.warm_watermark,
        64 * MB,
        "watermark should stay at 64MB (monotonic — never decreases)"
    );
}

#[test]
#[cfg(feature = "testing")]
fn warmup_shutdown_exits_kvm_without_waiting_for_guest_halt() {
    let mut pool = pool_with_one_shell(TEST_MEMORY);
    let mut shell = pool.acquire(TEST_MEMORY, 1).expect("acquire warm shell");
    // A warmup guest that never HLTs must still obey host shutdown.
    shell.vm.load_code(&[0xeb, 0xfe]).expect("load busy warmup");
    let worker = shell.persistent_threads.remove(0);
    *worker.shared_state.lock().unwrap() = None;
    *worker.warmup_reset.lock().unwrap() = Some((
        shell.reset_state.clone(),
        hyperflux_common::GUEST_CODE_START,
        hyperflux_common::STACK_TOP,
    ));
    worker
        .wake(None, "busy warmup shutdown test")
        .expect("wake warmup");
    thread::sleep(Duration::from_millis(10));
    let (done_tx, done_rx) = mpsc::channel();
    let join = thread::spawn(move || {
        drop(worker);
        let _ = done_tx.send(());
    });
    let stopped = done_rx.recv_timeout(Duration::from_millis(100)).is_ok();
    if !stopped {
        // Rescue the old behavior before reporting failure, retaining VM memory
        // until its persistent thread has actually exited.
        shell
            .vm
            .load_code(&[0xf4, 0xeb, 0xfd])
            .expect("rescue with HLT");
        if done_rx.recv_timeout(Duration::from_secs(2)).is_err() {
            std::process::abort();
        }
    }
    join.join().expect("join warmup shutdown");
    assert!(stopped, "warmup shutdown required a guest HLT rescue");
}

#[test]
fn test_pool_drops_while_it_recycles_a_shell() {
    let mut pool = pool_with_one_shell(TEST_MEMORY);
    let shell = pool.acquire(TEST_MEMORY, 1).expect("acquire warm shell");
    let warmup = shell.persistent_threads[0].wake_generation.clone();
    let generation = warmup.load(Ordering::Acquire);
    // The larger the served size, the longer the warmup guest runs.
    pool.release(shell, 1024 * MB);
    let deadline = Instant::now() + Duration::from_secs(10);
    while warmup.load(Ordering::Acquire) == generation {
        assert!(Instant::now() < deadline, "the warmup guest never started");
        thread::yield_now();
    }
    drop(pool);
}
