//! Guests that use the Rust standard library. Their sources are in
//! `fluxos-std/guests`; the feature `std-guests` builds them.

use std::fs;
use std::io::Write;
use std::os::unix::fs::symlink;
use std::path::{Path, PathBuf};
use std::sync::LazyLock;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use goblin::elf::{Elf, sym::STB_GLOBAL};
use hyperflux_vmm::control::TransitionError;
use hyperflux_vmm::waiting_threads::SlowDisk;
use hyperflux_vmm::{AttachedDirSpec, ShutdownReason, VcpuState, Vm, VmConfig, VmOutput};

mod common;
use common::attached_dir::allow_many_files;
use common::interactive::InteractiveVm;
use common::{
    build_vm, init_tracing, load_avx2_guest_binary, load_guest_app_binary, load_std_guest_binary,
};

const MEMORY_SIZE: u64 = 256 << 20;

fn config(num_vcpus: usize, args: &[&str]) -> VmConfig {
    VmConfig {
        num_vcpus,
        memory_size: MEMORY_SIZE,
        args: args.iter().map(|arg| arg.to_string()).collect(),
        ..VmConfig::default()
    }
}

/// The two directories that the guest `checks` reads.
static FILES: LazyLock<[PathBuf; 2]> = LazyLock::new(|| {
    make_files(&Path::new(env!("CARGO_TARGET_TMPDIR")).join("fluxos-std"))
        .expect("make the files for the guest")
});

fn make_files(root: &Path) -> std::io::Result<[PathBuf; 2]> {
    if root.exists() {
        fs::remove_dir_all(root)?;
    }
    let (files, other) = (root.join("files"), root.join("other"));
    for directory in [
        &files.join("deep/er"),
        &files.join("none"),
        &files.join("many"),
        &other,
    ] {
        fs::create_dir_all(directory)?;
    }

    fs::write(files.join("hello"), "hello\nworld\n")?;
    fs::File::options()
        .write(true)
        .open(files.join("hello"))?
        .set_modified(UNIX_EPOCH + Duration::new(1_700_000_000, 123_456_789))?;
    fs::write(files.join("empty"), "")?;
    fs::write(files.join("naïve [name]"), "name")?;
    fs::write(files.join("deep/er/file"), "deep")?;
    fs::write(other.join("hello"), "other")?;
    let big: Vec<u8> = (0..(20 << 20) + 123).map(|i| (i % 251) as u8).collect();
    fs::write(files.join("small"), &big[..50_000])?;
    fs::write(files.join("big"), big)?;
    fs::write(files.join("growing"), "")?;
    for number in 0..3000 {
        let name = format!("a file with number {number}");
        fs::write(files.join("many").join(&name), &name)?;
    }

    symlink("deep", files.join("to-deep"))?;
    symlink("../other/hello", files.join("to-other"))?;
    symlink("loop", files.join("loop"))?;
    Ok([files, other])
}

/// What the guest `checks` expects.
fn config_for_checks(num_vcpus: usize) -> VmConfig {
    // It also finds out how many files it can open.
    allow_many_files();
    VmConfig {
        env: [("GREETING", "hello world"), ("EMPTY", "")]
            .map(|(name, value)| (name.to_string(), value.to_string()))
            .to_vec(),
        ..config_with_files(num_vcpus, &["first", "two words"])
    }
}

fn config_with_files(num_vcpus: usize, args: &[&str]) -> VmConfig {
    VmConfig {
        attached_dirs: attached(&FILES),
        ..config(num_vcpus, args)
    }
}

fn attached(files: &[PathBuf; 2]) -> Vec<AttachedDirSpec> {
    ["files", "other"]
        .into_iter()
        .zip(files)
        .map(|(label, host_path)| AttachedDirSpec {
            label: label.to_string(),
            host_path: host_path.clone(),
        })
        .collect()
}

fn run(name: &str, config: VmConfig) -> VmOutput {
    run_program(&load_std_guest_binary(name), config)
}

fn run_program(program: &[u8], config: VmConfig) -> VmOutput {
    run_vm(program, config).0
}

fn run_vm(program: &[u8], config: VmConfig) -> (VmOutput, Vm) {
    init_tracing();
    let num_vcpus = config.num_vcpus;
    let mut vm = build_vm(program, config);
    for vcpu in 0..num_vcpus {
        vm.activate_on_core(vcpu, vcpu);
    }
    (vm.run().expect("run the VM"), vm)
}

fn run_checks(config: VmConfig) {
    let now = || SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
    let before = now();
    let output = run("checks", config);
    let after = now();
    let text = &output.serial_output;
    assert!(
        matches!(output.shutdown_reason, ShutdownReason::Halted),
        "stopped because of {:?}:\n{text}",
        output.shutdown_reason
    );
    for line in [
        "to standard output",
        "to standard error",
        "all checks passed",
    ] {
        assert!(text.contains(line), "no '{line}' in:\n{text}");
    }

    // The functions that are registered to run at the end, by their priorities.
    let at_the_end: Vec<&str> = text
        .lines()
        .skip_while(|line| *line != "all checks passed")
        .skip(1)
        .collect();
    assert_eq!(
        at_the_end,
        [0, 200, 101].map(|n| format!("after main: {n}"))
    );

    let guest_time = text
        .lines()
        .find_map(|line| line.strip_prefix("nanoseconds since 1970: "))
        .and_then(|time| time.parse().ok())
        .map(Duration::from_nanos)
        .expect("the guest prints the time");
    assert!(
        (before..=after).contains(&guest_time),
        "the guest's clock shows {guest_time:?}, not between {before:?} and {after:?}"
    );
}

#[test]
fn std_checks_pass_on_1_vcpu() {
    run_checks(config_for_checks(1));
}

#[test]
fn std_checks_pass_on_4_vcpus() {
    run_checks(config_for_checks(4));
}

/// Nothing is in the memory of the host, so each call has to wait.
#[test]
fn std_checks_pass_with_a_slow_disk() {
    // The driver only reads from local filesystems, and the one with the sources may be another.
    let root = std::env::temp_dir().join(format!("fluxos-std-{}", std::process::id()));
    let files = make_files(&root).expect("make the files for the guest");
    let disk = SlowDisk::that_answers();
    for num_vcpus in [1, 4] {
        run_checks(VmConfig {
            attached_dirs: attached(&files),
            ..config_for_checks(num_vcpus)
        });
    }

    // The other threads can run while one reads, so FluxOS leaves reads to the driver.
    for num_vcpus in [1, 4] {
        let config = VmConfig {
            attached_dirs: attached(&files),
            ..config_with_files(num_vcpus, &["many-threads"])
        };
        let (output, vm) = run_vm(&load_std_guest_binary("file_calls"), config);
        assert!(
            matches!(output.shutdown_reason, ShutdownReason::Halted),
            "{}",
            output.serial_output
        );
        assert!(vm.attached_dir().new_calls() > 0);
    }
    drop(disk);
    fs::remove_dir_all(&root).unwrap();
}

/// Leaving the VM costs more than what the host then does for a small file. So a program gets
/// what it will probably ask next with the answer to what it has asked.
#[test]
fn std_programs_rarely_leave_the_vm_for_files() {
    let program = load_std_guest_binary("file_calls");
    let calls = |arg| {
        let (output, vm) = run_vm(&program, config_with_files(1, &[arg]));
        assert!(
            matches!(output.shutdown_reason, ShutdownReason::Halted),
            "{arg} printed:\n{}",
            output.serial_output
        );
        vm.attached_dir().calls() + vm.attached_dir().new_calls()
    };
    // FluxOS asks again if the program was slow, for example because the machine is busy.
    let few = |calls: u64| calls + calls / 5;
    assert!((100..=few(100)).contains(&calls("whole-files")));
    assert!((100..=few(100)).contains(&calls("directories")));
    // 20 MB in pieces of 64 KB, although the program asks for 8 KB.
    assert!((300..=1000).contains(&calls("small-pieces")));

    // There are no more files open than FluxOS has memory for what comes with them.
    allow_many_files();
    assert!((1000..=5000).contains(&calls("many-open-files")));
    // Each call can close four of them.
    assert!((1000..=few(1250)).contains(&calls("closed-together")));
}

/// A program sees what the host writes to a file that it has open, also after it has been at
/// its end.
#[test]
fn std_programs_see_a_file_grow() {
    init_tracing();
    let path = FILES[0].join("growing");
    fs::write(&path, "start").unwrap();
    let vm = InteractiveVm::boot_with_active_vcpus_and_config(
        &load_std_guest_binary("file_calls"),
        config_with_files(1, &["follow"]),
        &[(0, 0)],
    );
    let mut content = "start".to_string();
    for part in ["", " more", " and the end"] {
        content.push_str(part);
        // Writing all of it again would make the file empty for a moment.
        let mut file = fs::File::options().append(true).open(&path).unwrap();
        file.write_all(part.as_bytes()).unwrap();
        let line = format!("content: {content}\n");
        let printed = vm.wait_until(Duration::from_secs(10), |vm| {
            // It gives up its core when it has nothing to do or waits for the disk.
            if vm.control.vcpu_state(0) == VcpuState::Yielded {
                vm.publish_wake(0, 0);
            }
            vm.serial_text().contains(&line)
        });
        assert!(printed, "no '{content}' in:\n{}", vm.serial_text());
    }
    let output = vm.finish();
    assert!(!output.contains("PANIC"), "the guest crashed:\n{output}");
}

/// A poller also works without a network, for programs that only use its wakers.
#[test]
fn std_poller_works_without_a_network() {
    for num_vcpus in [1, 4] {
        let output = run("poller", config(num_vcpus, &["alone"]));
        let text = &output.serial_output;
        assert!(text.contains("alone: all checks passed"), "{text}");
    }
}

/// Returns whether the functions ran that are registered to run at the end.
fn assert_ending(name: &str, reason: ShutdownReason, message: &str) -> bool {
    let output = run("endings", config(2, &[name]));
    let text = &output.serial_output;
    assert_eq!(output.shutdown_reason, reason, "'{name}' printed:\n{text}");
    assert!(
        text.contains(message),
        "'{name}' should print '{message}':\n{text}"
    );
    text.contains("the last function ran\nthe first function ran\n")
}

#[test]
fn std_programs_report_their_status() {
    for (name, reason) in [
        ("return", ShutdownReason::Halted),
        ("exit", ShutdownReason::Halted),
        ("leave-threads", ShutdownReason::Halted),
        ("return-status", ShutdownReason::Failed(3)),
        ("exit-status", ShutdownReason::Failed(4)),
        ("exit-in-thread", ShutdownReason::Failed(5)),
        // The second status counts.
        ("exit-again", ShutdownReason::Failed(6)),
    ] {
        assert!(assert_ending(name, reason, name), "{name}");
    }
}

#[test]
fn std_programs_report_a_crash() {
    for (name, message) in [
        ("panic", "PANIC: thread 'main'"),
        ("panic-in-thread", "in a thread, on purpose"),
        ("abort", "abort"),
        ("out-of-memory", "memory allocation of 1048576 bytes failed"),
    ] {
        assert!(
            !assert_ending(name, ShutdownReason::Panicked, message),
            "{name}"
        );
    }
}

/// The page below the stack of a thread is not mapped, and the CPU has no stack to
/// report that on.
#[test]
fn std_stack_overflow_stops_the_vm() {
    let output = run("endings", config(1, &["stack-overflow"]));
    assert!(
        matches!(output.shutdown_reason, ShutdownReason::Shutdown),
        "ended with {:?}:\n{}",
        output.shutdown_reason,
        output.serial_output
    );
}

#[test]
fn programs_use_avx2_only_with_the_feature() {
    if !is_x86_feature_detected!("avx2") {
        eprintln!("SKIP: this CPU has no AVX2");
        return;
    }
    let (with, without) = (load_avx2_guest_binary(), load_std_guest_binary("avx2"));
    let run = |program, arg| run_program(program, config(2, &[arg]));

    let output = run(&with, "use");
    let text = &output.serial_output;
    assert!(
        matches!(output.shutdown_reason, ShutdownReason::Halted)
            && text.contains("AVX2 detected: true")
            && text.contains("sum: 42"),
        "{:?}:\n{text}",
        output.shutdown_reason
    );

    // Libraries that ask the CPU first use something else.
    let output = run(&without, "detect");
    let text = &output.serial_output;
    assert!(
        matches!(output.shutdown_reason, ShutdownReason::Halted)
            && text.contains("AVX2 detected: false"),
        "{:?}:\n{text}",
        output.shutdown_reason
    );

    // A program that does not ask must not go on with wrong registers.
    let output = run(&without, "use");
    let text = &output.serial_output;
    assert!(
        matches!(output.shutdown_reason, ShutdownReason::Panicked)
            && text.contains("PANIC: the program used an AVX instruction")
            && text.contains("Enable the feature `avx2` of hyperflux-fluxos"),
        "{:?}:\n{text}",
        output.shutdown_reason
    );
}

/// Takes the core of a vCPU at the instruction that it is at, and gives it back.
fn preempt(vm: &InteractiveVm, vcpu: usize) {
    let mut parking = false;
    let requested = vm.wait_until(Duration::from_secs(5), |vm| {
        match vm.request_forced_park(vcpu) {
            Ok(()) => parking = true,
            // It gave its core up because it had nothing to run.
            Err(TransitionError::IllegalTransition {
                from: VcpuState::Yielded,
                ..
            }) => {}
            // It has not run since its last wake.
            Err(TransitionError::IllegalTransition {
                from: VcpuState::Active(_),
                ..
            }) => return false,
            Err(error) => panic!("cannot park vCPU {vcpu}: {error:?}"),
        }
        true
    });
    assert!(
        requested && (!parking || vm.wait_for_forced_park(vcpu, Duration::from_secs(1))),
        "vCPU {vcpu} did not give up its core. State: {:?}, status: {:?}, serial:\n{}",
        vm.control.vcpu_state(vcpu),
        vm.control.check_status(vcpu),
        vm.serial_text()
    );
    vm.publish_wake(vcpu, vcpu);
}

/// A thread gets its registers and thread-local variables back when the host has
/// taken its core at any instruction and other threads ran on the vCPU since.
#[test]
fn std_threads_survive_forced_preemption() {
    assert_threads_survive_forced_preemption(&load_std_guest_binary("preempted"), &[]);
}

#[test]
fn avx_registers_survive_forced_preemption() {
    if !is_x86_feature_detected!("avx2") {
        eprintln!("SKIP: this CPU has no AVX2");
        return;
    }
    assert_threads_survive_forced_preemption(&load_avx2_guest_binary(), &["preempted"]);
}

fn assert_threads_survive_forced_preemption(program: &[u8], args: &[&str]) {
    init_tracing();
    let vm = InteractiveVm::boot_with_active_vcpus_and_config(
        program,
        config(2, args),
        &[(0, 0), (1, 1)],
    );
    // FluxOS has no time slices: a thread that waits for a vCPU gets one only when
    // the host takes a core and gives it back.
    let every_thread_finished = |parts: usize| {
        let text = vm.serial_text();
        (0..4).all(|thread| text.contains(&format!("thread {thread} finished part {parts}\n")))
    };
    let deadline = Instant::now() + Duration::from_secs(60);
    assert!(
        vm.wait_until(Duration::from_secs(10), |vm| vm
            .serial_text()
            .contains("finished part 0")),
        "the threads did not start:\n{}",
        vm.serial_text()
    );
    let mut cycles = 0;
    while cycles < 100 || !every_thread_finished(5) {
        assert!(
            Instant::now() < deadline,
            "after {cycles} preemptions of each vCPU, some threads made no progress:\n{}",
            vm.serial_text()
        );
        for vcpu in 0..2 {
            preempt(&vm, vcpu);
            std::thread::sleep(Duration::from_millis(10));
        }
        cycles += 1;
    }
    let output = vm.finish();
    assert!(!output.contains("PANIC"), "the guest crashed:\n{output}");
}

/// Locks, waits and wakes work wherever the host interrupts them.
#[test]
fn std_checks_pass_while_the_host_takes_cores() {
    init_tracing();
    let vm = InteractiveVm::boot_with_active_vcpus_and_config(
        &load_std_guest_binary("checks"),
        config_for_checks(4),
        &[(0, 0), (1, 1), (2, 2), (3, 3)],
    );
    let deadline = Instant::now() + Duration::from_secs(60);
    let mut cycles = 0;
    while !vm.serial_text().contains("all checks passed") {
        if vm.serial_text().contains("PANIC") || Instant::now() > deadline {
            // Let the guest finish its message.
            std::thread::sleep(Duration::from_millis(100));
            let text = vm.serial_text();
            panic!("after {cycles} preemptions of each vCPU:\n{text}");
        }
        for vcpu in 0..4 {
            preempt(&vm, vcpu);
        }
        cycles += 1;
    }
    assert!(cycles >= 10, "only {cycles} preemptions of each vCPU");
}

/// Rust's own libraries define the same functions, and those are slow for short copies.
#[test]
fn guests_copy_with_the_functions_of_fluxos() {
    for (guest, program) in [
        ("checks", load_std_guest_binary("checks")),
        ("packet_listener", load_guest_app_binary("packet_listener")),
    ] {
        let elf = Elf::parse(&program).unwrap();
        for name in ["memcpy", "memmove", "memset"] {
            let symbol = elf
                .syms
                .iter()
                .find(|symbol| elf.strtab.get_at(symbol.st_name) == Some(name))
                .unwrap_or_else(|| panic!("{guest} has no {name}"));
            // Those of Rust are hidden, so the linker makes them local.
            assert_eq!(symbol.st_bind(), STB_GLOBAL, "{name} in {guest}");
        }
    }
}
