#!/usr/bin/env python3
"""Shared hello-world VM runtime matrix for evaluation harnesses.

Linux-based VMMs share the same static initramfs/rootfs. VM-specific systems
use the smallest local hello path their source tree exposes. Experiment-specific
harnesses import this module so memory-footprint and cold-start measurements
exercise the same guest/runtime surface.
"""

from __future__ import annotations

import argparse
import csv
import json
import os
import shutil
import signal
import statistics
import subprocess
import sys
import time
import uuid
from dataclasses import dataclass, field
from pathlib import Path
from typing import Callable, Iterable


EXP_ROOT = Path(__file__).resolve().parent
EVAL_ROOT = EXP_ROOT.parent
REPO_ROOT = EVAL_ROOT.parent
BUILD_DIR = EXP_ROOT / "build"
LINUX_INIT = BUILD_DIR / "hello-init"
LINUX_INITRAMFS = BUILD_DIR / "hello-initramfs.cpio"
OCI_ROOTFS = BUILD_DIR / "oci-rootfs"
UNIKRAFT_APP = EXP_ROOT / "guests/unikraft-hello"
UNIKRAFT_QEMU_BUILD = BUILD_DIR / "unikraft-hello-qemu"
UNIKRAFT_FC_BUILD = BUILD_DIR / "unikraft-hello-firecracker"
DANDELION_HELLO_BINARY = REPO_ROOT / "deps/dandelion/machine_interface/tests/data/test_elf_kvm_x86_64_basic"
KATA_DIR = Path("/opt/kata")
KATA_RS_DIR = Path("/opt/kata-rs")
KATA_KERNEL = KATA_DIR / "share/kata-containers/vmlinux.container"
DEFAULT_KERNEL = KATA_KERNEL
READY_MARKER = "MEM_OVERHEAD"


class SkipTarget(Exception):
    pass


class TargetFailed(Exception):
    pass


@dataclass
class RunConfig:
    out_dir: Path
    guest_mem_mib: int
    vcpus: int
    samples: int
    interval_s: float
    steady_wait_s: float
    boot_timeout_s: float
    build: bool
    require_all: bool


@dataclass
class Subject:
    name: str
    process: subprocess.Popen | None = None
    marker_paths: list[Path] = field(default_factory=list)
    stop: Callable[[], None] | None = None
    pid_supplier: Callable[[], set[int]] | None = None
    metadata: dict = field(default_factory=dict)

    def pids(self) -> set[int]:
        pids: set[int] = set()
        if self.process is not None and self.process.poll() is None:
            pids.add(self.process.pid)
            pids |= descendants_of({self.process.pid})
            try:
                pids |= pids_in_pgid(os.getpgid(self.process.pid))
            except ProcessLookupError:
                pass
        if self.pid_supplier is not None:
            supplied = self.pid_supplier()
            pids |= supplied
            pids |= descendants_of(supplied)
        return {pid for pid in pids if Path(f"/proc/{pid}").exists()}

    def terminate(self) -> None:
        if self.process is not None and self.process.poll() is None:
            terminate_process_group(self.process)
        if self.stop is not None:
            self.stop()


@dataclass
class Target:
    name: str
    description: str
    launch: Callable[[RunConfig, Path], Subject]


def run(cmd: list[str], *, cwd: Path = REPO_ROOT, timeout: float | None = None) -> subprocess.CompletedProcess:
    return subprocess.run(cmd, cwd=cwd, text=True, capture_output=True, timeout=timeout)


def checked(cmd: list[str], *, cwd: Path = REPO_ROOT, timeout: float | None = None) -> None:
    proc = run(cmd, cwd=cwd, timeout=timeout)
    if proc.returncode != 0:
        raise TargetFailed(
            f"command failed ({proc.returncode}): {' '.join(cmd)}\n"
            f"stdout:\n{proc.stdout}\nstderr:\n{proc.stderr}"
        )


def which(candidates: Iterable[str | Path]) -> Path | None:
    for candidate in candidates:
        path = Path(candidate)
        if path.is_absolute() or "/" in str(candidate):
            if path.exists() and os.access(path, os.X_OK):
                return path
            continue
        found = shutil.which(str(candidate))
        if found:
            return Path(found)
    return None


def build_common_assets() -> None:
    BUILD_DIR.mkdir(parents=True, exist_ok=True)
    source = EXP_ROOT / "guests/linux/hello_init.c"
    cc = shutil.which("musl-gcc") or shutil.which("gcc")
    if cc is None:
        raise TargetFailed("no C compiler found for Linux hello init")

    if needs_rebuild(LINUX_INIT, [source]):
        cmd = [cc, "-static", "-Os", "-s", "-Wall", "-Wextra", "-o", str(LINUX_INIT), str(source)]
        checked(cmd, cwd=EXP_ROOT)

    root = BUILD_DIR / "initramfs-root"
    if needs_rebuild(LINUX_INITRAMFS, [LINUX_INIT]):
        if root.exists():
            shutil.rmtree(root)
        for subdir in ["dev", "proc", "sys"]:
            (root / subdir).mkdir(parents=True, exist_ok=True)
        shutil.copy2(LINUX_INIT, root / "init")
        os.chmod(root / "init", 0o755)
        with LINUX_INITRAMFS.open("wb") as out:
            proc = subprocess.run(
                ["sh", "-c", "find . -print0 | cpio --null -o --format=newc"],
                cwd=root,
                stdout=out,
                stderr=subprocess.PIPE,
                text=False,
            )
        if proc.returncode != 0:
            raise TargetFailed(f"cpio failed: {proc.stderr.decode(errors='replace')}")

    if OCI_ROOTFS.exists():
        shutil.rmtree(OCI_ROOTFS)
    OCI_ROOTFS.mkdir(parents=True)
    shutil.copy2(LINUX_INIT, OCI_ROOTFS / "init")
    os.chmod(OCI_ROOTFS / "init", 0o755)


def build_optional_assets(cfg: RunConfig, targets: set[str]) -> None:
    if not cfg.build:
        return
    if "cloud-hypervisor" in targets and not cloud_hypervisor_binary():
        checked(["cargo", "build", "--release", "-p", "cloud-hypervisor"], cwd=REPO_ROOT / "deps/cloud-hypervisor", timeout=900)
    if "hyperflux" in targets:
        checked(["cargo", "build", "--release"], cwd=EXP_ROOT / "guests/hyperflux-hello", timeout=900)
        checked(["cargo", "build", "--release"], cwd=EXP_ROOT / "host-runners/hyperflux-runner", timeout=900)
    if "hyperlight" in targets:
        if not hyperlight_guest():
            if not shutil.which("cargo-hyperlight"):
                checked(["cargo", "install", "--locked", "cargo-hyperlight"], timeout=1200)
            checked(["cargo", "hyperlight", "build", "--profile=release"], cwd=EXP_ROOT / "guests/hyperlight-hello", timeout=900)
        checked(["cargo", "build", "--release", "--manifest-path", str(EXP_ROOT / "host-runners/hyperlight-runner/Cargo.toml")], timeout=900)
    if "dandelion" in targets:
        checked(
            ["cargo", "build", "--release", "--manifest-path", str(EXP_ROOT / "host-runners/dandelion-kvm-runner/Cargo.toml")],
            timeout=1200,
        )
    if "nanvix" in targets and not nanvix_ready():
        checked(
            ["./z", "build", "--", "all-nanvixd", "all-guest-binaries-echo-rust-nostd"],
            cwd=REPO_ROOT / "deps/nanvix",
            timeout=1800,
        )
    if targets & {"unikraft-qemu", "unikraft-kvm"}:
        build_unikraft_hello("qemu")
    if "unikraft-firecracker" in targets:
        build_unikraft_hello("firecracker")


def needs_rebuild(output: Path, inputs: list[Path]) -> bool:
    if not output.exists():
        return True
    out_mtime = output.stat().st_mtime
    return any(path.exists() and path.stat().st_mtime > out_mtime for path in inputs)


def cloud_hypervisor_binary() -> Path | None:
    return which(
        [
            REPO_ROOT / "deps/cloud-hypervisor/target/release/cloud-hypervisor",
            KATA_DIR / "bin/cloud-hypervisor",
            "cloud-hypervisor",
        ]
    )


def firecracker_binary() -> Path | None:
    return which(
        [
            REPO_ROOT / "deps/firecracker/build/cargo_target/x86_64-unknown-linux-musl/release/firecracker",
            KATA_DIR / "bin/firecracker",
            "firecracker",
        ]
    )


def qemu_binary() -> Path | None:
    return which([Path("/usr/bin/qemu-system-x86_64"), KATA_DIR / "bin/qemu-system-x86_64", "qemu-system-x86_64"])


def hyperflux_runner() -> Path | None:
    return which([EXP_ROOT / "host-runners/hyperflux-runner/target/release/mem_overhead_hyperflux_runner"])


def hyperflux_guest() -> Path | None:
    path = EXP_ROOT / "guests/hyperflux-hello/target/x86_64-unknown-none/release/mem_overhead_hyperflux_hello"
    return path if path.exists() else None


def hyperlight_runner() -> Path | None:
    return which([EXP_ROOT / "host-runners/hyperlight-runner/target/release/mem_overhead_hyperlight_runner"])


def hyperlight_guest() -> Path | None:
    path = EXP_ROOT / "guests/hyperlight-hello/target/x86_64-hyperlight-none/release/mem-overhead-hyperlight-hello"
    return path if path.exists() else None


def dandelion_kvm_runner() -> Path | None:
    return which([EXP_ROOT / "host-runners/dandelion-kvm-runner/target/release/dandelion-kvm-runner"])


def nanvix_ready() -> bool:
    dep = REPO_ROOT / "deps/nanvix/bin"
    return (dep / "nanvixd.elf").exists() and (dep / "echo-rust-nostd.elf").exists()


def unikraft_qemu_kernel() -> Path:
    return UNIKRAFT_QEMU_BUILD / "unikraft-hello_qemu-x86_64"


def unikraft_firecracker_kernel() -> Path:
    return UNIKRAFT_FC_BUILD / "unikraft-hello_fc-x86_64"


def build_unikraft_hello(kind: str) -> None:
    if kind == "qemu":
        build_dir = UNIKRAFT_QEMU_BUILD
        config_src = UNIKRAFT_APP / "configs/qemu.config"
        kernel = unikraft_qemu_kernel()
    elif kind == "firecracker":
        build_dir = UNIKRAFT_FC_BUILD
        config_src = UNIKRAFT_APP / "configs/firecracker.config"
        kernel = unikraft_firecracker_kernel()
    else:
        raise TargetFailed(f"unknown Unikraft build kind: {kind}")

    inputs = [UNIKRAFT_APP / "main.c", UNIKRAFT_APP / "Makefile.uk", UNIKRAFT_APP / "Config.uk", config_src]
    if not needs_rebuild(kernel, inputs):
        return

    config_path = BUILD_DIR / f"unikraft-hello-{kind}.config"
    BUILD_DIR.mkdir(parents=True, exist_ok=True)
    shutil.copy2(config_src, config_path)
    make_base = [
        "make",
        "-C", str(REPO_ROOT / "deps/unikraft"),
        f"A={UNIKRAFT_APP}",
        f"O={build_dir}",
        f"C={config_path}",
    ]
    checked(make_base + ["olddefconfig"], timeout=300)
    checked(make_base + [f"-j{os.cpu_count() or 1}"], timeout=1200)


def ensure_unikraft_kernel(kind: str) -> Path:
    if kind in {"qemu", "kvm"}:
        kernel = unikraft_qemu_kernel()
        build_kind = "qemu"
    elif kind == "firecracker":
        kernel = unikraft_firecracker_kernel()
        build_kind = "firecracker"
    else:
        raise TargetFailed(f"unknown Unikraft backend: {kind}")

    if not kernel.exists():
        build_unikraft_hello(build_kind)
    if not kernel.exists():
        raise TargetFailed(f"Unikraft {kind} kernel missing after build: {kernel}")
    return kernel


def launch_cloud_hypervisor(cfg: RunConfig, run_dir: Path) -> Subject:
    binary = cloud_hypervisor_binary()
    if binary is None:
        raise SkipTarget("cloud-hypervisor binary not found; rerun with --build to build deps/cloud-hypervisor")
    kernel = DEFAULT_KERNEL
    if not kernel.exists():
        raise SkipTarget(f"Linux PVH kernel not found: {kernel}")

    serial = run_dir / "serial.log"
    log = run_dir / "cloud-hypervisor.log"
    api = Path(f"/tmp/hf-mem-ch-{uuid.uuid4().hex[:12]}.sock")
    stdout = open(run_dir / "vmm.stdout.log", "wb")
    cmd = [
        str(binary),
        "--kernel", str(kernel),
        "--initramfs", str(LINUX_INITRAMFS),
        "--cmdline", "console=ttyS0 reboot=k panic=1 rdinit=/init",
        "--cpus", f"boot={cfg.vcpus}",
        "--memory", f"size={cfg.guest_mem_mib}M",
        "--serial", f"file={serial}",
        "--console", "off",
        "--api-socket", f"path={api}",
        "--log-file", str(log),
        "--seccomp", "false",
    ]
    proc = subprocess.Popen(cmd, cwd=run_dir, stdout=stdout, stderr=subprocess.STDOUT, start_new_session=True)
    return Subject(
        name="cloud-hypervisor",
        process=proc,
        marker_paths=[serial, run_dir / "vmm.stdout.log"],
        stop=lambda: api.unlink(missing_ok=True),
        metadata={"binary": str(binary), "kernel": str(kernel), "initramfs": str(LINUX_INITRAMFS), "api_socket": str(api)},
    )


def launch_firecracker(cfg: RunConfig, run_dir: Path) -> Subject:
    binary = firecracker_binary()
    if binary is None:
        raise SkipTarget("firecracker binary not found; deps/firecracker is absent and no installed binary was found")
    kernel = DEFAULT_KERNEL
    if not kernel.exists():
        raise SkipTarget(f"Linux kernel not found: {kernel}")

    log_path = run_dir / "firecracker.log"
    metrics_path = run_dir / "firecracker-metrics.log"
    log_path.touch()
    metrics_path.touch()
    config = {
        "boot-source": {
            "kernel_image_path": str(kernel),
            "initrd_path": str(LINUX_INITRAMFS),
            "boot_args": "console=ttyS0 reboot=k panic=1 pci=off rdinit=/init",
        },
        "machine-config": {
            "vcpu_count": cfg.vcpus,
            "mem_size_mib": cfg.guest_mem_mib,
            "smt": False,
            "track_dirty_pages": False,
        },
        "drives": [],
        "logger": {
            "log_path": str(log_path),
            "level": "Warning",
            "show_level": True,
            "show_log_origin": False,
        },
        "metrics": {
            "metrics_path": str(metrics_path),
        },
    }
    config_path = run_dir / "firecracker-config.json"
    config_path.write_text(json.dumps(config, indent=2) + "\n")
    stdout = open(run_dir / "vmm.stdout.log", "wb")
    cmd = [
        str(binary),
        "--no-api",
        "--no-seccomp",
        "--config-file", str(config_path),
        "--id", f"mem-overhead-{uuid.uuid4().hex[:8]}",
    ]
    proc = subprocess.Popen(cmd, cwd=run_dir, stdout=stdout, stderr=subprocess.STDOUT, start_new_session=True)
    return Subject(
        name="firecracker",
        process=proc,
        marker_paths=[run_dir / "vmm.stdout.log", run_dir / "firecracker.log"],
        metadata={"binary": str(binary), "kernel": str(kernel), "initramfs": str(LINUX_INITRAMFS)},
    )


def launch_hyperflux(cfg: RunConfig, run_dir: Path) -> Subject:
    runner = hyperflux_runner()
    guest = hyperflux_guest()
    if runner is None or guest is None:
        raise SkipTarget("HyperFlux runner/guest not built; rerun with --build")
    stdout = open(run_dir / "hyperflux.stdout.log", "wb")
    cmd = [
        str(runner),
        "--elf", str(guest),
        "--memory-mib", str(cfg.guest_mem_mib),
        "--vcpus", str(cfg.vcpus),
    ]
    proc = subprocess.Popen(cmd, cwd=run_dir, stdout=stdout, stderr=subprocess.STDOUT, start_new_session=True)
    return Subject(
        name="hyperflux",
        process=proc,
        marker_paths=[run_dir / "hyperflux.stdout.log"],
        metadata={"runner": str(runner), "guest": str(guest)},
    )


def launch_hyperlight(cfg: RunConfig, run_dir: Path) -> Subject:
    runner = hyperlight_runner()
    guest = hyperlight_guest()
    if runner is None or guest is None:
        raise SkipTarget("Hyperlight runner/guest not built; rerun with --build")
    stdout = open(run_dir / "hyperlight.stdout.log", "wb")
    proc = subprocess.Popen([str(runner), str(guest)], cwd=run_dir, stdout=stdout, stderr=subprocess.STDOUT, start_new_session=True)
    return Subject(
        name="hyperlight",
        process=proc,
        marker_paths=[run_dir / "hyperlight.stdout.log"],
        metadata={"runner": str(runner), "guest": str(guest)},
    )


def launch_nanvix(cfg: RunConfig, run_dir: Path) -> Subject:
    dep = REPO_ROOT / "deps/nanvix/bin"
    nanvixd = dep / "nanvixd.elf"
    app = dep / "echo-rust-nostd.elf"
    if not nanvixd.exists() or not app.exists():
        raise SkipTarget("Nanvix bin/nanvixd.elf or bin/echo-rust-nostd.elf missing; rerun with --build")
    stdout = open(run_dir / "nanvix.stdout.log", "wb")
    cmd = [str(nanvixd), "-console-file", str(run_dir / "nanvix-console.log"), "--", str(app)]
    proc = subprocess.Popen(
        cmd,
        cwd=REPO_ROOT / "deps/nanvix",
        stdin=subprocess.PIPE,
        stdout=stdout,
        stderr=subprocess.STDOUT,
        start_new_session=True,
    )
    if proc.stdin is not None:
        proc.stdin.write(b"MEM_OVERHEAD_HELLO nanvix\n")
        proc.stdin.flush()
    return Subject(
        name="nanvix",
        process=proc,
        marker_paths=[run_dir / "nanvix.stdout.log", run_dir / "nanvix-console.log"],
        metadata={"nanvixd": str(nanvixd), "guest": str(app), "note": "uses Nanvix echo guest kept alive by an open stdin pipe"},
    )


def launch_dandelion(cfg: RunConfig, run_dir: Path) -> Subject:
    runner = dandelion_kvm_runner()
    if runner is None:
        raise SkipTarget("Dandelion direct KVM runner not built; rerun with --build")
    if not DANDELION_HELLO_BINARY.exists():
        raise SkipTarget(f"Dandelion KVM hello binary missing: {DANDELION_HELLO_BINARY}")
    stdout = open(run_dir / "dandelion.stdout.log", "wb")
    context_size = cfg.guest_mem_mib * 1024 * 1024
    domain_pool_size = max(context_size * 4, 64 * 1024 * 1024)
    cmd = [
        str(runner),
        "--mode", "warm",
        "--guest", str(DANDELION_HELLO_BINARY),
        "--iterations", "1",
        "--warmup", "0",
        "--prime", "0",
        "--context-size", str(context_size),
        "--domain-pool-size", str(domain_pool_size),
        "--core", "0",
        "--hold-after-ready",
    ]
    if shutil.which("taskset"):
        cmd = ["taskset", "-c", "0"] + cmd
    proc = subprocess.Popen(cmd, cwd=run_dir, stdout=stdout, stderr=subprocess.STDOUT, start_new_session=True)
    return Subject(
        name="dandelion",
        process=proc,
        marker_paths=[run_dir / "dandelion.stdout.log"],
        metadata={
            "runner": str(runner),
            "guest": str(DANDELION_HELLO_BINARY),
            "context_size_bytes": context_size,
            "domain_pool_size_bytes": domain_pool_size,
            "mode": "direct-kvm-engine-warm-hold",
            "note": "samples the direct Dandelion KVM engine runner, excluding the dandelion_server frontend/dispatcher runtime",
        },
    )


def launch_unikraft_qemu_like(kind: str, cfg: RunConfig, run_dir: Path) -> Subject:
    binary = qemu_binary()
    if binary is None:
        raise SkipTarget("qemu-system-x86_64 not found")
    kernel = ensure_unikraft_kernel("qemu")
    stdout = open(run_dir / "unikraft.stdout.log", "wb")
    cmd = [
        str(binary),
        "-m", f"{cfg.guest_mem_mib}M",
        "-smp", str(cfg.vcpus),
        "-nodefaults",
        "-no-reboot",
        "-display", "none",
        "-serial", "stdio",
        "-kernel", str(kernel),
    ]
    if kind == "qemu":
        cmd[1:1] = ["-accel", "tcg"]
    elif kind == "kvm":
        cmd[1:1] = ["-enable-kvm", "-cpu", "host"]
    else:
        raise TargetFailed(f"unknown Unikraft QEMU-like backend: {kind}")
    proc = subprocess.Popen(cmd, cwd=run_dir, stdin=subprocess.DEVNULL, stdout=stdout, stderr=subprocess.STDOUT, start_new_session=True)
    return Subject(
        name=f"unikraft-{kind}",
        process=proc,
        marker_paths=[run_dir / "unikraft.stdout.log"],
        metadata={"binary": str(binary), "kernel": str(kernel), "backend": kind},
    )


def launch_unikraft_qemu(cfg: RunConfig, run_dir: Path) -> Subject:
    return launch_unikraft_qemu_like("qemu", cfg, run_dir)


def launch_unikraft_kvm(cfg: RunConfig, run_dir: Path) -> Subject:
    return launch_unikraft_qemu_like("kvm", cfg, run_dir)


def launch_unikraft_firecracker(cfg: RunConfig, run_dir: Path) -> Subject:
    binary = firecracker_binary()
    if binary is None:
        raise SkipTarget("firecracker binary not found; deps/firecracker is absent and no installed binary was found")
    kernel = ensure_unikraft_kernel("firecracker")

    log_path = run_dir / "firecracker.log"
    metrics_path = run_dir / "firecracker-metrics.log"
    log_path.touch()
    metrics_path.touch()
    config = {
        "boot-source": {
            "kernel_image_path": str(kernel),
            "boot_args": "console=ttyS0 reboot=k panic=1",
        },
        "machine-config": {
            "vcpu_count": cfg.vcpus,
            "mem_size_mib": cfg.guest_mem_mib,
            "smt": False,
            "track_dirty_pages": False,
        },
        "drives": [],
        "logger": {
            "log_path": str(log_path),
            "level": "Warning",
            "show_level": True,
            "show_log_origin": False,
        },
        "metrics": {
            "metrics_path": str(metrics_path),
        },
    }
    config_path = run_dir / "firecracker-config.json"
    config_path.write_text(json.dumps(config, indent=2) + "\n")
    stdout = open(run_dir / "unikraft-firecracker.stdout.log", "wb")
    cmd = [
        str(binary),
        "--no-api",
        "--no-seccomp",
        "--config-file", str(config_path),
        "--id", f"mem-overhead-unikraft-{uuid.uuid4().hex[:8]}",
    ]
    proc = subprocess.Popen(cmd, cwd=run_dir, stdout=stdout, stderr=subprocess.STDOUT, start_new_session=True)
    return Subject(
        name="unikraft-firecracker",
        process=proc,
        marker_paths=[run_dir / "unikraft-firecracker.stdout.log", run_dir / "firecracker.log"],
        metadata={"binary": str(binary), "kernel": str(kernel), "backend": "firecracker"},
    )


def launch_kata(kind: str, cfg_path: Path, runtime: Path, cfg: RunConfig, run_dir: Path) -> Subject:
    if not runtime.exists():
        raise SkipTarget(f"Kata {kind} runtime shim not found: {runtime}")
    if not cfg_path.exists():
        raise SkipTarget(f"Kata {kind} config not found: {cfg_path}")
    if not shutil.which("ctr"):
        raise SkipTarget("ctr not installed")
    if not shutil.which("sudo"):
        raise SkipTarget("sudo not installed; current host requires root for containerd socket")

    cid = f"mem-overhead-{kind}-{uuid.uuid4().hex[:10]}"
    pidfile = run_dir / "ctr.pid"
    stdout_path = run_dir / "kata-ctr.stdout.log"
    stdout = open(stdout_path, "wb")
    cmd = [
        "sudo", "-n", "ctr", "run",
        "--detach",
        "--rootfs",
        "--runtime", str(runtime),
        "--runtime-config-path", str(cfg_path),
        "--pid-file", str(pidfile),
        "--memory-limit", str(cfg.guest_mem_mib * 1024 * 1024),
        str(OCI_ROOTFS),
        cid,
        "/init",
    ]
    try:
        proc = subprocess.run(cmd, cwd=run_dir, stdout=stdout, stderr=subprocess.STDOUT, timeout=45)
    except subprocess.TimeoutExpired:
        stdout.close()
        cleanup_kata_container(cid)
        raise TargetFailed(f"Kata {kind} launch timed out after 45s; see {stdout_path}")
    stdout.close()
    if proc.returncode != 0:
        raise TargetFailed(f"Kata {kind} launch failed; see {stdout_path}")

    def pids() -> set[int]:
        return pids_by_cmd_substring(cid)

    def stop() -> None:
        cleanup_kata_container(cid)

    return Subject(
        name=f"kata-{kind}",
        process=None,
        marker_paths=[],
        stop=stop,
        pid_supplier=pids,
        metadata={"container_id": cid, "runtime": str(runtime), "config": str(cfg_path), "rootfs": str(OCI_ROOTFS)},
    )


def cleanup_kata_container(cid: str) -> None:
    for subcmd in [
        ["sudo", "-n", "ctr", "tasks", "kill", cid],
        ["sudo", "-n", "ctr", "tasks", "rm", cid],
        ["sudo", "-n", "ctr", "containers", "rm", cid],
    ]:
        try:
            subprocess.run(subcmd, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=10)
        except subprocess.TimeoutExpired:
            continue


def launch_kata_qemu(cfg: RunConfig, run_dir: Path) -> Subject:
    return launch_kata(
        "qemu",
        KATA_DIR / "share/defaults/kata-containers/configuration-qemu.toml",
        which([Path("/usr/local/bin/containerd-shim-kata-qemu-v2"), KATA_DIR / "bin/containerd-shim-kata-qemu-v2"]) or Path("/missing"),
        cfg,
        run_dir,
    )


def select_kata_dragonball() -> tuple[Path, Path]:
    # Kata 3.30's DragonBall path is runtime-rs; the legacy Go shim can
    # select a mock hybrid-vsock endpoint and fail before the agent connects.
    candidates = [
        (
            KATA_RS_DIR / "share/defaults/kata-containers/runtime-rs/configuration-dragonball.toml",
            which([
                Path("/usr/local/bin/containerd-shim-kata-rs-dragonball-v2"),
                KATA_RS_DIR / "runtime-rs/bin/containerd-shim-kata-rs-dragonball-v2",
            ]),
        ),
        (
            KATA_DIR / "share/defaults/kata-containers/runtime-rs/configuration-dragonball.toml",
            which([
                KATA_DIR / "runtime-rs/bin/containerd-shim-kata-rs-dragonball-v2",
            ]),
        ),
        (
            KATA_DIR / "share/defaults/kata-containers/configuration-dragonball.toml",
            which([
                Path("/usr/local/bin/containerd-shim-kata-dragonball-v2"),
                KATA_DIR / "bin/containerd-shim-kata-dragonball-v2",
            ]),
        ),
    ]
    for cfg_path, runtime in candidates:
        if runtime is not None and cfg_path.exists():
            return cfg_path, runtime
    return candidates[0][0], candidates[0][1] or Path("/missing")


def launch_kata_dragonball(cfg: RunConfig, run_dir: Path) -> Subject:
    cfg_path, runtime = select_kata_dragonball()
    return launch_kata(
        "dragonball",
        cfg_path,
        runtime,
        cfg,
        run_dir,
    )


TARGETS: dict[str, Target] = {
    "nanvix": Target("nanvix", "Nanvix nanvixd + echo no_std guest", launch_nanvix),
    "hyperlight": Target("hyperlight", "Hyperlight KVM sandbox with local no_std hello guest", launch_hyperlight),
    "cloud-hypervisor": Target("cloud-hypervisor", "Cloud Hypervisor direct Linux initramfs", launch_cloud_hypervisor),
    "kata-dragonball": Target("kata-dragonball", "Kata Containers DragonBall runtime-rs with local rootfs", launch_kata_dragonball),
    "kata-qemu": Target("kata-qemu", "Kata Containers QEMU runtime with local rootfs", launch_kata_qemu),
    "dandelion": Target("dandelion", "Dandelion direct KVM engine instance with local hello guest", launch_dandelion),
    "unikraft-qemu": Target("unikraft-qemu", "Unikraft local hello app on QEMU TCG", launch_unikraft_qemu),
    "unikraft-kvm": Target("unikraft-kvm", "Unikraft local hello app on QEMU KVM", launch_unikraft_kvm),
    "unikraft-firecracker": Target("unikraft-firecracker", "Unikraft local hello app on Firecracker", launch_unikraft_firecracker),
    "firecracker": Target("firecracker", "Firecracker direct Linux initramfs", launch_firecracker),
    "hyperflux": Target("hyperflux", "HyperFlux prototype with FluxOS idle hello guest", launch_hyperflux),
}


def wait_ready(subject: Subject, cfg: RunConfig) -> str:
    if not subject.marker_paths:
        time.sleep(cfg.steady_wait_s)
        return "fixed-wait"
    deadline = time.time() + cfg.boot_timeout_s
    while time.time() < deadline:
        if subject.process is not None and subject.process.poll() is not None:
            raise TargetFailed(f"{subject.name} exited before readiness marker; code={subject.process.returncode}")
        for path in subject.marker_paths:
            if path.exists() and READY_MARKER in read_small(path):
                time.sleep(cfg.steady_wait_s)
                return f"marker:{path.name}"
        time.sleep(0.1)
    raise TargetFailed(f"{subject.name} did not emit {READY_MARKER} within {cfg.boot_timeout_s}s")


def read_small(path: Path, limit: int = 65536) -> str:
    try:
        with path.open("rb") as f:
            if path.stat().st_size > limit:
                f.seek(-limit, os.SEEK_END)
            return f.read(limit).decode(errors="replace")
    except FileNotFoundError:
        return ""


def collect_samples(subject: Subject, cfg: RunConfig, samples_path: Path) -> tuple[list[dict], set[int]]:
    rows: list[dict] = []
    final_pids: set[int] = set()
    with samples_path.open("w") as f:
        for i in range(cfg.samples):
            pids = subject.pids()
            if not pids:
                raise TargetFailed(f"{subject.name} has no measurable host pids")
            final_pids = pids
            sample = sample_pids(pids)
            sample["sample_index"] = i
            sample["timestamp_ns"] = time.time_ns()
            f.write(json.dumps(sample, sort_keys=True) + "\n")
            f.flush()
            if i + 1 < cfg.samples:
                time.sleep(cfg.interval_s)
    return rows_from_jsonl(samples_path), final_pids


def rows_from_jsonl(path: Path) -> list[dict]:
    rows = []
    with path.open() as f:
        for line in f:
            rows.append(json.loads(line))
    return rows


def sample_pids(pids: set[int]) -> dict:
    totals: dict[str, int] = {
        "rss_kb": 0,
        "pss_kb": 0,
        "private_kb": 0,
        "shared_kb": 0,
        "swap_kb": 0,
        "vmrss_kb": 0,
        "vmsize_kb": 0,
    }
    per_pid = []
    for pid in sorted(pids):
        mem = read_proc_memory(pid)
        if not mem:
            continue
        for key in totals:
            totals[key] += int(mem.get(key, 0))
        per_pid.append({"pid": pid, **mem, "cmdline": proc_cmdline(pid)[:240]})
    return {"pid_count": len(per_pid), "pids": per_pid, **totals}


def read_proc_memory(pid: int) -> dict:
    status = parse_status(pid)
    smaps = parse_smaps_rollup(pid)
    if not status and not smaps:
        return {}
    rss = smaps.get("Rss", status.get("VmRSS", 0))
    pss = smaps.get("Pss", 0)
    private = smaps.get("Private_Clean", 0) + smaps.get("Private_Dirty", 0)
    shared = smaps.get("Shared_Clean", 0) + smaps.get("Shared_Dirty", 0)
    return {
        "rss_kb": rss,
        "pss_kb": pss,
        "private_kb": private,
        "shared_kb": shared,
        "swap_kb": smaps.get("Swap", 0),
        "vmrss_kb": status.get("VmRSS", 0),
        "vmsize_kb": status.get("VmSize", 0),
    }


def parse_status(pid: int) -> dict[str, int]:
    text = read_proc_file(pid, "status")
    values = {}
    for line in text.splitlines():
        if ":" not in line:
            continue
        key, rest = line.split(":", 1)
        if key in {"VmRSS", "VmSize"}:
            parts = rest.strip().split()
            if parts:
                values[key] = int(parts[0])
    return values


def parse_smaps_rollup(pid: int) -> dict[str, int]:
    text = read_proc_file(pid, "smaps_rollup")
    values = {}
    wanted = {
        "Rss",
        "Pss",
        "Private_Clean",
        "Private_Dirty",
        "Shared_Clean",
        "Shared_Dirty",
        "Swap",
    }
    for line in text.splitlines():
        if ":" not in line:
            continue
        key, rest = line.split(":", 1)
        if key in wanted:
            parts = rest.strip().split()
            if parts:
                values[key] = int(parts[0])
    return values


def read_proc_file(pid: int, name: str) -> str:
    path = Path(f"/proc/{pid}/{name}")
    try:
        return path.read_text(errors="replace")
    except (PermissionError, OSError):
        if shutil.which("sudo"):
            proc = run(["sudo", "-n", "cat", str(path)])
            if proc.returncode == 0:
                return proc.stdout
        return ""
    except FileNotFoundError:
        return ""


def proc_cmdline(pid: int) -> str:
    path = Path(f"/proc/{pid}/cmdline")
    try:
        data = path.read_bytes()
    except (PermissionError, OSError):
        if shutil.which("sudo"):
            proc = subprocess.run(["sudo", "-n", "cat", str(path)], capture_output=True)
            data = proc.stdout if proc.returncode == 0 else b""
        else:
            data = b""
    except FileNotFoundError:
        data = b""
    return data.replace(b"\0", b" ").decode(errors="replace").strip()


def descendants_of(seed: set[int]) -> set[int]:
    children: dict[int, list[int]] = {}
    for pid in numeric_proc_pids():
        try:
            stat = Path(f"/proc/{pid}/stat").read_text()
            right = stat.rsplit(") ", 1)[1].split()
            ppid = int(right[1])
            children.setdefault(ppid, []).append(pid)
        except (FileNotFoundError, IndexError, ValueError, PermissionError, OSError):
            continue
    out: set[int] = set()
    stack = list(seed)
    while stack:
        pid = stack.pop()
        for child in children.get(pid, []):
            if child not in out:
                out.add(child)
                stack.append(child)
    return out


def pids_in_pgid(pgid: int) -> set[int]:
    out = set()
    for pid in numeric_proc_pids():
        try:
            if os.getpgid(pid) == pgid:
                out.add(pid)
        except (ProcessLookupError, PermissionError):
            pass
    return out


def pids_by_cmd_substring(needle: str) -> set[int]:
    return {pid for pid in numeric_proc_pids() if needle in proc_cmdline(pid)}


def numeric_proc_pids() -> list[int]:
    out = []
    for entry in Path("/proc").iterdir():
        if entry.name.isdigit():
            out.append(int(entry.name))
    return out


def terminate_process_group(proc: subprocess.Popen) -> None:
    try:
        os.killpg(os.getpgid(proc.pid), signal.SIGTERM)
    except ProcessLookupError:
        return
    try:
        proc.wait(timeout=5)
    except subprocess.TimeoutExpired:
        try:
            os.killpg(os.getpgid(proc.pid), signal.SIGKILL)
        except ProcessLookupError:
            pass
        proc.wait(timeout=5)


def summarize_samples(samples: list[dict], cfg: RunConfig) -> dict:
    keys = ["rss_kb", "pss_kb", "private_kb", "shared_kb", "vmrss_kb", "vmsize_kb"]
    summary = {}
    for key in keys:
        values = [int(sample.get(key, 0)) for sample in samples]
        summary[f"{key}_median"] = int(statistics.median(values)) if values else 0
        summary[f"{key}_max"] = max(values) if values else 0
    guest_kb = cfg.guest_mem_mib * 1024
    summary["configured_guest_memory_kb"] = guest_kb
    summary["pss_minus_configured_guest_kb_median"] = summary["pss_kb_median"] - guest_kb
    summary["rss_minus_configured_guest_kb_median"] = summary["rss_kb_median"] - guest_kb
    return summary


def run_one(target: Target, cfg: RunConfig) -> dict:
    run_dir = cfg.out_dir / target.name
    if run_dir.exists():
        shutil.rmtree(run_dir)
    run_dir.mkdir(parents=True)
    subject: Subject | None = None
    result = {
        "target": target.name,
        "description": target.description,
        "status": "unknown",
        "started_at_unix_ns": time.time_ns(),
        "config": {
            "guest_mem_mib": cfg.guest_mem_mib,
            "vcpus": cfg.vcpus,
            "samples": cfg.samples,
            "interval_s": cfg.interval_s,
            "steady_wait_s": cfg.steady_wait_s,
        },
    }
    try:
        subject = target.launch(cfg, run_dir)
        result["subject"] = subject.metadata
        result["readiness"] = wait_ready(subject, cfg)
        samples, pids = collect_samples(subject, cfg, run_dir / "samples.jsonl")
        result["status"] = "ok"
        result["pids"] = sorted(pids)
        result["summary"] = summarize_samples(samples, cfg)
    except SkipTarget as exc:
        result["status"] = "skipped"
        result["reason"] = str(exc)
    except Exception as exc:
        result["status"] = "failed"
        result["reason"] = str(exc)
    finally:
        if subject is not None:
            subject.terminate()
        result["finished_at_unix_ns"] = time.time_ns()
        (run_dir / "result.json").write_text(json.dumps(result, indent=2, sort_keys=True) + "\n")
    return result


def write_manifest(cfg: RunConfig, target_names: list[str], results: list[dict]) -> None:
    manifest = {
        "experiment": "mem-overhead",
        "repo_root": str(REPO_ROOT),
        "exp_root": str(EXP_ROOT),
        "created_at_unix_ns": time.time_ns(),
        "config": {
            "guest_mem_mib": cfg.guest_mem_mib,
            "vcpus": cfg.vcpus,
            "samples": cfg.samples,
            "interval_s": cfg.interval_s,
            "steady_wait_s": cfg.steady_wait_s,
            "boot_timeout_s": cfg.boot_timeout_s,
            "build": cfg.build,
        },
        "targets": target_names,
        "results": results,
        "host": host_facts(),
    }
    cfg.out_dir.mkdir(parents=True, exist_ok=True)
    (cfg.out_dir / "manifest.json").write_text(json.dumps(manifest, indent=2, sort_keys=True) + "\n")
    with (cfg.out_dir / "summary.csv").open("w", newline="") as f:
        fieldnames = [
            "target",
            "status",
            "reason",
            "pss_kb_median",
            "rss_kb_median",
            "private_kb_median",
            "shared_kb_median",
            "configured_guest_memory_kb",
            "pss_minus_configured_guest_kb_median",
            "rss_minus_configured_guest_kb_median",
        ]
        writer = csv.DictWriter(f, fieldnames=fieldnames, extrasaction="ignore")
        writer.writeheader()
        for result in results:
            row = {key: "" for key in fieldnames}
            row["target"] = result["target"]
            row["status"] = result["status"]
            row["reason"] = result.get("reason", "")
            row.update(result.get("summary", {}))
            writer.writerow(row)


def host_facts() -> dict:
    facts = {
        "uname": " ".join(os.uname()),
        "uid": os.getuid(),
        "gid": os.getgid(),
        "kvm": Path("/dev/kvm").exists(),
    }
    for cmd, key in [
        (["cloud-hypervisor", "--version"], "cloud_hypervisor_version"),
        ([str(KATA_DIR / "bin/firecracker"), "--version"], "firecracker_version"),
        (["kata-runtime", "--version"], "kata_runtime_version"),
    ]:
        proc = run(cmd)
        if proc.returncode == 0:
            facts[key] = (proc.stdout + proc.stderr).strip().splitlines()[0:3]
    return facts


def parse_targets(raw: str) -> list[str]:
    if raw == "all":
        return list(TARGETS.keys())
    names = [name.strip() for name in raw.split(",") if name.strip()]
    unknown = sorted(set(names) - set(TARGETS))
    if unknown:
        raise SystemExit(f"unknown targets: {', '.join(unknown)}")
    return names


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--targets", default="all", help="comma-separated target list or all")
    parser.add_argument("--out", type=Path, default=EXP_ROOT / "results/latest")
    parser.add_argument("--guest-mem-mib", type=int, default=128)
    parser.add_argument("--vcpus", type=int, default=1)
    parser.add_argument("--samples", type=int, default=7)
    parser.add_argument("--interval", type=float, default=0.5)
    parser.add_argument("--steady-wait", type=float, default=1.0)
    parser.add_argument("--boot-timeout", type=float, default=30.0)
    parser.add_argument("--build", action="store_true", help="build missing local assets from source")
    parser.add_argument("--require-all", action="store_true", help="exit nonzero if any target skips or fails")
    parser.add_argument("--list-targets", action="store_true")
    args = parser.parse_args()

    if args.list_targets:
        for name, target in TARGETS.items():
            print(f"{name}\t{target.description}")
        return 0

    target_names = parse_targets(args.targets)
    cfg = RunConfig(
        out_dir=args.out.resolve(),
        guest_mem_mib=args.guest_mem_mib,
        vcpus=args.vcpus,
        samples=args.samples,
        interval_s=args.interval,
        steady_wait_s=args.steady_wait,
        boot_timeout_s=args.boot_timeout,
        build=args.build,
        require_all=args.require_all,
    )

    cfg.out_dir.mkdir(parents=True, exist_ok=True)
    build_common_assets()
    build_optional_assets(cfg, set(target_names))

    results = []
    for name in target_names:
        print(f"[mem-overhead] running {name}", flush=True)
        result = run_one(TARGETS[name], cfg)
        print(f"[mem-overhead] {name}: {result['status']}", flush=True)
        if result["status"] != "ok" and result.get("reason"):
            print(f"  {result['reason']}", flush=True)
        results.append(result)
    write_manifest(cfg, target_names, results)

    bad = [r for r in results if r["status"] != "ok"]
    return 1 if bad and cfg.require_all else 0


if __name__ == "__main__":
    sys.exit(main())
